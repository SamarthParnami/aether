package scenario

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/test/chaos/check"
	"github.com/SamarthParnami/aether/test/chaos/faultproxy"
	"github.com/SamarthParnami/aether/test/chaos/history"
)

// jwtLeeway is the node's clock-skew allowance on exp (gateway.DefaultJWTLeeway): a connection
// whose token's exp has passed is closed with 4401 this much later.
const jwtLeeway = 10 * time.Second

// W23: a student's sign-in token expires mid-class, again and again: every token it gets lives
// two seconds, so the node closes each of its connections with 4401 "token expired" at exp plus
// the leeway, while the student keeps committing. The app's answer — a fresh token, a reconnect,
// a resume from its cursor and a re-send of whatever was unconfirmed — loses nothing and applies
// nothing twice, and the rest of the class does not notice.
func TestW23_TokenExpiresMidClass(t *testing.T) {
	for _, seed := range seeds(t) {
		t.Run(fmt.Sprint("seed=", seed), func(t *testing.T) {
			c := New(t, Config{
				Seed: seed, Students: 3, JWT: true, CommitRetry: 300 * time.Millisecond,
				TokenTTL: map[int]time.Duration{0: 2 * time.Second},
			})
			c.WarmUp()
			// Commit across two expiries of s0's connection, so commits straddle each close.
			deadline := time.Now().Add(bound)
			for expiries(c.Students[0].History()) < 2 {
				if time.Now().After(deadline) {
					t.Fatalf("s0's connection never expired twice\n%s", c.describe())
				}
				c.CommitAll(1)
				time.Sleep(250 * time.Millisecond)
			}
			c.CommitAll(2)
			c.Converge()
			rep := c.Verify(check.Options{})

			// Teeth: the node — not the network — closed s0 with 4401, s0 came back each time,
			// and nobody else was disturbed.
			if n := expiries(c.Students[0].History()); n < 2 {
				t.Errorf("s0 saw %d 4401 closes, want ≥ 2", n)
			}
			if r := c.Students[0].Stats().Reconnects; r < 2 {
				t.Errorf("s0 reconnected %d times, want ≥ 2", r)
			}
			for _, s := range c.Students[1:] {
				if r := s.Stats().Reconnects; r != 0 {
					t.Errorf("%s reconnected %d times; only s0's token expires", s.History().Name, r)
				}
			}
			t.Logf("stats %+v", rep.Stats)
		})
	}
}

// expiries counts the connections the node closed with 4401 in h.
func expiries(h history.Client) int {
	n := 0
	for _, r := range h.Records {
		if r.Kind == history.Drop && r.Code == "4401" {
			n++
		}
	}
	return n
}

// W24: forged sign-ins. While a class runs, an attacker presents every token a real attacker
// could make — signed with another key, alg "none", a valid token's payload swapped for one that
// grants more, the right key but the wrong issuer or audience, long expired, a self-granted admin
// role, garbage, nothing. Every handshake is refused with 401 before any room is touched, and the
// class's log holds nothing but the class's own commits.
func TestW24_ForgedSignInIsRefused(t *testing.T) {
	c := New(t, Config{Seed: 1, Students: 2, JWT: true})
	c.WarmUp()
	room := c.cfg.Room
	now := time.Now()
	good := Claims{Sub: "intruder", Role: "student", Rooms: []string{room}, IssuedAt: now, Expires: now.Add(time.Minute)}
	with := func(f func(*Claims)) Claims { cl := good; f(&cl); return cl }
	other := c.Auth.Token(with(func(cl *Claims) { cl.Rooms = []string{"another-class"} }))
	forged := map[string]string{
		"signed with another key": c.Auth.ForgedToken(good),
		"alg none":                c.Auth.unsignedToken(good),
		"payload swapped":         swapPayload(other, c.Auth.claims(good)),
		"admin self-granted":      swapPayload(other, c.Auth.claims(with(func(cl *Claims) { cl.Role = "admin"; cl.Rooms = []string{"*"} }))),
		"wrong issuer":            c.Auth.Token(with(func(cl *Claims) { cl.Iss = "https://issuer.attacker.example.com" })),
		"wrong audience":          c.Auth.Token(with(func(cl *Claims) { cl.Aud = "someone-else" })),
		"expired past the leeway": c.Auth.Token(with(func(cl *Claims) {
			cl.IssuedAt = now.Add(-2 * time.Minute)
			cl.Expires = now.Add(-jwtLeeway - 20*time.Second)
		})),
		"garbage":  "not.a.jwt",
		"no token": "",
	}
	for name, tok := range forged {
		for _, url := range []string{c.Proxy.URL() + "/v1/ws", c.Node.WSURL()} {
			h := http.Header{}
			if tok != "" {
				h = bearer(tok)
			}
			status, err := handshake(c.ctx, url, h)
			if status != http.StatusUnauthorized {
				t.Errorf("%s via %s: handshake status %d (%v), want 401", name, url, status, err)
			}
		}
	}
	// ?principal= is dev sign-in; the jwt node must not honour it.
	if status, err := handshake(c.ctx, c.Node.WSURL()+"?principal=intruder", nil); status != http.StatusUnauthorized {
		t.Errorf("dev ?principal= on a jwt node: status %d (%v), want 401", status, err)
	}

	c.CommitAll(3)
	c.Converge()
	rep := c.Verify(check.Options{})
	if want := 2 * (1 + 3); rep.Stats.Confirms != want {
		t.Errorf("confirms = %d, want %d", rep.Stats.Confirms, want)
	}
	if n := c.Witness.Cursor(); n != uint64(2*(1+3)) {
		t.Errorf("the log has %d events, want exactly the class's %d", n, 2*(1+3))
	}
}

// W25: a valid sign-in for the wrong class. A student holding a real token for another class
// connects (the token is genuine, so the handshake succeeds) and tries to join this class and
// commit to it. The join is refused (Error PERMISSION_DENIED) and so is the commit (Nack
// PERMISSION_DENIED), no event of the class reaches that connection, and the class's log is
// untouched.
func TestW25_WrongClassSignInIsDenied(t *testing.T) {
	c := New(t, Config{Seed: 1, Students: 2, JWT: true})
	c.WarmUp()
	room := c.cfg.Room
	// s0's own sub and role (a tutor, who may commit kv_set): only the room differs, so a denial
	// can only be about the room.
	tok := c.Auth.Tutor("s0", time.Minute, "another-class")

	ctx, cancel := context.WithTimeout(c.ctx, 30*time.Second)
	defer cancel()
	ws, resp, err := websocket.Dial(ctx, c.Proxy.URL()+"/v1/ws", &websocket.DialOptions{HTTPHeader: bearer(tok)}) //nolint:bodyclose // the library closes it
	if err != nil {
		t.Fatalf("a genuine token for another class must sign in (the room check comes at join): %v (%v)", err, statusOf(resp))
	}
	defer func() { _ = ws.CloseNow() }()
	send := func(m *aetherv1.ClientMessage) {
		b, _ := proto.Marshal(m)
		if err := ws.Write(ctx, websocket.MessageBinary, b); err != nil {
			t.Fatalf("write: %v", err)
		}
	}
	send(&aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Join{Join: &aetherv1.Join{RoomId: room, SessionNonce: "intruder-1"}}})
	send(&aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Commit{Commit: &aetherv1.Commit{
		RoomId: room, ClientSeq: 1, Body: &aetherv1.EventBody{Kind: &aetherv1.EventBody_KvSet{KvSet: &aetherv1.KeyValueSet{Key: "intruder", Value: []byte("x")}}},
	}}})
	// The class keeps committing meanwhile: none of it may reach this connection.
	c.CommitAll(3)
	denied := map[string]bool{}
	readCtx, readCancel := context.WithTimeout(ctx, 5*time.Second)
	defer readCancel()
	for len(denied) < 2 {
		_, b, err := ws.Read(readCtx)
		if err != nil {
			t.Fatalf("read (denied so far %v): %v", denied, err)
		}
		var m aetherv1.ServerMessage
		if err := proto.Unmarshal(b, &m); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		switch body := m.GetBody().(type) {
		case *aetherv1.ServerMessage_Nack:
			n := body.Nack
			if n.GetReason() != aetherv1.NackReason_NACK_REASON_PERMISSION_DENIED {
				t.Errorf("nack %v for client_seq %d, want PERMISSION_DENIED", n.GetReason(), n.GetClientSeq())
			}
			denied[fmt.Sprint("commit client_seq=", n.GetClientSeq())] = true
		case *aetherv1.ServerMessage_Error:
			if e := body.Error; e.GetCode() != "PERMISSION_DENIED" {
				t.Errorf("error %s %q, want PERMISSION_DENIED for the join", e.GetCode(), e.GetMessage())
			}
			denied["join"] = true
		case *aetherv1.ServerMessage_Joined, *aetherv1.ServerMessage_Event, *aetherv1.ServerMessage_Ephemeral:
			t.Fatalf("a wrong-class connection was served %T", body)
		default:
			t.Logf("other frame %T", body)
		}
	}
	// Keep listening a little while the class commits: still nothing of the class arrives.
	quiet, quietCancel := context.WithTimeout(ctx, time.Second)
	defer quietCancel()
	for {
		_, b, err := ws.Read(quiet)
		if err != nil {
			break
		}
		var m aetherv1.ServerMessage
		_ = proto.Unmarshal(b, &m)
		if _, ok := m.GetBody().(*aetherv1.ServerMessage_Event); ok {
			t.Fatalf("a wrong-class connection received an event")
		}
	}

	c.Converge()
	rep := c.Verify(check.Options{})
	if want := uint64(2 * (1 + 3)); c.Witness.Cursor() != want || rep.Stats.Confirms != int(want) {
		t.Errorf("log %d events / %d confirms, want exactly the class's %d", c.Witness.Cursor(), rep.Stats.Confirms, want)
	}
}

// handshake dials url with h and returns the HTTP status the server answered the upgrade with
// (101 when it was accepted).
func handshake(ctx context.Context, url string, h http.Header) (int, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	h = h.Clone()
	if h == nil {
		h = http.Header{}
	}
	h.Set(faultproxy.StreamHeader, "intruder")
	ws, resp, err := websocket.Dial(ctx, url, &websocket.DialOptions{HTTPHeader: h}) //nolint:bodyclose // the library closes it
	if err == nil {
		_ = ws.CloseNow()
		return http.StatusSwitchingProtocols, nil
	}
	if resp == nil {
		return 0, err
	}
	return resp.StatusCode, err
}

func statusOf(resp *http.Response) string {
	if resp == nil {
		return "no response"
	}
	return resp.Status
}

// swapPayload keeps tok's header and signature and replaces its payload: the signature no longer
// covers what the token claims.
func swapPayload(tok string, claims map[string]any) string {
	parts := strings.Split(tok, ".")
	if len(parts) != 3 {
		panic(errors.New("scenario: not a JWS compact token"))
	}
	body, _ := json.Marshal(claims)
	return parts[0] + "." + base64.RawURLEncoding.EncodeToString(body) + "." + parts[2]
}
