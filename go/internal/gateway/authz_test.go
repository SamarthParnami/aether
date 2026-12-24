package gateway_test

import (
	"context"
	"errors"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/golang-jwt/jwt/v5"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/gateway"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

// authzFixture is one owner holding two seeded rooms ("class-a", "class-b") behind a gateway that
// authenticates real JWTs (Ed25519, real clock).
type authzFixture struct {
	t     *testing.T
	ctx   context.Context
	owner *roomruntime.Runtime
	gw    *httptest.Server
}

func newAuthzFixture(t *testing.T, ctx context.Context, leeway time.Duration, opts ...gateway.ServerOption) *authzFixture {
	t.Helper()
	k := mustKeys(t)
	ks, err := gateway.ParsePublicKeyPEM(k.edPubPEM)
	if err != nil {
		t.Fatal(err)
	}
	auth, err := gateway.NewJWTAuthenticator(gateway.JWTConfig{Issuer: testIssuer, Audience: testAudience, Keys: ks, Leeway: leeway})
	if err != nil {
		t.Fatal(err)
	}
	co := coord.NewMemory()
	owner, _ := startOwner(t, co, "owner")
	for _, room := range []string{"class-a", "class-b"} {
		if _, applied, err := owner.Commit(context.Background(), room, "seed", 1, kvBody("slide", "1")); err != nil || !applied {
			t.Fatalf("seed %s: applied=%v err=%v", room, applied, err)
		}
	}
	gw := httptest.NewServer(gateway.NewServer(auth, gateway.NewOwnerLocator(co), opts...))
	t.Cleanup(gw.Close)
	return &authzFixture{t: t, ctx: ctx, owner: owner, gw: gw}
}

// token mints a live token for sub with the given rooms claim (nil → no rooms claim) and lifetime.
func (f *authzFixture) token(sub, role string, rooms []string, ttl time.Duration) string {
	now := time.Now()
	c := jwt.MapClaims{
		"iss": testIssuer, "aud": testAudience, "sub": sub, "role": role,
		"iat": now.Unix(), "nbf": now.Unix(), "exp": now.Add(ttl).Unix(),
	}
	if rooms != nil {
		c["rooms"] = rooms
	}
	return sign(f.t, jwt.SigningMethodEdDSA, mustKeys(f.t).edPriv, c)
}

func (f *authzFixture) dial(token string) *websocket.Conn {
	f.t.Helper()
	ws, resp, err := websocket.Dial(f.ctx, wsURL(f.gw)+"?access_token="+url.QueryEscape(token), nil)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		f.t.Fatalf("dial: %v", err)
	}
	f.t.Cleanup(func() { _ = ws.CloseNow() })
	return ws
}

func (f *authzFixture) head(room string) uint64 {
	f.t.Helper()
	j, err := f.owner.Join(context.Background(), room)
	if err != nil {
		f.t.Fatal(err)
	}
	return j.GetCurrentSeq()
}

func joinMsg(room, nonce string) *aetherv1.ClientMessage {
	return &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Join{Join: &aetherv1.Join{RoomId: room, SessionNonce: nonce}}}
}

func commitMsg(room string, seq uint64, val string) *aetherv1.ClientMessage {
	return &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Commit{Commit: &aetherv1.Commit{
		RoomId: room, ClientSeq: seq, Body: kvBody("slide", val),
	}}}
}

func broadcastMsg(room string) *aetherv1.ClientMessage {
	return &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Broadcast{Broadcast: &aetherv1.Broadcast{
		RoomId: room, Body: ephBody("cursor", "1,1"),
	}}}
}

// readUntil reads frames until pred matches one, skipping others (e.g. an Ephemeral, RoomStatus).
func readUntil(ctx context.Context, t *testing.T, ws *websocket.Conn, pred func(*aetherv1.ServerMessage) bool) *aetherv1.ServerMessage {
	t.Helper()
	for {
		if m := readFrame(ctx, t, ws); pred(m) {
			return m
		}
	}
}

func wantError(ctx context.Context, t *testing.T, ws *websocket.Conn, code string) {
	t.Helper()
	m := readFrame(ctx, t, ws)
	if m.GetError().GetCode() != code {
		t.Fatalf("got %v, want Error{%s}", m, code)
	}
}

// A token for class A cannot Join class B: Error{PERMISSION_DENIED}, nothing reaches the owner, and
// the refused Join does not pin the connection's identity — the same socket then joins class A
// under a different nonce.
func TestAuthzWrongRoomJoinRejected(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	f := newAuthzFixture(t, ctx, 0)
	ws := f.dial(f.token("student-1", "student", []string{"class-a"}, time.Hour))

	writeFrame(ctx, t, ws, joinMsg("class-b", "n1"))
	wantError(ctx, t, ws, "PERMISSION_DENIED")

	writeFrame(ctx, t, ws, joinMsg("class-a", "n2"))
	if j := readFrame(ctx, t, ws).GetJoined(); j == nil || j.GetRoomId() != "class-a" {
		t.Fatal("the permitted room failed to join after a denied Join")
	}

	// No rooms claim → no rooms at all.
	none := f.dial(f.token("student-2", "student", nil, time.Hour))
	writeFrame(ctx, t, none, joinMsg("class-a", "n"))
	wantError(ctx, t, none, "PERMISSION_DENIED")

	// The AllRooms scope (an admin's) joins anything.
	admin := f.dial(f.token("admin-1", "admin", []string{gateway.AllRooms}, time.Hour))
	for _, room := range []string{"class-a", "class-b"} {
		writeFrame(ctx, t, admin, joinMsg(room, "n"))
		if readUntil(ctx, t, admin, func(m *aetherv1.ServerMessage) bool { return m.GetJoined() != nil || m.GetError() != nil }).GetJoined() == nil {
			t.Fatalf("admin could not join %s", room)
		}
	}
}

// After joining class A, a Commit to class B is Nacked PERMISSION_DENIED (correlated by client_seq)
// and never appended; a Broadcast to class B gets Error{PERMISSION_DENIED}. Commits to class A still
// go through on the same connection. A watcher on class B sees the next REAL event right after the
// seed — proof the refused commit never entered class B's log.
func TestAuthzWrongRoomCommitAndBroadcastRejected(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	f := newAuthzFixture(t, ctx, 0)
	headB := f.head("class-b")

	ws := f.dial(f.token("student-1", "student", []string{"class-a"}, time.Hour))
	writeFrame(ctx, t, ws, joinMsg("class-a", "n"))
	if readFrame(ctx, t, ws).GetJoined() == nil {
		t.Fatal("expected Joined")
	}

	writeFrame(ctx, t, ws, commitMsg("class-b", 1, "hijack"))
	nack := readUntil(ctx, t, ws, func(m *aetherv1.ServerMessage) bool { return m.GetNack() != nil }).GetNack()
	if nack.GetReason() != aetherv1.NackReason_NACK_REASON_PERMISSION_DENIED || nack.GetRoomId() != "class-b" || nack.GetClientSeq() != 1 {
		t.Fatalf("nack = %v, want PERMISSION_DENIED for class-b seq 1", nack)
	}
	if got := f.head("class-b"); got != headB {
		t.Fatalf("class-b head moved %d → %d: a refused commit reached the log", headB, got)
	}

	writeFrame(ctx, t, ws, broadcastMsg("class-b"))
	if e := readUntil(ctx, t, ws, func(m *aetherv1.ServerMessage) bool { return m.GetError() != nil }).GetError(); e.GetCode() != "PERMISSION_DENIED" {
		t.Fatalf("broadcast error = %v, want PERMISSION_DENIED", e)
	}

	// The permitted room still works on the same socket: the commit fans back (the ack).
	writeFrame(ctx, t, ws, commitMsg("class-a", 2, "ok"))
	ev := readUntil(ctx, t, ws, func(m *aetherv1.ServerMessage) bool { return m.GetEvent() != nil || m.GetNack() != nil })
	if ev.GetEvent().GetOriginClientSeq() != 2 {
		t.Fatalf("permitted commit not acked: %v", ev)
	}

	// A class-b member's next commit lands at headB+1 and is the first event a class-b watcher sees.
	tutor := f.dial(f.token("tutor-1", "tutor", []string{"class-b"}, time.Hour))
	writeFrame(ctx, t, tutor, joinMsg("class-b", "n"))
	if j := readFrame(ctx, t, tutor).GetJoined(); j.GetCurrentSeq() != headB {
		t.Fatalf("class-b joined at %d, want %d", j.GetCurrentSeq(), headB)
	}
	writeFrame(ctx, t, tutor, commitMsg("class-b", 1, "next"))
	got := readUntil(ctx, t, tutor, func(m *aetherv1.ServerMessage) bool { return m.GetEvent() != nil }).GetEvent()
	if got.GetRoomSeq() != headB+1 || string(got.GetBody().GetKvSet().GetValue()) != "next" {
		t.Fatalf("first class-b event after the seed = %v, want the tutor's commit at %d", got, headB+1)
	}
}

// A connection authenticated with a token is closed when that token expires (code 4401), not left
// open until the client happens to reconnect; reconnecting with the same token is then refused.
func TestAuthzSocketClosedAtTokenExpiry(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	f := newAuthzFixture(t, ctx, -1) // no leeway: the session ends exactly at exp
	tok := f.token("student-1", "student", []string{"class-a"}, 3*time.Second)
	exp, _, err := jwt.NewParser().ParseUnverified(tok, &jwt.RegisteredClaims{})
	if err != nil {
		t.Fatal(err)
	}
	expAt, _ := exp.Claims.GetExpirationTime()

	ws := f.dial(tok)
	writeFrame(ctx, t, ws, joinMsg("class-a", "n"))
	if readFrame(ctx, t, ws).GetJoined() == nil {
		t.Fatal("expected Joined before expiry")
	}

	var closeErr error
	for closeErr == nil {
		_, _, closeErr = ws.Read(ctx)
	}
	if time.Now().Before(expAt.Time) {
		t.Fatalf("closed at %v, before the token's exp %v", time.Now(), expAt.Time)
	}
	if got := websocket.CloseStatus(closeErr); got != 4401 {
		t.Fatalf("close status = %v (%v), want 4401", got, closeErr)
	}

	_, resp, err := websocket.Dial(ctx, wsURL(f.gw)+"?access_token="+url.QueryEscape(tok), nil)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err == nil || resp == nil || resp.StatusCode != 401 {
		t.Fatalf("reconnect with the expired token: err=%v resp=%v, want 401", err, resp)
	}
}

// recordingAuthorizer records every decision it is asked for and denies via a caller rule.
type recordingAuthorizer struct {
	mu    sync.Mutex
	calls []string
	deny  func(p gateway.Principal, room string, a gateway.Action) error
}

func (r *recordingAuthorizer) Authorize(_ context.Context, p gateway.Principal, room string, a gateway.Action) error {
	r.mu.Lock()
	r.calls = append(r.calls, p.Role+":"+room+":"+string(a))
	r.mu.Unlock()
	return r.deny(p, room, a)
}

// WithAuthorizer is the hook for app rules: it sees (principal, room, action) for join, commit and
// broadcast. ErrForbidden → PERMISSION_DENIED; any other error is transient → UNAVAILABLE (Join
// Error, commit Nack) so the client retries rather than giving up.
func TestAuthzCustomAuthorizerHook(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rec := &recordingAuthorizer{deny: func(p gateway.Principal, room string, a gateway.Action) error {
		switch {
		case a == gateway.ActionCommit && p.Role == gateway.RoleStudent:
			return gateway.ErrForbidden // e.g. only tutors write
		case room == "class-b":
			return errors.New("roster service unreachable")
		}
		return nil
	}}
	f := newAuthzFixture(t, ctx, 0, gateway.WithAuthorizer(rec))
	ws := f.dial(f.token("student-1", "student", []string{gateway.AllRooms}, time.Hour))

	writeFrame(ctx, t, ws, joinMsg("class-b", "n"))
	wantError(ctx, t, ws, "UNAVAILABLE")
	writeFrame(ctx, t, ws, joinMsg("class-a", "n"))
	if readFrame(ctx, t, ws).GetJoined() == nil {
		t.Fatal("expected Joined")
	}
	writeFrame(ctx, t, ws, commitMsg("class-a", 1, "x"))
	nack := readUntil(ctx, t, ws, func(m *aetherv1.ServerMessage) bool { return m.GetNack() != nil }).GetNack()
	if nack.GetReason() != aetherv1.NackReason_NACK_REASON_PERMISSION_DENIED {
		t.Fatalf("nack = %v, want PERMISSION_DENIED", nack)
	}
	writeFrame(ctx, t, ws, commitMsg("class-b", 2, "x"))
	nack = readUntil(ctx, t, ws, func(m *aetherv1.ServerMessage) bool { return m.GetNack() != nil }).GetNack()
	if nack.GetReason() != aetherv1.NackReason_NACK_REASON_PERMISSION_DENIED {
		t.Fatalf("nack = %v, want PERMISSION_DENIED (the student rule is checked first)", nack)
	}
	writeFrame(ctx, t, ws, broadcastMsg("class-a")) // allowed: forwarded, no reply frame

	// The ops worker serves frames in order; poll until it has consulted the hook for the broadcast.
	deadline := time.Now().Add(5 * time.Second)
	want := []string{"student:class-b:join", "student:class-a:join", "student:class-a:commit", "student:class-b:commit", "student:class-a:broadcast"}
	for {
		rec.mu.Lock()
		got := append([]string(nil), rec.calls...)
		rec.mu.Unlock()
		if len(got) == len(want) {
			for i := range want {
				if got[i] != want[i] {
					t.Fatalf("authorizer calls = %v, want %v", got, want)
				}
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("authorizer calls = %v, want %v", got, want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// Principal.MayAccess: nil Rooms is unrestricted (dev), an empty list grants nothing, "*" grants all.
func TestPrincipalMayAccess(t *testing.T) {
	for _, tc := range []struct {
		rooms []string
		room  string
		want  bool
	}{
		{nil, "x", true},
		{[]string{}, "x", false},
		{[]string{"a", "b"}, "b", true},
		{[]string{"a", "b"}, "c", false},
		{[]string{"a"}, "", false},
		{[]string{"a"}, "*", false},
		{[]string{gateway.AllRooms}, "anything", true},
	} {
		if got := (gateway.Principal{Rooms: tc.rooms}).MayAccess(tc.room); got != tc.want {
			t.Fatalf("Rooms %v MayAccess(%q) = %v, want %v", tc.rooms, tc.room, got, tc.want)
		}
	}
}
