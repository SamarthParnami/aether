package gateway_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/golang-jwt/jwt/v5"
	"google.golang.org/protobuf/proto"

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

// authzBudget bounds each test (and every owner call) on real loopback sockets. It is generous on
// purpose: a loaded CI runner can stall a goroutine for seconds, and a tight budget turns that
// into a flake. Nothing here waits for the budget to pass, so it costs no time on a healthy run.
const authzBudget = 2 * time.Minute

func newAuthzFixture(ctx context.Context, t *testing.T, leeway time.Duration, opts ...gateway.ServerOption) *authzFixture {
	t.Helper()
	return newAuthzFixtureAt(ctx, t, leeway, nil, opts...)
}

// newAuthzFixtureAt is newAuthzFixture with the verifier's clock injected (nil → real time).
func newAuthzFixtureAt(
	ctx context.Context, t *testing.T, leeway time.Duration, now func() time.Time, opts ...gateway.ServerOption,
) *authzFixture {
	t.Helper()
	k := mustKeys(t)
	ks, err := gateway.ParsePublicKeyPEM(k.edPubPEM)
	if err != nil {
		t.Fatal(err)
	}
	auth, err := gateway.NewJWTAuthenticator(gateway.JWTConfig{
		Issuer: testIssuer, Audience: testAudience, Keys: ks, Leeway: leeway, Now: now,
	})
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
	gw := httptest.NewServer(gateway.NewServer(auth, gateway.NewOwnerLocator(co, gateway.WithOwnerCallTimeout(authzBudget)), opts...))
	t.Cleanup(gw.Close)
	return &authzFixture{t: t, ctx: ctx, owner: owner, gw: gw}
}

// token mints a live token for sub with the given rooms claim (nil → no rooms claim) and lifetime.
func (f *authzFixture) token(sub, role string, rooms []string, ttl time.Duration) string {
	return f.tokenAt(time.Now(), sub, role, rooms, ttl)
}

// tokenAt mints a token issued at now.
func (f *authzFixture) tokenAt(now time.Time, sub, role string, rooms []string, ttl time.Duration) string {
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
	// Read up to 1 MiB: a Go client's own default (32 KiB) would refuse a legal 64 KiB event.
	ws.SetReadLimit(1 << 20)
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
	ctx, cancel := context.WithTimeout(context.Background(), authzBudget)
	defer cancel()
	f := newAuthzFixture(ctx, t, 0)
	ws := f.dial(f.token("student-1", "student", []string{"class-a"}, time.Hour))

	writeFrame(ctx, t, ws, joinMsg("class-b", "n1"))
	wantError(ctx, t, ws, "PERMISSION_DENIED")
	// The room was not joined: a later commit for it is refused, never forwarded.
	writeFrame(ctx, t, ws, commitMsg("class-b", 1, "x"))
	if n := readFrame(ctx, t, ws).GetNack(); n.GetReason() != aetherv1.NackReason_NACK_REASON_PERMISSION_DENIED || n.GetClientSeq() != 1 {
		t.Fatalf("commit after a denied join: %v, want Nack PERMISSION_DENIED seq 1", n)
	}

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
// and never appended; a Broadcast to class B is Nacked PERMISSION_DENIED with client_seq 0. Commits to class A still
// go through on the same connection. A watcher on class B sees the next REAL event right after the
// seed — proof the refused commit never entered class B's log.
func TestAuthzWrongRoomCommitAndBroadcastRejected(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), authzBudget)
	defer cancel()
	f := newAuthzFixture(ctx, t, 0)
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
	bn := readUntil(ctx, t, ws, func(m *aetherv1.ServerMessage) bool { return m.GetNack() != nil || m.GetError() != nil }).GetNack()
	if bn.GetReason() != aetherv1.NackReason_NACK_REASON_PERMISSION_DENIED || bn.GetRoomId() != "class-b" || bn.GetClientSeq() != 0 {
		t.Fatalf("broadcast nack = %v, want PERMISSION_DENIED for class-b, client_seq 0", bn)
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
// This is the real-clock run; TestAuthzExpiryCloseUsesInjectedClock pins the timing exactly. A
// loaded runner may deliver the close before the Joined (the timer is armed at connect, not at
// Join), so the Joined is optional here: what must hold is the 4401, and never before exp.
func TestAuthzSocketClosedAtTokenExpiry(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), authzBudget)
	defer cancel()
	f := newAuthzFixture(ctx, t, -1) // no leeway: the session ends exactly at exp
	tok := f.token("student-1", "student", []string{"class-a"}, 5*time.Second)
	exp, _, err := jwt.NewParser().ParseUnverified(tok, &jwt.RegisteredClaims{})
	if err != nil {
		t.Fatal(err)
	}
	expAt, _ := exp.Claims.GetExpirationTime()

	ws := f.dial(tok)
	writeFrame(ctx, t, ws, joinMsg("class-a", "n"))

	var closeErr error
	for closeErr == nil { // Joined (or not yet), then the close
		_, _, closeErr = ws.Read(ctx)
	}
	if time.Now().Before(expAt.Time) {
		t.Fatalf("closed at %v, before the token's exp %v", time.Now(), expAt.Time)
	}
	wantTokenExpiredClose(t, closeErr)

	_, resp, err := websocket.Dial(ctx, wsURL(f.gw)+"?access_token="+url.QueryEscape(tok), nil)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err == nil || resp == nil || resp.StatusCode != 401 {
		t.Fatalf("reconnect with the expired token: err=%v resp=%v, want 401", err, resp)
	}
}

// recordingAuthorizer records every decision it is asked for (role:room:action:body type) and
// denies via a caller rule.
type recordingAuthorizer struct {
	mu    sync.Mutex
	calls []string
	deny  func(p gateway.Principal, room string, a gateway.Action) error
}

func (r *recordingAuthorizer) Authorize(
	_ context.Context, p gateway.Principal, room string, a gateway.Action, body proto.Message,
) error {
	kind := "nil"
	switch b := body.(type) {
	case *aetherv1.EventBody:
		kind = "event:" + b.GetKvSet().GetKey()
	case *aetherv1.EphemeralBody:
		kind = "ephemeral:" + b.GetKvSet().GetKey()
	}
	r.mu.Lock()
	r.calls = append(r.calls, p.Role+":"+room+":"+string(a)+":"+kind)
	r.mu.Unlock()
	return r.deny(p, room, a)
}

// WithAuthorizer is the hook for app rules: it sees (principal, room, action, body) for join (nil
// body), commit (the EventBody) and broadcast (the EphemeralBody). ErrForbidden → PERMISSION_DENIED; any other error is transient → UNAVAILABLE (Join
// Error, commit Nack) so the client retries rather than giving up.
func TestAuthzCustomAuthorizerHook(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), authzBudget)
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
	f := newAuthzFixture(ctx, t, 0, gateway.WithAuthorizer(rec))
	ws := f.dial(f.token("student-1", "student", []string{"class-a", "class-b"}, time.Hour))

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
	deadline := time.Now().Add(authzBudget)
	want := []string{
		"student:class-b:join:nil", "student:class-a:join:nil", "student:class-a:commit:event:slide",
		"student:class-b:commit:event:slide", "student:class-a:broadcast:ephemeral:cursor",
	}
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

// Principal.MayAccess fails closed: nil or empty Rooms grants nothing; "*" grants all.
func TestPrincipalMayAccess(t *testing.T) {
	for _, tc := range []struct {
		rooms []string
		room  string
		want  bool
	}{
		{nil, "x", false},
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

func wantTokenExpiredClose(t *testing.T, err error) {
	t.Helper()
	if gateway.CloseTokenExpired != 4401 || gateway.CloseTokenExpiredReason != "token expired" {
		t.Fatal("the expiry close contract (4401 \"token expired\") changed")
	}
	var ce websocket.CloseError
	if !errors.As(err, &ce) || ce.Code != 4401 || ce.Reason != "token expired" {
		t.Fatalf("close = %v, want 4401 \"token expired\"", err)
	}
}

// fakeClock is a manual ExpiryClock: After channels fire only when Advance passes their deadline.
type fakeClock struct {
	mu      sync.Mutex
	now     time.Time
	waiters []fakeWaiter
}

type fakeWaiter struct {
	at time.Time
	ch chan time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) After(d time.Duration) <-chan time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	ch := make(chan time.Time, 1)
	if d <= 0 {
		ch <- c.now
		return ch
	}
	c.waiters = append(c.waiters, fakeWaiter{at: c.now.Add(d), ch: ch})
	return ch
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	kept := c.waiters[:0]
	for _, w := range c.waiters {
		if w.at.After(c.now) {
			kept = append(kept, w)
			continue
		}
		w.ch <- c.now
	}
	c.waiters = kept
}

func (c *fakeClock) pending() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.waiters)
}

// With an injected clock the expiry close is exact: the socket is still served 1s before exp, and
// is closed 4401 "token expired" the moment the clock reaches exp (leeway disabled).
func TestAuthzExpiryCloseUsesInjectedClock(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), authzBudget)
	defer cancel()
	clk := &fakeClock{now: time.Unix(1_900_000_000, 0)}
	f := newAuthzFixtureAt(ctx, t, -1, clk.Now, gateway.WithExpiryClock(clk))
	ws := f.dial(f.tokenAt(clk.Now(), "student-1", "student", []string{"class-a"}, 10*time.Minute))

	writeFrame(ctx, t, ws, joinMsg("class-a", "n"))
	if readFrame(ctx, t, ws).GetJoined() == nil {
		t.Fatal("expected Joined")
	}
	for clk.pending() == 0 { // the connection has armed its expiry timer
		if ctx.Err() != nil {
			t.Fatal("expiry timer never armed")
		}
		time.Sleep(time.Millisecond)
	}

	clk.Advance(10*time.Minute - time.Second)
	writeFrame(ctx, t, ws, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Ping{Ping: &aetherv1.Ping{Id: "still-here"}}})
	if readUntil(ctx, t, ws, func(m *aetherv1.ServerMessage) bool { return m.GetPong() != nil }).GetPong().GetId() != "still-here" {
		t.Fatal("no pong 1s before exp")
	}

	clk.Advance(time.Second)
	var err error
	for err == nil {
		_, _, err = ws.Read(ctx)
	}
	wantTokenExpiredClose(t, err)
}

// Browser pages on another origin are refused (403) unless allowed with WithOriginPatterns.
func TestOriginPatterns(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), authzBudget)
	defer cancel()
	// dialFrom returns the handshake's HTTP status (101 on success) and the dial error.
	dialFrom := func(srv *httptest.Server, origin string) (int, error) {
		opts := &websocket.DialOptions{HTTPHeader: http.Header{authHeader: {"u1"}, "Origin": {origin}}}
		ws, resp, err := websocket.Dial(ctx, wsURL(srv), opts)
		status := 0
		if resp != nil {
			status = resp.StatusCode
			if resp.Body != nil {
				_ = resp.Body.Close()
			}
		}
		if err == nil {
			_ = ws.Close(websocket.StatusNormalClosure, "")
		}
		return status, err
	}
	loc := gateway.NewOwnerLocator(coord.NewMemory())

	strict := httptest.NewServer(gateway.NewServer(gateway.DevAuthenticator{Header: authHeader}, loc))
	defer strict.Close()
	if status, err := dialFrom(strict, "http://app.example.com"); err == nil || status != http.StatusForbidden {
		t.Fatalf("cross-origin without patterns: err=%v status=%d, want 403", err, status)
	}
	if _, err := dialFrom(strict, strict.URL); err != nil {
		t.Fatalf("same-origin refused: %v", err)
	}

	open := httptest.NewServer(gateway.NewServer(gateway.DevAuthenticator{Header: authHeader}, loc,
		gateway.WithOriginPatterns("app.example.com")))
	defer open.Close()
	if _, err := dialFrom(open, "http://app.example.com"); err != nil {
		t.Fatalf("allowed origin refused: %v", err)
	}
	if status, err := dialFrom(open, "http://evil.example.com"); err == nil || status != http.StatusForbidden {
		t.Fatalf("unlisted origin: err=%v status=%d, want 403", err, status)
	}
}

// bareAuthenticator authenticates everyone as a principal that names no rooms (Rooms nil) — the
// shape of a custom authenticator that forgot to scope its principals.
type bareAuthenticator struct{}

func (bareAuthenticator) Authenticate(context.Context, *http.Request) (gateway.Principal, error) {
	return gateway.Principal{ID: "forgetful"}, nil
}

// Fail closed end to end: a principal with nil Rooms joins nothing through the real gateway (the
// review's S1 — nil used to mean unrestricted).
func TestAuthzNilRoomsFailClosed(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), authzBudget)
	defer cancel()
	co := coord.NewMemory()
	owner, _ := startOwner(t, co, "owner")
	if _, applied, err := owner.Commit(context.Background(), "class-a", "seed", 1, kvBody("slide", "1")); err != nil || !applied {
		t.Fatalf("seed: applied=%v err=%v", applied, err)
	}
	gw := httptest.NewServer(gateway.NewServer(bareAuthenticator{}, gateway.NewOwnerLocator(co, gateway.WithOwnerCallTimeout(authzBudget))))
	defer gw.Close()
	ws, resp, err := websocket.Dial(ctx, wsURL(gw), nil)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ws.CloseNow() }()
	writeFrame(ctx, t, ws, joinMsg("class-a", "n"))
	wantError(ctx, t, ws, "PERMISSION_DENIED")
}
