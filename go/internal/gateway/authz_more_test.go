package gateway_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/coder/websocket"
	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/gateway"
)

// a denied Join to a room nobody owns must still say PERMISSION_DENIED (no existence
// oracle) — which also pins that authorization runs before owner resolution.
func TestAuthzDeniedJoinToUnownedRoomIsPermissionDenied(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), authzBudget)
	defer cancel()
	f := newAuthzFixture(ctx, t, 0)
	ws := f.dial(f.token("student-1", "student", []string{"class-a"}, time.Hour))
	writeFrame(ctx, t, ws, joinMsg("no-such-room", "n"))
	wantError(ctx, t, ws, "PERMISSION_DENIED")
}

type pastExpiryAuthenticator struct{}

func (pastExpiryAuthenticator) Authenticate(context.Context, *http.Request) (gateway.Principal, error) {
	return gateway.Principal{ID: "late", Rooms: []string{"class-a"}, ExpiresAt: time.Unix(1, 0)}, nil
}

// credentials already expired when the connection starts are closed 4401 at once.
func TestAuthzAlreadyExpiredPrincipalClosedAtOnce(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), authzBudget)
	defer cancel()
	gw := httptest.NewServer(gateway.NewServer(pastExpiryAuthenticator{}, gateway.NewOwnerLocator(coord.NewMemory())))
	defer gw.Close()
	ws, resp, err := websocket.Dial(ctx, wsURL(gw), nil)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ws.CloseNow() }()
	for err == nil {
		_, _, err = ws.Read(ctx)
	}
	wantTokenExpiredClose(t, err)
}

// exact, byte-for-byte room matching.
func TestPrincipalMayAccessExactMatch(t *testing.T) {
	p := gateway.Principal{Rooms: []string{"class-a"}}
	for _, room := range []string{"class-ab", "class-a/x", "Class-A", "CLASS-A", "class-a ", " class-a", "class-a\t", "сlass-a" /* Cyrillic с */, "class-a\u200b"} {
		if p.MayAccess(room) {
			t.Errorf("Rooms [class-a] MayAccess(%q) = true", room)
		}
	}
}

// a transient authorizer error on a Commit is Nacked UNAVAILABLE and never forwarded.
type transientCommitAuthorizer struct{}

func (transientCommitAuthorizer) Authorize(_ context.Context, _ gateway.Principal, _ string, a gateway.Action, _ proto.Message) error {
	if a == gateway.ActionCommit {
		return errors.New("roster unreachable")
	}
	return nil
}

func TestAuthzTransientCommitDenialNotForwarded(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), authzBudget)
	defer cancel()
	f := newAuthzFixture(ctx, t, 0, gateway.WithAuthorizer(transientCommitAuthorizer{}))
	head0 := f.head("class-a")
	ws := f.dial(f.token("tutor-1", "tutor", []string{"class-a"}, time.Hour))
	writeFrame(ctx, t, ws, joinMsg("class-a", "n"))
	if readFrame(ctx, t, ws).GetJoined() == nil {
		t.Fatal("expected Joined")
	}
	writeFrame(ctx, t, ws, commitMsg("class-a", 1, "x"))
	m := readUntil(ctx, t, ws, func(m *aetherv1.ServerMessage) bool { return m.GetNack() != nil || m.GetEvent() != nil })
	if m.GetNack().GetReason() != aetherv1.NackReason_NACK_REASON_UNAVAILABLE {
		t.Fatalf("got %v, want Nack UNAVAILABLE", m)
	}
	if got := f.head("class-a"); got != head0 {
		t.Fatalf("head moved %d → %d on a transient authz failure", head0, got)
	}
}

type scopedAuthenticator struct{}

func (scopedAuthenticator) Authenticate(context.Context, *http.Request) (gateway.Principal, error) {
	return gateway.Principal{ID: "scoped", Rooms: []string{"class-a"}}, nil
}

// a denied Join leaves no lease behind: nothing resolved, snapshotted or claimed.
func TestAuthzDeniedJoinClaimsNothing(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), authzBudget)
	defer cancel()
	co := coord.NewMemory()
	startOwner(t, co, "owner")
	gw := httptest.NewServer(gateway.NewServer(scopedAuthenticator{}, gateway.NewOwnerLocator(co)))
	defer gw.Close()
	ws, resp, err := websocket.Dial(ctx, wsURL(gw), nil)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ws.CloseNow() }()
	writeFrame(ctx, t, ws, joinMsg("unowned-room", "n"))
	wantError(ctx, t, ws, "PERMISSION_DENIED")
	if _, ok, _ := co.Current(ctx, "unowned-room", time.Now()); ok {
		t.Fatal("a denied Join left a lease on the room")
	}
}
