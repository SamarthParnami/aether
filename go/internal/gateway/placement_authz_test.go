package gateway_test

import (
	"net/http/httptest"
	"testing"

	"github.com/coder/websocket"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/gateway"
)

// Authorization runs before any owner work, placement included (#66 meets #92). A placing gateway
// with a live fleet would place an unowned room on the first frame that resolves it; a principal
// whose credentials do not name the room must not get that far. So a denied Join (fresh or resume),
// Commit or Broadcast to an unowned room reads nothing from the directory, asks no node, and claims
// nothing. The permitted Join last is the control: the same gateway does place a room it may.
func TestDeniedFramesToAnUnownedRoomDoNoPlacement(t *testing.T) {
	ctx := testCtx(t)
	f := newFleet(t, coord.NewMemory(), 3)
	loc := placingLocator(t, f.co, f.reg)
	gw := httptest.NewServer(gateway.NewServer(scopedAuthenticator{}, loc)) // Rooms: [class-a]
	t.Cleanup(gw.Close)

	ws, resp, err := websocket.Dial(ctx, wsURL(gw), nil)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ws.CloseNow() }()

	denied := []string{"lesson-fresh", "lesson-resume"}
	writeFrame(ctx, t, ws, joinMsg("lesson-fresh", "n"))
	wantError(ctx, t, ws, "PERMISSION_DENIED")
	sendJoin(ctx, t, ws, "lesson-resume", 5, "n")
	wantError(ctx, t, ws, "PERMISSION_DENIED")
	writeFrame(ctx, t, ws, commitMsg("lesson-fresh", 1, "x"))
	if m := readFrame(ctx, t, ws); m.GetNack().GetReason() != aetherv1.NackReason_NACK_REASON_PERMISSION_DENIED {
		t.Fatalf("denied Commit: got %v, want Nack PERMISSION_DENIED", m)
	}
	writeFrame(ctx, t, ws, broadcastMsg("lesson-fresh"))
	if m := readFrame(ctx, t, ws); m.GetNack().GetReason() != aetherv1.NackReason_NACK_REASON_PERMISSION_DENIED {
		t.Fatalf("denied Broadcast: got %v, want Nack PERMISSION_DENIED", m)
	}

	// The ops worker serves frames in order, so once this Joined arrives every denied frame above
	// has been fully handled: the counts below are final, not a race with a late resolve.
	writeFrame(ctx, t, ws, joinMsg("class-a", "n"))
	mustJoined(ctx, t, ws)
	if got, want := f.owner(t, "class-a"), f.primary(t, "class-a"); got != want {
		t.Fatalf("control: class-a owned by %q, want the placed node %q", got, want)
	}

	for _, room := range denied {
		if n := f.co.currentCalls(room); n != 0 {
			t.Errorf("%s: %d directory reads for a denied room, want 0 (owner lookup before authorize)", room, n)
		}
		if c := f.co.claimants(room); len(c) != 0 {
			t.Errorf("%s: nodes %v asked to claim a denied room", room, c)
		}
		if o := f.owner(t, room); o != "" {
			t.Errorf("%s: a denied frame left %q owning the room", room, o)
		}
	}
}
