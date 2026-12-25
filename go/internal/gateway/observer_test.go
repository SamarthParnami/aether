package gateway_test

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/coder/websocket"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/gateway"
)

// The RoomStatus hook sees the FROZEN the client sees when its relay loses the owner — the signal
// the node's aether_relay_frozen_total counter is built on.
func TestObserverSeesRelayFreeze(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	co := coord.NewMemory()
	owner, stopOwner := startOwner(t, co, "owner")
	if _, _, err := owner.Commit(context.Background(), "room", "A", 1, kvBody("k", "1")); err != nil {
		t.Fatal(err)
	}

	type status struct {
		room string
		st   aetherv1.RoomStatus_Status
	}
	seen := make(chan status, 8)
	gw := httptest.NewServer(gateway.NewServer(
		gateway.DevAuthenticator{Header: authHeader},
		gateway.NewOwnerLocator(co),
		gateway.WithObserver(gateway.Observer{RoomStatus: func(room string, st aetherv1.RoomStatus_Status) {
			seen <- status{room, st}
		}}),
	))
	defer gw.Close()

	ws := dial(ctx, t, gw, "user-1")
	defer func() { _ = ws.Close(websocket.StatusNormalClosure, "") }()
	writeFrame(ctx, t, ws, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Join{Join: &aetherv1.Join{
		RoomId: "room", SessionNonce: "n",
	}}})
	readFrame(ctx, t, ws) // Joined

	stopOwner()
	if got := readFrame(ctx, t, ws).GetRoomStatus(); got.GetStatus() != aetherv1.RoomStatus_STATUS_FROZEN {
		t.Fatalf("client got %v, want FROZEN", got)
	}
	select {
	case s := <-seen:
		if s.room != "room" || s.st != aetherv1.RoomStatus_STATUS_FROZEN {
			t.Fatalf("observer saw %+v, want room FROZEN", s)
		}
	case <-ctx.Done():
		t.Fatal("observer never saw the FROZEN the client received")
	}
}
