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

func ephBody(key, val string) *aetherv1.EphemeralBody {
	return &aetherv1.EphemeralBody{
		Kind: &aetherv1.EphemeralBody_KvSet{KvSet: &aetherv1.KeyValueSet{Key: key, Value: []byte(val)}},
	}
}

// A Broadcast to a room the client hasn't joined is answered with a Nack, and not silently forwarded under an
// unset identity. Not with an Error: a client that is joining would take it for the answer to its Join.
func TestBroadcastNotJoinedIsRefused(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	gw := httptest.NewServer(gateway.NewServer(
		gateway.DevAuthenticator{Header: authHeader},
		gateway.NewOwnerLocator(coord.NewMemory()),
	))
	defer gw.Close()

	ws := dial(ctx, t, gw, "user-1")
	defer func() { _ = ws.Close(websocket.StatusNormalClosure, "") }()

	writeFrame(ctx, t, ws, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Broadcast{Broadcast: &aetherv1.Broadcast{
		RoomId: "room", Body: ephBody("cursor", "1,1"),
	}}})
	got := readFrame(ctx, t, ws).GetNack()
	if got.GetRoomId() != "room" || got.GetClientSeq() != 0 || got.GetReason() != aetherv1.NackReason_NACK_REASON_NOT_JOINED {
		t.Fatalf("answer = %v, want NOT_JOINED for the room, with client_seq 0", got)
	}
}
