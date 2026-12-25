package gateway

import (
	"context"
	"testing"
	"testing/synctest"

	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/ownerrpc"
)

// A client's Broadcast frame is forwarded to the owner and fanned to the room's ephemeral
// subscribers, including the sender's own paired ephemeral relay (set up at Join). So a broadcast
// echoes back as an Ephemeral frame carrying the sender's client_id: the full forward + relay path.
//
// It runs on fake time over the in-memory network. Ephemeral delivery is live-only and the relay
// subscribes asynchronously after Join; synctest.Wait after the Join lets that subscription settle,
// so ONE broadcast must echo, exactly once. There is no wall-clock deadline for a loaded machine to
// miss and no re-broadcast loop to hide a relay that subscribes late.
func TestBroadcastEchoesAsEphemeral(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		bg := context.Background()
		co := coord.NewMemory()
		n := newDSTNet()
		rt := newRoutedOwner(co, logstore.NewMemory(), "owner")
		stopOwner := serveOwnerHandler(n, "owner", ownerrpc.NewServer(rt))
		// Seed a commit so the owner claims "room" (publishes its addr) before the gateway resolves it.
		if _, applied, err := rt.Commit(bg, "room", "A", 1, eventBody("k", "1")); err != nil || !applied {
			t.Fatalf("seed: applied=%v err=%v", applied, err)
		}

		srv := NewServer(DevAuthenticator{Header: "X"}, NewOwnerLocator(co, WithLocatorHTTPClient(n.httpClient())))
		client, hangUp := dialGateway(srv, "user-1")
		defer func() { hangUp(); stopOwner() }()

		clientID := joinFresh(t, client, "room").GetClientId()
		synctest.Wait() // the relays are subscribed and idle

		writePipe(bg, t, client, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Broadcast{Broadcast: &aetherv1.Broadcast{
			RoomId: "room", Body: ephemeral("cursor", "10,20"),
		}}})

		var echo *aetherv1.Ephemeral
		for echo == nil {
			// Other frames (a room status, say) may come first; the echo must follow within the
			// owner-call timeout, on fake time.
			echo = readWithin(t, client, DefaultOwnerCallTimeout).GetEphemeral()
		}
		if got := echo.GetOriginClientId(); got != clientID {
			t.Fatalf("ephemeral origin = %q, want %q", got, clientID)
		}
		if v := string(echo.GetBody().GetKvSet().GetValue()); v != "10,20" {
			t.Fatalf("ephemeral body = %q, want 10,20", v)
		}

		// One broadcast, one echo.
		synctest.Wait()
		for {
			select {
			case data := <-client.recv:
				var m aetherv1.ServerMessage
				if err := proto.Unmarshal(data, &m); err != nil {
					t.Fatal(err)
				}
				if m.GetEphemeral() != nil {
					t.Fatalf("a second echo for one broadcast: %v", &m)
				}
				synctest.Wait()
			default:
				return
			}
		}
	})
}
