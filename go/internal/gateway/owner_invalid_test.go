package gateway

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/ownerrpc"
)

// refusingOwner is the real owner, except that it refuses one body with INVALID_ARGUMENT, as an
// owner whose store refuses the item for good would (e.g. DynamoDB's 400 KB item limit).
type refusingOwner struct {
	*ownerrpc.Server
}

func (o *refusingOwner) Commit(
	ctx context.Context, req *connect.Request[aetherv1.CommitRequest],
) (*connect.Response[aetherv1.CommitResponse], error) {
	if req.Msg.GetBody().GetKvSet().GetKey() == "poison" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("the store refused the item"))
	}
	return o.Server.Commit(ctx, req)
}

// An owner that answers a Commit with INVALID_ARGUMENT has said the body can never be applied: the
// client gets a PERMANENT Nack{INVALID} for that client_seq (not UNAVAILABLE, which the SDK would
// resend after every reconnect, for good), the owner's pooled client is kept (the owner is healthy),
// and the next commit on the same connection is applied.
func TestOwnerInvalidArgumentIsAPermanentNack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		bg := context.Background()
		co := coord.NewMemory()
		n := newDSTNet()
		log := logstore.NewMemory()
		rt := newRoutedOwner(co, log, "owner-a")
		stop := serveOwnerHandler(n, "owner-a", &refusingOwner{Server: ownerrpc.NewServer(rt)})
		if _, applied, err := rt.Commit(bg, "room-a", "seed", 1, eventBody("k", "seed")); err != nil || !applied {
			t.Fatalf("seed: applied=%v err=%v", applied, err)
		}
		srv := NewServer(DevAuthenticator{Header: "X"}, NewOwnerLocator(co, WithLocatorHTTPClient(n.httpClient())))
		client, hangUp := dialGateway(srv, "user-1")
		defer func() { hangUp(); stop() }()
		joinFresh(t, client, "room-a")
		pooled := srv.locator.clientFor("owner-a")

		writePipe(bg, t, client, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Commit{Commit: &aetherv1.Commit{
			RoomId: "room-a", ClientSeq: 1, Body: eventBody("poison", "x"),
		}}})
		nack := readWithin(t, client, time.Minute).GetNack()
		if nack.GetReason() != aetherv1.NackReason_NACK_REASON_INVALID || nack.GetClientSeq() != 1 || nack.GetRoomId() != "room-a" {
			t.Fatalf("owner INVALID_ARGUMENT → %v, want Nack{room-a seq 1 INVALID}", nack)
		}
		srv.locator.mu.Lock()
		kept := srv.locator.clients["owner-a"] == pooled
		srv.locator.mu.Unlock()
		if !kept {
			t.Fatal("a healthy owner's pooled client was invalidated over a permanent refusal")
		}

		sendCommit(t, client, "room-a", 2, "ok")
		ev := readWithin(t, client, time.Minute).GetEvent()
		if ev.GetOriginClientSeq() != 2 || kvValue(ev) != "ok" || ev.GetRoomSeq() != 2 {
			t.Fatalf("next commit: %v, want seq 2 'ok' at room_seq 2", ev)
		}
		if h, _ := log.Head(bg, "room-a"); h != 2 {
			t.Fatalf("log head %d, want 2 (the refused body never landed)", h)
		}
	})
}
