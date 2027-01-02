package node

import (
	"context"
	"testing"
	"time"

	"connectrpc.com/connect"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/gen/aether/v1/aetherv1connect"
)

// The node's RPC listener is the owner mount ownerrpc.NewHandler builds, request size limit
// included: a 1 MiB request (twice the owner's 512 KiB limit) is refused RESOURCE_EXHAUSTED before
// the handler runs. Mounted raw, the owner would read it whole and answer Nack INVALID instead.
// The interceptor still runs on the limited mount: an ordinary call is answered.
func TestTheRPCListenerEnforcesTheOwnerRequestLimit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	n := startNode(t, testConfig(t, "node-1", nil))
	// A long TTL, so the client's liveness ping (TTL/3) never fires during the 1 MiB upload: at
	// TTL 1s it pings every 500ms and, on a loaded machine, drops the connection ("client
	// connection lost") before the owner's answer arrives. This test is about the limit.
	client := aetherv1connect.NewRoomServiceClient(newOwnerHTTPClient(30*time.Second),
		"http://"+n.AdvertisedRPC())

	if _, err := client.GetSnapshot(ctx, connect.NewRequest(&aetherv1.GetSnapshotRequest{RoomId: "r"})); err != nil {
		t.Fatalf("GetSnapshot: %v", err)
	}
	big := &aetherv1.EventBody{Kind: &aetherv1.EventBody_KvSet{KvSet: &aetherv1.KeyValueSet{
		Key: "k", Value: make([]byte, 1<<20),
	}}}
	resp, err := client.Commit(ctx, connect.NewRequest(&aetherv1.CommitRequest{
		RoomId: "r", ClientId: "A", ClientSeq: 1, Body: big,
	}))
	if code := connect.CodeOf(err); code != connect.CodeResourceExhausted {
		t.Fatalf("1 MiB Commit: resp %v err %v (code %v), want RESOURCE_EXHAUSTED from the owner's request limit",
			resp, err, code)
	}
}
