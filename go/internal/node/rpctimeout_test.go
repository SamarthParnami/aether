package node

import (
	"context"
	"net"
	"net/http"
	"strconv"
	"testing"
	"time"

	"connectrpc.com/connect"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/gen/aether/v1/aetherv1connect"
)

// recordingOwner is a stand-in owner: it answers GetSnapshot, holds Subscribe streams open, and
// reports the Connect-Timeout-Ms each Commit arrived with.
type recordingOwner struct {
	aetherv1connect.UnimplementedRoomServiceHandler
	timeouts chan string
}

func (o *recordingOwner) GetSnapshot(
	context.Context, *connect.Request[aetherv1.GetSnapshotRequest],
) (*connect.Response[aetherv1.GetSnapshotResponse], error) {
	return connect.NewResponse(&aetherv1.GetSnapshotResponse{}), nil
}

func (o *recordingOwner) Subscribe(
	ctx context.Context, _ *connect.Request[aetherv1.SubscribeRequest], _ *connect.ServerStream[aetherv1.SubscribeResponse],
) error {
	<-ctx.Done()
	return nil
}

func (o *recordingOwner) SubscribeEphemeral(
	ctx context.Context, _ *connect.Request[aetherv1.SubscribeEphemeralRequest],
	_ *connect.ServerStream[aetherv1.SubscribeEphemeralResponse],
) error {
	<-ctx.Done()
	return nil
}

func (o *recordingOwner) Commit(
	_ context.Context, req *connect.Request[aetherv1.CommitRequest],
) (*connect.Response[aetherv1.CommitResponse], error) {
	o.timeouts <- req.Header().Get("Connect-Timeout-Ms")
	return connect.NewResponse(&aetherv1.CommitResponse{}), nil
}

// startRecordingOwner serves a recordingOwner over h2c on a random loopback port.
func startRecordingOwner(t *testing.T) (*recordingOwner, string) {
	t.Helper()
	o := &recordingOwner{timeouts: make(chan string, 4)}
	mux := http.NewServeMux()
	mux.Handle(aetherv1connect.NewRoomServiceHandler(o))
	var protocols http.Protocols
	protocols.SetUnencryptedHTTP2(true)
	srv := &http.Server{Handler: mux, Protocols: &protocols, ReadHeaderTimeout: 5 * time.Second}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })
	return o, ln.Addr().String()
}

// AETHER_RPC_TIMEOUT is THE bound on a unary owner call, in both directions: above the gateway's 5s
// default as well as below it. The owner sees it as the Connect-Timeout-Ms the call carries, so
// the test needs no frozen owner and no waiting out the deadline.
func TestRPCTimeoutBoundsOwnerCalls(t *testing.T) {
	for _, tc := range []struct {
		env  string
		want time.Duration
	}{
		{"8s", 8 * time.Second}, // above gateway.DefaultOwnerCallTimeout: must not be capped at 5s
		{"1500ms", 1500 * time.Millisecond},
	} {
		t.Run(tc.env, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			b := MemoryBackends()
			owner, addr := startRecordingOwner(t)
			// The room is leased to the stand-in, so the node's gateway routes its commits there.
			if _, ok, err := b.Coord.Claim(ctx, "room-1", "ghost", addr, time.Now(), time.Hour); err != nil || !ok {
				t.Fatalf("claim for the stand-in owner: ok=%v err=%v", ok, err)
			}
			n := startNode(t, testConfig(t, "node-1", map[string]string{"AETHER_RPC_TIMEOUT": tc.env}), WithBackends(b))
			c := dialNode(ctx, t, n, "alice")
			c.join(ctx, "room-1", "n", 0)
			if j := c.mustRecv(ctx).GetJoined(); j == nil {
				t.Fatal("join through the stand-in owner failed")
			}
			c.commit(ctx, "room-1", 1, "k", "v")
			var got string
			select {
			case got = <-owner.timeouts:
			case <-ctx.Done():
				t.Fatal("the commit never reached the owner")
			}
			ms, err := strconv.ParseInt(got, 10, 64)
			if err != nil {
				t.Fatalf("Connect-Timeout-Ms = %q, want a deadline on the call", got)
			}
			// The header is the time LEFT when the request went out: a little under the bound.
			if d := time.Duration(ms) * time.Millisecond; d > tc.want || d < tc.want-time.Second {
				t.Fatalf("owner call deadline = %v, want just under AETHER_RPC_TIMEOUT=%v", d, tc.want)
			}
		})
	}
}
