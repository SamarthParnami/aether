package ownerrpc_test

import (
	"context"
	"testing"
	"time"

	"connectrpc.com/connect"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/fanout"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

// When the owner hands a room over, its open Subscribe and SubscribeEphemeral streams end with
// FAILED_PRECONDITION — the code the gateway already answers by re-resolving the owner and
// re-subscribing — rather than staying open on a node that no longer owns the room.
func TestStreamsEndAsFailedPreconditionWhenTheOwnerReleases(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rt := roomruntime.New(logstore.NewMemory(), fanout.NewMemory())
	client := newClient(t, rt)
	if _, applied, err := rt.Commit(ctx, "room", "A", 1, kvBody("k", "1")); err != nil || !applied {
		t.Fatalf("seed commit: applied=%v err=%v", applied, err)
	}

	events, err := client.Subscribe(ctx, connect.NewRequest(&aetherv1.SubscribeRequest{RoomId: "room"}))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = events.Close() }()
	if !events.Receive() {
		t.Fatalf("receive catch-up: %v", events.Err())
	}
	// A Connect server stream flushes its headers only on the handler's first Send, and ephemerals
	// are live-only, so the broadcaster runs before and during the subscribe until one lands. It
	// stops before the Release so nothing re-claims the room afterwards.
	stop, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		for {
			select {
			case <-stop:
				return
			case <-time.After(10 * time.Millisecond):
				_ = rt.Broadcast(ctx, "room", "probe", ephBody("k", "v"))
			}
		}
	}()
	ephemerals, err := client.SubscribeEphemeral(ctx, connect.NewRequest(&aetherv1.SubscribeEphemeralRequest{RoomId: "room"}))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ephemerals.Close() }()
	if !ephemerals.Receive() {
		t.Fatalf("receive ephemeral: %v", ephemerals.Err())
	}
	close(stop)
	<-stopped

	if err := rt.Release(ctx, "room"); err != nil {
		t.Fatalf("Release: %v", err)
	}
	for events.Receive() { // drain anything in flight, then the stream must end
	}
	if got := connect.CodeOf(events.Err()); got != connect.CodeFailedPrecondition {
		t.Fatalf("Subscribe after Release ended with %v (%v), want FailedPrecondition", got, events.Err())
	}
	for ephemerals.Receive() {
	}
	if got := connect.CodeOf(ephemerals.Err()); got != connect.CodeFailedPrecondition {
		t.Fatalf("SubscribeEphemeral after Release ended with %v (%v), want FailedPrecondition", got, ephemerals.Err())
	}
}
