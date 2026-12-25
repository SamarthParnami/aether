package ownerrpc_test

import (
	"context"
	"testing"
	"time"

	"connectrpc.com/connect"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/fanout"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

// With want_ready the owner's first message is a bare ready marker — before the replay — and the
// events follow it in order. The marker carries no event, so a caller that asked for it can tell
// "the owner is serving" from "here is room_seq N".
func TestSubscribeWantReadySendsTheMarkerFirst(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rt := roomruntime.New(logstore.NewMemory(), fanout.NewMemory())
	client := newClient(t, rt)
	for seq := uint64(1); seq <= 2; seq++ {
		if _, applied, err := rt.Commit(ctx, "room", "A", seq, kvBody("k", "v")); err != nil || !applied {
			t.Fatalf("seed commit %d: applied=%v err=%v", seq, applied, err)
		}
	}

	stream, err := client.Subscribe(ctx, connect.NewRequest(&aetherv1.SubscribeRequest{
		RoomId: "room", FromSeq: 0, WantReady: true,
	}))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stream.Close() }()

	if !stream.Receive() {
		t.Fatalf("no first message: %v", stream.Err())
	}
	if m := stream.Msg(); !m.GetReady() || m.GetEvent() != nil {
		t.Fatalf("first message = %v, want a bare ready marker", m)
	}
	for want := uint64(1); want <= 2; want++ {
		if !stream.Receive() {
			t.Fatalf("receive %d: %v", want, stream.Err())
		}
		m := stream.Msg()
		if m.GetReady() || m.GetEvent().GetRoomSeq() != want {
			t.Fatalf("message = %v, want event %d with no marker", m, want)
		}
	}
}

// A quiet room — nothing to replay — still confirms: Subscribe returns and the marker arrives
// without anyone committing. (Without the marker this call would block until the first commit:
// Connect flushes a server stream's headers on its first send.)
func TestSubscribeWantReadyConfirmsAQuietRoom(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client := newClient(t, roomruntime.New(logstore.NewMemory(), fanout.NewMemory()))

	stream, err := client.Subscribe(ctx, connect.NewRequest(&aetherv1.SubscribeRequest{
		RoomId: "quiet", WantReady: true,
	}))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stream.Close() }()
	if !stream.Receive() || !stream.Msg().GetReady() {
		t.Fatalf("quiet room: msg=%v err=%v, want the ready marker", stream.Msg(), stream.Err())
	}
}

// An OLD gateway sends no want_ready, so it must never get a marker: it would forward the nil
// Event to its client and take room_seq 0 as its cursor (rolling deploy, W21).
func TestSubscribeWithoutWantReadyNeverSendsAMarker(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rt := roomruntime.New(logstore.NewMemory(), fanout.NewMemory())
	client := newClient(t, rt)
	if _, applied, err := rt.Commit(ctx, "room", "A", 1, kvBody("k", "1")); err != nil || !applied {
		t.Fatalf("seed commit: applied=%v err=%v", applied, err)
	}

	stream, err := client.Subscribe(ctx, connect.NewRequest(&aetherv1.SubscribeRequest{RoomId: "room"}))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stream.Close() }()
	for want := uint64(1); want <= 2; want++ {
		if !stream.Receive() {
			t.Fatalf("receive %d: %v", want, stream.Err())
		}
		m := stream.Msg()
		if m.GetReady() || m.GetEvent().GetRoomSeq() != want {
			t.Fatalf("message = %v, want event %d and never a marker", m, want)
		}
		if want == 1 {
			if _, applied, err := rt.Commit(ctx, "room", "A", 2, kvBody("k", "2")); err != nil || !applied {
				t.Fatalf("live commit: applied=%v err=%v", applied, err)
			}
		}
	}
}

// A refused Subscribe (not the owner) ends with FAILED_PRECONDITION and NO marker — the marker means
// "serving", and a refusal must never look like one.
func TestSubscribeWantReadyRefusedSendsNoMarker(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	log := logstore.NewMemory()
	co := coord.NewMemory()
	a := roomruntime.New(log, fanout.NewMemory(), roomruntime.WithNodeID("A"), roomruntime.WithCoordinator(co))
	b := roomruntime.New(log, fanout.NewMemory(), roomruntime.WithNodeID("B"), roomruntime.WithCoordinator(co))
	if _, applied, err := a.Commit(ctx, "room", "x", 1, kvBody("k", "v")); err != nil || !applied {
		t.Fatalf("A commit: applied=%v err=%v", applied, err)
	}

	stream, err := newClient(t, b).Subscribe(ctx, connect.NewRequest(&aetherv1.SubscribeRequest{
		RoomId: "room", WantReady: true,
	}))
	if err != nil {
		if got := connect.CodeOf(err); got != connect.CodeFailedPrecondition {
			t.Fatalf("Subscribe err code = %v (%v), want FailedPrecondition", got, err)
		}
		return
	}
	defer func() { _ = stream.Close() }()
	if stream.Receive() {
		t.Fatalf("refused Subscribe delivered %v, want nothing", stream.Msg())
	}
	if got := connect.CodeOf(stream.Err()); got != connect.CodeFailedPrecondition {
		t.Fatalf("stream err code = %v (%v), want FailedPrecondition", got, stream.Err())
	}
}
