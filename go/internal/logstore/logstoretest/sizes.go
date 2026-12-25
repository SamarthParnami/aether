package logstoretest

import (
	"errors"
	"testing"

	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/logstore"
)

// The size limit: the same for every store, so an event the in-memory store accepts is one
// production accepts too, and the refusal of a larger one is definite (ErrTooLarge, an
// ErrInvalidEvent) rather than an unknown outcome the owner would retry for ever.
func sizeCases() []suiteCase {
	return []suiteCase{
		{"EventAtSizeLimitAppends", plain(testEventAtSizeLimit)},
		{"EventOverSizeLimitIsTooLarge", plain(testEventOverSizeLimit)},
		{"SnapshotAtSizeLimitRoundTrips", plain(testSnapshotAtSizeLimit)},
		// MaxEventBytes caps events only: a snapshot over it is stored in parts (see Compaction).
		{"SnapshotOverSizeLimitRoundTrips", plain(testSnapshotOverSizeLimit)},
	}
}

// EventOfSize returns Event(room, seq, "w") padded so that its protobuf encoding is exactly size
// bytes. Exported so adapter tests can probe their own limits with the suite's shapes.
func EventOfSize(t testing.TB, room string, seq uint64, size int) *aetherv1.Event {
	t.Helper()
	ev := Event(room, seq, "w")
	kv := ev.GetBody().GetKvSet()
	kv.Value = nil
	n := size - proto.Size(ev)
	// Each length prefix on the way down grows with the payload, so close in on the exact size.
	for range 8 {
		if n < 0 {
			break
		}
		kv.Value = incompressible(seq, n)
		d := size - proto.Size(ev)
		if d == 0 {
			return ev
		}
		n += d
	}
	t.Fatalf("EventOfSize(%q, %d, %d): cannot build an event of exactly that size", room, seq, size)
	return nil
}

func wantTooLarge(t *testing.T, err error, what string) {
	t.Helper()
	if !errors.Is(err, logstore.ErrTooLarge) || !errors.Is(err, logstore.ErrInvalidEvent) {
		t.Fatalf("%s = %v, want ErrTooLarge (an ErrInvalidEvent)", what, err)
	}
	if isLostOwnership(err) || errors.Is(err, logstore.ErrUnavailable) {
		t.Fatalf("%s = %v: a definite refusal of the input must not read as lost ownership or an unavailable store", what, err)
	}
}

func testEventAtSizeLimit(t *testing.T, s logstore.LogStore) {
	ev := EventOfSize(t, "r", 1, logstore.MaxEventBytes)
	mustAppend(t, s, "r", 1, ev)
	assertLog(t, s, "r", []*aetherv1.Event{ev})
}

// One byte over is refused, ahead of the fence and the sequence, and changes nothing: no event,
// and no fencing epoch raised by the refused write.
func testEventOverSizeLimit(t *testing.T, s logstore.LogStore) {
	ctx := ctxT(t)
	mustFence(t, s, "r", 3)
	big := EventOfSize(t, "r", 1, logstore.MaxEventBytes+1)
	wantTooLarge(t, appendAt(ctx, s, "r", 1, 5, big), "Append(1 byte over MaxEventBytes)")
	wantTooLarge(t, appendAt(ctx, s, "r", 1, 2, big), "Append(over the limit, at a fenced epoch)")
	gap := EventOfSize(t, "r", 7, logstore.MaxEventBytes+1)
	wantTooLarge(t, appendAt(ctx, s, "r", 7, 5, gap), "Append(over the limit, at a gap)")

	assertLog(t, s, "r", nil)
	// Epoch 4 still appends: the refused writes at epoch 5 did not raise the fence.
	small := Event("r", 1, "w")
	if err := appendAt(ctx, s, "r", 1, 4, small); err != nil {
		t.Fatalf("Append(seq 1, epoch 4) after refused over-limit writes at epoch 5: %v", err)
	}
	assertLog(t, s, "r", []*aetherv1.Event{small})
}

func testSnapshotAtSizeLimit(t *testing.T, s logstore.LogStore) {
	fill(t, s, "r", 1)
	data := incompressible(7, logstore.MaxEventBytes)
	mustWriteSnap(t, s, "r", 1, data)
	mustSnapshot(t, s, "r", 1, data)
}

// One byte over MaxEventBytes is still a snapshot: it round-trips whole. The fence is checked as
// for any snapshot (a fenced write changes nothing), and a later small snapshot replaces it.
func testSnapshotOverSizeLimit(t *testing.T, s logstore.LogStore) {
	ctx := ctxT(t)
	fill(t, s, "r", 2)
	mustWriteSnap(t, s, "r", 1, []byte("small"))
	mustFence(t, s, "r", 3)
	big := incompressible(8, logstore.MaxEventBytes+1)
	wantFenced(t, writeSnapAt(ctx, s, "r", 2, 2, big), "WriteSnapshot(over the limit, at a fenced epoch)")
	mustSnapshot(t, s, "r", 1, []byte("small"))
	if err := writeSnapAt(ctx, s, "r", 2, 5, big); err != nil {
		t.Fatalf("WriteSnapshot(1 byte over MaxEventBytes): %v", err)
	}
	mustSnapshot(t, s, "r", 2, big)
	if err := writeSnapAt(ctx, s, "r", 2, 5, []byte("after")); err != nil {
		t.Fatalf("WriteSnapshot(small, same seq): %v", err)
	}
	mustSnapshot(t, s, "r", 2, []byte("after"))
}
