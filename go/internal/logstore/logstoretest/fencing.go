package logstoretest

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"testing"

	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/logstore"
)

// EpochReader is the debug hook every store in this module implements beside LogStore: Read plus
// the fencing epoch each event was appended under. It is not part of LogStore on purpose — only
// tests and the chaos harness (epochs never decrease along a log) need it.
type EpochReader interface {
	ReadWithEpochs(ctx context.Context, roomID string, fromSeq uint64) ([]logstore.EpochEvent, error)
}

func fencingCases() []suiteCase {
	return []suiteCase{
		{"FenceRaisesAndRejectsLower", plain(testFenceRaisesAndRejectsLower)},
		{"FenceIsPerRoom", plain(testFenceIsPerRoom)},
		{"StaleEpochAppendIsFenced", plain(testStaleEpochAppendIsFenced)},
		{"FencedPreferredOverConflict", plain(testFencedPreferredOverConflict)},
		{"NewOwnerFenceBlocksOldOwnersNextSeq", plain(testNewOwnerFenceBlocksOldOwner)},
		{"AppendIsAnImplicitFence", plain(testAppendIsAnImplicitFence)},
		{"RejectedAppendDoesNotRaiseEpoch", plain(testRejectedAppendDoesNotRaiseEpoch)},
		{"InvalidEventOutranksFence", plain(testInvalidEventOutranksFence)},
		{"ExactRepeatIsAlreadyWritten", plain(testExactRepeatIsAlreadyWritten)},
		{"SnapshotIsFenced", plain(testSnapshotIsFenced)},
		{"MaxEpoch", plain(testMaxEpoch)},
		{"EpochsRecordedPerEvent", plain(testEpochsRecordedPerEvent)},
		{"ConcurrentFenceAndAppend", plain(testConcurrentFenceAndAppend)},
		{"ConcurrentFencesHighestWins", plain(testConcurrentFences)},
		{"RacingOwnersDistinctEpochs", plain(testRacingOwnersDistinctEpochs)},
	}
}

func wantFenced(t *testing.T, err error, what string) {
	t.Helper()
	if !errors.Is(err, logstore.ErrFenced) {
		t.Fatalf("%s: err = %v, want errors.Is(err, logstore.ErrFenced)", what, err)
	}
	if errors.Is(err, logstore.ErrConflict) {
		t.Fatalf("%s: err = %v matches both ErrFenced and ErrConflict; it must be exactly one", what, err)
	}
}

func mustFence(t *testing.T, s logstore.LogStore, room string, epoch uint64) {
	t.Helper()
	if err := s.Fence(ctxT(t), room, epoch); err != nil {
		t.Fatalf("Fence(%q, %d): %v", room, epoch, err)
	}
}

func mustAppendAt(t *testing.T, s logstore.LogStore, room string, seq, epoch uint64) *aetherv1.Event {
	t.Helper()
	ev := Event(room, seq, fmt.Sprintf("epoch-%d", epoch))
	if err := appendAt(ctxT(t), s, room, seq, epoch, ev); err != nil {
		t.Fatalf("Append(%q, seq %d, epoch %d): %v", room, seq, epoch, err)
	}
	return ev
}

// mustEpochs reads room's log with epochs and checks the recorded epochs equal want.
func mustEpochs(t *testing.T, s logstore.LogStore, room string, want ...uint64) {
	t.Helper()
	er, ok := s.(EpochReader)
	if !ok {
		t.Fatalf("store %T does not implement logstoretest.EpochReader (ReadWithEpochs)", s)
	}
	got, err := er.ReadWithEpochs(ctxT(t), room, 0)
	if err != nil {
		t.Fatalf("ReadWithEpochs(%q): %v", room, err)
	}
	if len(got) != len(want) {
		t.Fatalf("ReadWithEpochs(%q) = %d events, want %d", room, len(got), len(want))
	}
	for i := range want {
		if got[i].Epoch != want[i] || got[i].Event.GetRoomSeq() != uint64(i)+1 {
			t.Fatalf("ReadWithEpochs(%q)[%d] = seq %d epoch %d, want seq %d epoch %d",
				room, i, got[i].Event.GetRoomSeq(), got[i].Epoch, i+1, want[i])
		}
	}
}

// assertEpochsNonDecreasing checks the structural invariant fencing gives a log: epochs never go
// down from one room_seq to the next.
func assertEpochsNonDecreasing(t *testing.T, s logstore.LogStore, room string) []logstore.EpochEvent {
	t.Helper()
	er, ok := s.(EpochReader)
	if !ok {
		t.Fatalf("store %T does not implement logstoretest.EpochReader (ReadWithEpochs)", s)
	}
	got, err := er.ReadWithEpochs(ctxT(t), room, 0)
	if err != nil {
		t.Fatalf("ReadWithEpochs(%q): %v", room, err)
	}
	for i := 1; i < len(got); i++ {
		if got[i].Epoch < got[i-1].Epoch {
			t.Fatalf("room %q: epoch decreased along the log: seq %d at epoch %d, then seq %d at epoch %d",
				room, i, got[i-1].Epoch, i+1, got[i].Epoch)
		}
	}
	return got
}

func testFenceRaisesAndRejectsLower(t *testing.T, s logstore.LogStore) {
	ctx := ctxT(t)
	mustFence(t, s, "r", 0) // a fresh room accepts epoch 0
	mustFence(t, s, "r", 5)
	mustFence(t, s, "r", 5) // idempotent at an equal epoch
	wantFenced(t, s.Fence(ctx, "r", 4), "Fence(4) after Fence(5)")
	// A refused Fence changes nothing: epoch 4 is still fenced, for a Fence and for an Append.
	wantFenced(t, s.Fence(ctx, "r", 4), "Fence(4) again after a refused Fence(4)")
	wantFenced(t, appendAt(ctx, s, "r", 1, 4, Event("r", 1, "w")), "Append(epoch 4) after a refused Fence(4)")
	wantFenced(t, s.Fence(ctx, "r", 0), "Fence(0) after Fence(5)")
	mustFence(t, s, "r", 6)
	wantFenced(t, s.Fence(ctx, "r", 5), "Fence(5) after Fence(6)")
	// Fencing alone writes no events.
	assertLog(t, s, "r", nil)
}

func testFenceIsPerRoom(t *testing.T, s logstore.LogStore) {
	mustFence(t, s, "a", 9)
	mustAppendAt(t, s, "b", 1, 1) // room b is unaffected by a's fence
	mustFence(t, s, "ab", 1)
	wantFenced(t, appendAt(ctxT(t), s, "a", 1, 8, Event("a", 1, "w")), "Append(a, epoch 8) after Fence(a, 9)")
	mustEpochs(t, s, "b", 1)
}

func testStaleEpochAppendIsFenced(t *testing.T, s logstore.LogStore) {
	ctx := ctxT(t)
	mustFence(t, s, "r", 3)
	wantFenced(t, appendAt(ctx, s, "r", 1, 2, Event("r", 1, "stale")), "Append(epoch 2) after Fence(3)")
	assertLog(t, s, "r", nil) // the fenced append wrote nothing
	a := mustAppendAt(t, s, "r", 1, 3)
	b := mustAppendAt(t, s, "r", 2, 4)
	wantFenced(t, appendAt(ctx, s, "r", 3, 3, Event("r", 3, "stale")), "Append(epoch 3) after an epoch-4 append")
	assertLog(t, s, "r", []*aetherv1.Event{a, b})
}

// When a write fails both guards, the caller learns the more fundamental fact: it is deposed.
func testFencedPreferredOverConflict(t *testing.T, s logstore.LogStore) {
	ctx := ctxT(t)
	a := mustAppendAt(t, s, "r", 1, 5)
	b := mustAppendAt(t, s, "r", 2, 5)
	for _, seq := range []uint64{0, 1, 2, 4, 100} { // overwrite, gap, and seq 0 — all at a stale epoch
		wantFenced(t, appendAt(ctx, s, "r", seq, 4, Event("r", seq, "stale")), fmt.Sprintf("Append(seq %d, epoch 4)", seq))
	}
	// At the current epoch the same seqs are plain conflicts.
	for _, seq := range []uint64{0, 1, 2, 4} {
		err := appendAt(ctx, s, "r", seq, 5, Event("r", seq, "w"))
		wantConflict(t, err, fmt.Sprintf("Append(seq %d, epoch 5)", seq))
		if errors.Is(err, logstore.ErrFenced) {
			t.Fatalf("Append(seq %d, epoch 5) = %v: a current-epoch conflict must not be ErrFenced", seq, err)
		}
	}
	assertLog(t, s, "r", []*aetherv1.Event{a, b})
}

// The case the room_seq condition alone gets wrong: the new owner has fenced but not yet written,
// so the old owner's next seq is still head+1. Fencing must reject it.
func testNewOwnerFenceBlocksOldOwner(t *testing.T, s logstore.LogStore) {
	ctx := ctxT(t)
	var log []*aetherv1.Event
	for seq := uint64(1); seq <= 3; seq++ {
		log = append(log, mustAppendAt(t, s, "r", seq, 1)) // old owner, lease token 1
	}
	mustFence(t, s, "r", 2) // new owner takes over with token 2, writes nothing yet

	wantFenced(t, appendAt(ctx, s, "r", 4, 1, Event("r", 4, "old-owner")), "old owner Append(seq 4 = head+1, epoch 1)")
	wantFenced(t, writeSnapAt(ctx, s, "r", 3, 1, []byte("old-owner")), "old owner WriteSnapshot(epoch 1)")
	assertLog(t, s, "r", log)

	log = append(log, mustAppendAt(t, s, "r", 4, 2)) // the new owner proceeds
	assertLog(t, s, "r", log)
	mustEpochs(t, s, "r", 1, 1, 1, 2)
}

// A new owner that writes without calling Fence first still deposes the old one: a successful
// append raises the room's epoch.
func testAppendIsAnImplicitFence(t *testing.T, s logstore.LogStore) {
	a := mustAppendAt(t, s, "r", 1, 1)
	b := mustAppendAt(t, s, "r", 2, 2)
	wantFenced(t, appendAt(ctxT(t), s, "r", 3, 1, Event("r", 3, "old")), "Append(epoch 1) after an epoch-2 append")
	wantFenced(t, s.Fence(ctxT(t), "r", 1), "Fence(1) after an epoch-2 append")
	assertLog(t, s, "r", []*aetherv1.Event{a, b})
}

// A write rejected by the sequence guard changes nothing — including the fencing epoch. Otherwise
// a confused writer with a high epoch could depose the real owner without writing anything.
func testRejectedAppendDoesNotRaiseEpoch(t *testing.T, s logstore.LogStore) {
	ctx := ctxT(t)
	a := mustAppendAt(t, s, "r", 1, 1)
	wantConflict(t, appendAt(ctx, s, "r", 5, 9, Event("r", 5, "gap")), "Append(gap, epoch 9)")
	wantConflict(t, appendAt(ctx, s, "r", 1, 9, Event("r", 1, "overwrite")), "Append(overwrite, epoch 9)")
	b := mustAppendAt(t, s, "r", 2, 1) // epoch 1 is still current
	assertLog(t, s, "r", []*aetherv1.Event{a, b})
	mustEpochs(t, s, "r", 1, 1)
}

// An event whose room_seq is not expectedSeq is a caller bug, so it is reported as that even at a
// fenced epoch (the documented precedence: context, then validity, then the fence, then the
// sequence). Like any rejected write it changes nothing, so a high epoch on it raises nothing.
func testInvalidEventOutranksFence(t *testing.T, s logstore.LogStore) {
	ctx := ctxT(t)
	a := mustAppendAt(t, s, "r", 1, 5)
	for _, epoch := range []uint64{3, 9} {
		err := appendAt(ctx, s, "r", 2, epoch, Event("r", 3, "mismatched"))
		if !errors.Is(err, logstore.ErrInvalidEvent) || isLostOwnership(err) {
			t.Fatalf("Append(seq 2, event room_seq 3, epoch %d) = %v, want only ErrInvalidEvent", epoch, err)
		}
	}
	b := mustAppendAt(t, s, "r", 2, 5) // epoch 5 is still current: the epoch-9 attempt raised nothing
	assertLog(t, s, "r", []*aetherv1.Event{a, b})
	mustEpochs(t, s, "r", 5, 5)
}

// An Append that repeats, exactly and at the same epoch, the event stored at its seq is a retry of
// a write that already landed (its answer was lost), so it succeeds and writes nothing — even
// after a fence. Anything less than an exact repeat is still a rejection.
func testExactRepeatIsAlreadyWritten(t *testing.T, s logstore.LogStore) {
	ctx := ctxT(t)
	a := mustAppendAt(t, s, "r", 1, 3)
	b := mustAppendAt(t, s, "r", 2, 3)

	if err := appendAt(ctx, s, "r", 1, 3, proto.Clone(a).(*aetherv1.Event)); err != nil {
		t.Fatalf("exact repeat of seq 1 at epoch 3 = %v, want nil (already written)", err)
	}
	// Not exact: another epoch, or another event.
	wantConflict(t, appendAt(ctx, s, "r", 1, 4, proto.Clone(a).(*aetherv1.Event)), "repeat of seq 1 at epoch 4")
	wantConflict(t, appendAt(ctx, s, "r", 2, 3, Event("r", 2, "someone-else")), "other event at seq 2, epoch 3")
	// A dead context is still a context error, never "already written".
	dead, cancel := context.WithCancel(ctx)
	cancel()
	if err := appendAt(dead, s, "r", 1, 3, proto.Clone(a).(*aetherv1.Event)); !errors.Is(err, context.Canceled) {
		t.Fatalf("exact repeat with a dead context = %v, want context.Canceled", err)
	}

	// After a new owner fences, the old writer's exact repeat is still "already written": the
	// event is in the log, and the new owner reads it. Anything new from that writer is fenced.
	mustFence(t, s, "r", 9)
	if err := appendAt(ctx, s, "r", 2, 3, proto.Clone(b).(*aetherv1.Event)); err != nil {
		t.Fatalf("exact repeat of seq 2 at epoch 3 after Fence(9) = %v, want nil (already written)", err)
	}
	wantFenced(t, appendAt(ctx, s, "r", 2, 3, Event("r", 2, "changed")), "changed event at seq 2, epoch 3, after Fence(9)")
	wantFenced(t, appendAt(ctx, s, "r", 3, 3, Event("r", 3, "next")), "seq 3 at epoch 3 after Fence(9)")

	c := mustAppendAt(t, s, "r", 3, 9) // the repeats wrote nothing and raised nothing
	assertLog(t, s, "r", []*aetherv1.Event{a, b, c})
	mustEpochs(t, s, "r", 3, 3, 9)
}

func testSnapshotIsFenced(t *testing.T, s logstore.LogStore) {
	ctx := ctxT(t)
	if err := writeSnapAt(ctx, s, "r", 1, 5, []byte("at-5")); err != nil {
		t.Fatalf("WriteSnapshot(epoch 5): %v", err)
	}
	wantFenced(t, writeSnapAt(ctx, s, "r", 2, 4, []byte("stale")), "WriteSnapshot(epoch 4) after epoch 5")
	// A stale seq is fenced too: the epoch is checked before anything about the seq.
	wantFenced(t, writeSnapAt(ctx, s, "r", 0, 4, []byte("stale")), "WriteSnapshot(seq 0, epoch 4) after epoch 5")
	wantFenced(t, writeSnapAt(ctx, s, "r", 1, 4, []byte("stale")), "WriteSnapshot(same seq, epoch 4) after epoch 5")
	mustSnapshot(t, s, "r", 1, []byte("at-5")) // the fenced writes changed nothing

	// Two snapshots at the same (current, non-zero) epoch are both accepted; the same seq replaces.
	if err := writeSnapAt(ctx, s, "r", 2, 5, []byte("at-5-seq-2")); err != nil {
		t.Fatalf("WriteSnapshot(seq 2, epoch 5): %v", err)
	}
	if err := writeSnapAt(ctx, s, "r", 2, 5, []byte("at-5-seq-2-again")); err != nil {
		t.Fatalf("WriteSnapshot(seq 2, epoch 5) again: %v", err)
	}
	mustSnapshot(t, s, "r", 2, []byte("at-5-seq-2-again"))

	mustFence(t, s, "r", 7)
	wantFenced(t, writeSnapAt(ctx, s, "r", 3, 6, []byte("stale")), "WriteSnapshot(epoch 6) after Fence(7)")
	mustSnapshot(t, s, "r", 2, []byte("at-5-seq-2-again"))

	// A successful snapshot is an implicit fence too.
	if err := writeSnapAt(ctx, s, "r", 3, 8, []byte("at-8")); err != nil {
		t.Fatalf("WriteSnapshot(epoch 8): %v", err)
	}
	mustSnapshot(t, s, "r", 3, []byte("at-8"))
	wantFenced(t, appendAt(ctx, s, "r", 1, 7, Event("r", 1, "stale")), "Append(epoch 7) after an epoch-8 snapshot")
	wantFenced(t, s.Fence(ctx, "r", 7), "Fence(7) after an epoch-8 snapshot")

	// A snapshot below the stored one is accepted but kept out of sight (the higher one still
	// wins) — and, being a successful write, it still raises the epoch.
	if err := writeSnapAt(ctx, s, "r", 1, 9, []byte("old-seq-at-9")); err != nil {
		t.Fatalf("WriteSnapshot(seq 1 < stored 3, epoch 9): %v", err)
	}
	mustSnapshot(t, s, "r", 3, []byte("at-8"))
	wantFenced(t, appendAt(ctx, s, "r", 1, 8, Event("r", 1, "stale")), "Append(epoch 8) after an epoch-9 stale-seq snapshot")
}

// Epochs are full uint64: a store must not truncate or sign-convert them.
func testMaxEpoch(t *testing.T, s logstore.LogStore) {
	const top = uint64(math.MaxUint64)
	mustFence(t, s, "r", top-1)
	wantFenced(t, appendAt(ctxT(t), s, "r", 1, 1<<63-1, Event("r", 1, "w")), "Append(epoch MaxInt64) after Fence(MaxUint64-1)")
	mustAppendAt(t, s, "r", 1, top-1)
	mustAppendAt(t, s, "r", 2, top)
	wantFenced(t, appendAt(ctxT(t), s, "r", 3, top-1, Event("r", 3, "w")), "Append(epoch MaxUint64-1) after epoch MaxUint64")
	mustFence(t, s, "r", top)
	mustEpochs(t, s, "r", top-1, top)
}

func testEpochsRecordedPerEvent(t *testing.T, s logstore.LogStore) {
	for i, e := range []uint64{0, 0, 3, 3, 3, 10, 11} {
		mustAppendAt(t, s, "r", uint64(i)+1, e)
	}
	mustEpochs(t, s, "r", 0, 0, 3, 3, 3, 10, 11)

	er := s.(EpochReader)
	tail, err := er.ReadWithEpochs(ctxT(t), "r", 5)
	if err != nil || len(tail) != 2 || tail[0].Event.GetRoomSeq() != 6 || tail[0].Epoch != 10 {
		t.Fatalf("ReadWithEpochs(r, 5) = %v, %v; want seq 6@10, 7@11", tail, err)
	}
	if empty, err := er.ReadWithEpochs(ctxT(t), "r", 7); err != nil || len(empty) != 0 {
		t.Fatalf("ReadWithEpochs(r, 7) = %v, %v; want none", empty, err)
	}
}

// An old owner keeps appending while a new owner fences. Every append the old owner STARTS after
// Fence returned must be fenced; the log stays gap-free with non-decreasing epochs, and holds
// exactly the appends that reported success.
func testConcurrentFenceAndAppend(t *testing.T, s logstore.LogStore) {
	const oldEpoch, newEpoch, maxAppends = 1, 2, 1 << 20
	ctx := ctxT(t)
	var (
		fenced   atomic.Bool
		done     = make(chan struct{})
		okSeqs   []uint64
		oldErr   error
		lateWins []uint64 // appends that began after Fence returned yet succeeded: must stay empty
	)
	go func() {
		defer close(done)
		for seq := uint64(1); seq <= maxAppends; seq++ {
			startedAfterFence := fenced.Load()
			err := appendAt(ctx, s, "r", seq, oldEpoch, Event("r", seq, "old"))
			switch {
			case err == nil:
				okSeqs = append(okSeqs, seq)
				if startedAfterFence {
					lateWins = append(lateWins, seq)
				}
			case errors.Is(err, logstore.ErrFenced):
				return
			default:
				oldErr = fmt.Errorf("old owner Append(seq %d): %w", seq, err)
				return
			}
		}
	}()
	// Let the old owner get some writes in, then depose it mid-stream.
	for h := uint64(0); h < 3; h = mustHead(t, s, "r") {
		select {
		case <-done:
			t.Fatalf("old owner stopped before it was fenced: %v", oldErr)
		default:
		}
	}
	mustFence(t, s, "r", newEpoch)
	fenced.Store(true)
	<-done

	if oldErr != nil {
		t.Fatal(oldErr)
	}
	if len(lateWins) > 0 {
		t.Fatalf("old owner appended seqs %v after the new owner's Fence returned", lateWins)
	}
	if len(okSeqs) == maxAppends {
		t.Fatalf("old owner was never fenced in %d appends", maxAppends)
	}

	head := mustHead(t, s, "r")
	if head != uint64(len(okSeqs)) {
		t.Fatalf("head = %d but the old owner saw %d successful appends", head, len(okSeqs))
	}
	mustAppendAt(t, s, "r", head+1, newEpoch)
	got := assertEpochsNonDecreasing(t, s, "r")
	if len(got) != int(head)+1 {
		t.Fatalf("log has %d events, want %d", len(got), head+1)
	}
	for i, e := range got {
		if e.Event.GetRoomSeq() != uint64(i)+1 {
			t.Fatalf("log[%d].room_seq = %d: gap", i, e.Event.GetRoomSeq())
		}
	}
}

// Several would-be owners fence concurrently with distinct epochs: the highest is left standing.
func testConcurrentFences(t *testing.T, s logstore.LogStore) {
	const n = 16
	ctx := ctxT(t)
	var wg sync.WaitGroup
	errs := make([]error, n+1)
	for e := uint64(1); e <= n; e++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[e] = s.Fence(ctx, "r", e)
		}()
	}
	wg.Wait()
	if errs[n] != nil {
		t.Fatalf("Fence(%d), the highest epoch, failed: %v", n, errs[n])
	}
	for e := 1; e < n; e++ {
		if errs[e] != nil && !errors.Is(errs[e], logstore.ErrFenced) {
			t.Fatalf("Fence(%d) failed with %v, want nil or ErrFenced", e, errs[e])
		}
	}
	wantFenced(t, appendAt(ctx, s, "r", 1, n-1, Event("r", 1, "w")), "Append(epoch n-1) after concurrent fences")
	wantFenced(t, s.Fence(ctx, "r", n-1), "Fence(n-1) after concurrent fences")
	mustAppendAt(t, s, "r", 1, n)
}

// Owners with distinct epochs race for every seq: exactly one wins each, every loser sees
// ErrConflict or ErrFenced, and the log's epochs never decrease.
func testRacingOwnersDistinctEpochs(t *testing.T, s logstore.LogStore) {
	const writers, rounds = 6, 10
	ctx := ctxT(t)
	for seq := uint64(1); seq <= rounds; seq++ {
		var (
			wg    sync.WaitGroup
			start = make(chan struct{})
			errs  = make([]error, writers)
		)
		for w := range writers {
			// Distinct per writer within a round, and every one above the previous round's, so
			// whichever writer wins, the epochs along the log rise.
			epoch := seq*writers - uint64(w)
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				errs[w] = appendAt(ctx, s, "r", seq, epoch, Event("r", seq, fmt.Sprintf("epoch-%d", epoch)))
			}()
		}
		close(start)
		wg.Wait()
		wins := 0
		for w, err := range errs {
			switch {
			case err == nil:
				wins++
			case !errors.Is(err, logstore.ErrConflict) && !errors.Is(err, logstore.ErrFenced):
				t.Fatalf("seq %d writer %d: %v, want nil, ErrConflict or ErrFenced", seq, w, err)
			}
		}
		if wins != 1 {
			t.Fatalf("seq %d: %d winners, want exactly 1", seq, wins)
		}
	}
	if got := assertEpochsNonDecreasing(t, s, "r"); len(got) != rounds {
		t.Fatalf("log has %d events, want %d", len(got), rounds)
	}
}
