package logstoretest

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/logstore"
)

// compactionCases pin logstore.Compaction: several snapshots per room walked newest-first, blobs of
// any size that are never seen torn, pruning that keeps exactly the newest N, a floor that refuses
// to rise above the newest snapshot and turns reads below it into ErrTooOld or a whole run, a head compaction
// never moves, a room that stays recoverable whatever step of snapshot → prune → compact is
// interrupted, appends that compaction never disturbs, and the same epoch fencing as Append.
func compactionCases() []suiteCase {
	return []suiteCase{
		{"CompactionEmptyRoom", plain(testCompactionEmptyRoom)},
		{"SnapshotsWalkNewestFirst", plain(testSnapshotsWalkNewestFirst)},
		{"SnapshotOverOneMiBRoundTrips", plain(testSnapshotOverOneMiB)},
		{"SnapshotWriteIsAllOrNothing", plain(testSnapshotWriteIsAllOrNothing)},
		{"PruneKeepsExactlyTheNewestN", plain(testPruneKeepsNewestN)},
		{"CompactRefusedAboveNewestSnapshot", plain(testCompactRefusedAboveNewestSnapshot)},
		{"NothingPassesTheHead", plain(testNothingPassesTheHead)},
		{"ReadBelowFloorIsTooOld", plain(testReadBelowFloorIsTooOld)},
		{"CompactionNeverMovesTheHead", plain(testCompactionNeverMovesTheHead)},
		{"FloorIsPerRoom", plain(testFloorIsPerRoom)},
		{"InterruptedMaintenanceLosesNothing", plain(testInterruptedMaintenanceLosesNothing)},
		{"ConcurrentAppendAndCompact", testConcurrentAppendAndCompact},
		{"CompactionWritesAreFenced", plain(testCompactionWritesAreFenced)},
		{"NewOwnerFenceBlocksOldOwnersCompaction", plain(testNewOwnerFenceBlocksOldOwnersCompaction)},
		{"CompactionIsAnImplicitFence", plain(testCompactionIsAnImplicitFence)},
		{"RejectedCompactionDoesNotRaiseEpoch", plain(testRejectedCompactionDoesNotRaiseEpoch)},
		{"CompactionHonoursCancelledContext", plain(testCompactionCancelledContext)},
		{"CompactionHonoursExpiredContext", plain(testCompactionExpiredContext)},
	}
}

func wantIs(t *testing.T, err, target error, what string) {
	t.Helper()
	if !errors.Is(err, target) {
		t.Fatalf("%s: err = %v, want errors.Is(err, %v)", what, err, target)
	}
	if !errors.Is(target, logstore.ErrFenced) && isLostOwnership(err) {
		t.Fatalf("%s: err = %v must not read as lost ownership", what, err)
	}
}

func snapBlob(room string, seq uint64) []byte { return fmt.Appendf(nil, "%s@%d", room, seq) }

// noise is incompressible() eight bytes at a time: the snapshot cases write tens of MiB, and a
// byte-at-a-time generator dominates their run time under -race.
func noise(seed uint64, n int) []byte {
	r := rand.New(rand.NewPCG(seed, 0x5eed))
	b := make([]byte, n+7)
	for i := 0; i < n; i += 8 {
		binary.LittleEndian.PutUint64(b[i:], r.Uint64())
	}
	return b[:n:n]
}

func mustFloor(t *testing.T, s logstore.LogStore, room string) uint64 {
	t.Helper()
	f, err := s.Floor(ctxT(t), room)
	if err != nil {
		t.Fatalf("Floor(%q): %v", room, err)
	}
	return f
}

func mustCompactAt(t *testing.T, s logstore.LogStore, room string, floor, epoch uint64) {
	t.Helper()
	if err := s.Compact(ctxT(t), room, floor, epoch); err != nil {
		t.Fatalf("Compact(%q, floor %d, epoch %d): %v", room, floor, epoch, err)
	}
}

func mustPruneAt(t *testing.T, s logstore.LogStore, room string, keep int, epoch uint64) []uint64 {
	t.Helper()
	kept, err := s.PruneSnapshots(ctxT(t), room, keep, epoch)
	if err != nil {
		t.Fatalf("PruneSnapshots(%q, keep %d, epoch %d): %v", room, keep, epoch, err)
	}
	return kept
}

// walkSnapshots returns every snapshot of room, newest-first, by walking ReadSnapshot and then
// ReadSnapshotBefore(previous seq). It checks each step is strictly older than the last.
func walkSnapshots(t *testing.T, s logstore.LogStore, room string) (seqs []uint64, blobs [][]byte) {
	t.Helper()
	ctx := ctxT(t)
	data, seq, ok, err := s.ReadSnapshot(ctx, room)
	for ; ok; data, seq, ok, err = s.ReadSnapshotBefore(ctx, room, seq) {
		if len(seqs) > 0 && seq >= seqs[len(seqs)-1] {
			t.Fatalf("snapshots of %q not newest-first: %d after %d", room, seq, seqs[len(seqs)-1])
		}
		if len(seqs) > 10_000 {
			t.Fatalf("snapshots of %q: walk did not end", room)
		}
		seqs = append(seqs, seq)
		blobs = append(blobs, data)
		if seq == 0 {
			break // nothing is below 0; ReadSnapshotBefore(0) is checked separately
		}
	}
	if err != nil {
		t.Fatalf("walking snapshots of %q: %v", room, err)
	}
	return seqs, blobs
}

// assertSnapshots checks room holds exactly the snapshots at seqs (newest-first), each with the
// blob snapBlob(room, seq).
func assertSnapshots(t *testing.T, s logstore.LogStore, room string, seqs ...uint64) {
	t.Helper()
	got, blobs := walkSnapshots(t, s, room)
	if !slices.Equal(got, seqs) {
		t.Fatalf("snapshots of %q = %v, want %v", room, got, seqs)
	}
	for i, seq := range got {
		if want := snapBlob(room, seq); !bytes.Equal(blobs[i], want) {
			t.Fatalf("snapshot %q@%d = %.40q, want %q", room, seq, blobs[i], want)
		}
	}
}

func testCompactionEmptyRoom(t *testing.T, s logstore.LogStore) {
	ctx := ctxT(t)
	if f := mustFloor(t, s, "empty"); f != 0 {
		t.Fatalf("Floor(empty) = %d, want 0", f)
	}
	for _, before := range []uint64{0, 1, math.MaxUint64} {
		if data, seq, ok, err := s.ReadSnapshotBefore(ctx, "empty", before); err != nil || ok || seq != 0 || data != nil {
			t.Fatalf("ReadSnapshotBefore(empty, %d) = %q, %d, %v, %v; want nil, 0, false, nil", before, data, seq, ok, err)
		}
	}
	if kept := mustPruneAt(t, s, "empty", 3, 0); len(kept) != 0 {
		t.Fatalf("PruneSnapshots(empty) kept %v, want none", kept)
	}
	wantIs(t, s.Compact(ctx, "empty", 0, 0), logstore.ErrNotCovered, "Compact(empty room, 0)")
	if evs := mustRead(t, s, "empty", 0); len(evs) != 0 {
		t.Fatalf("Read(empty, 0) = %d events, want none", len(evs))
	}
}

// Snapshots are kept one per seq and walked newest-first; a late older write is kept as an older
// one, a same-seq write replaces, and ReadSnapshotBefore is strictly "before".
func testSnapshotsWalkNewestFirst(t *testing.T, s logstore.LogStore) {
	ctx := ctxT(t)
	log := fill(t, s, "r", 9)
	for _, seq := range []uint64{5, 9, 7, 3, 0} {
		mustWriteSnap(t, s, "r", seq, []byte("first"))
	}
	for _, seq := range []uint64{0, 3, 5, 7, 9} {
		mustWriteSnap(t, s, "r", seq, snapBlob("r", seq)) // replaces each
	}
	assertSnapshots(t, s, "r", 9, 7, 5, 3, 0)
	mustSnapshot(t, s, "r", 9, snapBlob("r", 9))

	for _, c := range []struct {
		before, want uint64
		ok           bool
	}{
		{math.MaxUint64, 9, true},
		{10, 9, true},
		{9, 7, true},
		{8, 7, true},
		{6, 5, true},
		{4, 3, true},
		{3, 0, true},
		{1, 0, true},
		{0, 0, false},
	} {
		data, seq, ok, err := s.ReadSnapshotBefore(ctx, "r", c.before)
		if err != nil || ok != c.ok || seq != c.want || (ok && !bytes.Equal(data, snapBlob("r", c.want))) {
			t.Fatalf("ReadSnapshotBefore(r, %d) = %q@%d ok=%v err=%v; want %q@%d ok=%v",
				c.before, data, seq, ok, err, snapBlob("r", c.want), c.want, c.ok)
		}
	}
	// Reading never removes anything, and the log is untouched.
	assertSnapshots(t, s, "r", 9, 7, 5, 3, 0)
	assertSnapshotsLeftLogAlone(t, s, "r", log)
}

// A blob of any size round-trips whole: under, over and well over DynamoDB's 400 KB item limit,
// several big ones side by side, and a rewrite at the same seq that is larger, then much smaller —
// so a store that splits blobs into parts can neither mix parts of two blobs nor keep stale
// trailing parts of a longer one.
func testSnapshotOverOneMiB(t *testing.T, s logstore.LogStore) {
	blobs := map[uint64][]byte{
		1: noise(101, 399<<10),
		2: noise(102, 401<<10),
		3: noise(103, 1<<20),
	}
	log := fill(t, s, "r", 3)
	for seq := uint64(1); seq <= 3; seq++ {
		mustWriteSnap(t, s, "r", seq, blobs[seq])
	}
	checkAll := func() {
		t.Helper()
		seqs, got := walkSnapshots(t, s, "r")
		if !slices.Equal(seqs, []uint64{3, 2, 1}) {
			t.Fatalf("snapshots = %v, want [3 2 1]", seqs)
		}
		for i, seq := range seqs {
			if !bytes.Equal(got[i], blobs[seq]) {
				t.Fatalf("snapshot @%d: %d bytes back, want the %d written (or the bytes differ)", seq, len(got[i]), len(blobs[seq]))
			}
		}
	}
	checkAll()

	blobs[3] = noise(104, 1<<20+5) // same seq, different and longer
	mustWriteSnap(t, s, "r", 3, blobs[3])
	checkAll()
	blobs[3] = []byte("tiny") // same seq, much shorter
	mustWriteSnap(t, s, "r", 3, blobs[3])
	checkAll()
	blobs[2] = noise(105, 1<<20) // an older seq grows past the limit too
	mustWriteSnap(t, s, "r", 2, blobs[2])
	checkAll()
	if kept := mustPruneAt(t, s, "r", 1, 0); !slices.Equal(kept, []uint64{3}) {
		t.Fatalf("PruneSnapshots(keep 1) kept %v, want [3]", kept)
	}
	mustSnapshot(t, s, "r", 3, []byte("tiny"))
	assertSnapshotsLeftLogAlone(t, s, "r", log)
}

// A WriteSnapshot cut off at any point — here by deadlines from "already expired" to "long enough"
// — leaves either the whole new blob or nothing new, and never disturbs a snapshot that was visible
// before it. Overwriting a seq under the same cuts leaves the old blob or the new one, whole.
func testSnapshotWriteIsAllOrNothing(t *testing.T, s logstore.LogStore) {
	const size = 512<<10 + 1 // over one 400 KB item, so a splitting store writes several parts
	deadlines := []time.Duration{
		0, time.Microsecond, 30 * time.Microsecond, 300 * time.Microsecond,
		2 * time.Millisecond, 10 * time.Millisecond, 50 * time.Millisecond, 30 * time.Second,
	}
	visible := map[uint64][]byte{1: noise(200, size)} // what each seq holds, as far as the test knows
	fill(t, s, "r", uint64(len(deadlines))+1)
	mustWriteSnap(t, s, "r", 1, visible[1])

	// at reads just the snapshot at seq, if there is one.
	at := func(seq uint64) ([]byte, bool) {
		t.Helper()
		data, got, ok, err := s.ReadSnapshotBefore(ctxT(t), "r", seq+1)
		if err != nil {
			t.Fatalf("ReadSnapshotBefore(r, %d): %v", seq+1, err)
		}
		return data, ok && got == seq
	}
	// attempt writes blob at seq under deadline d, then checks seq holds the blob it held before or
	// the new one — whole — and records which.
	attempt := func(seq uint64, blob []byte, d time.Duration) error {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), d)
		err := writeSnap(ctx, s, "r", seq, blob)
		cancel()
		if isLostOwnership(err) {
			t.Fatalf("WriteSnapshot(@%d) under a %v deadline = %v: an interrupted write is not lost ownership", seq, d, err)
		}
		data, ok := at(seq)
		before, had := visible[seq]
		switch {
		case ok && bytes.Equal(data, blob):
			visible[seq] = blob
		case err == nil:
			t.Fatalf("WriteSnapshot(@%d) under a %v deadline succeeded, but @%d does not hold its blob", seq, d, seq)
		case ok && had && bytes.Equal(data, before):
		case !ok && !had:
		default:
			t.Fatalf("WriteSnapshot(@%d) cut off by a %v deadline left @%d with %d bytes (ok=%v), matching neither the blob there before nor the new one: a torn write is visible", seq, d, seq, len(data), ok)
		}
		return err
	}
	checkAll := func() {
		t.Helper()
		seqs, got := walkSnapshots(t, s, "r")
		if len(seqs) != len(visible) {
			t.Fatalf("snapshots = %v, want exactly the seqs of %d whole writes", seqs, len(visible))
		}
		for i, seq := range seqs {
			if !bytes.Equal(got[i], visible[seq]) {
				t.Fatalf("snapshot @%d changed after a later write to another seq was cut off", seq)
			}
		}
	}

	for i, d := range deadlines { // a new seq each time
		seq := uint64(i) + 2
		err := attempt(seq, noise(300+seq, size), d)
		if d == 30*time.Second && err != nil {
			t.Fatalf("WriteSnapshot under a 30s deadline: %v", err)
		}
	}
	checkAll()
	for _, d := range deadlines { // overwrites of seq 1
		if err := attempt(1, noise(400+uint64(d), size), d); d == 30*time.Second && err != nil {
			t.Fatalf("WriteSnapshot overwrite under a 30s deadline: %v", err)
		}
	}
	checkAll()
}

func testPruneKeepsNewestN(t *testing.T, s logstore.LogStore) {
	ctx := ctxT(t)
	log := fill(t, s, "r", 8)
	for _, seq := range []uint64{4, 1, 6, 2, 5, 3} {
		mustWriteSnap(t, s, "r", seq, snapBlob("r", seq))
	}
	if kept := mustPruneAt(t, s, "r", 3, 0); !slices.Equal(kept, []uint64{6, 5, 4}) {
		t.Fatalf("PruneSnapshots(keep 3) kept %v, want [6 5 4]", kept)
	}
	assertSnapshots(t, s, "r", 6, 5, 4)
	if kept := mustPruneAt(t, s, "r", 3, 0); !slices.Equal(kept, []uint64{6, 5, 4}) {
		t.Fatalf("PruneSnapshots(keep 3) again kept %v, want [6 5 4]", kept)
	}
	if kept := mustPruneAt(t, s, "r", 5, 0); !slices.Equal(kept, []uint64{6, 5, 4}) {
		t.Fatalf("PruneSnapshots(keep 5) of 3 kept %v, want [6 5 4]", kept)
	}
	// A late snapshot below the kept ones is pruned first.
	mustWriteSnap(t, s, "r", 1, snapBlob("r", 1))
	if kept := mustPruneAt(t, s, "r", 3, 0); !slices.Equal(kept, []uint64{6, 5, 4}) {
		t.Fatalf("PruneSnapshots(keep 3) after a late seq-1 snapshot kept %v, want [6 5 4]", kept)
	}
	if kept := mustPruneAt(t, s, "r", 1, 0); !slices.Equal(kept, []uint64{6}) {
		t.Fatalf("PruneSnapshots(keep 1) kept %v, want [6]", kept)
	}
	// keep < 1 would delete the newest snapshot: refused, nothing deleted.
	for _, keep := range []int{0, -1, math.MinInt} {
		_, err := s.PruneSnapshots(ctx, "r", keep, 0)
		wantIs(t, err, logstore.ErrInvalidArgument, fmt.Sprintf("PruneSnapshots(keep %d)", keep))
	}
	assertSnapshots(t, s, "r", 6)
	assertLog(t, s, "r", log) // pruning never touches the log
}

func testCompactRefusedAboveNewestSnapshot(t *testing.T, s logstore.LogStore) {
	ctx := ctxT(t)
	log := fill(t, s, "r", 10)
	wantIs(t, s.Compact(ctx, "r", 1, 0), logstore.ErrNotCovered, "Compact(1) with no snapshot")
	wantIs(t, s.Compact(ctx, "r", 0, 0), logstore.ErrNotCovered, "Compact(0) with no snapshot, at the floor")
	mustWriteSnap(t, s, "r", 5, snapBlob("r", 5))
	for _, floor := range []uint64{6, 10, 11, math.MaxUint64} {
		wantIs(t, s.Compact(ctx, "r", floor, 0), logstore.ErrNotCovered, fmt.Sprintf("Compact(%d) above the seq-5 snapshot", floor))
	}
	if f := mustFloor(t, s, "r"); f != 0 {
		t.Fatalf("Floor after refused compactions = %d, want 0", f)
	}
	assertLog(t, s, "r", log) // nothing was removed

	mustCompactAt(t, s, "r", 5, 0)
	mustCompactAt(t, s, "r", 3, 0) // below the floor: a no-op, not an error
	if f := mustFloor(t, s, "r"); f != 5 {
		t.Fatalf("Floor = %d after Compact(3) below floor 5, want 5: the floor never falls", f)
	}
	got, err := s.Read(ctx, "r", 3)
	wantTooOldOrWhole(t, got, err, log[3:], "Read(r, 3) after a no-op Compact(3) below floor 5")
	mustCompactAt(t, s, "r", 5, 0) // at the floor: idempotent
	if f := mustFloor(t, s, "r"); f != 5 {
		t.Fatalf("Floor = %d, want 5 (it never falls)", f)
	}
	assertReadsFromFloor(t, s, "r", log)

	mustWriteSnap(t, s, "r", 8, snapBlob("r", 8))
	mustWriteSnap(t, s, "r", 2, snapBlob("r", 2)) // a late older snapshot does not lower the cover
	wantIs(t, s.Compact(ctx, "r", 9, 0), logstore.ErrNotCovered, "Compact(9) above the seq-8 snapshot")
	// The cover is the NEWEST snapshot, not any older one: with {2, 5, 8} and no prune, a floor
	// above the older two and up to the newest is covered.
	mustCompactAt(t, s, "r", 7, 0)
	mustCompactAt(t, s, "r", 8, 0)
	if f := mustFloor(t, s, "r"); f != 8 {
		t.Fatalf("Floor = %d, want 8", f)
	}
	assertReadsFromFloor(t, s, "r", log)
	// Compact deletes no snapshot, not even those below the floor: they stay until a prune.
	assertSnapshots(t, s, "r", 8, 5, 2)
	if kept := mustPruneAt(t, s, "r", 1, 0); !slices.Equal(kept, []uint64{8}) {
		t.Fatalf("PruneSnapshots(keep 1) kept %v, want [8]", kept)
	}
	assertSnapshots(t, s, "r", 8)
	assertReadsFromFloor(t, s, "r", log)
}

// Nothing passes the head. A snapshot above it would describe events that do not exist yet, and a
// floor above it would hide the events appended next: acked, and never readable. Both are refused
// — the floor even when a snapshot would cover it — definitely, and like every rejected write they
// raise nothing. At a fenced epoch, ErrFenced comes first.
func testNothingPassesTheHead(t *testing.T, s logstore.LogStore) {
	ctx := ctxT(t)
	for _, seq := range []uint64{1, math.MaxUint64} { // only seq 0 describes an empty room
		wantIs(t, writeSnap(ctx, s, "empty", seq, snapBlob("empty", seq)), logstore.ErrInvalidArgument,
			fmt.Sprintf("WriteSnapshot(empty room, %d)", seq))
	}
	if _, _, ok, err := s.ReadSnapshot(ctx, "empty"); err != nil || ok {
		t.Fatalf("ReadSnapshot(empty) ok=%v err=%v after refused writes, want none", ok, err)
	}

	log := fill(t, s, "r", 5)
	for _, seq := range []uint64{6, 10, math.MaxUint64} {
		wantIs(t, writeSnap(ctx, s, "r", seq, snapBlob("r", seq)), logstore.ErrInvalidArgument,
			fmt.Sprintf("WriteSnapshot(%d) above head 5", seq))
	}
	mustWriteSnap(t, s, "r", 5, snapBlob("r", 5))
	for _, floor := range []uint64{6, 10, math.MaxUint64} {
		wantIs(t, s.Compact(ctx, "r", floor, 0), logstore.ErrNotCovered, fmt.Sprintf("Compact(%d) above head 5", floor))
	}
	// Had either been accepted, these acked appends would be unreadable.
	for seq := uint64(6); seq <= 10; seq++ {
		ev := Event("r", seq, "w")
		mustAppend(t, s, "r", seq, ev)
		log = append(log, ev)
	}
	assertSnapshots(t, s, "r", 5)
	if f := mustFloor(t, s, "r"); f != 0 {
		t.Fatalf("Floor = %d after refused compactions, want 0", f)
	}
	assertLog(t, s, "r", log)
	mustWriteSnap(t, s, "r", 10, snapBlob("r", 10)) // up to the head is fine
	mustCompactAt(t, s, "r", 10, 0)
	assertReadsFromFloor(t, s, "r", log)

	// Definite, and a rejected write raises nothing: refused at epoch 9, epoch 1 still writes.
	mustAppendAt(t, s, "e", 1, 1)
	if err := writeSnapAt(ctx, s, "e", 1, 1, snapBlob("e", 1)); err != nil {
		t.Fatalf("WriteSnapshot(e, 1, epoch 1): %v", err)
	}
	wantIs(t, writeSnapAt(ctx, s, "e", 2, 9, snapBlob("e", 2)), logstore.ErrInvalidArgument, "WriteSnapshot(2) above head 1, epoch 9")
	wantIs(t, s.Compact(ctx, "e", 2, 9), logstore.ErrNotCovered, "Compact(2) above head 1, epoch 9")
	mustAppendAt(t, s, "e", 2, 1)
	mustEpochs(t, s, "e", 1, 1)
	mustSnapshot(t, s, "e", 1, snapBlob("e", 1))
	mustFence(t, s, "e", 5)
	wantFenced(t, writeSnapAt(ctx, s, "e", 9, 4, snapBlob("e", 9)), "WriteSnapshot(9) above the head at a fenced epoch")
	wantFenced(t, s.Compact(ctx, "e", 9, 4), "Compact(9) above the head at a fenced epoch")
}

// wantTooOldOrWhole is what a Read below the floor may be: refused, or every event that it asked for.
func wantTooOldOrWhole(t *testing.T, got []*aetherv1.Event, err error, want []*aetherv1.Event, what string) {
	t.Helper()
	if errors.Is(err, logstore.ErrTooOld) {
		return
	}
	if err != nil || !slices.EqualFunc(got, want, func(a, b *aetherv1.Event) bool { return proto.Equal(a, b) }) {
		t.Fatalf("%s = %d events, %v; want ErrTooOld or all %d", what, len(got), err, len(want))
	}
}

// assertReadsFromFloor checks the log as a reader sees it after compaction: below the floor every
// read is ErrTooOld or whole; from the floor up every read returns exactly the appended events past it; past the
// head it is ErrCursorAhead.
func assertReadsFromFloor(t *testing.T, s logstore.LogStore, room string, want []*aetherv1.Event) {
	t.Helper()
	ctx := ctxT(t)
	floor := mustFloor(t, s, room)
	n := uint64(len(want))
	if h := mustHead(t, s, room); h != n {
		t.Fatalf("Head(%q) = %d after compaction to %d, want %d: compaction must not move the head", room, h, floor, n)
	}
	for _, from := range []uint64{0, 1, floor / 2, floor - 1} { // not all: each may be most of the log
		if from >= floor {
			continue
		}
		got, err := s.Read(ctx, room, from)
		wantTooOldOrWhole(t, got, err, want[from:], fmt.Sprintf("Read(%q, %d) below floor %d", room, from, floor))
	}
	_, err := s.Read(ctx, room, n+1)
	wantIs(t, err, logstore.ErrCursorAhead, fmt.Sprintf("Read(%q, %d) past head %d", room, n+1, n))
	for from := floor; from <= n; from++ {
		got := mustRead(t, s, room, from)
		wantTail := want[from:]
		if len(got) != len(wantTail) {
			t.Fatalf("Read(%q, %d) with floor %d = %d events, want %d", room, from, floor, len(got), len(wantTail))
		}
		for i := range got {
			if !proto.Equal(got[i], wantTail[i]) {
				t.Fatalf("Read(%q, %d)[%d] = seq %d, want seq %d as appended", room, from, i, got[i].GetRoomSeq(), wantTail[i].GetRoomSeq())
			}
		}
	}
}

func testReadBelowFloorIsTooOld(t *testing.T, s logstore.LogStore) {
	ctx := ctxT(t)
	log := fill(t, s, "r", 10)
	mustWriteSnap(t, s, "r", 6, snapBlob("r", 6))
	mustCompactAt(t, s, "r", 6, 0)
	assertReadsFromFloor(t, s, "r", log)

	er, ok := s.(EpochReader)
	if !ok {
		t.Fatalf("store %T does not implement logstoretest.EpochReader (ReadWithEpochs)", s)
	}
	// From 0 there is no cursor that shows the log to be whole, so the floor always counts.
	_, err := er.ReadWithEpochs(ctx, "r", 0)
	wantIs(t, err, logstore.ErrTooOld, "ReadWithEpochs(r, 0) below floor 6")
	if got, err := er.ReadWithEpochs(ctx, "r", 6); err != nil || len(got) != 4 || got[0].Event.GetRoomSeq() != 7 {
		t.Fatalf("ReadWithEpochs(r, 6) = %d events, %v; want 7..10", len(got), err)
	}
	// The snapshot the floor rests on is still there to resume from.
	mustSnapshot(t, s, "r", 6, snapBlob("r", 6))
}

// Compacting everything — the floor at the head — keeps the head, so the next Append is the same
// one it would have been, and a stale writer's overwrite of a compacted seq is still a conflict.
func testCompactionNeverMovesTheHead(t *testing.T, s logstore.LogStore) {
	ctx := ctxT(t)
	log := fill(t, s, "r", 5)
	mustWriteSnap(t, s, "r", 5, snapBlob("r", 5))
	mustCompactAt(t, s, "r", 5, 0)
	assertReadsFromFloor(t, s, "r", log)
	for _, seq := range []uint64{1, 5, 7} {
		wantConflict(t, appendEv(ctx, s, "r", seq, Event("r", seq, "w")), fmt.Sprintf("Append(%d) after compacting to the head", seq))
	}
	for seq := uint64(6); seq <= 8; seq++ {
		ev := Event("r", seq, "w")
		mustAppend(t, s, "r", seq, ev)
		log = append(log, ev)
	}
	assertReadsFromFloor(t, s, "r", log)

	// A snapshot at seq 0 (the empty room) covers floor 0, and compacting to it changes nothing.
	mustWriteSnap(t, s, "zero", 0, nil)
	mustCompactAt(t, s, "zero", 0, 0)
	assertSnapshotsLeftLogAlone(t, s, "zero", nil)
}

func testFloorIsPerRoom(t *testing.T, s logstore.LogStore) {
	rooms := []string{"a", "ab", "A", "a#1", "a/1", "a:1", "a "}
	logs := map[string][]*aetherv1.Event{}
	for _, room := range rooms {
		logs[room] = fill(t, s, room, 4)
		mustWriteSnap(t, s, room, 2, snapBlob(room, 2))
		mustWriteSnap(t, s, room, 3, snapBlob(room, 3))
	}
	mustPruneAt(t, s, "a", 1, 0)
	mustCompactAt(t, s, "a", 3, 0)
	assertSnapshots(t, s, "a", 3)
	assertReadsFromFloor(t, s, "a", logs["a"])
	for _, room := range rooms[1:] {
		if f := mustFloor(t, s, room); f != 0 {
			t.Fatalf("Floor(%q) = %d after compacting only room a, want 0", room, f)
		}
		assertSnapshots(t, s, room, 3, 2)
		assertLog(t, s, room, logs[room])
	}
}

// crashAfter is a faulty store: it passes through the first n writes and fails every call after
// that, as if the owner's process died between two steps. Reads pass through until then too.
type crashAfter struct {
	logstore.LogStore
	mu   sync.Mutex
	left int
}

var errCrashed = errors.New("logstoretest: process crashed")

func (c *crashAfter) step() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.left <= 0 {
		return errCrashed
	}
	c.left--
	return nil
}

func (c *crashAfter) WriteSnapshot(ctx context.Context, room string, seq, epoch uint64, data []byte) error {
	if err := c.step(); err != nil {
		return err
	}
	return c.LogStore.WriteSnapshot(ctx, room, seq, epoch, data)
}

func (c *crashAfter) PruneSnapshots(ctx context.Context, room string, keep int, epoch uint64) ([]uint64, error) {
	if err := c.step(); err != nil {
		return nil, err
	}
	return c.LogStore.PruneSnapshots(ctx, room, keep, epoch)
}

func (c *crashAfter) Compact(ctx context.Context, room string, floor, epoch uint64) error {
	if err := c.step(); err != nil {
		return err
	}
	return c.LogStore.Compact(ctx, room, floor, epoch)
}

// maintain is one owner's snapshot → prune → compact pass, as the room runtime does it: snapshot
// at head, keep the newest keep snapshots, and raise the floor to the oldest one kept. It stops at
// the first failure.
func maintain(ctx context.Context, s logstore.LogStore, room string, head uint64, keep int) error {
	if err := s.WriteSnapshot(ctx, room, head, 0, snapBlob(room, head)); err != nil {
		return err
	}
	kept, err := s.PruneSnapshots(ctx, room, keep, 0)
	if err != nil {
		return err
	}
	if len(kept) == 0 {
		return errors.New("PruneSnapshots kept nothing after a successful WriteSnapshot")
	}
	return s.Compact(ctx, room, kept[len(kept)-1], 0)
}

// assertRecoverable checks what a new owner needs after any crash: the newest snapshot at or above
// the floor exists, and the log above it reads back exactly as appended, to the head. It returns
// the seq it would restore from.
func assertRecoverable(t *testing.T, s logstore.LogStore, room string, want []*aetherv1.Event, what string) uint64 {
	t.Helper()
	floor := mustFloor(t, s, room)
	data, seq, ok, err := s.ReadSnapshot(ctxT(t), room)
	if floor > 0 && (err != nil || !ok || seq < floor) {
		t.Fatalf("%s: floor %d but the newest snapshot is @%d ok=%v err=%v: the room cannot be restored", what, floor, seq, ok, err)
	}
	if ok && !bytes.Equal(data, snapBlob(room, seq)) {
		t.Fatalf("%s: snapshot @%d = %.40q, want %q", what, seq, data, snapBlob(room, seq))
	}
	tail := mustRead(t, s, room, seq)
	if uint64(len(tail)) != uint64(len(want))-seq {
		t.Fatalf("%s: restoring from @%d reads %d events, want %d (floor %d)", what, seq, len(tail), uint64(len(want))-seq, floor)
	}
	for i, ev := range tail {
		if !proto.Equal(ev, want[seq+uint64(i)]) {
			t.Fatalf("%s: restoring from @%d, event %d differs from what was appended", what, seq, seq+uint64(i)+1)
		}
	}
	assertReadsFromFloor(t, s, room, want)
	return seq
}

// The owner's maintenance pass is three writes. Whichever of them the owner dies before — modelled
// by crashAfter(n) for every n — and whichever of them is cut off mid-call by a deadline, the room
// stays recoverable from its snapshots and its log, and nothing appended is lost.
func testInterruptedMaintenanceLosesNothing(t *testing.T, s logstore.LogStore) {
	const keep, rounds, per = 2, 5, 6
	var log []*aetherv1.Event
	for round := 1; round <= rounds; round++ {
		for range per {
			seq := uint64(len(log)) + 1
			ev := Event("r", seq, "w")
			mustAppend(t, s, "r", seq, ev)
			log = append(log, ev)
		}
		head := uint64(len(log))
		for n := 0; n <= 3; n++ {
			cs := &crashAfter{LogStore: s, left: n}
			err := maintain(ctxT(t), cs, "r", head, keep)
			if n < 3 && !errors.Is(err, errCrashed) {
				t.Fatalf("round %d: maintain with a crash after %d writes = %v, want the crash", round, n, err)
			}
			if n == 3 && err != nil {
				t.Fatalf("round %d: maintain = %v", round, err)
			}
			assertRecoverable(t, s, "r", log, fmt.Sprintf("round %d, crash after %d of 3 writes", round, n))
		}
		// The same pass cut off by deadlines, from already expired to long enough.
		for _, d := range []time.Duration{0, time.Microsecond, 50 * time.Microsecond, 500 * time.Microsecond, 5 * time.Millisecond} {
			ctx, cancel := context.WithTimeout(context.Background(), d)
			err := maintain(ctx, s, "r", head, keep)
			cancel()
			if isLostOwnership(err) {
				t.Fatalf("round %d: maintain under a %v deadline = %v", round, d, err)
			}
			assertRecoverable(t, s, "r", log, fmt.Sprintf("round %d, maintain under a %v deadline", round, d))
		}
	}
	if f := mustFloor(t, s, "r"); f == 0 {
		t.Fatal("after every pass completed at least once the floor is still 0")
	}
}

// One owner appends while its maintenance snapshots, prunes and compacts the same room, and a
// reader follows the log, jumping to the newest snapshot whenever its cursor falls below the floor
// (a deep resume). Compaction never makes an Append conflict or a read return a gap: the appender
// sees no errors, and the reader sees contiguous runs that only ever restart at a snapshot.
func testConcurrentAppendAndCompact(t *testing.T, s logstore.LogStore, cfg config) {
	const n, every, keep, lag = 240, 15, 2, 3 * 15
	ctx := ctxT(t)
	var (
		wg                 sync.WaitGroup
		appended           = make(chan uint64, 4) // small, so the appender cannot run far ahead of the maintenance
		appendErr, maint   error
		readErr            error
		jumps, readThrough uint64
	)
	done, readerDone := make(chan struct{}), make(chan struct{})
	var readerAt atomic.Uint64
	wg.Add(3)
	go func() { // the appender
		defer wg.Done()
		defer close(done)
		defer close(appended)
		for seq := uint64(1); seq <= n; seq++ {
			// Stay at most lag ahead of the reader, so it really follows the log while the floor
			// rises under it — sometimes past it, which is the deep-resume path.
			for seq > readerAt.Load()+lag {
				select {
				case <-readerDone:
				case <-time.After(50 * time.Microsecond):
					continue
				}
				break
			}
			err := appendEv(ctx, s, "r", seq, Event("r", seq, "w"))
			if err != nil && cfg.unknownOutcomes && !isLostOwnership(err) {
				if h, herr := s.Head(ctx, "r"); herr == nil && h == seq {
					err = nil // it landed
				} else if herr == nil && h == seq-1 {
					seq-- // it did not: try the same seq again
					continue
				}
			}
			if err != nil {
				appendErr = fmt.Errorf("Append(%d) while compacting: %w", seq, err)
				return
			}
			appended <- seq
		}
	}()
	go func() { // the owner's maintenance
		defer wg.Done()
		last := uint64(0)
		for head := range appended {
			if head < last+every || maint != nil {
				continue // keep draining, so the appender never blocks on a stopped maintenance
			}
			if err := maintain(ctx, s, "r", head, keep); err != nil && (!cfg.unknownOutcomes || isLostOwnership(err)) {
				maint = fmt.Errorf("maintain at %d: %w", head, err)
				continue
			}
			last = head
		}
	}()
	go func() { // a reader that deep-resumes
		defer wg.Done()
		defer close(readerDone)
		cursor := uint64(0)
		defer func() { readerAt.Store(cursor) }()
		for cursor < n {
			evs, err := s.Read(ctx, "r", cursor)
			if errors.Is(err, logstore.ErrTooOld) {
				data, seq, ok, err := s.ReadSnapshot(ctx, "r")
				if err != nil || !ok || seq <= cursor || !bytes.Equal(data, snapBlob("r", seq)) {
					readErr = fmt.Errorf("cursor %d below the floor, but the newest snapshot is %q@%d ok=%v err=%w", cursor, data, seq, ok, err)
					return
				}
				cursor = seq
				readerAt.Store(cursor)
				jumps++
				continue
			}
			if err != nil {
				readErr = fmt.Errorf("Read(%d): %w", cursor, err)
				return
			}
			if len(evs) == 0 { // caught up with the appender: wait for more, or notice it stopped
				select {
				case <-done:
					if h, err := s.Head(ctx, "r"); err != nil || h <= cursor {
						readErr = fmt.Errorf("reader stuck at %d after the appender stopped (head %d, %w)", cursor, h, err)
						return
					}
				case <-time.After(50 * time.Microsecond):
				}
				continue
			}
			for _, ev := range evs {
				if ev.GetRoomSeq() != cursor+1 || !proto.Equal(ev, Event("r", cursor+1, "w")) {
					readErr = fmt.Errorf("reader at %d got seq %d: a gap or a changed event", cursor, ev.GetRoomSeq())
					return
				}
				cursor++
				readThrough++
			}
			readerAt.Store(cursor)
		}
	}()
	wg.Wait()
	for _, err := range []error{appendErr, maint, readErr} {
		if err != nil {
			t.Fatal(err)
		}
	}
	want := make([]*aetherv1.Event, n)
	for i := range want {
		want[i] = Event("r", uint64(i)+1, "w")
	}
	if f := mustFloor(t, s, "r"); f == 0 {
		t.Fatal("the floor never rose: compaction did not run alongside the appends")
	}
	assertRecoverable(t, s, "r", want, "after concurrent append and compact")
	if readThrough == 0 {
		t.Fatal("the reader read no events: it never followed the log")
	}
	t.Logf("reader read %d events and deep-resumed %d times", readThrough, jumps)
}

func testCompactionWritesAreFenced(t *testing.T, s logstore.LogStore) {
	ctx := ctxT(t)
	var log []*aetherv1.Event
	for seq := uint64(1); seq <= 6; seq++ {
		log = append(log, mustAppendAt(t, s, "r", seq, 5))
	}
	if err := writeSnapAt(ctx, s, "r", 4, 5, snapBlob("r", 4)); err != nil {
		t.Fatalf("WriteSnapshot(epoch 5): %v", err)
	}
	wantFenced(t, s.Compact(ctx, "r", 4, 4), "Compact(epoch 4) after epoch 5")
	// The fence is checked before the cover: a deposed writer learns it is deposed.
	wantFenced(t, s.Compact(ctx, "r", 100, 4), "Compact(not covered, epoch 4) after epoch 5")
	_, err := s.PruneSnapshots(ctx, "r", 1, 4)
	wantFenced(t, err, "PruneSnapshots(epoch 4) after epoch 5")
	wantFenced(t, writeSnapAt(ctx, s, "r", 6, 4, snapBlob("r", 6)), "WriteSnapshot(epoch 4) after epoch 5")
	// keep < 1 is a caller bug, reported as that even at a fenced epoch (validity before the fence).
	_, err = s.PruneSnapshots(ctx, "r", 0, 4)
	wantIs(t, err, logstore.ErrInvalidArgument, "PruneSnapshots(keep 0, epoch 4)")

	// The fenced writes changed nothing.
	if f := mustFloor(t, s, "r"); f != 0 {
		t.Fatalf("Floor after a fenced Compact = %d, want 0", f)
	}
	assertSnapshots(t, s, "r", 4)
	assertLog(t, s, "r", log)

	// At the current epoch the same calls go through.
	if err := writeSnapAt(ctx, s, "r", 6, 5, snapBlob("r", 6)); err != nil {
		t.Fatalf("WriteSnapshot(epoch 5): %v", err)
	}
	if kept := mustPruneAt(t, s, "r", 1, 5); !slices.Equal(kept, []uint64{6}) {
		t.Fatalf("PruneSnapshots(epoch 5) kept %v, want [6]", kept)
	}
	mustCompactAt(t, s, "r", 6, 5)
	assertReadsFromFloor(t, s, "r", log)
}

// Once a new owner's Fence returns, the old owner can neither raise the floor nor delete snapshots
// nor write one — even at its current head, which the sequence alone would allow.
func testNewOwnerFenceBlocksOldOwnersCompaction(t *testing.T, s logstore.LogStore) {
	ctx := ctxT(t)
	var log []*aetherv1.Event
	for seq := uint64(1); seq <= 6; seq++ {
		log = append(log, mustAppendAt(t, s, "r", seq, 1))
	}
	for _, seq := range []uint64{3, 5} {
		if err := writeSnapAt(ctx, s, "r", seq, 1, snapBlob("r", seq)); err != nil {
			t.Fatalf("WriteSnapshot(%d, epoch 1): %v", seq, err)
		}
	}
	mustFence(t, s, "r", 2) // the new owner takes over and writes nothing yet

	wantFenced(t, s.Compact(ctx, "r", 3, 1), "old owner Compact(3, epoch 1)")
	_, err := s.PruneSnapshots(ctx, "r", 1, 1)
	wantFenced(t, err, "old owner PruneSnapshots(keep 1, epoch 1)")
	wantFenced(t, writeSnapAt(ctx, s, "r", 6, 1, snapBlob("r", 6)), "old owner WriteSnapshot(head, epoch 1)")
	if f := mustFloor(t, s, "r"); f != 0 {
		t.Fatalf("Floor = %d after the old owner was fenced, want 0", f)
	}
	assertSnapshots(t, s, "r", 5, 3)
	assertLog(t, s, "r", log)

	mustCompactAt(t, s, "r", 3, 2) // the new owner proceeds
	assertReadsFromFloor(t, s, "r", log)
}

// A successful Compact or PruneSnapshots raises the epoch like any write — a no-op Compact (at or
// below the floor) and a prune that deletes nothing included.
func testCompactionIsAnImplicitFence(t *testing.T, s logstore.LogStore) {
	ctx := ctxT(t)
	mustAppendAt(t, s, "r", 1, 1)
	mustAppendAt(t, s, "r", 2, 1)
	if err := writeSnapAt(ctx, s, "r", 2, 1, snapBlob("r", 2)); err != nil {
		t.Fatalf("WriteSnapshot: %v", err)
	}
	mustCompactAt(t, s, "r", 1, 7)
	wantFenced(t, appendAt(ctx, s, "r", 3, 6, Event("r", 3, "old")), "Append(epoch 6) after a Compact at epoch 7")
	wantFenced(t, s.Fence(ctx, "r", 6), "Fence(6) after a Compact at epoch 7")

	mustPruneAt(t, s, "r", 3, 8) // deletes nothing
	wantFenced(t, appendAt(ctx, s, "r", 3, 7, Event("r", 3, "old")), "Append(epoch 7) after a PruneSnapshots at epoch 8")

	mustCompactAt(t, s, "r", 0, 9) // below the floor: changes nothing but the epoch
	if f := mustFloor(t, s, "r"); f != 1 {
		t.Fatalf("Floor = %d after Compact(0) below floor 1, want 1: the floor never falls", f)
	}
	wantFenced(t, appendAt(ctx, s, "r", 3, 8, Event("r", 3, "old")), "Append(epoch 8) after a no-op Compact at epoch 9")
	mustAppendAt(t, s, "r", 3, 9)
	mustEpochsFrom(t, s, "r", 1, 1, 9)
}

// mustEpochsFrom checks the epochs of the events above the floor, which ReadWithEpochs from the
// floor returns, against want (for room_seq floor+1, floor+2, ...).
func mustEpochsFrom(t *testing.T, s logstore.LogStore, room string, floor uint64, want ...uint64) {
	t.Helper()
	got, err := s.(EpochReader).ReadWithEpochs(ctxT(t), room, floor)
	if err != nil || len(got) != len(want) {
		t.Fatalf("ReadWithEpochs(%q, %d) = %d events, %v; want %d", room, floor, len(got), err, len(want))
	}
	for i, e := range got {
		if e.Epoch != want[i] || e.Event.GetRoomSeq() != floor+uint64(i)+1 {
			t.Fatalf("ReadWithEpochs(%q, %d)[%d] = seq %d epoch %d, want seq %d epoch %d",
				room, floor, i, e.Event.GetRoomSeq(), e.Epoch, floor+uint64(i)+1, want[i])
		}
	}
}

// A rejected Compact or PruneSnapshots changes nothing, the fencing epoch included: a confused
// writer with a high epoch cannot depose the owner by asking for something refused.
func testRejectedCompactionDoesNotRaiseEpoch(t *testing.T, s logstore.LogStore) {
	ctx := ctxT(t)
	a := mustAppendAt(t, s, "r", 1, 1)
	wantIs(t, s.Compact(ctx, "r", 1, 9), logstore.ErrNotCovered, "Compact(no snapshot, epoch 9)")
	_, err := s.PruneSnapshots(ctx, "r", 0, 9)
	wantIs(t, err, logstore.ErrInvalidArgument, "PruneSnapshots(keep 0, epoch 9)")
	b := mustAppendAt(t, s, "r", 2, 1) // epoch 1 is still current
	assertLog(t, s, "r", []*aetherv1.Event{a, b})
	mustEpochs(t, s, "r", 1, 1)
}

func compactionDeadCtxChecks(dead context.Context, t *testing.T, s logstore.LogStore, want error) {
	t.Helper()
	log := fill(t, s, "r", 4)
	mustWriteSnap(t, s, "r", 2, snapBlob("r", 2))
	mustWriteSnap(t, s, "r", 3, snapBlob("r", 3))
	mustFence(t, s, "fenced", 9)
	mustWriteSnap(t, s, "zero", 0, snapBlob("zero", 0))

	_, _, _, err := s.ReadSnapshotBefore(dead, "r", 3)
	checkCtxErr(t, err, want, "ReadSnapshotBefore")
	_, err = s.Floor(dead, "r")
	checkCtxErr(t, err, want, "Floor")
	checkCtxErr(t, s.Compact(dead, "r", 2, 0), want, "Compact (would succeed)")
	checkCtxErr(t, s.Compact(dead, "r", 4, 0), want, "Compact (would not be covered)")
	checkCtxErr(t, s.Compact(dead, "fenced", 0, 1), want, "Compact (would be fenced)")
	_, err = s.PruneSnapshots(dead, "r", 1, 0)
	checkCtxErr(t, err, want, "PruneSnapshots (would succeed)")
	_, err = s.PruneSnapshots(dead, "r", 0, 0)
	checkCtxErr(t, err, want, "PruneSnapshots (keep 0)")
	_, err = s.PruneSnapshots(dead, "fenced", 1, 1)
	checkCtxErr(t, err, want, "PruneSnapshots (would be fenced)")
	// A dead-context Compact at a high epoch raised nothing.
	checkCtxErr(t, s.Compact(dead, "zero", 0, 5), want, "Compact (high epoch)")

	if f := mustFloor(t, s, "r"); f != 0 {
		t.Fatalf("Floor = %d after dead-context Compacts, want 0", f)
	}
	assertSnapshots(t, s, "r", 3, 2)
	assertLog(t, s, "r", log)
	mustCompactAt(t, s, "zero", 0, 0) // epoch 0 is still current: the dead Compact(epoch 5) raised nothing
}

func testCompactionCancelledContext(t *testing.T, s logstore.LogStore) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	compactionDeadCtxChecks(ctx, t, s, context.Canceled)
}

func testCompactionExpiredContext(t *testing.T, s logstore.LogStore) {
	ctx, cancel := context.WithDeadline(context.Background(), time.Unix(0, 0))
	defer cancel()
	compactionDeadCtxChecks(ctx, t, s, context.DeadlineExceeded)
}
