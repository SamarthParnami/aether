// Package logstoretest is the conformance suite every logstore.LogStore implementation must pass.
//
// The in-memory store and the DynamoDB adapter both run it, so the room-runtime can rely on one
// contract regardless of which store it is given. The suite pins the load-bearing semantics:
//
//   - Append is conditional: it succeeds only at expectedSeq == head+1. A gap or an overwrite is
//     logstore.ErrConflict (matched with errors.Is), and a rejected Append changes nothing. This is
//     the split-brain guard: of several writers racing for the same room_seq exactly one wins.
//   - An event whose room_seq is not expectedSeq is logstore.ErrInvalidEvent and writes nothing.
//   - An event up to logstore.MaxEventBytes is stored; one byte more is logstore.ErrTooLarge, an
//     ErrInvalidEvent checked before the fence, and writes nothing. A snapshot blob has no cap.
//   - Read(from) returns exactly the events with room_seq > from, ascending, equal to what was
//     appended, isolated from later mutation by the caller — across any page boundary a backing
//     store has (by item count or by bytes).
//   - Head is the highest stored room_seq (0 for an empty room); snapshots never move it.
//   - ReadSnapshot returns the snapshot with the highest room_seq written so far (a later write at
//     the same room_seq replaces it); an empty blob is a real snapshot.
//   - Fencing: every write carries the writer's epoch; a write below the room's fencing epoch is
//     logstore.ErrFenced (preferred over ErrConflict), a successful write raises the epoch, a
//     rejected write changes nothing, and epochs recorded along a log never decrease. In
//     particular, once a new owner's Fence returns the old owner cannot write even head+1.
//   - Compaction (compaction.go): snapshots kept one per room_seq and walked newest-first, blobs of
//     any size never seen torn, PruneSnapshots keeping exactly the newest N, a floor that never
//     rises above the newest snapshot and turns reads below it into logstore.ErrTooOld or a whole run, a head that
//     compaction never moves, a room recoverable after any interrupted snapshot → prune → compact,
//     and the same fencing as Append.
//   - Retention (retention.go, only for a store registered WithRetention): on a fake clock, a room
//     an owner keeps writing loses nothing above its floor, its newest snapshot included; an ended
//     room is gone, with nothing left in the store, a retention after its last write; a reused id
//     shows nothing of its expired lifetime; a skewed clock shortens no expiry; and a reaper
//     deleting under a Read never makes it short.
//   - Rooms are independent, whatever characters their ids contain.
//   - Every method honours its context: an already-cancelled or expired context returns an error
//     that wraps the context's error, is never a lost-ownership error nor ErrUnavailable (the
//     caller gave up; the store did not fail), and writes nothing — even
//     when the write would also have failed (precedence: context, then the event's validity, then
//     the fence, then the sequence).
package logstoretest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/logstore"
)

// Factory returns a new, empty store for one subtest. It may register cleanup with t.Cleanup.
//
// It is called from parallel subtests, so it must be safe for concurrent use. Anything it names
// (tables, key prefixes) must be unique per call, not merely per t.Name(): `go test -count=N`
// runs the same subtest names again, possibly while an earlier run's cleanup is still going.
type Factory func(t *testing.T) logstore.LogStore

// Option adjusts the suite for a store's environment.
type Option func(*config)

type config struct {
	unknownOutcomes bool
	retention       *retentionConfig // nil: the store does not expire rooms
}

// WithUnknownOutcomes relaxes the racing-writers case for a store whose losers may fail with an
// infrastructure error instead of ErrConflict — real DynamoDB cancels contending transactions with
// TransactionConflict, and the adapter gives up after its retry budget. In that mode a loser may
// return any error, at most one writer may succeed, and the log, re-read, decides who won. Use it
// for smoke runs against real AWS; Memory and DynamoDB Local run the strict default.
func WithUnknownOutcomes() Option { return func(c *config) { c.unknownOutcomes = true } }

type suiteCase struct {
	name string
	fn   func(t *testing.T, s logstore.LogStore, cfg config)
}

// Run runs the whole conformance suite against stores produced by newStore. Each subtest gets its
// own store, and subtests run in parallel (a networked store spends most of its time waiting).
func Run(t *testing.T, newStore Factory, opts ...Option) {
	t.Helper()
	var cfg config
	for _, o := range opts {
		o(&cfg)
	}
	cases := []suiteCase{
		{"EmptyRoom", plain(testEmptyRoom)},
		{"AppendSequential", plain(testAppendSequential)},
		{"AppendRejectsGap", plain(testAppendRejectsGap)},
		{"AppendRejectsOverwrite", plain(testAppendRejectsOverwrite)},
		{"AppendRejectsMismatchedRoomSeq", plain(testAppendRejectsMismatchedRoomSeq)},
		{"ReadIsExclusiveAndAscending", plain(testReadIsExclusiveAndAscending)},
		{"ReadFromMaxSeq", plain(testReadFromMaxSeq)},
		{"EventRoundTripsExactly", plain(testEventRoundTripsExactly)},
		{"LargeEventRoundTrips", plain(testLargeEventRoundTrips)},
		{"LogOverOneMiBReadsCompletely", plain(testLogOverOneMiB)},
		{"ManyEventsReadCompletely", plain(testManyEvents)},
		{"StoredEventsAreIsolatedFromCaller", plain(testStoredEventsAreIsolated)},
		{"RoomsAreIsolated", plain(testRoomsAreIsolated)},
		{"SnapshotRoundTrip", plain(testSnapshotRoundTrip)},
		{"SnapshotHighestSeqWins", plain(testSnapshotHighestSeqWins)},
		{"SnapshotEmptyBlob", plain(testSnapshotEmptyBlob)},
		{"SnapshotIsolatedFromCaller", plain(testSnapshotIsolated)},
		{"SnapshotIndependentOfLog", plain(testSnapshotIndependentOfLog)},
		{"CancelledContext", plain(testCancelledContext)},
		{"ExpiredContext", plain(testExpiredContext)},
		{"RacingAppendersOneWinnerPerSeq", testRacingAppenders},
		{"ConcurrentRoomsDoNotInterfere", plain(testConcurrentRooms)},
	}
	cases = append(cases, fencingCases()...)
	cases = append(cases, sizeCases()...)
	cases = append(cases, compactionCases()...)
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			c.fn(t, newStore(t), cfg)
		})
	}
	if cfg.retention != nil {
		runRetention(t, cfg.retention)
	}
}

func plain(fn func(t *testing.T, s logstore.LogStore)) func(*testing.T, logstore.LogStore, config) {
	return func(t *testing.T, s logstore.LogStore, _ config) { fn(t, s) }
}

// Event builds a distinguishable event for room_seq seq in room, as written by writer. Exported so
// adapter tests can build the same shapes the suite uses.
func Event(room string, seq uint64, writer string) *aetherv1.Event {
	return &aetherv1.Event{
		RoomId:          room,
		RoomSeq:         seq,
		OriginClientId:  writer,
		OriginClientSeq: seq,
		Body: &aetherv1.EventBody{Kind: &aetherv1.EventBody_KvSet{KvSet: &aetherv1.KeyValueSet{
			Key:   "k",
			Value: fmt.Appendf(nil, "%s/%s/%d", room, writer, seq),
		}}},
	}
}

// isLostOwnership reports whether err is one of the errors that tell a writer it is no longer the
// owner. A context or infrastructure failure must never look like one.
func isLostOwnership(err error) bool {
	return errors.Is(err, logstore.ErrConflict) || errors.Is(err, logstore.ErrFenced)
}

// appendAt and writeSnapAt are the only places the suite calls Append and WriteSnapshot. The
// non-fencing cases write at epoch 0 through appendEv and writeSnap.
func appendAt(ctx context.Context, s logstore.LogStore, room string, seq, epoch uint64, ev *aetherv1.Event) error {
	return s.Append(ctx, room, seq, epoch, ev)
}

func writeSnapAt(ctx context.Context, s logstore.LogStore, room string, seq, epoch uint64, data []byte) error {
	return s.WriteSnapshot(ctx, room, seq, epoch, data)
}

func appendEv(ctx context.Context, s logstore.LogStore, room string, seq uint64, ev *aetherv1.Event) error {
	return appendAt(ctx, s, room, seq, 0, ev)
}

func writeSnap(ctx context.Context, s logstore.LogStore, room string, seq uint64, data []byte) error {
	return writeSnapAt(ctx, s, room, seq, 0, data)
}

func ctxT(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func mustAppend(t *testing.T, s logstore.LogStore, room string, seq uint64, ev *aetherv1.Event) {
	t.Helper()
	if err := appendEv(ctxT(t), s, room, seq, ev); err != nil {
		t.Fatalf("Append(%q, %d): %v", room, seq, err)
	}
}

func mustWriteSnap(t *testing.T, s logstore.LogStore, room string, seq uint64, data []byte) {
	t.Helper()
	if err := writeSnap(ctxT(t), s, room, seq, data); err != nil {
		t.Fatalf("WriteSnapshot(%q, %d): %v", room, seq, err)
	}
}

// fill appends room_seq 1..n to room and returns what it appended.
func fill(t *testing.T, s logstore.LogStore, room string, n uint64) []*aetherv1.Event {
	t.Helper()
	out := make([]*aetherv1.Event, 0, n)
	for seq := uint64(1); seq <= n; seq++ {
		ev := Event(room, seq, "w")
		mustAppend(t, s, room, seq, ev)
		out = append(out, ev)
	}
	return out
}

func mustHead(t *testing.T, s logstore.LogStore, room string) uint64 {
	t.Helper()
	h, err := s.Head(ctxT(t), room)
	if err != nil {
		t.Fatalf("Head(%q): %v", room, err)
	}
	return h
}

func mustRead(t *testing.T, s logstore.LogStore, room string, from uint64) []*aetherv1.Event {
	t.Helper()
	evs, err := s.Read(ctxT(t), room, from)
	if err != nil {
		t.Fatalf("Read(%q, %d): %v", room, from, err)
	}
	return evs
}

// assertLog checks that room holds exactly want (room_seq 1..len(want)) and that its head agrees.
func assertLog(t *testing.T, s logstore.LogStore, room string, want []*aetherv1.Event) {
	t.Helper()
	if h := mustHead(t, s, room); h != uint64(len(want)) {
		t.Fatalf("Head(%q) = %d, want %d", room, h, len(want))
	}
	got := mustRead(t, s, room, 0)
	if len(got) != len(want) {
		t.Fatalf("Read(%q, 0) returned %d events, want %d", room, len(got), len(want))
	}
	for i := range want {
		if !proto.Equal(got[i], want[i]) {
			t.Fatalf("Read(%q, 0)[%d] = %v, want %v", room, i, got[i], want[i])
		}
	}
}

// assertReadsFrom checks Read(from) for every from in 0..len(want): exactly the events past from.
func assertReadsFrom(t *testing.T, s logstore.LogStore, room string, want []*aetherv1.Event) {
	t.Helper()
	n := uint64(len(want))
	for from := uint64(0); from <= n; from++ {
		got := mustRead(t, s, room, from)
		if uint64(len(got)) != n-from {
			t.Fatalf("Read(%q, %d) = %d events, want %d", room, from, len(got), n-from)
		}
		for i, ev := range got {
			if seq := ev.GetRoomSeq(); seq != from+uint64(i)+1 {
				t.Fatalf("Read(%q, %d)[%d].room_seq = %d, want %d", room, from, i, seq, from+uint64(i)+1)
			}
			if !proto.Equal(ev, want[from+uint64(i)]) {
				t.Fatalf("Read(%q, %d)[%d] differs from what was appended", room, from, i)
			}
		}
	}
}

func wantConflict(t *testing.T, err error, what string) {
	t.Helper()
	if !errors.Is(err, logstore.ErrConflict) {
		t.Fatalf("%s: err = %v, want errors.Is(err, logstore.ErrConflict)", what, err)
	}
}

func testEmptyRoom(t *testing.T, s logstore.LogStore) {
	if h := mustHead(t, s, "empty"); h != 0 {
		t.Fatalf("Head of an empty room = %d, want 0", h)
	}
	if evs := mustRead(t, s, "empty", 0); len(evs) != 0 {
		t.Fatalf("Read(empty, 0) = %d events, want none", len(evs))
	}
	data, seq, ok, err := s.ReadSnapshot(ctxT(t), "empty")
	if err != nil || ok || seq != 0 || data != nil {
		t.Fatalf("ReadSnapshot(empty) = %q, %d, %v, %v; want nil, 0, false, nil", data, seq, ok, err)
	}
}

func testAppendSequential(t *testing.T, s logstore.LogStore) {
	want := fill(t, s, "r", 5)
	assertLog(t, s, "r", want)
}

// A gap — including expectedSeq 0 and anything past head+1 — is a conflict and writes nothing.
func testAppendRejectsGap(t *testing.T, s logstore.LogStore) {
	ctx := ctxT(t)
	for _, seq := range []uint64{0, 2, 3} {
		wantConflict(t, appendEv(ctx, s, "r", seq, Event("r", seq, "w")), fmt.Sprintf("Append(empty room, %d)", seq))
	}
	assertLog(t, s, "r", nil)

	want := fill(t, s, "r", 3)
	for _, seq := range []uint64{5, 100, math.MaxUint64} {
		wantConflict(t, appendEv(ctx, s, "r", seq, Event("r", seq, "w")), fmt.Sprintf("Append(head=3, %d)", seq))
	}
	assertLog(t, s, "r", want)
}

// Re-appending at an existing room_seq — what a deposed owner does — is a conflict and never
// replaces the stored event.
func testAppendRejectsOverwrite(t *testing.T, s logstore.LogStore) {
	ctx := ctxT(t)
	want := fill(t, s, "r", 3)
	for _, seq := range []uint64{1, 2, 3} {
		wantConflict(t, appendEv(ctx, s, "r", seq, Event("r", seq, "stale")), fmt.Sprintf("Append(head=3, %d)", seq))
	}
	assertLog(t, s, "r", want)

	// The log still accepts the true next seq afterwards.
	next := Event("r", 4, "w")
	mustAppend(t, s, "r", 4, next)
	assertLog(t, s, "r", append(want, next))
}

// An event that claims a different room_seq than the one it is appended at is a caller bug. The
// store refuses it (it would hand clients a cursor that disagrees with the log) with an error that
// does not read as lost ownership, and writes nothing.
func testAppendRejectsMismatchedRoomSeq(t *testing.T, s logstore.LogStore) {
	ctx := ctxT(t)
	want := fill(t, s, "r", 1)
	for _, evSeq := range []uint64{0, 1, 3} {
		err := appendEv(ctx, s, "r", 2, Event("r", evSeq, "w"))
		if !errors.Is(err, logstore.ErrInvalidEvent) {
			t.Fatalf("Append(seq 2, event room_seq %d) = %v, want ErrInvalidEvent", evSeq, err)
		}
		if isLostOwnership(err) {
			t.Fatalf("Append(seq 2, event room_seq %d) = %v: must not read as lost ownership", evSeq, err)
		}
	}
	assertLog(t, s, "r", want)
	want = append(want, Event("r", 2, "w"))
	mustAppend(t, s, "r", 2, want[1])
	assertLog(t, s, "r", want)
}

func testReadIsExclusiveAndAscending(t *testing.T, s logstore.LogStore) {
	assertReadsFrom(t, s, "r", fill(t, s, "r", 6))
}

// A cursor at the head has nothing after it; one past the head belongs to a log that is gone, and is
// told so (ErrCursorAhead). from+1 must not wrap either: that would be the whole log.
func testReadFromMaxSeq(t *testing.T, s logstore.LogStore) {
	fill(t, s, "r", 3)
	if evs := mustRead(t, s, "r", 3); len(evs) != 0 {
		t.Fatalf("Read(r, 3) at the head = %d events, want none", len(evs))
	}
	for _, room := range []string{"r", "never-written"} {
		for _, from := range []uint64{4, 1 << 63, math.MaxUint64 - 1, math.MaxUint64} {
			evs, err := s.Read(context.Background(), room, from)
			if !errors.Is(err, logstore.ErrCursorAhead) || len(evs) != 0 {
				t.Fatalf("Read(%s, %d) past the head = %d events, %v; want ErrCursorAhead", room, from, len(evs), err)
			}
		}
	}
}

// Every field of the event survives the store, including the ones the runtime sets.
func testEventRoundTripsExactly(t *testing.T, s logstore.LogStore) {
	ev := &aetherv1.Event{
		RoomId:          "room-é/✓",
		RoomSeq:         1,
		OriginClientId:  "client-1",
		OriginClientSeq: 42,
		Body: &aetherv1.EventBody{Kind: &aetherv1.EventBody_KvSet{KvSet: &aetherv1.KeyValueSet{
			Key: "slide", Value: []byte{0, 1, 2, 0xff},
		}}},
		ServerTime: timestamppb.New(time.Date(2026, 12, 24, 12, 0, 0, 123456789, time.UTC)),
	}
	mustAppend(t, s, ev.GetRoomId(), 1, ev)
	assertLog(t, s, ev.GetRoomId(), []*aetherv1.Event{ev})
}

func testLargeEventRoundTrips(t *testing.T, s logstore.LogStore) {
	ev := Event("r", 1, "w")
	ev.GetBody().GetKvSet().Value = bytes.Repeat([]byte("x"), 100<<10) // 100 KiB
	mustAppend(t, s, "r", 1, ev)
	assertLog(t, s, "r", []*aetherv1.Event{ev})
}

// A log bigger than one page by BYTES — DynamoDB caps a Query page at 1 MB of data, whatever the
// item count — reads back whole from every starting point, on both sides of the page boundary. An
// adapter that ignored the continuation key would rebuild such a room truncated, its next Append
// would conflict forever, and the room would be dead.
// incompressible returns n deterministic pseudo-random bytes for seed: a store or transport that
// compresses must still carry the full size, so the page boundary by bytes is really crossed.
func incompressible(seed uint64, n int) []byte {
	r := rand.New(rand.NewPCG(seed, 0x1f1b))
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(r.Uint32())
	}
	return b
}

func testLogOverOneMiB(t *testing.T, s logstore.LogStore) {
	const n, size = 14, 100 << 10 // 14 × 100 KiB ≈ 1.4 MiB
	want := make([]*aetherv1.Event, 0, n)
	for seq := uint64(1); seq <= n; seq++ {
		ev := Event("r", seq, "w")
		ev.GetBody().GetKvSet().Value = incompressible(seq, size)
		mustAppend(t, s, "r", seq, ev)
		want = append(want, ev)
	}
	if h := mustHead(t, s, "r"); h != n {
		t.Fatalf("Head = %d, want %d", h, n)
	}
	assertReadsFrom(t, s, "r", want)
}

// A log bigger than one page by ITEM COUNT (past 256, a plausible hard-coded cap) reads back whole.
func testManyEvents(t *testing.T, s logstore.LogStore) {
	want := fill(t, s, "r", 300)
	assertLog(t, s, "r", want)
	if got := mustRead(t, s, "r", 299); len(got) != 1 || got[0].GetRoomSeq() != 300 {
		t.Fatalf("Read(r, 299) = %v, want just room_seq 300", got)
	}
	if got := mustRead(t, s, "r", 37); len(got) != 263 || got[0].GetRoomSeq() != 38 {
		first := "none"
		if len(got) > 0 {
			first = fmt.Sprint(got[0].GetRoomSeq())
		}
		t.Fatalf("Read(r, 37) = %d events from %s, want 263 from 38", len(got), first)
	}
}

func testStoredEventsAreIsolated(t *testing.T, s logstore.LogStore) {
	ev := Event("r", 1, "w")
	want := proto.Clone(ev).(*aetherv1.Event)
	mustAppend(t, s, "r", 1, ev)
	ev.GetBody().GetKvSet().Value = []byte("mutated after append")

	got := mustRead(t, s, "r", 0)
	got[0].GetBody().GetKvSet().Value = []byte("mutated after read")
	got[0].RoomSeq = 99

	assertLog(t, s, "r", []*aetherv1.Event{want})
}

// Rooms are independent: by prefix, by case, and with key-delimiter characters in their ids — for
// the log, the head and snapshots alike.
func testRoomsAreIsolated(t *testing.T, s logstore.LogStore) {
	ctx := ctxT(t)
	a := fill(t, s, "a", 3)
	if h := mustHead(t, s, "b"); h != 0 {
		t.Fatalf("Head(b) = %d after writing only room a, want 0", h)
	}
	// Room b starts at 1 regardless of a's head, and a's head does not move.
	wantConflict(t, appendEv(ctx, s, "b", 4, Event("b", 4, "w")), "Append(b, 4)")
	b := fill(t, s, "b", 2)
	assertLog(t, s, "a", a)
	assertLog(t, s, "b", b)

	// Ids sharing a prefix, differing in case, or containing delimiters are all distinct rooms.
	others := map[string][]*aetherv1.Event{}
	for i, room := range []string{"ab", "A", "a#1", "a/1", "a:1", "a 1", "a#"} {
		others[room] = fill(t, s, room, uint64(i%3)+1)
	}
	assertLog(t, s, "a", a)
	for room, want := range others {
		assertLog(t, s, room, want)
	}

	mustWriteSnap(t, s, "a", 3, []byte("snap-a"))
	for _, room := range []string{"b", "ab", "A", "a#1", "a/1"} {
		if _, _, ok, err := s.ReadSnapshot(ctx, room); err != nil || ok {
			t.Fatalf("ReadSnapshot(%q) ok=%v err=%v after writing only a's snapshot", room, ok, err)
		}
	}
	mustWriteSnap(t, s, "ab", 1, []byte("snap-ab"))
	mustSnapshot(t, s, "a", 3, []byte("snap-a"))
	mustSnapshot(t, s, "ab", 1, []byte("snap-ab"))
}

func mustSnapshot(t *testing.T, s logstore.LogStore, room string, wantSeq uint64, wantData []byte) {
	t.Helper()
	data, seq, ok, err := s.ReadSnapshot(ctxT(t), room)
	if err != nil || !ok {
		t.Fatalf("ReadSnapshot(%q) ok=%v err=%v, want a snapshot", room, ok, err)
	}
	if seq != wantSeq || !bytes.Equal(data, wantData) {
		t.Fatalf("ReadSnapshot(%q) = %.40q@%d, want %.40q@%d", room, data, seq, wantData, wantSeq)
	}
}

// assertSnapshotsLeftLogAlone: a snapshot never moves the log. After snapshots of a prefix of log
// (seq <= head; above the head is refused), the log must still be exactly log, and Append of the
// next seq must still be the next write.
func assertSnapshotsLeftLogAlone(t *testing.T, s logstore.LogStore, room string, log []*aetherv1.Event) {
	t.Helper()
	n := uint64(len(log))
	if h := mustHead(t, s, room); h != n {
		t.Fatalf("Head(%q) = %d after snapshots of a %d-event log, want %d: snapshots must not move the head", room, h, n, n)
	}
	assertLog(t, s, room, log)
	ev := Event(room, n+1, "w")
	mustAppend(t, s, room, n+1, ev)
	assertLog(t, s, room, append(slices.Clone(log), ev))
}

func testSnapshotRoundTrip(t *testing.T, s logstore.LogStore) {
	log := fill(t, s, "r", 8)
	blob := []byte{0, 1, 2, 3, 0xff}
	mustWriteSnap(t, s, "r", 7, blob)
	mustSnapshot(t, s, "r", 7, blob)

	big := bytes.Repeat([]byte{0xab}, 200<<10) // 200 KiB
	mustWriteSnap(t, s, "r", 8, big)
	mustSnapshot(t, s, "r", 8, big)
	assertSnapshotsLeftLogAlone(t, s, "r", log)
}

// The snapshot with the highest room_seq wins; a later write at the same room_seq replaces it, and a
// late-arriving older snapshot never shadows a newer one.
func testSnapshotHighestSeqWins(t *testing.T, s logstore.LogStore) {
	log := fill(t, s, "r", 9)
	for _, w := range []struct {
		seq  uint64
		data string
	}{{5, "five"}, {9, "nine"}, {7, "seven"}, {0, "zero"}} {
		mustWriteSnap(t, s, "r", w.seq, []byte(w.data))
	}
	mustSnapshot(t, s, "r", 9, []byte("nine"))

	// Same seq, later write: it replaces — for a writer the room has not fenced (a fenced writer's
	// same-seq snapshot is refused; see SnapshotIsFenced).
	mustWriteSnap(t, s, "r", 9, []byte("nine-again"))
	mustSnapshot(t, s, "r", 9, []byte("nine-again"))
	assertSnapshotsLeftLogAlone(t, s, "r", log)
}

// A snapshot of an empty room state marshals to zero bytes; that is still a snapshot.
func testSnapshotEmptyBlob(t *testing.T, s logstore.LogStore) {
	mustWriteSnap(t, s, "r", 0, []byte{})
	mustSnapshot(t, s, "r", 0, nil)
	fill(t, s, "nil", 3)
	mustWriteSnap(t, s, "nil", 3, nil)
	mustSnapshot(t, s, "nil", 3, nil)
}

func testSnapshotIsolated(t *testing.T, s logstore.LogStore) {
	ctx := ctxT(t)
	blob := []byte("original")
	fill(t, s, "r", 1)
	mustWriteSnap(t, s, "r", 1, blob)
	copy(blob, "MUTATED!")
	data, _, _, err := s.ReadSnapshot(ctx, "r")
	if err != nil {
		t.Fatalf("ReadSnapshot: %v", err)
	}
	copy(data, "mutated!")
	mustSnapshot(t, s, "r", 1, []byte("original"))
}

func testSnapshotIndependentOfLog(t *testing.T, s logstore.LogStore) {
	want := fill(t, s, "r", 2)
	mustWriteSnap(t, s, "r", 2, []byte("s"))
	assertLog(t, s, "r", want)
	next := Event("r", 3, "w")
	mustAppend(t, s, "r", 3, next)
	mustSnapshot(t, s, "r", 2, []byte("s"))
	assertLog(t, s, "r", append(want, next))
}

// checkCtxErr asserts that a call made with a dead context reported that context's error, and did
// not dress it up as lost ownership.
func checkCtxErr(t *testing.T, err, want error, what string) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s with a dead context returned nil error", what)
	}
	if !errors.Is(err, want) {
		t.Fatalf("%s: err = %v, want errors.Is(err, %v)", what, err, want)
	}
	if isLostOwnership(err) {
		t.Fatalf("%s: a context error must not read as lost ownership: %v", what, err)
	}
	if errors.Is(err, logstore.ErrUnavailable) {
		t.Fatalf("%s: the caller giving up must not read as the store being unavailable: %v", what, err)
	}
}

func deadCtxChecks(dead context.Context, t *testing.T, s logstore.LogStore, want error) {
	t.Helper()
	want1 := fill(t, s, "r", 1)
	mustWriteSnap(t, s, "r", 1, []byte("before"))

	checkCtxErr(t, appendEv(dead, s, "r", 2, Event("r", 2, "w")), want, "Append (would succeed)")
	// Precedence: the context is checked before the write's own conditions.
	checkCtxErr(t, appendEv(dead, s, "r", 1, Event("r", 1, "w")), want, "Append (would overwrite)")
	checkCtxErr(t, appendEv(dead, s, "r", 5, Event("r", 5, "w")), want, "Append (would gap)")
	checkCtxErr(t, writeSnap(dead, s, "r", 2, []byte("after")), want, "WriteSnapshot")
	checkCtxErr(t, s.Fence(dead, "r", 1), want, "Fence")
	// Precedence again: a dead context wins over a fence as well.
	if err := s.Fence(ctxT(t), "dead-fenced", 9); err != nil {
		t.Fatalf("Fence: %v", err)
	}
	checkCtxErr(t, appendAt(dead, s, "dead-fenced", 1, 1, Event("dead-fenced", 1, "w")), want, "Append (would be fenced)")
	checkCtxErr(t, writeSnapAt(dead, s, "dead-fenced", 1, 1, []byte("x")), want, "WriteSnapshot (would be fenced)")
	checkCtxErr(t, s.Fence(dead, "dead-fenced", 1), want, "Fence (would be fenced)")
	_, err := s.Read(dead, "r", 0)
	checkCtxErr(t, err, want, "Read")
	_, err = s.Head(dead, "r")
	checkCtxErr(t, err, want, "Head")
	_, _, _, err = s.ReadSnapshot(dead, "r")
	checkCtxErr(t, err, want, "ReadSnapshot")

	// Nothing was written by the failed calls: not the log, not the snapshot, not the epoch.
	assertLog(t, s, "r", want1)
	mustSnapshot(t, s, "r", 1, []byte("before"))
	if err := appendEv(ctxT(t), s, "r", 2, Event("r", 2, "w")); err != nil {
		t.Fatalf("Append at epoch 0 after a dead-context Fence(1): %v (the failed Fence raised the epoch)", err)
	}
}

func testCancelledContext(t *testing.T, s logstore.LogStore) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	deadCtxChecks(ctx, t, s, context.Canceled)
}

func testExpiredContext(t *testing.T, s logstore.LogStore) {
	ctx, cancel := context.WithDeadline(context.Background(), time.Unix(0, 0))
	defer cancel()
	deadCtxChecks(ctx, t, s, context.DeadlineExceeded)
}

// The split-brain guard: writers racing to append the same room_seq — two would-be owners of one
// room — produce exactly one winner per seq; every loser sees ErrConflict (strict mode), and the
// log holds the winner's event, gap-free. Under WithUnknownOutcomes a loser may fail with any
// error and the re-read log names the winner.
func testRacingAppenders(t *testing.T, s logstore.LogStore, cfg config) {
	const writers, rounds = 8, 12
	ctx := ctxT(t)
	var log []*aetherv1.Event
	for seq, try := uint64(1), 1; seq <= rounds; try++ {
		var (
			wg      sync.WaitGroup
			start   = make(chan struct{})
			errs    = make([]error, writers)
			pending = make([]*aetherv1.Event, writers)
		)
		for w := range writers {
			pending[w] = Event("r", seq, fmt.Sprintf("writer-%d", w))
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				errs[w] = appendEv(ctx, s, "r", seq, pending[w])
			}()
		}
		close(start)
		wg.Wait()

		winner := -1
		for w, err := range errs {
			switch {
			case err == nil && winner >= 0:
				t.Fatalf("seq %d: writers %d and %d both won", seq, winner, w)
			case err == nil:
				winner = w
			case !cfg.unknownOutcomes && !errors.Is(err, logstore.ErrConflict):
				t.Fatalf("seq %d: writer %d lost with %v, want ErrConflict", seq, w, err)
			}
		}
		got := mustRead(t, s, "r", seq-1)
		if len(got) == 0 && winner < 0 && cfg.unknownOutcomes && try < 5 {
			continue // every writer failed and none landed: race this seq again
		}
		if len(got) != 1 {
			t.Fatalf("seq %d: log has %d events past %d, want exactly 1", seq, len(got), seq-1)
		}
		switch {
		case winner >= 0 && !proto.Equal(got[0], pending[winner]):
			t.Fatalf("seq %d: writer %d won but the log holds %v", seq, winner, got[0].GetOriginClientId())
		case winner < 0 && !cfg.unknownOutcomes:
			t.Fatalf("seq %d: no writer won", seq)
		}
		log = append(log, got[0])
		seq, try = seq+1, 0
	}
	assertLog(t, s, "r", log)
}

// Appends to different rooms proceed concurrently without conflicting with each other.
func testConcurrentRooms(t *testing.T, s logstore.LogStore) {
	const rooms, perRoom = 6, 15
	ctx := ctxT(t)
	var wg sync.WaitGroup
	errs := make([]error, rooms)
	for r := range rooms {
		wg.Add(1)
		go func() {
			defer wg.Done()
			room := fmt.Sprintf("room-%d", r)
			for seq := uint64(1); seq <= perRoom; seq++ {
				if err := appendEv(ctx, s, room, seq, Event(room, seq, "w")); err != nil {
					errs[r] = fmt.Errorf("Append(%s, %d): %w", room, seq, err)
					return
				}
			}
		}()
	}
	wg.Wait()
	var msgs []string
	for _, err := range errs {
		if err != nil {
			msgs = append(msgs, err.Error())
		}
	}
	if len(msgs) > 0 {
		t.Fatalf("concurrent appends to distinct rooms failed:\n%s", strings.Join(msgs, "\n"))
	}
	for r := range rooms {
		room := fmt.Sprintf("room-%d", r)
		want := make([]*aetherv1.Event, 0, perRoom)
		for seq := uint64(1); seq <= perRoom; seq++ {
			want = append(want, Event(room, seq, "w"))
		}
		assertLog(t, s, room, want)
	}
}
