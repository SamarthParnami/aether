// Package logstoretest is the conformance suite every logstore.LogStore implementation must pass.
//
// The in-memory store and the DynamoDB adapter both run it, so the room-runtime can rely on one
// contract regardless of which store it is given. The suite pins the load-bearing semantics:
//
//   - Append is conditional: it succeeds only at expectedSeq == head+1. A gap or an overwrite is
//     logstore.ErrConflict (matched with errors.Is), and a rejected Append changes nothing. This is
//     the split-brain guard: of several writers racing for the same room_seq exactly one wins.
//   - Read(from) returns exactly the events with room_seq > from, ascending, equal to what was
//     appended, and isolated from later mutation by the caller.
//   - Head is the highest stored room_seq (0 for an empty room).
//   - ReadSnapshot returns the snapshot with the highest room_seq written so far (a later write at
//     the same room_seq replaces it); an empty blob is a real snapshot.
//   - Fencing: every write carries the writer's epoch; a write below the room's fencing epoch is
//     logstore.ErrFenced (preferred over ErrConflict), a successful write raises the epoch, a
//     rejected write changes nothing, and epochs recorded along a log never decrease. In
//     particular, once a new owner's Fence returns the old owner cannot write even head+1.
//   - Rooms are independent.
//   - Every method honours its context: an already-cancelled or expired context returns an error
//     that wraps the context's error, is never ErrConflict, and writes nothing.
package logstoretest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/logstore"
)

// Factory returns a new, empty store for one subtest. It may register cleanup with t.Cleanup. It
// is called from parallel subtests, so it must be safe for concurrent use.
type Factory func(t *testing.T) logstore.LogStore

// Run runs the whole conformance suite against stores produced by newStore. Each subtest gets its
// own store, and subtests run in parallel (a networked store spends most of its time waiting).
func Run(t *testing.T, newStore Factory) {
	t.Helper()
	cases := []suiteCase{
		{"EmptyRoom", testEmptyRoom},
		{"AppendSequential", testAppendSequential},
		{"AppendRejectsGap", testAppendRejectsGap},
		{"AppendRejectsOverwrite", testAppendRejectsOverwrite},
		{"ReadIsExclusiveAndAscending", testReadIsExclusiveAndAscending},
		{"EventRoundTripsExactly", testEventRoundTripsExactly},
		{"LargeEventRoundTrips", testLargeEventRoundTrips},
		{"LongLogReadsCompletely", testLongLogReadsCompletely},
		{"StoredEventsAreIsolatedFromCaller", testStoredEventsAreIsolated},
		{"RoomsAreIsolated", testRoomsAreIsolated},
		{"SnapshotRoundTrip", testSnapshotRoundTrip},
		{"SnapshotHighestSeqWins", testSnapshotHighestSeqWins},
		{"SnapshotEmptyBlob", testSnapshotEmptyBlob},
		{"SnapshotIsolatedFromCaller", testSnapshotIsolated},
		{"SnapshotIndependentOfLog", testSnapshotIndependentOfLog},
		{"CancelledContext", testCancelledContext},
		{"ExpiredContext", testExpiredContext},
		{"RacingAppendersOneWinnerPerSeq", testRacingAppenders},
		{"ConcurrentRoomsDoNotInterfere", testConcurrentRooms},
	}
	cases = append(cases, fencingCases()...)
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			c.fn(t, newStore(t))
		})
	}
}

type suiteCase struct {
	name string
	fn   func(t *testing.T, s logstore.LogStore)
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

func ctxT(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func mustAppend(t *testing.T, s logstore.LogStore, room string, seq uint64, ev *aetherv1.Event) {
	t.Helper()
	if err := s.Append(ctxT(t), room, seq, 0, ev); err != nil {
		t.Fatalf("Append(%q, %d): %v", room, seq, err)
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
	for _, from := range []uint64{0, 1, 100} {
		if evs := mustRead(t, s, "empty", from); len(evs) != 0 {
			t.Fatalf("Read(empty, %d) = %d events, want none", from, len(evs))
		}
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
		wantConflict(t, s.Append(ctx, "r", seq, 0, Event("r", seq, "w")), fmt.Sprintf("Append(empty room, %d)", seq))
	}
	assertLog(t, s, "r", nil)

	want := fill(t, s, "r", 3)
	for _, seq := range []uint64{5, 100, ^uint64(0)} {
		wantConflict(t, s.Append(ctx, "r", seq, 0, Event("r", seq, "w")), fmt.Sprintf("Append(head=3, %d)", seq))
	}
	assertLog(t, s, "r", want)
}

// Re-appending at an existing room_seq — what a deposed owner does — is a conflict and never
// replaces the stored event.
func testAppendRejectsOverwrite(t *testing.T, s logstore.LogStore) {
	ctx := ctxT(t)
	want := fill(t, s, "r", 3)
	for _, seq := range []uint64{1, 2, 3} {
		wantConflict(t, s.Append(ctx, "r", seq, 0, Event("r", seq, "stale")), fmt.Sprintf("Append(head=3, %d)", seq))
	}
	assertLog(t, s, "r", want)

	// The log still accepts the true next seq afterwards.
	next := Event("r", 4, "w")
	mustAppend(t, s, "r", 4, next)
	assertLog(t, s, "r", append(want, next))
}

func testReadIsExclusiveAndAscending(t *testing.T, s logstore.LogStore) {
	const n = 6
	want := fill(t, s, "r", n)
	for from := uint64(0); from <= n+2; from++ {
		got := mustRead(t, s, "r", from)
		wantLen := 0
		if from < n {
			wantLen = int(n - from)
		}
		if len(got) != wantLen {
			t.Fatalf("Read(r, %d) = %d events, want %d", from, len(got), wantLen)
		}
		for i, ev := range got {
			if seq := ev.GetRoomSeq(); seq != from+uint64(i)+1 {
				t.Fatalf("Read(r, %d)[%d].room_seq = %d, want %d", from, i, seq, from+uint64(i)+1)
			}
			if !proto.Equal(ev, want[from+uint64(i)]) {
				t.Fatalf("Read(r, %d)[%d] = %v, want %v", from, i, ev, want[from+uint64(i)])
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

// A log longer than any one page a backing store might return still reads back whole.
func testLongLogReadsCompletely(t *testing.T, s logstore.LogStore) {
	want := fill(t, s, "r", 250)
	assertLog(t, s, "r", want)
	if got := mustRead(t, s, "r", 249); len(got) != 1 || got[0].GetRoomSeq() != 250 {
		t.Fatalf("Read(r, 249) = %v, want just room_seq 250", got)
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

func testRoomsAreIsolated(t *testing.T, s logstore.LogStore) {
	ctx := ctxT(t)
	a := fill(t, s, "a", 3)
	if h := mustHead(t, s, "b"); h != 0 {
		t.Fatalf("Head(b) = %d after writing only room a, want 0", h)
	}
	// Room b starts at 1 regardless of a's head, and a's head does not move.
	wantConflict(t, s.Append(ctx, "b", 4, 0, Event("b", 4, "w")), "Append(b, 4)")
	b := fill(t, s, "b", 2)
	assertLog(t, s, "a", a)
	assertLog(t, s, "b", b)

	// Rooms whose ids share a prefix are still distinct.
	ab := fill(t, s, "ab", 1)
	assertLog(t, s, "a", a)
	assertLog(t, s, "ab", ab)

	if err := s.WriteSnapshot(ctx, "a", 3, 0, []byte("snap-a")); err != nil {
		t.Fatalf("WriteSnapshot(a): %v", err)
	}
	if _, _, ok, err := s.ReadSnapshot(ctx, "b"); err != nil || ok {
		t.Fatalf("ReadSnapshot(b) ok=%v err=%v after writing only a's snapshot", ok, err)
	}
}

func mustSnapshot(t *testing.T, s logstore.LogStore, room string, wantSeq uint64, wantData []byte) {
	t.Helper()
	data, seq, ok, err := s.ReadSnapshot(ctxT(t), room)
	if err != nil || !ok {
		t.Fatalf("ReadSnapshot(%q) ok=%v err=%v, want a snapshot", room, ok, err)
	}
	if seq != wantSeq || !bytes.Equal(data, wantData) {
		t.Fatalf("ReadSnapshot(%q) = %q@%d, want %q@%d", room, data, seq, wantData, wantSeq)
	}
}

func testSnapshotRoundTrip(t *testing.T, s logstore.LogStore) {
	ctx := ctxT(t)
	blob := []byte{0, 1, 2, 3, 0xff}
	if err := s.WriteSnapshot(ctx, "r", 7, 0, blob); err != nil {
		t.Fatalf("WriteSnapshot: %v", err)
	}
	mustSnapshot(t, s, "r", 7, blob)

	big := bytes.Repeat([]byte{0xab}, 200<<10) // 200 KiB
	if err := s.WriteSnapshot(ctx, "r", 8, 0, big); err != nil {
		t.Fatalf("WriteSnapshot(200 KiB): %v", err)
	}
	mustSnapshot(t, s, "r", 8, big)
}

// The snapshot with the highest room_seq wins; a later write at the same room_seq replaces it, and a
// late-arriving older snapshot never shadows a newer one.
func testSnapshotHighestSeqWins(t *testing.T, s logstore.LogStore) {
	ctx := ctxT(t)
	for _, w := range []struct {
		seq  uint64
		data string
	}{{5, "five"}, {9, "nine"}, {7, "seven"}, {0, "zero"}} {
		if err := s.WriteSnapshot(ctx, "r", w.seq, 0, []byte(w.data)); err != nil {
			t.Fatalf("WriteSnapshot(%d): %v", w.seq, err)
		}
	}
	mustSnapshot(t, s, "r", 9, []byte("nine"))

	if err := s.WriteSnapshot(ctx, "r", 9, 0, []byte("nine-again")); err != nil {
		t.Fatalf("WriteSnapshot(9 again): %v", err)
	}
	mustSnapshot(t, s, "r", 9, []byte("nine-again"))
}

// A snapshot of an empty room state marshals to zero bytes; that is still a snapshot.
func testSnapshotEmptyBlob(t *testing.T, s logstore.LogStore) {
	ctx := ctxT(t)
	if err := s.WriteSnapshot(ctx, "r", 0, 0, []byte{}); err != nil {
		t.Fatalf("WriteSnapshot(empty): %v", err)
	}
	mustSnapshot(t, s, "r", 0, nil)
	if err := s.WriteSnapshot(ctx, "nil", 3, 0, nil); err != nil {
		t.Fatalf("WriteSnapshot(nil): %v", err)
	}
	mustSnapshot(t, s, "nil", 3, nil)
}

func testSnapshotIsolated(t *testing.T, s logstore.LogStore) {
	ctx := ctxT(t)
	blob := []byte("original")
	if err := s.WriteSnapshot(ctx, "r", 1, 0, blob); err != nil {
		t.Fatalf("WriteSnapshot: %v", err)
	}
	copy(blob, "MUTATED!")
	data, _, _, err := s.ReadSnapshot(ctx, "r")
	if err != nil {
		t.Fatalf("ReadSnapshot: %v", err)
	}
	copy(data, "mutated!")
	mustSnapshot(t, s, "r", 1, []byte("original"))
}

func testSnapshotIndependentOfLog(t *testing.T, s logstore.LogStore) {
	ctx := ctxT(t)
	want := fill(t, s, "r", 2)
	if err := s.WriteSnapshot(ctx, "r", 2, 0, []byte("s")); err != nil {
		t.Fatalf("WriteSnapshot: %v", err)
	}
	assertLog(t, s, "r", want)
	next := Event("r", 3, "w")
	mustAppend(t, s, "r", 3, next)
	mustSnapshot(t, s, "r", 2, []byte("s"))
	assertLog(t, s, "r", append(want, next))
}

// checkCtxErr asserts that a call made with a dead context reported that context's error, and did
// not dress it up as a sequence conflict or a fence (which a caller would read as "you lost
// ownership").
func checkCtxErr(t *testing.T, err, want error, what string) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s with a dead context returned nil error", what)
	}
	if !errors.Is(err, want) {
		t.Fatalf("%s: err = %v, want errors.Is(err, %v)", what, err, want)
	}
	if errors.Is(err, logstore.ErrConflict) || errors.Is(err, logstore.ErrFenced) {
		t.Fatalf("%s: a context error must not be reported as ErrConflict or ErrFenced: %v", what, err)
	}
}

func deadCtxChecks(dead context.Context, t *testing.T, s logstore.LogStore, want error) {
	t.Helper()
	want1 := fill(t, s, "r", 1)
	if err := s.WriteSnapshot(ctxT(t), "r", 1, 0, []byte("before")); err != nil {
		t.Fatalf("WriteSnapshot: %v", err)
	}

	checkCtxErr(t, s.Append(dead, "r", 2, 0, Event("r", 2, "w")), want, "Append")
	checkCtxErr(t, s.WriteSnapshot(dead, "r", 2, 0, []byte("after")), want, "WriteSnapshot")
	checkCtxErr(t, s.Fence(dead, "r", 1), want, "Fence")
	_, err := s.Read(dead, "r", 0)
	checkCtxErr(t, err, want, "Read")
	_, err = s.Head(dead, "r")
	checkCtxErr(t, err, want, "Head")
	_, _, _, err = s.ReadSnapshot(dead, "r")
	checkCtxErr(t, err, want, "ReadSnapshot")

	// Nothing was written by the failed calls: not the log, not the snapshot, not the epoch.
	assertLog(t, s, "r", want1)
	mustSnapshot(t, s, "r", 1, []byte("before"))
	if err := s.Append(ctxT(t), "r", 2, 0, Event("r", 2, "w")); err != nil {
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
// room — produce exactly one winner per seq; every loser sees ErrConflict, and the log holds the
// winner's event, gap-free.
func testRacingAppenders(t *testing.T, s logstore.LogStore) {
	const writers, rounds = 8, 12
	ctx := ctxT(t)
	var log []*aetherv1.Event
	for seq := uint64(1); seq <= rounds; seq++ {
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
				errs[w] = s.Append(ctx, "r", seq, 0, pending[w])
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
			case !errors.Is(err, logstore.ErrConflict):
				t.Fatalf("seq %d: writer %d lost with %v, want ErrConflict", seq, w, err)
			}
		}
		if winner < 0 {
			t.Fatalf("seq %d: no writer won", seq)
		}
		log = append(log, pending[winner])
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
				if err := s.Append(ctx, room, seq, 0, Event(room, seq, "w")); err != nil {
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
