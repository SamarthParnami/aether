package logstoretest

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/logstore"
)

// Reaper deletes every item of the store whose expiry is at or before now, as DynamoDB's TTL
// deleter would have by then. It deletes at the exact instant of expiry, which is the worst case
// for a store (the real deleter lags by up to days). It returns how many items the store still
// holds, across all its rooms, so a case can check that an ended room leaves nothing behind.
type Reaper func(t *testing.T, now time.Time) (left int)

// RetentionFactory returns a new, empty store whose only clock is clock and whose retention
// (D-RET) is retention, and the store's Reaper. Like Factory it is called from parallel subtests.
type RetentionFactory func(t *testing.T, clock func() time.Time, retention time.Duration) (logstore.LogStore, Reaper)

type retentionConfig struct {
	factory RetentionFactory
	slack   time.Duration
}

// WithRetention adds the retention cases (logstore.Compaction, "Retention") for a store that
// expires rooms. They run on a fake clock with a 15-day retention, from day 0 to day 31.
//
// slack is how much less than a full retention after an owner write the store may keep a live
// room whole: its refresh lag plus the clock-skew allowance of its reads (dynamolog: 48h + 1h;
// Memory: 0). The cases check that a room is whole until retention − slack after the owner's last
// write, that it is gone, with nothing left in the store, a retention after it, and that an owner
// writing every 7 days keeps it whole indefinitely; so slack must be under 8 days.
func WithRetention(f RetentionFactory, slack time.Duration) Option {
	return func(c *config) { c.retention = &retentionConfig{factory: f, slack: slack} }
}

const (
	day       = 24 * time.Hour
	retention = 15 * day
)

// retDay0 is day 0 of every retention case, in UTC.
var retDay0 = time.Date(2026, time.March, 2, 9, 0, 0, 0, time.UTC)

// fakeClock is a retention case's clock: it moves only when the case moves it.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = t
}

type retEnv struct {
	s     logstore.LogStore
	reap  Reaper
	clock *fakeClock
	slack time.Duration
}

// at moves the clock to day 0 + d and reaps as of then; it returns what the store still holds.
func (e *retEnv) at(t *testing.T, d time.Duration) int {
	t.Helper()
	now := retDay0.Add(d)
	e.clock.set(now)
	return e.reap(t, now)
}

// lastSafe is the latest offset from an owner's last write at which the room must still be whole.
func (e *retEnv) lastSafe(last time.Duration) time.Duration {
	return last + retention - e.slack - time.Hour
}

type retentionCase struct {
	name string
	fn   func(t *testing.T, e *retEnv)
}

func retentionCases() []retentionCase {
	return []retentionCase{
		{"RetentionLiveRoomLosesNothing", testRetentionLiveRoom},               // R1
		{"RetentionQuietRoomKeepsItsSnapshot", testRetentionQuietRoom},         // R2
		{"RetentionEndedRoomIsGone", testRetentionEndedRoom},                   // R3
		{"RetentionReusedRoomHidesTheOldLifetime", testRetentionReusedRoom},    // R4
		{"RetentionSkewedClockShortensNothing", testRetentionSkewedClock},      // R5
		{"RetentionReapDuringReadIsAllOrNothing", testRetentionReapDuringRead}, // R6
	}
}

func runRetention(t *testing.T, rc *retentionConfig) {
	t.Helper()
	if retention-rc.slack < 8*day {
		t.Fatalf("WithRetention: slack %v leaves %v of a %v retention; the cases need at least 8 days",
			rc.slack, retention-rc.slack, retention)
	}
	for _, c := range retentionCases() {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			clock := &fakeClock{now: retDay0}
			s, reap := rc.factory(t, clock.Now, retention)
			c.fn(t, &retEnv{s: s, reap: reap, clock: clock, slack: rc.slack})
		})
	}
}

func days(n int) time.Duration { return time.Duration(n) * day }

func mustAppendRet(t *testing.T, s logstore.LogStore, room string, ev *aetherv1.Event, epoch uint64, when string) {
	t.Helper()
	if err := appendAt(ctxT(t), s, room, ev.GetRoomSeq(), epoch, ev); err != nil {
		t.Fatalf("%s: Append(%q, seq %d, epoch %d): %v", when, room, ev.GetRoomSeq(), epoch, err)
	}
}

func mustWriteSnapRet(t *testing.T, s logstore.LogStore, room string, seq, epoch uint64, data []byte) {
	t.Helper()
	if err := writeSnapAt(ctxT(t), s, room, seq, epoch, data); err != nil {
		t.Fatalf("WriteSnapshot(%q, seq %d, epoch %d): %v", room, seq, epoch, err)
	}
}

// assertWhole checks the room is exactly as written: its head, its floor, every event above the
// floor, and its newest snapshot (none if snap is nil).
func assertWhole(t *testing.T, s logstore.LogStore, room string, log []*aetherv1.Event, floor, snapSeq uint64, snap []byte, when string) {
	t.Helper()
	ctx := ctxT(t)
	if h, err := s.Head(ctx, room); err != nil || h != uint64(len(log)) {
		t.Fatalf("%s: Head(%q) = %d, %v; want %d", when, room, h, err, len(log))
	}
	if f, err := s.Floor(ctx, room); err != nil || f != floor {
		t.Fatalf("%s: Floor(%q) = %d, %v; want %d", when, room, f, err, floor)
	}
	got, err := s.Read(ctx, room, floor)
	if err != nil {
		t.Fatalf("%s: Read(%q, floor %d): %v; a live room must lose no event above its floor", when, room, floor, err)
	}
	want := log[floor:]
	if len(got) != len(want) {
		t.Fatalf("%s: Read(%q, floor %d) = %d events, want %d", when, room, floor, len(got), len(want))
	}
	for i := range want {
		if !proto.Equal(got[i], want[i]) {
			t.Fatalf("%s: Read(%q, %d)[%d] = seq %d, want seq %d as appended", when, room, floor, i, got[i].GetRoomSeq(), want[i].GetRoomSeq())
		}
	}
	data, seq, ok, err := s.ReadSnapshot(ctx, room)
	switch {
	case err != nil:
		t.Fatalf("%s: ReadSnapshot(%q): %v", when, room, err)
	case snap == nil && ok:
		t.Fatalf("%s: ReadSnapshot(%q) = @%d, want none", when, room, seq)
	case snap != nil && (!ok || seq != snapSeq || !bytes.Equal(data, snap)):
		t.Fatalf("%s: ReadSnapshot(%q) = @%d (ok %v, %d bytes), want @%d (%d bytes): a live room keeps its newest snapshot",
			when, room, seq, ok, len(data), snapSeq, len(snap))
	}
}

// assertGone checks the room reads as never written.
func assertGone(t *testing.T, s logstore.LogStore, room, when string) {
	t.Helper()
	ctx := ctxT(t)
	if h, err := s.Head(ctx, room); err != nil || h != 0 {
		t.Fatalf("%s: Head(%q) = %d, %v; want 0, the room gone", when, room, h, err)
	}
	if f, err := s.Floor(ctx, room); err != nil || f != 0 {
		t.Fatalf("%s: Floor(%q) = %d, %v; want 0, the room gone", when, room, f, err)
	}
	if got, err := s.Read(ctx, room, 0); err != nil || len(got) != 0 {
		t.Fatalf("%s: Read(%q, 0) = %d events, %v; want none, the room gone", when, room, len(got), err)
	}
	if _, seq, ok, err := s.ReadSnapshot(ctx, room); err != nil || ok {
		t.Fatalf("%s: ReadSnapshot(%q) = @%d (ok %v), %v; want none, the room gone", when, room, seq, ok, err)
	}
	if _, seq, ok, err := s.ReadSnapshotBefore(ctx, room, math.MaxUint64); err != nil || ok {
		t.Fatalf("%s: ReadSnapshotBefore(%q, max) = @%d (ok %v), %v; want none, the room gone", when, room, seq, ok, err)
	}
}

func assertNothingLeft(t *testing.T, left int, when string) {
	t.Helper()
	if left != 0 {
		t.Fatalf("%s: the store still holds %d items after the reap; every item must expire by then", when, left)
	}
}

// R1: a room written every day for 40 days, with a snapshot → prune → compact every 4 days,
// loses nothing above its floor and always has its newest snapshot. Once it ends it is whole until
// the slack and gone, with nothing left, a retention after its last write.
func testRetentionLiveRoom(t *testing.T, e *retEnv) {
	const room, epoch = "live", 1
	var log []*aetherv1.Event
	var floor, snapSeq uint64
	var snap []byte
	for d := range 41 {
		when := fmt.Sprintf("day %d", d)
		e.at(t, days(d))
		assertWhole(t, e.s, room, log, floor, snapSeq, snap, when)
		for range 3 {
			ev := Event(room, uint64(len(log))+1, "w")
			mustAppendRet(t, e.s, room, ev, epoch, when)
			log = append(log, ev)
		}
		if d%4 == 0 {
			snapSeq = uint64(len(log))
			snap = snapBlob(room, snapSeq)
			mustWriteSnapRet(t, e.s, room, snapSeq, epoch, snap)
			kept := mustPruneAt(t, e.s, room, 2, epoch)
			floor = kept[len(kept)-1] // the owner compacts only below the oldest snapshot it keeps
			mustCompactAt(t, e.s, room, floor, epoch)
		}
	}
	last := days(40)
	e.at(t, e.lastSafe(last))
	assertWhole(t, e.s, room, log, floor, snapSeq, snap, "ended, just inside the retention")
	assertNothingLeft(t, e.at(t, last+retention), "a retention after the last write")
	assertGone(t, e.s, room, "a retention after the last write")
}

// R2: a quiet room compacted to a snapshot on day 0 and then written about once a week keeps that
// snapshot readable to day 40, every part of it: a store that refreshes only the events loses it.
func testRetentionQuietRoom(t *testing.T, e *retEnv) {
	const room, epoch = "quiet", 1
	e.at(t, 0)
	var log []*aetherv1.Event
	for seq := uint64(1); seq <= 5; seq++ {
		ev := Event(room, seq, "w")
		mustAppendRet(t, e.s, room, ev, epoch, "day 0")
		log = append(log, ev)
	}
	snap := noise(201, 600<<10) // over one DynamoDB item: a store that splits it refreshes every part
	mustWriteSnapRet(t, e.s, room, 5, epoch, snap)
	mustPruneAt(t, e.s, room, 1, epoch)
	mustCompactAt(t, e.s, room, 5, epoch)
	writes := map[int]bool{3: true, 7: true, 14: true, 21: true, 28: true, 35: true}
	for d := 1; d <= 40; d++ {
		when := fmt.Sprintf("day %d", d)
		e.at(t, days(d))
		assertWhole(t, e.s, room, log, 5, 5, snap, when)
		if writes[d] {
			ev := Event(room, uint64(len(log))+1, "w")
			mustAppendRet(t, e.s, room, ev, epoch, when)
			log = append(log, ev)
		}
	}
}

// R3: an ended room is whole until the slack and fully gone, with nothing left in the store, a
// retention after the last write that stored something in it. An Append and a WriteSnapshot refresh the
// room. (A late WriteSnapshot below the newest must still refresh the newest.) The others do not, so that
// a room that is only opened, or tidied up, does not stay.
func testRetentionEndedRoom(t *testing.T, e *retEnv) {
	type state struct {
		log     []*aetherv1.Event
		floor   uint64
		snapSeq uint64
		snap    []byte
	}
	lastWrites := []struct {
		kind  string
		keeps bool
		write func(room string, st *state)
	}{
		{"Append", true, func(room string, st *state) {
			ev := Event(room, 9, "w")
			mustAppendRet(t, e.s, room, ev, 1, "day 2")
			st.log = append(st.log, ev)
		}},
		{"Fence", false, func(room string, _ *state) { mustFence(t, e.s, room, 2) }},
		{"WriteSnapshot", true, func(room string, _ *state) { mustWriteSnapRet(t, e.s, room, 7, 1, snapBlob(room, 7)) }},
		{"PruneSnapshots", false, func(room string, _ *state) { mustPruneAt(t, e.s, room, 1, 1) }},
		{"Compact", false, func(room string, st *state) { mustCompactAt(t, e.s, room, 8, 1); st.floor = 8 }},
	}
	states := make([]state, len(lastWrites))
	e.at(t, 0)
	for i, lw := range lastWrites {
		room := "ended-" + lw.kind
		st := &states[i]
		for seq := uint64(1); seq <= 8; seq++ {
			ev := Event(room, seq, "w")
			mustAppendRet(t, e.s, room, ev, 1, "day 0")
			st.log = append(st.log, ev)
		}
		st.snapSeq, st.snap = 8, noise(300+uint64(i), 600<<10) // over one DynamoDB item: in parts
		mustWriteSnapRet(t, e.s, room, 2, 1, snapBlob(room, 2))
		mustWriteSnapRet(t, e.s, room, 6, 1, snapBlob(room, 6))
		mustWriteSnapRet(t, e.s, room, 8, 1, st.snap)
		mustPruneAt(t, e.s, room, 2, 1)
		mustCompactAt(t, e.s, room, 6, 1)
		st.floor = 6
	}
	last := days(2)
	e.at(t, last)
	for i, lw := range lastWrites {
		lw.write("ended-"+lw.kind, &states[i])
	}
	for _, until := range []time.Duration{0, last} {
		e.at(t, e.lastSafe(until))
		for i, lw := range lastWrites {
			if st := states[i]; lw.keeps || until == 0 {
				assertWhole(t, e.s, "ended-"+lw.kind, st.log, st.floor, st.snapSeq, st.snap,
					fmt.Sprintf("last write a %s, just inside the retention of day %v", lw.kind, until/day))
			}
		}
	}
	e.at(t, retention)
	for _, lw := range lastWrites {
		if !lw.keeps {
			assertGone(t, e.s, "ended-"+lw.kind, "a retention after the last Append and WriteSnapshot")
		}
	}
	assertNothingLeft(t, e.at(t, last+retention), "a retention after the last write")
	for _, lw := range lastWrites {
		assertGone(t, e.s, "ended-"+lw.kind, "a retention after the last write")
	}
}

// R4: a room id reused after its META expired, before anything was reaped. The old lifetime is
// invisible to every read and every check: a stale snapshot is no cover and never returned, a
// prune neither counts nor keeps one, and Read shows only the new events.
func testRetentionReusedRoom(t *testing.T, e *retEnv) {
	const room = "reused"
	ctx := ctxT(t)
	e.at(t, 0)
	for seq := uint64(1); seq <= 20; seq++ {
		mustAppendRet(t, e.s, room, Event(room, seq, "old"), 5, "old lifetime")
	}
	for _, seq := range []uint64{3, 10, 20} {
		mustWriteSnapRet(t, e.s, room, seq, 5, snapBlob("old", seq))
	}
	mustCompactAt(t, e.s, room, 10, 5)

	// Past the old lifetime's expiry, and nothing reaped: its items may all still be stored.
	gone := retention + time.Hour
	e.clock.set(retDay0.Add(gone))
	assertGone(t, e.s, room, "expired, not reaped")

	// The old owner finds an empty room: its writes are refused as they would be at head 0.
	if err := appendAt(ctx, e.s, room, 21, 5, Event(room, 21, "old")); !errors.Is(err, logstore.ErrConflict) {
		t.Fatalf("old owner's Append(21) after expiry: err = %v, want ErrConflict (head 0)", err)
	}
	wantIs(t, writeSnapAt(ctx, e.s, room, 20, 5, snapBlob("old", 20)), logstore.ErrInvalidArgument,
		"old owner's WriteSnapshot(20) after expiry (above head 0)")

	// A new owner starts a new lifetime.
	mustFence(t, e.s, room, 7)
	wantIs(t, e.s.Compact(ctx, room, 10, 7), logstore.ErrNotCovered, "Compact(10) over stale snapshots only")
	wantIs(t, e.s.Compact(ctx, room, 0, 7), logstore.ErrNotCovered, "Compact(0) with no snapshot in this lifetime")
	if kept := mustPruneAt(t, e.s, room, 1, 7); len(kept) != 0 {
		t.Fatalf("PruneSnapshots(keep 1) in the new lifetime kept %v, want none: stale snapshots are not kept", kept)
	}
	var log []*aetherv1.Event
	for seq := uint64(1); seq <= 12; seq++ {
		ev := Event(room, seq, "new")
		mustAppendRet(t, e.s, room, ev, 7, "new lifetime")
		log = append(log, ev)
	}
	assertLog(t, e.s, room, log) // nothing stale: no old event 1..12, none above the new head
	assertWhole(t, e.s, room, log, 0, 0, nil, "new lifetime, no snapshot yet")

	fresh := []byte("new@5")
	mustWriteSnapRet(t, e.s, room, 5, 7, fresh)
	if _, seq, ok, err := e.s.ReadSnapshotBefore(ctx, room, 5); err != nil || ok {
		t.Fatalf("ReadSnapshotBefore(5) = @%d (ok %v), %v; want none: stale @3 is not this lifetime's", seq, ok, err)
	}
	if kept := mustPruneAt(t, e.s, room, 1, 7); len(kept) != 1 || kept[0] != 5 {
		t.Fatalf("PruneSnapshots(keep 1) kept %v, want [5]", kept)
	}
	if seqs, _ := walkSnapshots(t, e.s, room); len(seqs) != 1 || seqs[0] != 5 {
		t.Fatalf("snapshots = %v, want [5]", seqs)
	}
	wantIs(t, e.s.Compact(ctx, room, 10, 7), logstore.ErrNotCovered, "Compact(10) above this lifetime's newest snapshot")
	mustCompactAt(t, e.s, room, 5, 7)
	got, err := e.s.Read(ctx, room, 4)
	wantTooOldOrWhole(t, got, err, log[4:], "Read(4) below the new floor")

	// The new lifetime appends over seqs the old one used.
	for seq := uint64(13); seq <= 14; seq++ {
		ev := Event(room, seq, "new")
		mustAppendRet(t, e.s, room, ev, 7, "new lifetime")
		log = append(log, ev)
	}
	assertWhole(t, e.s, room, log, 5, 5, fresh, "new lifetime, compacted")
	wantIs(t, appendAt(ctx, e.s, room, 15, 5, Event(room, 15, "old")), logstore.ErrFenced, "old owner's Append after the new owner's Fence")

	assertNothingLeft(t, e.at(t, gone+retention), "a retention after the new lifetime's last write")
	assertGone(t, e.s, room, "both lifetimes expired")
}

// R5: an owner whose clock is behind by more than the slack shortens no expiry: not META's, not
// any event's above the floor, not the newest snapshot's. Its writes here create no item (a
// skewed writer's own new items carry its own clock).
func testRetentionSkewedClock(t *testing.T, e *retEnv) {
	const room = "skewed"
	e.at(t, 0)
	var log []*aetherv1.Event
	for seq := uint64(1); seq <= 6; seq++ {
		ev := Event(room, seq, "w")
		mustAppendRet(t, e.s, room, ev, 1, "day 0")
		log = append(log, ev)
	}
	snap := noise(401, 500<<10)
	mustWriteSnapRet(t, e.s, room, 3, 1, snapBlob(room, 3))
	mustWriteSnapRet(t, e.s, room, 6, 1, snap)
	mustCompactAt(t, e.s, room, 3, 1)

	// A day later a new owner takes over on a node whose clock is far behind.
	e.at(t, day)
	e.clock.set(retDay0.Add(day - e.slack - 3*day))
	mustFence(t, e.s, room, 2)
	if kept := mustPruneAt(t, e.s, room, 2, 2); len(kept) != 2 {
		t.Fatalf("PruneSnapshots(keep 2) kept %v, want [6 3]", kept)
	}
	mustCompactAt(t, e.s, room, 3, 2) // the floor never falls: a no-op but the epoch

	e.at(t, e.lastSafe(0))
	assertWhole(t, e.s, room, log, 3, 6, snap, "after skewed writes, just inside day 0's retention")
	assertNothingLeft(t, e.at(t, retention), "a retention after the last true-clock write")
	assertGone(t, e.s, room, "a retention after the last true-clock write")
}

// R6: the reaper deletes a whole room while Reads run. Each Read returns ErrTooOld, nothing or
// ErrCursorAhead (the room already gone), or every event above its cursor: never a short run or one with a gap.
func testRetentionReapDuringRead(t *testing.T, e *retEnv) {
	const room, n = "reaped", 48
	e.at(t, 0)
	var log []*aetherv1.Event
	for seq := uint64(1); seq <= n; seq++ {
		ev := Event(room, seq, "w")
		ev.GetBody().GetKvSet().Value = noise(500+seq, 24<<10) // over 1 MiB in all: a paged Query
		mustAppendRet(t, e.s, room, ev, 1, "day 0")
		log = append(log, ev)
	}
	// To the store every item is live; the reaper runs a full retention ahead of it, as a TTL deleter
	// does under a store whose clock lags. Whatever it has deleted when a Read looks, the Read is all
	// or nothing.
	e.clock.set(retDay0.Add(day))
	var (
		mu    sync.Mutex
		fails []string
		reads int
		wg    sync.WaitGroup
	)
	stop := make(chan struct{})
	ctx := ctxT(t)
	count := func() int {
		mu.Lock()
		defer mu.Unlock()
		return reads
	}
	// waitReads waits until at least n Reads have finished, so some run before the reap and some
	// after it whatever the scheduler does.
	waitReads := func(n int) {
		for deadline := time.Now().Add(10 * time.Second); count() < n; time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("only %d Reads in 10s, want %d", count(), n)
			}
		}
	}
	for _, from := range []uint64{0, n / 2} {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				got, err := e.s.Read(ctx, room, from)
				msg := checkAllOrNothing(log, from, got, err)
				mu.Lock()
				reads++
				if msg != "" && len(fails) < 5 {
					fails = append(fails, msg)
				}
				mu.Unlock()
			}
		})
	}
	waitReads(2)
	left := e.reap(t, retDay0.Add(retention))
	waitReads(count() + 2)
	close(stop)
	wg.Wait()
	for _, f := range fails {
		t.Error(f)
	}
	t.Logf("%d Reads ran across the reap", count())
	assertNothingLeft(t, left, "the reap a retention after day 0")
	e.clock.set(retDay0.Add(retention))
	assertGone(t, e.s, room, "reaped")
}

func checkAllOrNothing(log []*aetherv1.Event, from uint64, got []*aetherv1.Event, err error) string {
	switch {
	case errors.Is(err, logstore.ErrTooOld), errors.Is(err, logstore.ErrCursorAhead) && from > 0:
		return "" // some of it is gone, or all of it, and the cursor is past the head of an empty room
	case err != nil:
		return fmt.Sprintf("Read(%d) during the reap: %v, want ErrTooOld or a whole run", from, err)
	case len(got) == 0:
		return "" // the room had already gone
	}
	want := log[from:]
	if len(got) != len(want) {
		return fmt.Sprintf("Read(%d) during the reap = %d events (seq %d..%d), want all %d or ErrTooOld: a short read",
			from, len(got), got[0].GetRoomSeq(), got[len(got)-1].GetRoomSeq(), len(want))
	}
	for i := range want {
		if !proto.Equal(got[i], want[i]) {
			return fmt.Sprintf("Read(%d) during the reap: [%d] = seq %d, want seq %d", from, i, got[i].GetRoomSeq(), want[i].GetRoomSeq())
		}
	}
	return ""
}
