package roomruntime_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/coord/coordtest"
	"github.com/SamarthParnami/aether/go/internal/fanout"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

// stallingLog parks the first Append of room_seq seq until release is closed — a writer frozen (a GC
// pause, a stalled VM) after it has passed the ownership check and numbered its event, but before
// the write reaches the store.
type stallingLog struct {
	logstore.LogStore
	seq     uint64
	once    atomic.Bool
	arrived chan struct{}
	release chan struct{}
}

func newStallingLog(inner logstore.LogStore, seq uint64) *stallingLog {
	return &stallingLog{LogStore: inner, seq: seq, arrived: make(chan struct{}), release: make(chan struct{})}
}

func (s *stallingLog) Append(ctx context.Context, roomID string, seq, epoch uint64, ev *aetherv1.Event) error {
	if seq == s.seq && s.once.CompareAndSwap(false, true) {
		close(s.arrived)
		<-s.release
	}
	return s.LogStore.Append(ctx, roomID, seq, epoch, ev)
}

// The case fencing exists for. A is past its ownership check with its event numbered 2, and freezes
// before the Append. Its lease lapses; B takes the room over and serves a Join at seq 1 — but writes
// nothing, so seq 2 is still free and the conditional append alone would accept A's write when A
// wakes. B's fence must make the log refuse it: A acked a write B never saw is a confirmed event the
// owner's own view contradicts, and two owners writing one room.
func TestFrozenWriterIsFencedAfterATakeover(t *testing.T) {
	ctx := context.Background()
	mem := logstore.NewMemory()
	co := coord.NewMemory()
	clk := &fakeClock{t: time.Unix(1000, 0)}
	stall := newStallingLog(mem, 2)
	node := func(id string, log logstore.LogStore) *roomruntime.Runtime {
		return roomruntime.New(log, fanout.NewMemory(),
			roomruntime.WithNodeID(id), roomruntime.WithAddr(id+".example:7001"),
			roomruntime.WithCoordinator(co), roomruntime.WithClock(clk.now),
			roomruntime.WithLeaseTTL(testTTL))
	}
	a, b := node("A", stall), node("B", mem)

	mustCommit(t, a, "room", "x", 1) // seq 1, under A's token 1
	frozen := make(chan error, 1)
	go func() {
		_, _, err := a.Commit(ctx, "room", "x", 2, kvBody("k", "frozen"))
		frozen <- err
	}()
	<-stall.arrived // A is frozen between its ownership check and its Append of seq 2

	clk.advance(testTTL + time.Second) // A's lease lapses while it is frozen
	joined, err := b.Join(ctx, "room")
	if err != nil {
		t.Fatalf("B join after A's lease lapsed: %v", err)
	}
	if joined.GetCurrentSeq() != 1 {
		t.Fatalf("B joined at seq %d, want 1", joined.GetCurrentSeq())
	}
	if l, ok, _ := co.Current(ctx, "room", clk.now()); !ok || l.Owner != "B" || l.Token != 2 {
		t.Fatalf("directory after the takeover = %+v (held=%v), want B with token 2", l, ok)
	}

	close(stall.release) // A wakes and sends its Append of seq 2 at epoch 1
	err = <-frozen
	if !errors.Is(err, logstore.ErrFenced) || !errors.Is(err, roomruntime.ErrNotOwner) {
		t.Fatalf("A's write after the takeover = %v, want it refused as ErrFenced and reported as "+
			"ErrNotOwner (re-resolve and retry; never an ack)", err)
	}
	if head, _ := mem.Head(ctx, "room"); head != 1 {
		t.Fatalf("log head = %d after the fenced write, want 1 — A's write landed", head)
	}

	// A ended its term: it serves and renews nothing for the room, so the directory stops sending
	// requests there.
	if a.HoldsLease("room") || len(a.LeaseRecords()) != 0 || len(a.MaterializedRooms()) != 0 {
		t.Fatalf("deposed A still holds=%v records=%v rooms=%v", a.HoldsLease("room"), a.LeaseRecords(),
			a.MaterializedRooms())
	}

	// The gateway's retry of A's commit lands once, at B, at the seq A tried.
	ev, applied, err := b.Commit(ctx, "room", "x", 2, kvBody("k", "frozen"))
	if err != nil || !applied || ev.GetRoomSeq() != 2 {
		t.Fatalf("retry at B: ev=%v applied=%v err=%v, want applied at seq 2", ev, applied, err)
	}
	epochs, err := mem.ReadWithEpochs(ctx, "room", 0)
	if err != nil || len(epochs) != 2 || epochs[0].Epoch != 1 || epochs[1].Epoch != 2 {
		t.Fatalf("log epochs = %+v (err %v), want seq 1 at epoch 1 and seq 2 at epoch 2", epochs, err)
	}
}

// A node that takes a room again under a new token must not serve the copy it materialized in an
// earlier term: owners in between may have written. It rebuilds from the log after its fence.
func TestANewTermRebuildsFromTheLogNotAStaleCopy(t *testing.T) {
	ctx := context.Background()
	c := newCluster(coord.NewMemory())
	a, b := c.node("A"), c.node("B")

	mustCommit(t, a, "room", "x", 1) // A materializes the room at seq 1
	c.clk.advance(testTTL + time.Second)
	mustCommit(t, b, "room", "y", 1) // B takes over: seqs 2 and 3
	mustCommit(t, b, "room", "y", 2)
	c.clk.advance(testTTL + time.Second)

	joined, err := a.Join(ctx, "room") // A again, under token 3
	if err != nil {
		t.Fatalf("A join after B's lease lapsed: %v", err)
	}
	if joined.GetCurrentSeq() != 3 {
		t.Fatalf("A rejoined at seq %d, want 3 — it served the copy from its earlier term", joined.GetCurrentSeq())
	}
	if got := a.FencedEpoch("room"); got != 3 {
		t.Fatalf("A serves under fenced epoch %d, want 3", got)
	}
	mustCommit(t, a, "room", "x", 2) // and writes at the right seq, no conflict
}

// flakyFenceLog fails Fence while failing is set — the store not answering.
type flakyFenceLog struct {
	logstore.LogStore
	failing atomic.Bool
	fences  atomic.Int64
}

var errLogStore = errors.New("log store unreachable")

func (f *flakyFenceLog) Fence(ctx context.Context, roomID string, epoch uint64) error {
	f.fences.Add(1)
	if f.failing.Load() {
		return errLogStore
	}
	return f.LogStore.Fence(ctx, roomID, epoch)
}

// Nothing is served under a term whose fence did not land — including by the fast path that answers
// from a fresh lease without asking the coordinator. Once the store answers, the next request fences
// and serves; and the fence is once per term, not per request.
func TestNothingIsServedUntilTheTermsFenceLands(t *testing.T) {
	ctx := context.Background()
	log := &flakyFenceLog{LogStore: logstore.NewMemory()}
	clk := &fakeClock{t: time.Unix(1000, 0)}
	a := roomruntime.New(log, fanout.NewMemory(), roomruntime.WithClock(clk.now), roomruntime.WithLeaseTTL(testTTL),
		roomruntime.WithManualRenewal())

	log.failing.Store(true)
	for i := range 3 { // the claim lands; the lease is fresh; still nothing is served
		// The fence's outcome is unknown, so it reads as the log being unavailable (UNAVAILABLE on the
		// wire: retry), whatever the adapter returned, and still carries the store's own error.
		if _, err := a.Join(ctx, "room"); !errors.Is(err, errLogStore) || !errors.Is(err, logstore.ErrUnavailable) {
			t.Fatalf("join %d with the fence failing = %v, want the store error as ErrUnavailable", i, err)
		}
		if err := a.Broadcast(ctx, "room", "x", cursor(1)); !errors.Is(err, errLogStore) || !errors.Is(err, logstore.ErrUnavailable) {
			t.Fatalf("broadcast %d with the fence failing = %v, want the store error as ErrUnavailable", i, err)
		}
	}
	if !a.HoldsLease("room") {
		t.Fatal("A gave up a lease it holds because the log did not answer")
	}

	log.failing.Store(false)
	clk.advance(testTTL / 6) // the longest the room waits before it asks the log again (pause.go)
	mustCommit(t, a, "room", "x", 1)
	before := log.fences.Load()
	for i := range 5 {
		mustCommit(t, a, "room", "x", uint64(i+2))
	}
	if got := log.fences.Load(); got != before {
		t.Fatalf("fences = %d after 5 more commits in the same term, want %d — one per term", got, before)
	}
}

// The other way a term ends at the log: the coordinator grants a token the log is already past (a
// token regression, e.g. a lease table restored from a backup). The node must refuse to serve, and
// hand the lease back so the directory does not keep naming it.
func TestALeaseBelowTheLogsEpochIsNeverServed(t *testing.T) {
	ctx := context.Background()
	mem := logstore.NewMemory()
	if err := mem.Fence(ctx, "room", 7); err != nil {
		t.Fatal(err)
	}
	co := &countingCoord{Coordinator: coord.NewMemory()}
	c := &cluster{log: &countingLog{LogStore: mem}, co: co, clk: &fakeClock{t: time.Unix(1000, 0)}}
	a := c.node("A")

	_, _, err := a.Commit(ctx, "room", "x", 1, kvBody("k", "v"))
	if !errors.Is(err, roomruntime.ErrNotOwner) || !errors.Is(err, logstore.ErrFenced) {
		t.Fatalf("commit under token 1 on a log fenced at 7 = %v, want ErrNotOwner + ErrFenced", err)
	}
	if got := c.owner(t, "room"); got != "" {
		t.Fatalf("directory still names %q — the refused lease was not released", got)
	}
	if co.releases.Load() != 1 || len(a.LeaseRecords()) != 0 {
		t.Fatalf("releases=%d records=%v, want one release and no record", co.releases.Load(), a.LeaseRecords())
	}
	if head, _ := mem.Head(ctx, "room"); head != 0 {
		t.Fatalf("log head = %d, want 0", head)
	}
}

// Clocks that disagree BEYOND the skew SLO (defaultLeaseTTL: safety on the lease alone holds only
// while skew < TTL/2, here 3s): A runs 4s slow, so when B (on time) finds A's lease expired and takes
// the room — with a Join, writing nothing — A still sees more than half its lease left and answers
// from memory without asking the coordinator. Both believe they own the room. A's write must be
// refused by the log, not by the lease. (Within the SLO, roomruntime's
// TestClockSkewBelowHalfTheLeaseStillReachesTheStore shows the lease alone is enough.)
func TestASlowClockedBelieverIsFenced(t *testing.T) {
	ctx := context.Background()
	mem := logstore.NewMemory()
	co := coord.NewMemory()
	clk := &fakeClock{t: time.Unix(1000, 0)}
	slow := func() time.Time { return clk.now().Add(-4 * time.Second) }
	node := func(id string, now func() time.Time) *roomruntime.Runtime {
		return roomruntime.New(mem, fanout.NewMemory(),
			roomruntime.WithNodeID(id), roomruntime.WithAddr(id+".example:7001"),
			roomruntime.WithCoordinator(co), roomruntime.WithClock(now), roomruntime.WithLeaseTTL(6*time.Second))
	}
	a, b := node("A", slow), node("B", clk.now)

	mustCommit(t, a, "room", "x", 1) // A's lease: until A-time +6s, which is real +2s
	clk.advance(2 * time.Second)     // real +2s: expired for B; A-time is only -2s, 4s left
	if _, err := b.Join(ctx, "room"); err != nil {
		t.Fatalf("B join once the lease has lapsed by its clock: %v", err)
	}
	if !a.HoldsLease("room") || !b.HoldsLease("room") {
		t.Fatalf("want both to believe they own the room: A=%v B=%v", a.HoldsLease("room"), b.HoldsLease("room"))
	}
	events := startReader(ctx, t, a, "room") // a reader the stale believer is still serving

	_, _, err := a.Commit(ctx, "room", "x", 2, kvBody("k", "v2"))
	if !errors.Is(err, logstore.ErrFenced) || !errors.Is(err, roomruntime.ErrNotOwner) {
		t.Fatalf("the slow believer's write = %v, want ErrFenced reported as ErrNotOwner", err)
	}
	if head, _ := mem.Head(ctx, "room"); head != 1 {
		t.Fatalf("log head = %d, want 1", head)
	}
	if a.HoldsLease("room") {
		t.Fatal("A still believes it owns the room after the log refused it")
	}
	endsWithNotOwner(t, events, "the log refusing A's term") // handed back to re-home at B
}

// A term the log refused stays refused even when handing its lease back fails: the lease is still
// this node's at the coordinator, so the next request re-claims it under the SAME token — and that
// must not count as "already fenced". It has to meet the log's refusal again, and serve nothing.
// The log can refuse the term at either step: at the term's Fence, or at an Append after the
// term's own Fence landed (the log was fenced higher behind its back).
func TestARefusedTermIsNeverServedEvenIfItsReleaseFails(t *testing.T) {
	for _, tc := range []struct {
		name    string
		refused func(t *testing.T, ctx context.Context, mem *logstore.Memory, a *roomruntime.Runtime)
	}{
		{"at the fence", func(t *testing.T, ctx context.Context, mem *logstore.Memory, a *roomruntime.Runtime) {
			if err := mem.Fence(ctx, "room", 7); err != nil {
				t.Fatal(err)
			}
			if _, _, err := a.Commit(ctx, "room", "x", 1, kvBody("k", "v")); !errors.Is(err, logstore.ErrFenced) {
				t.Fatalf("commit on a log fenced above A's token = %v, want ErrFenced", err)
			}
		}},
		{"at an append", func(t *testing.T, ctx context.Context, mem *logstore.Memory, a *roomruntime.Runtime) {
			mustCommit(t, a, "room", "x", 1)
			if got := a.FencedEpoch("room"); got != 1 {
				t.Fatalf("fenced epoch = %d, want 1 — the term's own fence landed", got)
			}
			if err := mem.Fence(ctx, "room", 7); err != nil {
				t.Fatal(err)
			}
			if _, _, err := a.Commit(ctx, "room", "x", 2, kvBody("k", "v2")); !errors.Is(err, logstore.ErrFenced) {
				t.Fatalf("append after the log was fenced above A's token = %v, want ErrFenced", err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			mem := logstore.NewMemory()
			faulty := coordtest.New(coord.NewMemory())
			c := &cluster{log: &countingLog{LogStore: mem}, co: faulty, clk: &fakeClock{t: time.Unix(1000, 0)}}
			a := c.node("A")

			faulty.FailRelease(errStore)
			tc.refused(t, ctx, mem, a)
			if got := c.owner(t, "room"); got != "A" {
				t.Fatalf("directory owner = %q, want A still (its release failed)", got)
			}
			for i := range 3 {
				if _, err := a.Join(ctx, "room"); !errors.Is(err, roomruntime.ErrNotOwner) {
					t.Fatalf("join %d under the refused term = %v, want ErrNotOwner — it was served", i, err)
				}
			}
			faulty.FailRelease(nil)
			if err := a.Shutdown(ctx); err != nil {
				t.Fatalf("Shutdown = %v, want the pending release retried", err)
			}
			if got := c.owner(t, "room"); got != "" {
				t.Fatalf("directory owner after Shutdown = %q, want none", got)
			}
		})
	}
}

// A restarted process must come back as a NEW holder. Its node id is unique per process start (the
// binary suffixes the pod name), so its Claim waits out or follows the old lease and takes a
// strictly higher token, and its first serve fences the log there. The old process — frozen, then
// woken (W16) — still holds the old epoch, and the log refuses it on both write paths.
func TestARestartUnderANewNodeIDFencesTheOldProcess(t *testing.T) {
	for _, tc := range []struct {
		name string
		end  func(t *testing.T, c *cluster, old *roomruntime.Runtime)
	}{
		{"after its lease expired", func(_ *testing.T, c *cluster, _ *roomruntime.Runtime) {
			c.clk.advance(testTTL) // the boundary is exclusive: at expiry the lease is free
		}},
		{"after it released", func(t *testing.T, _ *cluster, old *roomruntime.Runtime) {
			if err := old.Release(context.Background(), "room"); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			mem := logstore.NewMemory()
			c := &cluster{log: &countingLog{LogStore: mem}, co: coord.NewMemory(), clk: &fakeClock{t: time.Unix(1000, 0)}}
			old := c.node("pod-a.start-1")
			mustCommit(t, old, "room", "x", 1)
			oldEpoch := old.FencedEpoch("room")

			tc.end(t, c, old)
			restarted := c.node("pod-a.start-2")
			mustCommit(t, restarted, "room", "x", 2)
			if got := restarted.FencedEpoch("room"); got <= oldEpoch {
				t.Fatalf("restarted process serves at epoch %d, want above the old process's %d", got, oldEpoch)
			}

			// The old process wakes and writes at the epoch it was granted.
			ev := &aetherv1.Event{RoomId: "room", RoomSeq: 3}
			if err := mem.Append(ctx, "room", 3, oldEpoch, ev); !errors.Is(err, logstore.ErrFenced) {
				t.Fatalf("old process's Append at epoch %d = %v, want ErrFenced", oldEpoch, err)
			}
			if err := mem.WriteSnapshot(ctx, "room", 2, oldEpoch, []byte("stale")); !errors.Is(err, logstore.ErrFenced) {
				t.Fatalf("old process's WriteSnapshot at epoch %d = %v, want ErrFenced", oldEpoch, err)
			}
		})
	}
}

// Why the id must be unique per process start: a process that restarts with the SAME node id inside
// the TTL re-claims its predecessor's live lease, and a holder's re-claim keeps the token. Both
// processes then write at one epoch, and the log cannot tell them apart. This pins the hazard the
// coord and runtime docs describe; if a same-holder re-claim ever bumps the token, revisit both.
func TestReusingANodeIDAcrossRestartsCannotBeFenced(t *testing.T) {
	ctx := context.Background()
	mem := logstore.NewMemory()
	c := &cluster{log: &countingLog{LogStore: mem}, co: coord.NewMemory(), clk: &fakeClock{t: time.Unix(1000, 0)}}
	old := c.node("pod-a")
	mustCommit(t, old, "room", "x", 1)
	oldEpoch := old.FencedEpoch("room")

	c.clk.advance(time.Second) // a fast restart, well inside the TTL
	restarted := c.node("pod-a")
	mustCommit(t, restarted, "room", "x", 2)
	if got := restarted.FencedEpoch("room"); got != oldEpoch {
		t.Fatalf("same-id restart serves at epoch %d, want the predecessor's %d (a holder's re-claim keeps the token)", got, oldEpoch)
	}
	ev := &aetherv1.Event{RoomId: "room", RoomSeq: 3}
	if err := mem.Append(ctx, "room", 3, oldEpoch, ev); err != nil {
		t.Fatalf("predecessor's Append at the shared epoch = %v; the log accepts it — that is the hazard", err)
	}
}
