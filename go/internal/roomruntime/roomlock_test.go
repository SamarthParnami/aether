package roomruntime_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/fanout"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

// The tests here run in a synctest bubble: time is fake, a store that takes 300 ms takes none of the
// machine's, and synctest.Wait means "everything that can run has run". So "it waited" and "it did
// not wait" are facts, not timeouts.

// gate parks the store calls it is armed for until they are let go.
type gate struct {
	mu   sync.Mutex
	hold map[string]chan struct{} // "op room" → closed to let the call through
}

func (g *gate) arm(op, room string) (open func()) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.hold == nil {
		g.hold = map[string]chan struct{}{}
	}
	ch := make(chan struct{})
	g.hold[op+" "+room] = ch
	return sync.OnceFunc(func() { close(ch) })
}

// pass parks the call if it is armed. Like a real store client, it gives up when ctx does.
func (g *gate) pass(ctx context.Context, op, room string) error {
	g.mu.Lock()
	ch := g.hold[op+" "+room]
	g.mu.Unlock()
	if ch == nil {
		return ctx.Err()
	}
	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type gatedLog struct {
	logstore.LogStore
	g *gate
}

func (l gatedLog) Append(ctx context.Context, room string, seq, epoch uint64, ev *aetherv1.Event) error {
	if err := l.g.pass(ctx, "append", room); err != nil {
		return err
	}
	return l.LogStore.Append(ctx, room, seq, epoch, ev)
}

func (l gatedLog) Read(ctx context.Context, room string, from uint64) ([]*aetherv1.Event, error) {
	if err := l.g.pass(ctx, "read", room); err != nil {
		return nil, err
	}
	return l.LogStore.Read(ctx, room, from)
}

func (l gatedLog) Fence(ctx context.Context, room string, epoch uint64) error {
	if err := l.g.pass(ctx, "fence", room); err != nil {
		return err
	}
	return l.LogStore.Fence(ctx, room, epoch)
}

// gatedCoord parks Claim before it reaches the store ("claim") or after it has landed there and
// before the answer gets back ("claim-answer").
type gatedCoord struct {
	coord.Coordinator
	g *gate
}

func (c gatedCoord) Claim(
	ctx context.Context, room, owner, addr string, now time.Time, ttl time.Duration,
) (coord.Lease, bool, error) {
	if err := c.g.pass(ctx, "claim", room); err != nil {
		return coord.Lease{}, false, err
	}
	l, ok, err := c.Coordinator.Claim(ctx, room, owner, addr, now, ttl)
	if gerr := c.g.pass(ctx, "claim-answer", room); err == nil && gerr != nil {
		return coord.Lease{}, false, gerr
	}
	return l, ok, err
}

func (c gatedCoord) Renew(
	ctx context.Context, room, owner string, now time.Time, ttl time.Duration,
) (coord.Lease, bool, error) {
	if err := c.g.pass(ctx, "renew", room); err != nil {
		return coord.Lease{}, false, err
	}
	return c.Coordinator.Renew(ctx, room, owner, now, ttl)
}

func (c gatedCoord) Release(ctx context.Context, room, owner string) error {
	if err := c.g.pass(ctx, "release", room); err != nil {
		return err
	}
	return c.Coordinator.Release(ctx, room, owner)
}

// lockRig is one node on the bubble's clock over a gated store.
type lockRig struct {
	*roomruntime.Runtime
	g   *gate
	log *logstore.Memory
	co  coord.Coordinator
}

func newLockRig(opts ...roomruntime.Option) *lockRig {
	return newLockRigOn(coord.NewMemory(), opts...)
}

func newLockRigOn(co coord.Coordinator, opts ...roomruntime.Option) *lockRig {
	g := &gate{}
	mem := logstore.NewMemory()
	opts = append([]roomruntime.Option{
		roomruntime.WithNodeID("A"), roomruntime.WithAddr("a.example:7001"),
		roomruntime.WithCoordinator(gatedCoord{co, g}), roomruntime.WithLeaseTTL(testTTL),
		roomruntime.WithManualRenewal(),
	}, opts...)
	return &lockRig{
		Runtime: roomruntime.New(gatedLog{mem, g}, fanout.NewMemory(), opts...), g: g, log: mem, co: co,
	}
}

func (n *lockRig) owner(t *testing.T, room string) string {
	t.Helper()
	l, ok, err := n.co.Current(context.Background(), room, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		return ""
	}
	return l.Owner
}

// async runs f in the bubble and returns where its error lands.
func async(f func() error) <-chan error {
	done := make(chan error, 1)
	go func() { done <- f() }()
	return done
}

func commitErr(ctx context.Context, rt *roomruntime.Runtime, room, client string, seq uint64) error {
	_, _, err := rt.Commit(ctx, room, client, seq, kvBody("k", fmt.Sprint(seq)))
	return err
}

// settled fails the test unless the call has returned by the time nothing in the bubble can move.
func settled(t *testing.T, what string, done <-chan error) error {
	t.Helper()
	synctest.Wait()
	select {
	case err := <-done:
		return err
	default:
		t.Fatalf("%s is still waiting", what)
		return nil
	}
}

func parked(t *testing.T, what string, done <-chan error) {
	t.Helper()
	synctest.Wait()
	select {
	case err := <-done:
		t.Fatalf("%s returned (%v), want it parked", what, err)
	default:
	}
}

var bg = context.Background()

// TestASlowStoreCallInOneRoomStallsNoOther is what the lock per room is for. Whatever store call one
// room is stuck in, every kind of request on another room goes through meanwhile.
func TestASlowStoreCallInOneRoomStallsNoOther(t *testing.T) {
	commit := func(n *lockRig) error { return commitErr(bg, n.Runtime, "slow", "x", 1) }
	for _, tc := range []struct {
		op    string
		setup func(t *testing.T, n *lockRig)
		stuck func(n *lockRig) error
	}{
		{op: "claim", stuck: commit},
		{op: "fence", stuck: commit},
		{op: "read", stuck: commit},
		{op: "append", stuck: commit},
		{
			op:    "release",
			setup: func(t *testing.T, n *lockRig) { mustCommit(t, n.Runtime, "slow", "w", 1) },
			stuck: func(n *lockRig) error { return n.Release(bg, "slow") },
		},
	} {
		t.Run(tc.op, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				n := newLockRig()
				if tc.setup != nil {
					tc.setup(t, n)
				}
				open := n.g.arm(tc.op, "slow")
				stuck := async(func() error { return tc.stuck(n) })
				parked(t, "the slow room's call", stuck)

				for _, req := range []struct {
					name string
					f    func() error
				}{
					{"a commit that takes a new room", func() error { return commitErr(bg, n.Runtime, "other", "y", 1) }},
					{"a commit on a room it holds", func() error { return commitErr(bg, n.Runtime, "other", "y", 2) }},
					{"a join", func() error { _, err := n.Join(bg, "other"); return err }},
					{"a broadcast", func() error { return n.Broadcast(bg, "other", "y", &aetherv1.EphemeralBody{}) }},
					{"a stream open", func() error {
						_, done, err := n.OpenStream(bg, "other")
						if err == nil {
							done()
						}
						return err
					}},
					{"a renewal pass", func() error { n.RenewOwned(bg); return nil }},
					{"a release", func() error { return n.Release(bg, "other") }},
				} {
					if err := settled(t, req.name+" in another room", async(req.f)); err != nil {
						t.Fatalf("%s in another room: %v", req.name, err)
					}
				}

				parked(t, "the slow room's call", stuck)
				open()
				if err := settled(t, "the slow room's call, let go", stuck); err != nil {
					t.Fatalf("the slow room's call, let go: %v", err)
				}
				if got := n.RoomLocks(); got != 0 {
					t.Fatalf("%d room locks left with nothing in flight", got)
				}
			})
		})
	}
}

// TestManyRoomsCommitSideBySideOnASlowStore is the throughput half (W11: DynamoDB at +300 ms). Under
// one lock per node, 20 rooms shared one append at a time: 200 appends in a minute, 10 a room. Each
// room now has its own.
func TestManyRoomsCommitSideBySideOnASlowStore(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const rooms, perRoom, latency = 20, 100, 300 * time.Millisecond
		mem := logstore.NewMemory()
		rt := roomruntime.New(slowLog{mem, latency}, fanout.NewMemory(), roomruntime.WithLeaseTTL(testTTL))
		start := time.Now()
		var wg sync.WaitGroup
		for i := range rooms {
			wg.Go(func() {
				for seq := range uint64(perRoom) {
					if err := commitErr(bg, rt, fmt.Sprint("room-", i), "x", seq+1); err != nil {
						t.Errorf("room-%d commit %d: %v", i, seq+1, err)
						return
					}
				}
			})
		}
		wg.Wait()
		// One fence and one read when a room is taken, then an append per commit.
		if took, want := time.Since(start), (perRoom+2)*latency; took != want {
			t.Fatalf("%d rooms × %d commits took %v, want %v: the time one room needs on its own",
				rooms, perRoom, took, want)
		}
	})
}

// slowLog takes d for every call.
type slowLog struct {
	logstore.LogStore
	d time.Duration
}

func (l slowLog) wait(ctx context.Context) error {
	select {
	case <-time.After(l.d):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (l slowLog) Append(ctx context.Context, room string, seq, epoch uint64, ev *aetherv1.Event) error {
	if err := l.wait(ctx); err != nil {
		return err
	}
	return l.LogStore.Append(ctx, room, seq, epoch, ev)
}

func (l slowLog) Read(ctx context.Context, room string, from uint64) ([]*aetherv1.Event, error) {
	if err := l.wait(ctx); err != nil {
		return nil, err
	}
	return l.LogStore.Read(ctx, room, from)
}

func (l slowLog) Fence(ctx context.Context, room string, epoch uint64) error {
	if err := l.wait(ctx); err != nil {
		return err
	}
	return l.LogStore.Fence(ctx, room, epoch)
}

// TestOneRoomIsStillOneWriterAtATime: many clients commit into the same room, re-sending each commit
// once, while others join and renewal passes run. Every commit is in the log exactly once, in order,
// with no append ever refused, and every Join is a state some prefix of the log produced.
func TestOneRoomIsStillOneWriterAtATime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const clients, perClient = 8, 40
		mem := logstore.NewMemory()
		rt := roomruntime.New(slowLog{mem, time.Millisecond}, fanout.NewMemory(),
			roomruntime.WithLeaseTTL(testTTL), roomruntime.WithManualRenewal())
		_, closeStream, err := rt.OpenStream(bg, "room")
		if err != nil {
			t.Fatal(err)
		}
		defer closeStream()

		var wg sync.WaitGroup
		for i := range clients {
			client := fmt.Sprint("client-", i)
			wg.Go(func() {
				for seq := range uint64(perClient) {
					for range 2 { // the second is a duplicate: dedup drops it
						if err := commitErr(bg, rt, "room", client, seq+1); err != nil {
							t.Errorf("%s/%d: %v", client, seq+1, err)
						}
					}
				}
			})
		}
		stop := make(chan struct{})
		var side sync.WaitGroup
		side.Go(func() {
			for last := uint64(0); ; {
				select {
				case <-stop:
					return
				case <-time.After(5 * time.Millisecond):
				}
				rt.RenewOwned(bg)
				j, err := rt.Join(bg, "room")
				if err != nil {
					t.Errorf("join: %v", err)
					return
				}
				if j.GetCurrentSeq() < last || j.GetSnapshot().GetRoomSeq() != j.GetCurrentSeq() {
					t.Errorf("join at %d after %d, snapshot at %d", j.GetCurrentSeq(), last, j.GetSnapshot().GetRoomSeq())
				}
				last = j.GetCurrentSeq()
			}
		})
		wg.Wait()
		close(stop)
		side.Wait()

		events, err := mem.Read(bg, "room", 0)
		if err != nil {
			t.Fatal(err)
		}
		if len(events) != clients*perClient {
			t.Fatalf("%d events in the log, want %d", len(events), clients*perClient)
		}
		next := map[string]uint64{}
		for i, ev := range events {
			if ev.GetRoomSeq() != uint64(i+1) {
				t.Fatalf("event %d has room_seq %d", i+1, ev.GetRoomSeq())
			}
			if next[ev.GetOriginClientId()]++; ev.GetOriginClientSeq() != next[ev.GetOriginClientId()] {
				t.Fatalf("room_seq %d is %s/%d, want its commit %d", ev.GetRoomSeq(),
					ev.GetOriginClientId(), ev.GetOriginClientSeq(), next[ev.GetOriginClientId()])
			}
		}
		if got := rt.RoomLocks(); got != 0 {
			t.Fatalf("%d room locks left with nothing in flight", got)
		}
	})
}

// TestAWaiterLeavesWhenItsCallerDoes: a request behind a slow one in its own room gives up at its
// own deadline, spends no store call, and is not in the way of the ones behind it.
func TestAWaiterLeavesWhenItsCallerDoes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newLockRig()
		mustCommit(t, n.Runtime, "room", "x", 1)
		open := n.g.arm("append", "room")
		first := async(func() error { return commitErr(bg, n.Runtime, "room", "x", 2) })
		parked(t, "the first commit", first)

		short, cancel := context.WithTimeout(bg, time.Second)
		defer cancel()
		waiters := map[string]<-chan error{
			"commit": async(func() error { return commitErr(short, n.Runtime, "room", "stale", 1) }),
			"join":   async(func() error { _, err := n.Join(short, "room"); return err }),
		}
		live := async(func() error { return commitErr(bg, n.Runtime, "room", "live", 1) })
		for name, w := range waiters {
			parked(t, "the "+name+" behind it", w)
		}
		time.Sleep(time.Second)
		for name, w := range waiters {
			err := settled(t, "the "+name+" past its deadline", w)
			if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, roomruntime.ErrNotOwner) {
				t.Fatalf("the %s past its deadline = %v, want the caller's own deadline", name, err)
			}
		}
		if !n.HoldsLease("room") || len(n.MaterializedRooms()) != 1 {
			t.Fatal("a waiter that gave up cost the room its lease or its copy")
		}

		open()
		for name, c := range map[string]<-chan error{"first": first, "live": live} {
			if err := settled(t, "the "+name+" commit", c); err != nil {
				t.Fatalf("the %s commit: %v", name, err)
			}
		}
		events, _ := n.log.Read(bg, "room", 0)
		if len(events) != 3 {
			t.Fatalf("%d events, want 3: the stale commit must not have been written", len(events))
		}
		if got := n.RoomLocks(); got != 0 {
			t.Fatalf("%d room locks left with nothing in flight", got)
		}
	})
}

// TestCursorsPassASlowCommitInTheirOwnRoom: ephemerals and stream opens on a held room touch no room
// state, so they do not queue behind its durable writes.
func TestCursorsPassASlowCommitInTheirOwnRoom(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newLockRig()
		mustCommit(t, n.Runtime, "room", "x", 1)
		open := n.g.arm("append", "room")
		commit := async(func() error { return commitErr(bg, n.Runtime, "room", "x", 2) })
		parked(t, "the commit", commit)
		if err := settled(t, "a broadcast", async(func() error {
			return n.Broadcast(bg, "room", "y", presenceBody(&aetherv1.Presence{ParticipantId: "y"}))
		})); err != nil {
			t.Fatal(err)
		}
		if err := settled(t, "a stream open", async(func() error {
			_, done, err := n.OpenStream(bg, "room")
			if err == nil {
				done()
			}
			return err
		})); err != nil {
			t.Fatal(err)
		}
		open()
		if err := settled(t, "the commit", commit); err != nil {
			t.Fatal(err)
		}
	})
}

// TestTheRoomCapHoldsWhileClaimsAreInFlight: claims on different rooms run side by side, so the cap
// has to count the ones the store has not answered yet.
func TestTheRoomCapHoldsWhileClaimsAreInFlight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newLockRig(roomruntime.WithMaxRooms(2))
		mustCommit(t, n.Runtime, "room-1", "x", 1)
		open := n.g.arm("claim", "room-2")
		second := async(func() error { return commitErr(bg, n.Runtime, "room-2", "x", 1) })
		parked(t, "room-2's claim", second)

		if err := commitErr(bg, n.Runtime, "room-3", "x", 1); !errors.Is(err, roomruntime.ErrAtCapacity) {
			t.Fatalf("a third room while the second is being claimed = %v, want ErrAtCapacity", err)
		}
		if err := commitErr(bg, n.Runtime, "room-1", "x", 2); err != nil {
			t.Fatalf("a room already held, at the cap: %v", err)
		}
		open()
		if err := settled(t, "room-2", second); err != nil {
			t.Fatal(err)
		}

		// A claim that failed gives its place back.
		if err := n.Release(bg, "room-2"); err != nil {
			t.Fatal(err)
		}
		n.g.arm("claim", "room-4")
		short, cancel := context.WithTimeout(bg, time.Second)
		defer cancel()
		if err := commitErr(short, n.Runtime, "room-4", "x", 1); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("room-4 = %v, want its caller's deadline", err)
		}
		if err := commitErr(bg, n.Runtime, "room-3", "x", 1); err != nil {
			t.Fatalf("room-3 once room-4's claim has failed: %v", err)
		}
	})
}

// TestShutdownHandsBackARoomWhoseClaimIsInFlight: the claim has landed at the store and its answer is
// still on the way when the node shuts down. Shutdown must wait for it and release the room, or the
// room is dead until the lease runs out. The request itself is refused.
func TestShutdownHandsBackARoomWhoseClaimIsInFlight(t *testing.T) {
	for _, at := range []string{"claim", "claim-answer"} {
		t.Run(at, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				n := newLockRig()
				open := n.g.arm(at, "room")
				commit := async(func() error { return commitErr(bg, n.Runtime, "room", "x", 1) })
				parked(t, "the commit", commit)
				down := async(func() error { return n.Shutdown(bg) })
				parked(t, "Shutdown", down)

				n.g.arm("fence", "room") // the refused request must not start a term Shutdown is about to end
				open()
				if err := settled(t, "Shutdown", down); err != nil {
					t.Fatal(err)
				}
				if err := settled(t, "the commit", commit); !errors.Is(err, roomruntime.ErrNotOwner) {
					t.Fatalf("the commit = %v, want ErrNotOwner", err)
				}
				if owner := n.owner(t, "room"); owner != "" {
					t.Fatalf("the directory still names %q after Shutdown", owner)
				}
				if recs := n.LeaseRecords(); len(recs) != 0 {
					t.Fatalf("lease records left after a clean Shutdown: %v", recs)
				}
				if events, _ := n.log.Read(bg, "room", 0); len(events) != 0 {
					t.Fatalf("a refused commit was written: %v", events)
				}
			})
		})
	}
}

// TestShutdownStillEndsWhenARoomNeverLetsGo: a request stuck in the store holds its room's lock.
// Shutdown's context bounds the wait, the other rooms are handed back, and the failure is reported.
func TestShutdownStillEndsWhenARoomNeverLetsGo(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newLockRig()
		mustCommit(t, n.Runtime, "stuck", "x", 1)
		mustCommit(t, n.Runtime, "fine", "x", 1)
		open := n.g.arm("append", "stuck")
		commit := async(func() error { return commitErr(bg, n.Runtime, "stuck", "x", 2) })
		parked(t, "the commit", commit)

		ctx, cancel := context.WithTimeout(bg, time.Second)
		defer cancel()
		down := async(func() error { return n.Shutdown(ctx) })
		parked(t, "Shutdown", down)
		if owner := n.owner(t, "fine"); owner != "" {
			t.Fatalf("the other room is still held by %q while one is stuck", owner)
		}
		time.Sleep(time.Second)
		if err := settled(t, "Shutdown past its budget", down); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Shutdown = %v, want its deadline", err)
		}
		open()
		if err := settled(t, "the commit", commit); err != nil {
			t.Fatalf("the commit in flight when the node shut down: %v", err)
		}
		if err := n.Shutdown(bg); err != nil {
			t.Fatalf("the retry: %v", err)
		}
		if owner := n.owner(t, "stuck"); owner != "" {
			t.Fatalf("the directory still names %q after the retry", owner)
		}
	})
}

// TestStuckRoomsDoNotKeepShutdownFromTheOthers: more rooms are stuck in the store than Shutdown
// releases at a time. Waiting for them must not use up the time of the rooms nobody works on.
func TestStuckRoomsDoNotKeepShutdownFromTheOthers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const parallelism, stuck, idle = 4, 10, 6
		n := newLockRig(roomruntime.WithLeaseParallelism(parallelism))
		for i := range stuck + idle {
			mustCommit(t, n.Runtime, fmt.Sprintf("room-%02d", i), "x", 1) // the stuck ones sort first
		}
		callers, giveUp := context.WithTimeout(bg, 5*time.Second)
		defer giveUp()
		for i := range stuck {
			room := fmt.Sprintf("room-%02d", i)
			n.g.arm("append", room)
			parked(t, "the commit in "+room, async(func() error { return commitErr(callers, n.Runtime, room, "x", 2) }))
		}
		ctx, cancel := context.WithTimeout(bg, time.Second)
		defer cancel()
		if err := n.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Shutdown = %v, want its deadline: %d rooms are stuck", err, stuck)
		}
		for i := range idle {
			if room := fmt.Sprintf("room-%02d", stuck+i); n.owner(t, room) != "" {
				t.Errorf("%s was idle and is still leased after Shutdown", room)
			}
		}
		<-callers.Done() // the stuck callers leave, and the retry finds every room
		if err := n.Shutdown(bg); err != nil {
			t.Fatalf("the retry: %v", err)
		}
		if recs := n.LeaseRecords(); len(recs) != 0 {
			t.Fatalf("lease records left after the retry: %v", recs)
		}
	})
}

// TestBusyRoomsAreReleasedWithinTheBound: many rooms become free at the same moment during Shutdown.
// Their releases still go out no more than WithLeaseParallelism at a time.
func TestBusyRoomsAreReleasedWithinTheBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const parallelism, rooms = 3, 10
		releases := newBlockingRelease(parallelism)
		n := newLockRigOn(releases, roomruntime.WithLeaseParallelism(parallelism))
		var opens []func()
		for i := range rooms {
			room := fmt.Sprint("room-", i)
			mustCommit(t, n.Runtime, room, "x", 1)
			opens = append(opens, n.g.arm("append", room))
			parked(t, "the commit in "+room, async(func() error { return commitErr(bg, n.Runtime, room, "x", 2) }))
		}
		down := async(func() error { return n.Shutdown(bg) })
		parked(t, "Shutdown", down)
		for _, open := range opens {
			open()
		}
		parked(t, "Shutdown, with its first releases out", down)
		close(releases.gate)
		if err := settled(t, "Shutdown", down); err != nil {
			t.Fatal(err)
		}
		if releases.peak != parallelism {
			t.Fatalf("%d releases were out at once, want %d", releases.peak, parallelism)
		}
	})
}

// TestAReleaseThatCannotWaitStillStopsServing: Release runs out of time behind a request that is stuck
// in the store. It reports that, and the node has stopped serving the room all the same: its streams
// end, no cursor is served, and the stuck request, once let go, is refused.
func TestAReleaseThatCannotWaitStillStopsServing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newLockRig()
		ended, done, err := n.OpenStream(bg, "room")
		if err != nil {
			t.Fatal(err)
		}
		defer done()
		open := n.g.arm("read", "room")
		join := async(func() error { _, err := n.Join(bg, "room"); return err })
		parked(t, "the join", join)
		ctx, cancel := context.WithTimeout(bg, time.Second)
		defer cancel()
		if err := n.Release(ctx, "room"); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Release = %v, want its deadline", err)
		}
		select {
		case <-ended:
		default:
			t.Fatal("the stream is still open")
		}
		if n.HoldsLease("room") {
			t.Fatal("the node still serves the room")
		}
		open()
		if err := settled(t, "the join", join); !errors.Is(err, roomruntime.ErrNotOwner) {
			t.Fatalf("the join = %v, want ErrNotOwner", err)
		}
		if err := n.Release(bg, "room"); err != nil {
			t.Fatalf("the retry: %v", err)
		}
		if owner := n.owner(t, "room"); owner != "" {
			t.Fatalf("the directory still names %q after the retry", owner)
		}
	})
}

// TestReleaseWaitsForTheRequestInFlight: the lease is not handed back under a commit that is being
// written, and nothing takes the room back in between.
func TestReleaseWaitsForTheRequestInFlight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newLockRig()
		mustCommit(t, n.Runtime, "room", "x", 1)
		openAppend := n.g.arm("append", "room")
		openRelease := n.g.arm("release", "room")
		commit := async(func() error { return commitErr(bg, n.Runtime, "room", "x", 2) })
		parked(t, "the commit", commit)
		release := async(func() error { return n.Release(bg, "room") })
		parked(t, "Release", release)
		if owner := n.owner(t, "room"); owner != "A" {
			t.Fatalf("the directory names %q while the commit is being written", owner)
		}

		openAppend()
		if err := settled(t, "the commit", commit); err != nil {
			t.Fatal(err)
		}
		// Release now has the room, and its store call is in flight. A cursor must not be served on
		// a room this node is handing back: it waits, and then asks for the room again.
		cursor := async(func() error { return n.Broadcast(bg, "room", "y", &aetherv1.EphemeralBody{}) })
		parked(t, "a broadcast during the release", cursor)
		if n.HoldsLease("room") {
			t.Fatal("the node believes it holds a room it is handing back")
		}
		openRelease()
		if err := settled(t, "Release", release); err != nil {
			t.Fatal(err)
		}
		if err := settled(t, "the broadcast", cursor); err != nil {
			t.Fatal(err)
		}
	})
}

// TestALateRenewCapsAClaimStillInFlight is the late Renew of late_renew_test.go with the answers the
// other way round, which a lock held across the Claim used to rule out: the Claim lands, then the
// stale Renew, which moves the expiry back on a store that lets the last write win; the Renew's answer
// is applied first, and the Claim's last. What the node believes must still not outrun the store.
func TestALateRenewCapsAClaimStillInFlight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newLockRigOn(newLWW(), roomruntime.WithLeaseParallelism(1))
		mustCommit(t, n.Runtime, "room", "x", 1)
		_, done, err := n.OpenStream(bg, "room")
		if err != nil {
			t.Fatal(err)
		}
		defer done()
		start := time.Now()

		openRenew := n.g.arm("renew", "room")
		pass := async(func() error { n.RenewOwned(bg); return nil })
		parked(t, "the pass", pass) // asks for start+TTL
		time.Sleep(testTTL - time.Second)
		openClaim := n.g.arm("claim-answer", "room")
		commit := async(func() error { return commitErr(bg, n.Runtime, "room", "x", 2) })
		parked(t, "the commit", commit) // its Claim has landed, for start+2×TTL-1s

		openRenew()
		if err := settled(t, "the pass", pass); err != nil {
			t.Fatal(err)
		}
		openClaim()
		if err := settled(t, "the commit", commit); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Until(start.Add(testTTL)))
		if owner := n.owner(t, "room"); owner != "" {
			t.Fatalf("the store names %q: the late Renew did not move the lease back, so this tests nothing", owner)
		}
		if n.HoldsLease("room") {
			t.Fatal("the node believes it holds the room after the store's lease ran out")
		}
		// The cap was for that one Claim: the next one's lease counts in full.
		if err := commitErr(bg, n.Runtime, "room", "x", 3); err != nil {
			t.Fatal(err)
		}
		if !n.HoldsLease("room") {
			t.Fatal("the node does not believe in a lease it has just been granted")
		}
	})
}

// TestASlowClaimCapsALaterRenew is the mirror case: the Claim is slow, and a pass that begins after it
// asks for a longer lease. The Renew lands first and the Claim second, which moves the expiry back on a
// store that lets the last write win. Whichever answer the node hears first, and whether it hears the
// Claim's at all, it must not believe the Renew's.
func TestASlowClaimCapsALaterRenew(t *testing.T) {
	for _, lost := range []bool{false, true} {
		for _, claimFirst := range []bool{false, true} {
			t.Run(fmt.Sprintf("claim answer lost=%v, first=%v", lost, claimFirst), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					n := newLockRigOn(newLWW(), roomruntime.WithLeaseParallelism(2))
					for _, room := range []string{"room", "other"} {
						mustCommit(t, n.Runtime, room, "x", 1)
						_, done, err := n.OpenStream(bg, room)
						if err != nil {
							t.Fatal(err)
						}
						defer done()
					}
					time.Sleep(testTTL/2 + time.Second)
					asked := time.Now().Add(testTTL)
					openClaim := n.g.arm("claim", "room")
					openAnswer := n.g.arm("claim-answer", "room")
					ctx, cancel := context.WithTimeout(bg, 3*time.Second)
					defer cancel()
					commit := async(func() error { return commitErr(ctx, n.Runtime, "room", "x", 2) })
					parked(t, "the commit", commit)
					time.Sleep(2 * time.Second)

					// The pass renews both rooms, and has its answers only when it has them all.
					openOther := n.g.arm("renew", "other")
					pass := async(func() error { n.RenewOwned(bg); return nil })
					parked(t, "the pass", pass)
					openClaim() // lands after the Renew
					synctest.Wait()
					endClaim := func() {
						if lost {
							time.Sleep(time.Second) // the caller's deadline
						} else {
							openAnswer()
						}
						if err := settled(t, "the commit", commit); (err != nil) != lost {
							t.Fatalf("the commit = %v", err)
						}
					}
					endPass := func() {
						openOther()
						if err := settled(t, "the pass", pass); err != nil {
							t.Fatal(err)
						}
					}
					if claimFirst {
						endClaim()
						endPass()
					} else {
						endPass()
						endClaim()
					}
					if !n.HoldsLease("room") {
						t.Fatal("the node does not believe in a lease the store has given it")
					}
					time.Sleep(time.Until(asked))
					if owner := n.owner(t, "room"); owner != "" {
						t.Fatalf("the store names %q: the Claim did not move the lease back, so this tests nothing", owner)
					}
					if n.HoldsLease("room") {
						t.Fatal("the node believes it holds the room after the store's lease ran out")
					}
				})
			})
		}
	}
}

// TestAGrantOlderThanTheLossIsNotServed: the Claim lands in the term the node already has, the lease
// then goes to B, a pass is told so and ends the term, and only then does the Claim's answer arrive. It
// grants a term that is over. The next request asks again and hears that B has the room, and once B is
// done with it the node can have it back.
func TestAGrantOlderThanTheLossIsNotServed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		co := coord.NewMemory()
		n := newLockRigOn(co, roomruntime.WithLeaseParallelism(1))
		mustCommit(t, n.Runtime, "room", "x", 1)
		_, done, err := n.OpenStream(bg, "room")
		if err != nil {
			t.Fatal(err)
		}
		defer done()
		time.Sleep(testTTL/2 + time.Second)
		openAnswer := n.g.arm("claim-answer", "room")
		commit := async(func() error { return commitErr(bg, n.Runtime, "room", "x", 2) })
		parked(t, "the commit", commit)
		if err := co.Release(bg, "room", "A"); err != nil {
			t.Fatal(err)
		}
		if _, ok, err := co.Claim(bg, "room", "B", "b.example:7001", time.Now(), testTTL); err != nil || !ok {
			t.Fatalf("B's claim: %v %v", ok, err)
		}
		if stats := n.RenewOwned(bg); stats.Lost != 1 {
			t.Fatalf("the pass: %+v, want the lease lost", stats)
		}
		openAnswer()
		if err := settled(t, "the commit", commit); !errors.Is(err, roomruntime.ErrNotOwner) {
			t.Fatalf("the commit = %v, want ErrNotOwner", err)
		}
		if n.HoldsLease("room") {
			t.Fatal("the node believes in the lost term again")
		}
		if err := commitErr(bg, n.Runtime, "room", "x", 2); !errors.Is(err, roomruntime.ErrNotOwner) {
			t.Fatalf("a commit while B has the room = %v, want ErrNotOwner", err)
		}
		if err := co.Release(bg, "room", "B"); err != nil {
			t.Fatal(err)
		}
		if err := commitErr(bg, n.Runtime, "room", "x", 2); err != nil {
			t.Fatalf("a commit once B has let go: %v", err)
		}
	})
}

// TestALossIsForgottenWithTheClaimItWasAbout: refusing the lost term's token must not outlive the one
// Claim that could still bring it. A lease table that was reset starts its tokens over, and the node
// would then refuse the room for as long as anybody asked for it.
func TestALossIsForgottenWithTheClaimItWasAbout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		co := newLWW()
		n := newLockRigOn(co, roomruntime.WithLeaseParallelism(1))
		mustCommit(t, n.Runtime, "room", "x", 1)
		_, done, err := n.OpenStream(bg, "room")
		if err != nil {
			t.Fatal(err)
		}
		defer done()
		time.Sleep(testTTL/2 + time.Second)
		openAnswer := n.g.arm("claim-answer", "room")
		commit := async(func() error { return commitErr(bg, n.Runtime, "room", "x", 2) })
		parked(t, "the commit", commit)
		co.mu.Lock()
		delete(co.leases, "room") // the table is reset: the next grant is token 1 again
		co.mu.Unlock()
		if stats := n.RenewOwned(bg); stats.Lost != 1 {
			t.Fatalf("the pass: %+v, want the lease lost", stats)
		}
		openAnswer()
		if err := settled(t, "the commit", commit); !errors.Is(err, roomruntime.ErrNotOwner) {
			t.Fatalf("the commit = %v, want ErrNotOwner", err)
		}
		if err := commitErr(bg, n.Runtime, "room", "x", 2); err != nil {
			t.Fatalf("the next commit: %v", err)
		}
	})
}

// TestALostAnswerDoesNotHideAClaimInFlight: a renewal pass learns that the lease is gone while a
// request is already claiming the room again. The old term ends, streams included, and the claim is
// still on record: Shutdown finds it, and if there is none, the room is served afresh.
func TestALostAnswerDoesNotHideAClaimInFlight(t *testing.T) {
	for _, shutdown := range []bool{false, true} {
		t.Run(fmt.Sprintf("shutdown=%v", shutdown), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				co := coord.NewMemory()
				n := newLockRigOn(co, roomruntime.WithLeaseParallelism(1))
				mustCommit(t, n.Runtime, "room", "x", 1)
				ended, done, err := n.OpenStream(bg, "room")
				if err != nil {
					t.Fatal(err)
				}
				defer done()
				// Somebody hands the lease back behind the node's back: the next Renew is refused.
				if err := co.Release(bg, "room", "A"); err != nil {
					t.Fatal(err)
				}
				time.Sleep(testTTL - time.Second)
				openClaim := n.g.arm("claim", "room")
				commit := async(func() error { return commitErr(bg, n.Runtime, "room", "x", 2) })
				parked(t, "the commit", commit)

				if stats := n.RenewOwned(bg); stats.Lost != 1 {
					t.Fatalf("the pass: %+v, want the lease lost", stats)
				}
				select {
				case <-ended:
				default:
					t.Fatal("the lost term's stream is still open")
				}
				if n.HoldsLease("room") {
					t.Fatal("the node still believes in the lost lease")
				}
				if !shutdown {
					openClaim()
					if err := settled(t, "the commit", commit); err != nil {
						t.Fatal(err)
					}
					if got := n.FencedEpoch("room"); got != 2 {
						t.Fatalf("serving at fenced epoch %d, want the new term's 2", got)
					}
					return
				}
				down := async(func() error { return n.Shutdown(bg) })
				parked(t, "Shutdown", down)
				openClaim()
				if err := settled(t, "Shutdown", down); err != nil {
					t.Fatal(err)
				}
				if owner := n.owner(t, "room"); owner != "" {
					t.Fatalf("the directory still names %q after Shutdown", owner)
				}
				<-commit
			})
		})
	}
}

// TestALostTermThenALostClaimAnswerIsStillReleased: the pass drops the old term while a Claim is out;
// the Claim then wins the room and its answer is lost. The node cannot know, so the room stays on
// record as possibly ours, through the next pass too, and Shutdown hands it back.
func TestALostTermThenALostClaimAnswerIsStillReleased(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		co := coord.NewMemory()
		n := newLockRigOn(co, roomruntime.WithLeaseParallelism(1))
		mustCommit(t, n.Runtime, "room", "x", 1)
		_, done, err := n.OpenStream(bg, "room")
		if err != nil {
			t.Fatal(err)
		}
		defer done()
		if err := co.Release(bg, "room", "A"); err != nil {
			t.Fatal(err)
		}
		time.Sleep(testTTL - time.Second)
		openClaim := n.g.arm("claim", "room")
		n.g.arm("claim-answer", "room") // never let go
		ctx, cancel := context.WithTimeout(bg, time.Second)
		defer cancel()
		commit := async(func() error { return commitErr(ctx, n.Runtime, "room", "x", 2) })
		parked(t, "the commit", commit)
		if stats := n.RenewOwned(bg); stats.Lost != 1 {
			t.Fatalf("the pass: %+v, want the lease lost", stats)
		}
		openClaim()
		time.Sleep(time.Second)
		if err := settled(t, "the commit", commit); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("the commit = %v, want its caller's deadline", err)
		}
		if owner := n.owner(t, "room"); owner != "A" {
			t.Fatalf("the store names %q: the Claim did not land, so this tests nothing", owner)
		}
		n.RenewOwned(bg)
		if err := n.Shutdown(bg); err != nil {
			t.Fatal(err)
		}
		if owner := n.owner(t, "room"); owner != "" {
			t.Fatalf("the directory still names %q after Shutdown", owner)
		}
	})
}

// TestAClaimOutlivingItsOwnLeaseIsStillOnRecord: the store takes longer to answer a Claim than the
// lease it asked for lasts, and a renewal pass clears out lapsed records meanwhile. The claim's record
// is not one of them.
func TestAClaimOutlivingItsOwnLeaseIsStillOnRecord(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newLockRig()
		open := n.g.arm("claim", "room")
		commit := async(func() error { return commitErr(bg, n.Runtime, "room", "x", 1) })
		parked(t, "the commit", commit)
		time.Sleep(testTTL + time.Second)
		if stats := n.RenewOwned(bg); stats.Expired != 0 {
			t.Fatalf("the pass: %+v, want the claim's record kept", stats)
		}
		open()
		if err := settled(t, "the commit", commit); err != nil {
			t.Fatal(err)
		}
	})
}

// TestADirectoryAnswerWaitsForAClaimInFlight: a room's lease has lapsed under a reader, and a request
// is claiming it back when a renewal pass asks the directory, which names nobody. The claim settles
// whose room it is, so the reader is not sent away first.
func TestADirectoryAnswerWaitsForAClaimInFlight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newLockRig()
		ended, done, err := n.OpenStream(bg, "room")
		if err != nil {
			t.Fatal(err)
		}
		defer done()
		time.Sleep(testTTL + time.Second)
		open := n.g.arm("claim", "room")
		commit := async(func() error { return commitErr(bg, n.Runtime, "room", "x", 1) })
		parked(t, "the commit", commit)
		if stats := n.RenewOwned(bg); stats.Ended != 0 {
			t.Fatalf("the pass: %+v, want the reader left alone", stats)
		}
		open()
		if err := settled(t, "the commit", commit); err != nil {
			t.Fatal(err)
		}
		select {
		case <-ended:
			t.Fatal("the reader was sent away from a room this node holds")
		default:
		}
	})
}

// TestATermThatEndsUnderARequestIsNotServed: a renewal pass learns that the lease is lost while a
// request's store call is out. What the request set out to do belongs to a term that is over: it is
// refused, and nothing of it stays behind.
func TestATermThatEndsUnderARequestIsNotServed(t *testing.T) {
	for _, tc := range []struct {
		name, op string
		request  func(n *lockRig) error
	}{
		{"a join reading the log", "read", func(n *lockRig) error { _, err := n.Join(bg, "room"); return err }},
		{"a commit reading the log", "read", func(n *lockRig) error { return commitErr(bg, n.Runtime, "room", "x", 1) }},
		{"a stream open fencing the log", "fence", func(n *lockRig) error { _, _, err := n.OpenStream(bg, "room"); return err }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				co := coord.NewMemory()
				n := newLockRigOn(co)
				if tc.op == "read" {
					_, done, err := n.OpenStream(bg, "room") // held and fenced, not yet read
					if err != nil {
						t.Fatal(err)
					}
					defer done()
				}
				open := n.g.arm(tc.op, "room")
				req := async(func() error { return tc.request(n) })
				parked(t, tc.name, req)
				if err := co.Release(bg, "room", "A"); err != nil {
					t.Fatal(err)
				}
				if tc.op == "read" {
					if stats := n.RenewOwned(bg); stats.Lost != 1 {
						t.Fatalf("the pass: %+v, want the lease lost", stats)
					}
				} else { // nothing streams yet, so no pass asks: the lease runs out and is cleared away
					time.Sleep(testTTL + time.Second)
					if stats := n.RenewOwned(bg); stats.Expired != 1 {
						t.Fatalf("the pass: %+v, want the record cleared", stats)
					}
				}
				open()
				if err := settled(t, tc.name, req); !errors.Is(err, roomruntime.ErrNotOwner) {
					t.Fatalf("%s = %v, want ErrNotOwner", tc.name, err)
				}
				if rooms := n.MaterializedRooms(); len(rooms) != 0 {
					t.Fatalf("materialized without a lease: %v", rooms)
				}
				if events, _ := n.log.Read(bg, "room", 0); len(events) != 0 {
					t.Fatalf("a refused commit was written: %v", events)
				}
				if stats := n.RenewOwned(bg); stats.Ended != 0 {
					t.Fatalf("a refused stream was registered: %+v", stats)
				}
			})
		})
	}
}
