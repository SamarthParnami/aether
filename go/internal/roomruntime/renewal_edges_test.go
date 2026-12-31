package roomruntime_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	goruntime "runtime"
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

// The fast path ends at EXACTLY half the lease: with TTL/2 left the next request asks the store, and
// with a nanosecond more it does not. ">=" instead of ">" (#101 review, mutant M3) would skip the
// store at the boundary, and nothing else pins it.
func TestTheFastPathEndsAtExactlyHalfTheLease(t *testing.T) {
	ctx := context.Background()
	co := &countingCoord{Coordinator: coord.NewMemory()}
	c := newCluster(co)
	a := c.node("A")

	mustCommit(t, a, "room", "x", 1) // t=1000: held until 1010, one Claim
	c.clk.advance(testTTL/2 - time.Nanosecond)
	if err := a.Broadcast(ctx, "room", "x", cursor(1)); err != nil {
		t.Fatalf("broadcast: %v", err)
	}
	if got := co.claims.Load(); got != 1 {
		t.Fatalf("claims with TTL/2+1ns left = %d, want 1 (served from the confirmed lease)", got)
	}
	c.clk.advance(time.Nanosecond) // exactly TTL/2 left
	if err := a.Broadcast(ctx, "room", "x", cursor(2)); err != nil {
		t.Fatalf("broadcast: %v", err)
	}
	if got := co.claims.Load(); got != 2 {
		t.Fatalf("claims with exactly TTL/2 left = %d, want 2 — at the boundary the lease is no longer fresh", got)
	}
}

// A stream the runtime REFUSED must not count as a live stream. If it did (registering before the
// ownership check, #101 review mutant M16), the room would be renewed for a reader that never
// existed, every TTL/3, for as long as the node lives — a class that never ends, holding a lease and
// a capacity slot. Each refusal is tried through Tail and TailEphemeral; the room is then taken by a
// write and must lapse once nothing reads or writes it.
func TestARefusedStreamIsNeverRenewed(t *testing.T) {
	cases := []struct {
		name   string
		want   error
		opts   []roomruntime.Option
		refuse func(t *testing.T, c *cluster, a, b *roomruntime.Runtime) // make A refuse "room"
		admit  func(t *testing.T, c *cluster, a, b *roomruntime.Runtime) // then let A take it
	}{
		{
			name: "not the owner",
			want: roomruntime.ErrNotOwner,
			refuse: func(t *testing.T, _ *cluster, _, b *roomruntime.Runtime) {
				mustCommit(t, b, "room", "y", 1)
			},
			admit: func(t *testing.T, _ *cluster, _, b *roomruntime.Runtime) {
				if err := b.Release(context.Background(), "room"); err != nil {
					t.Fatalf("B Release: %v", err)
				}
			},
		},
		{
			name:   "draining",
			want:   roomruntime.ErrDraining,
			refuse: func(_ *testing.T, _ *cluster, a, _ *roomruntime.Runtime) { a.SetDraining(true) },
			admit:  func(_ *testing.T, _ *cluster, a, _ *roomruntime.Runtime) { a.SetDraining(false) },
		},
		{
			name: "at capacity",
			want: roomruntime.ErrAtCapacity,
			opts: []roomruntime.Option{roomruntime.WithMaxRooms(1)},
			refuse: func(t *testing.T, _ *cluster, a, _ *roomruntime.Runtime) {
				mustCommit(t, a, "other", "x", 1) // the one slot
			},
			admit: func(_ *testing.T, c *cluster, _, _ *roomruntime.Runtime) {
				c.clk.advance(testTTL) // "other" lapses: nobody reads it
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			co := &countingCoord{Coordinator: coord.NewMemory()}
			c := newCluster(co)
			a := c.node("A", tc.opts...)
			b := c.node("B")

			tc.refuse(t, c, a, b)
			if err := a.Tail(ctx, "room", 0, func(*aetherv1.Event) error { return nil }); !errors.Is(err, tc.want) {
				t.Fatalf("Tail = %v, want %v", err, tc.want)
			}
			if err := a.TailEphemeral(ctx, "room", func(*aetherv1.Ephemeral) error { return nil }); !errors.Is(err, tc.want) {
				t.Fatalf("TailEphemeral = %v, want %v", err, tc.want)
			}
			tc.admit(t, c, a, b)
			mustCommit(t, a, "room", "x", 1) // A takes the room with a write, and nobody reads it

			renewsBefore := co.renews.Load()
			c.passTime(ctx, 2*testTTL, a)
			if got := co.renews.Load() - renewsBefore; got != 0 {
				t.Fatalf("A renewed %d times a room nobody reads — the refused streams were counted as live", got)
			}
			if a.HoldsLease("room") {
				t.Fatal("A still holds a room with no reader and no writer two TTLs on")
			}
		})
	}
}

// jitterCoord yields the scheduler a random number of times before every Claim and Renew, so that
// concurrent calls reach the store in many different orders across runs.
type jitterCoord struct {
	coord.Coordinator
	mu  sync.Mutex
	rng *rand.Rand
}

func (j *jitterCoord) jitter() {
	j.mu.Lock()
	n := j.rng.Intn(8)
	j.mu.Unlock()
	for range n {
		goruntime.Gosched()
	}
}

func (j *jitterCoord) Claim(
	ctx context.Context, roomID, owner, addr string, now time.Time, ttl time.Duration,
) (coord.Lease, bool, error) {
	j.jitter()
	return j.Coordinator.Claim(ctx, roomID, owner, addr, now, ttl)
}

func (j *jitterCoord) Renew(
	ctx context.Context, roomID, owner string, now time.Time, ttl time.Duration,
) (coord.Lease, bool, error) {
	j.jitter()
	return j.Coordinator.Renew(ctx, roomID, owner, now, ttl)
}

// Renewal passes and request-path Claims racing on the same rooms, with the clock moving, must never
// leave the node believing past the store. Two passes are driven at once to show that they take
// turns (a pass and a Claim are the concurrency production has: one loop, many requests). Run it
// under -race.
//
// On a store that never shortens a lease the belief is checked continuously, at every clock step. On
// a last-write-wins store it can only be checked once every call has been answered: between a stale
// write landing and its answer being applied the store is briefly behind the node, which is exactly
// why #100 put the never-shorten rule in the store. What the node guarantees on its own is that once
// the answers are in, it believes no more than the store holds.
func TestConcurrentRenewalsAndClaimsKeepTheBeliefWithinTheStore(t *testing.T) {
	stores := []struct {
		name       string
		shortens   bool
		newStore   func() coord.Coordinator
		iterations int
	}{
		{name: "memory", newStore: func() coord.Coordinator { return coord.NewMemory() }, iterations: 400},
		{name: "last-write-wins", shortens: true, newStore: func() coord.Coordinator { return newLWW() }, iterations: 400},
	}
	rooms := []string{"room-0", "room-1", "room-2"}
	for _, st := range stores {
		t.Run(st.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			c := newCluster(&jitterCoord{Coordinator: st.newStore(), rng: rand.New(rand.NewSource(1))})
			a := c.node("A")
			nodes := map[string]*roomruntime.Runtime{"A": a}
			for _, room := range rooms {
				mustCommit(t, a, room, "x", 1)
				startReader(ctx, t, a, room)
			}

			stop := make(chan struct{})
			var wg sync.WaitGroup
			for range 2 { // two passes at once: they must take turns
				wg.Go(func() {
					for {
						select {
						case <-stop:
							return
						default:
							a.RenewOwned(ctx)
						}
					}
				})
			}
			for i, room := range rooms {
				wg.Go(func() {
					seq := uint64(1)
					for {
						select {
						case <-stop:
							return
						default:
						}
						seq++
						if _, _, err := a.Commit(ctx, room, "x", seq, kvBody("k", fmt.Sprint(seq))); err != nil &&
							!errors.Is(err, roomruntime.ErrNotOwner) && !errors.Is(err, logstore.ErrConflict) {
							t.Errorf("commit %s: %v", room, err)
							return
						}
						if err := a.Broadcast(ctx, room, "x", cursor(int32(i))); err != nil &&
							!errors.Is(err, roomruntime.ErrNotOwner) {
							t.Errorf("broadcast %s: %v", room, err)
							return
						}
					}
				})
			}
			var problem string
			for i := 0; i < st.iterations && problem == ""; i++ {
				c.clk.advance(testTTL / 7) // never a whole lease between passes: the rooms stay owned
				if !st.shortens {
					for _, room := range rooms {
						if p := beliefProblem(c, room, nodes); p != "" {
							problem = fmt.Sprintf("step %d: %s", i, p)
						}
					}
				}
				goruntime.Gosched()
				time.Sleep(20 * time.Microsecond) // room for the workers to interleave; nothing is timed
			}
			close(stop)
			wg.Wait()
			if problem != "" {
				t.Fatalf("while passes and claims race: %s", problem)
			}
			for _, room := range rooms {
				checkBelief(t, c, room, "once every call has been answered", nodes)
			}
		})
	}
}

// Renewal passes take turns, whoever runs them (the loop, a simulator, both). With two in flight,
// the later pass's Renew could land first, the earlier one's after it — moving a last-write-wins
// store back — and the later pass's answer, applied last, would raise the belief past the store.
// A pass is held inside its Renew; a second pass must not reach the store until the first is done.
func TestRenewalPassesTakeTurns(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	g := newStalledRenew(coord.NewMemory(), false)
	g.entered = make(chan struct{}, 2) // room for a second pass to report itself
	c := newCluster(g)
	a := c.node("A", roomruntime.WithLeaseParallelism(1))
	mustCommit(t, a, "room", "x", 1)
	startReader(ctx, t, a, "room")

	first := make(chan struct{})
	go func() { a.RenewOwned(ctx); close(first) }()
	<-g.entered // the first pass is inside its Renew

	c.clk.advance(time.Second)
	second := make(chan struct{})
	go func() { a.RenewOwned(ctx); close(second) }()
	select {
	case <-g.entered:
		t.Fatal("a second renewal pass reached the store while the first was still in flight")
	case <-time.After(200 * time.Millisecond): // a correct build never sends here, however long we wait
	}
	close(g.release) // let both through
	<-first
	<-g.entered // the second pass runs once the first is done
	<-second
	if got := a.RenewCounters().Passes; got != 2 {
		t.Fatalf("passes = %d, want 2", got)
	}
}

// End to end on the real loop: Start's own ticker (fake time inside a synctest bubble, so no wall
// clock is waited on) keeps a room with only a reader owned for many lease lifetimes, renewing it
// once per TTL/3; the room lapses once its reader leaves; Shutdown stops the loop and leaves no
// goroutine behind (the bubble cannot end while one runs). The counters and RenewalRunning say the
// same as the store.
func TestStartKeepsAReadersRoomOwnedOnItsOwnTicker(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const ttl = 6 * time.Second // the default; the loop ticks every 2s
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		co := &countingCoord{Coordinator: coord.NewMemory()}
		log := logstore.NewMemory()
		mk := func(id string) *roomruntime.Runtime {
			return roomruntime.New(log, fanout.NewMemory(),
				roomruntime.WithNodeID(id),
				roomruntime.WithAddr(id+".example:7001"),
				roomruntime.WithCoordinator(co),
				roomruntime.WithClock(time.Now), // the bubble's fake clock
				roomruntime.WithLeaseTTL(ttl))
		}
		a, b := mk("A"), mk("B")
		if a.RenewalRunning() {
			t.Fatal("RenewalRunning before Start")
		}
		a.Start()
		if !a.RenewalRunning() {
			t.Fatal("RenewalRunning false after Start")
		}

		mustCommit(t, a, "room", "x", 1)
		readerCtx, stopReader := context.WithCancel(ctx)
		done := startReader(readerCtx, t, a, "room")

		time.Sleep(29*ttl/3 + ttl/6) // 29 ticks of the loop, ending between two of them
		synctest.Wait()
		if got := co.renews.Load(); got != 29 {
			t.Fatalf("Renew calls over 29 loop intervals = %d, want 29 (one per read-held room per TTL/3)", got)
		}
		if got := a.RenewCounters(); got.Passes != 29 || got.Renewed != 29 || got.Lost+got.Unknown != 0 {
			t.Fatalf("RenewCounters = %+v, want 29 passes and 29 renewals", got)
		}
		if _, err := b.Join(ctx, "room"); !errors.Is(err, roomruntime.ErrNotOwner) {
			t.Fatalf("B Join after ~10 lease lifetimes with no write = %v, want ErrNotOwner: A's loop keeps it", err)
		}

		stopReader()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("reader ended with %v", err)
		}
		time.Sleep(ttl + ttl/3) // nobody reads it now: no more renewals, the lease runs out
		synctest.Wait()
		if a.HoldsLease("room") {
			t.Fatal("A still holds a room whose last reader left a lease ago")
		}
		if _, err := b.Join(ctx, "room"); err != nil {
			t.Fatalf("B Join after the room lapsed: %v", err)
		}

		if err := a.Shutdown(context.Background()); err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
		if a.RenewalRunning() {
			t.Fatal("RenewalRunning true after Shutdown")
		}
		a.Start()
		if a.RenewalRunning() {
			t.Fatal("Start after Shutdown restarted the loop")
		}
		if err := b.Shutdown(context.Background()); err != nil {
			t.Fatalf("B Shutdown: %v", err)
		}
	})
}

// Without Start nothing renews a room that only readers hold: it lapses one lease after its last
// write and another node takes it while A still streams it. The control for the test above — it is
// the loop, not something else, that keeps the room.
func TestWithoutStartAReadersRoomLapses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const ttl = 6 * time.Second
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		co := coord.NewMemory()
		log := logstore.NewMemory()
		mk := func(id string) *roomruntime.Runtime {
			return roomruntime.New(log, fanout.NewMemory(),
				roomruntime.WithNodeID(id), roomruntime.WithAddr(id+".example:7001"),
				roomruntime.WithCoordinator(co), roomruntime.WithClock(time.Now), roomruntime.WithLeaseTTL(ttl))
		}
		a, b := mk("A"), mk("B")
		mustCommit(t, a, "room", "x", 1)
		done := startReader(ctx, t, a, "room")
		time.Sleep(ttl)
		synctest.Wait()
		if _, err := b.Join(ctx, "room"); err != nil {
			t.Fatalf("B Join one lease after the last write, with A never started: %v", err)
		}
		if got := a.RenewCounters(); got.Passes != 0 || a.RenewalRunning() {
			t.Fatalf("no loop, yet RenewCounters = %+v and RenewalRunning = %v", got, a.RenewalRunning())
		}
		cancel()
		<-done
	})
}

// The clock-skew SLO, at its safety edge. A node serves from memory only while MORE than TTL/2 of
// its confirmed lease is left by its own clock. If another node's clock runs ahead by less than
// TTL/2, that node can judge the lease lapsed and take the room only once the first node is already
// past its halfway mark — so the first node's next request goes to the store and is refused, and the
// soft guard holds. (Beyond TTL/2 the deposed node can serve from memory until the log refuses it;
// that is outside the SLO, and the fencing PR's tests cover it.) See 07-design-placement.md §11.3.
func TestClockSkewBelowHalfTheLeaseStillReachesTheStore(t *testing.T) {
	ctx := context.Background()
	c := newCluster(coord.NewMemory())
	skew := testTTL/2 - time.Second // A's clock runs 4s behind B's
	a := c.node("A", roomruntime.WithClock(func() time.Time { return c.clk.now().Add(-skew) }))
	b := c.node("B")

	mustCommit(t, a, "room", "x", 1) // A-time T: expiry T+10 by A's clock
	c.clk.advance(testTTL - skew)    // B-time T+10: lapsed by B's clock; A-time T+6, 4s left
	if _, err := b.Join(ctx, "room"); err != nil {
		t.Fatalf("B Join once the lease ran out by its clock: %v", err)
	}
	if !a.HoldsLease("room") {
		t.Fatal("A should still believe it holds the room by its own clock — this is the skew window")
	}
	_, applied, err := a.Commit(ctx, "room", "x", 2, kvBody("k", "v"))
	if !errors.Is(err, roomruntime.ErrNotOwner) || applied {
		t.Fatalf("A's commit inside the skew window: applied=%v err=%v, want ErrNotOwner — with skew under "+
			"TTL/2 the request is past A's fast path and must reach the store", applied, err)
	}
	if a.HoldsLease("room") {
		t.Fatal("A still believes it holds the room after the store refused it")
	}
}
