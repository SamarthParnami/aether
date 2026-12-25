package roomruntime_test

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"math/rand"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/fanout"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
	"github.com/SamarthParnami/aether/go/internal/sim"
)

// Deterministic simulation of lease renewal under churn.
//
// Three owner nodes share one coordinator and one durable log, all on the simulator's virtual clock.
// Readers open and close streams on rooms (through the same registration Tail uses), writers commit,
// and every node runs a renewal pass every TTL/3 — exactly what Start does, but driven by the
// simulator so a seed replays bit-for-bit. Meanwhile the schedule injects:
//
//   - freezes: a node stops doing anything (no renewals, no requests) for up to three lease
//     lifetimes, then wakes with its in-memory state intact — a GC pause, SIGSTOP, a VM migration;
//   - partitions: a node's link to the coordinator fails every call for up to two lease lifetimes;
//   - lost answers: a coord call lands at the store and its answer is lost (the timeout-after-write
//     a durable adapter produces);
//   - late writes: a Claim or Renew is answered with an error at once, and its write then lands at
//     the store up to one lease lifetime later, with the now it was sent with — a request stuck in
//     a queue, or an SDK retry of one. A late write may land after newer calls of the same node.
//     It is the store's rule that a Renew or re-claim never shortens the lease (requirement 3 on
//     coord.Coordinator, #100) that keeps such a write from moving the stored expiry back below what
//     the node now believes; the node cannot know about a write it was told failed.
//
// Checked after EVERY simulator step:
//   - at most one node believes it owns any room (W14 under a shared clock);
//   - a node that believes it owns a room is the owner the store names (belief never outruns truth);
//   - liveness: a reader on an undisturbed node keeps that node owning the room — renewal works.
//
// And once per sweep, so the chaos cannot silently decay into a happy path: every disturbance and
// every renewal outcome fired at least once.
//
// AETHER_DST_SEEDS overrides the seed count (the nightly run uses thousands).

const (
	rnNodes    = 3
	rnRooms    = 4
	rnTTL      = 6 * time.Second
	rnInterval = rnTTL / 3
	rnHorizon  = 10 * time.Minute
	rnReaders  = 60
	rnWrites   = 120
	rnFreezes  = 8
	rnSplits   = 8
	rnLoseP    = 0.03
	rnLateP    = 0.02
)

func dstSeeds(t *testing.T, def int) int {
	t.Helper()
	if v := os.Getenv("AETHER_DST_SEEDS"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n <= 0 {
			t.Fatalf("AETHER_DST_SEEDS=%q: want a positive integer", v)
		}
		return n
	}
	if testing.Short() {
		return def / 10
	}
	return def
}

func TestDST_LeaseRenewal(t *testing.T) {
	var total rnTeeth
	seeds := dstSeeds(t, 300)
	for seed := int64(1); seed <= int64(seeds); seed++ {
		teeth, _ := runRenewalScenario(t, seed)
		total.add(teeth)
	}
	t.Logf("teeth over %d seeds: %+v", seeds, total)

	if total.renewed == 0 || total.unknown == 0 || total.expired == 0 {
		t.Errorf("a renewal outcome never fired: %+v", total)
	}
	if total.freezes == 0 || total.splits == 0 || total.lostAnswers == 0 || total.lateWrites == 0 {
		t.Errorf("a disturbance never fired: %+v", total)
	}
	if total.takeoverOfFrozen == 0 {
		t.Error("no room was ever taken over from a frozen owner — failover was never exercised")
	}
	if total.streamsEnded == 0 {
		t.Error("no stream was ever ended by a lost ownership — the re-home signal was never exercised")
	}
	if total.livenessChecks == 0 {
		t.Error("the liveness check never ran — every reader was disturbed")
	}
	if total.readsOpened == 0 || total.commits == 0 {
		t.Errorf("no traffic: %+v", total)
	}
}

// A failing seed must replay bit-for-bit, or it cannot be kept as a regression test.
func TestDST_LeaseRenewalIsDeterministic(t *testing.T) {
	for _, seed := range []int64{1, 7, 42} {
		_, a := runRenewalScenario(t, seed)
		_, b := runRenewalScenario(t, seed)
		if a != b {
			t.Fatalf("seed %d: two runs produced different traces (%x vs %x)", seed, a, b)
		}
	}
}

type rnTeeth struct {
	renewed, lost, unknown, expired int
	freezes, splits, lostAnswers    int
	lateWrites                      int
	takeoverOfFrozen                int
	livenessChecks                  int
	streamsEnded                    int
	readsOpened, commits            int
}

func (a *rnTeeth) add(b rnTeeth) {
	a.renewed += b.renewed
	a.lost += b.lost
	a.unknown += b.unknown
	a.expired += b.expired
	a.freezes += b.freezes
	a.splits += b.splits
	a.lostAnswers += b.lostAnswers
	a.lateWrites += b.lateWrites
	a.takeoverOfFrozen += b.takeoverOfFrozen
	a.livenessChecks += b.livenessChecks
	a.streamsEnded += b.streamsEnded
	a.readsOpened += b.readsOpened
	a.commits += b.commits
}

var (
	errSplit = errors.New("dst: partitioned from the coordinator")
	errLost  = errors.New("dst: answer lost after the write landed")
	errLate  = errors.New("dst: no answer yet; the write is still on its way")
)

// dstLink is one node's connection to the shared coordinator. Partitioned, every call fails without
// reaching the store; otherwise each call reaches the store and, with probability loseP, its answer
// is then lost — or, with probability lateP, a Claim or Renew fails at once and its write lands
// later (later schedules it on the simulator). Single-threaded use only (the runtimes run with
// WithLeaseParallelism(1)), so the rng is consumed in a fixed order.
type dstLink struct {
	inner  coord.Coordinator
	rng    *rand.Rand
	down   bool
	loseP  float64
	onLose func()
	lateP  float64
	onLate func()
	later  func(d time.Duration, write func())
}

// late reports whether this call's write is to land later, and how much later.
func (l *dstLink) late() (time.Duration, bool) {
	if l.lateP > 0 && l.rng.Float64() < l.lateP {
		l.onLate()
		return time.Millisecond + time.Duration(l.rng.Int63n(int64(rnTTL))), true
	}
	return 0, false
}

func (l *dstLink) lose() bool {
	if l.loseP > 0 && l.rng.Float64() < l.loseP {
		l.onLose()
		return true
	}
	return false
}

func (l *dstLink) Claim(
	ctx context.Context, roomID, owner, addr string, now time.Time, ttl time.Duration,
) (coord.Lease, bool, error) {
	if l.down {
		return coord.Lease{}, false, errSplit
	}
	if d, ok := l.late(); ok {
		l.later(d, func() { _, _, _ = l.inner.Claim(context.Background(), roomID, owner, addr, now, ttl) })
		return coord.Lease{}, false, errLate
	}
	lease, ok, err := l.inner.Claim(ctx, roomID, owner, addr, now, ttl)
	if err == nil && l.lose() {
		return coord.Lease{}, false, errLost
	}
	return lease, ok, err
}

func (l *dstLink) Renew(
	ctx context.Context, roomID, owner string, now time.Time, ttl time.Duration,
) (coord.Lease, bool, error) {
	if l.down {
		return coord.Lease{}, false, errSplit
	}
	if d, ok := l.late(); ok {
		l.later(d, func() { _, _, _ = l.inner.Renew(context.Background(), roomID, owner, now, ttl) })
		return coord.Lease{}, false, errLate
	}
	lease, ok, err := l.inner.Renew(ctx, roomID, owner, now, ttl)
	if err == nil && l.lose() {
		return coord.Lease{}, false, errLost
	}
	return lease, ok, err
}

func (l *dstLink) Release(ctx context.Context, roomID, owner string) error {
	if l.down {
		return errSplit
	}
	err := l.inner.Release(ctx, roomID, owner)
	if err == nil && l.lose() {
		return errLost
	}
	return err
}

func (l *dstLink) Current(ctx context.Context, roomID string, now time.Time) (coord.Lease, bool, error) {
	if l.down {
		return coord.Lease{}, false, errSplit
	}
	return l.inner.Current(ctx, roomID, now)
}

type rnNode struct {
	id     string
	rt     *roomruntime.Runtime
	link   *dstLink
	frozen bool
	// disturbed is the last instant this node was frozen, woken, partitioned, healed or lost an
	// answer. A reader opened after it has seen nothing but healthy renewals.
	disturbed time.Time
}

type rnReader struct {
	room    string
	node    *rnNode
	opened  time.Time
	ended   <-chan struct{} // closed when the node's ownership ends under the stream
	closeFn func()
}

func runRenewalScenario(t *testing.T, seed int64) (rnTeeth, uint64) {
	t.Helper()
	ctx := context.Background()
	var teeth rnTeeth
	trace := fnv.New64a()
	note := func(format string, args ...any) { fmt.Fprintf(trace, format+"\n", args...) }

	s := sim.New(seed)
	rng := s.Rand()
	truth := coord.NewMemory()
	log := logstore.NewMemory()

	nodes := make([]*rnNode, rnNodes)
	byID := map[string]*rnNode{}
	for i := range nodes {
		n := &rnNode{id: fmt.Sprintf("node-%d", i)}
		n.link = &dstLink{inner: truth, rng: rng, loseP: rnLoseP, lateP: rnLateP}
		n.link.onLose = func() { teeth.lostAnswers++; n.disturbed = s.Now(); note("lost %s", n.id) }
		n.link.onLate = func() { teeth.lateWrites++; n.disturbed = s.Now(); note("late %s", n.id) }
		n.rt = roomruntime.New(log, fanout.NewMemory(),
			roomruntime.WithNodeID(n.id),
			roomruntime.WithAddr(n.id+":7001"),
			roomruntime.WithCoordinator(n.link),
			roomruntime.WithClock(s.Now),
			roomruntime.WithLeaseTTL(rnTTL),
			roomruntime.WithLeaseParallelism(1),
			roomruntime.WithManualRenewal(), // the simulator runs RenewOwned on its own clock
		)
		nodes[i] = n
		byID[n.id] = n
	}
	rooms := make([]string, rnRooms)
	for i := range rooms {
		rooms[i] = fmt.Sprintf("room-%d", i)
	}
	open := map[*rnReader]bool{}
	end := s.Now().Add(rnHorizon)

	// lastOwner remembers who the store last named for each room, to spot a takeover from a frozen
	// owner (the failover path this layer exists for).
	lastOwner := map[string]string{}

	check := func(what string) {
		now := s.Now()
		for _, room := range rooms {
			var believers []string
			for _, n := range nodes {
				if n.rt.HoldsLease(room) {
					believers = append(believers, n.id)
				}
			}
			if len(believers) > 1 {
				t.Fatalf("seed %d at %v after %s: %s believed owned by %v at once", seed, now, what, room, believers)
			}
			l, ok, err := truth.Current(ctx, room, now)
			if err != nil {
				t.Fatalf("seed %d: truth.Current: %v", seed, err)
			}
			if len(believers) == 1 && (!ok || l.Owner != believers[0]) {
				t.Fatalf("seed %d at %v after %s: %s believes it owns %s but the store says %+v (held=%v)",
					seed, now, what, believers[0], room, l, ok)
			}
			if ok {
				if prev := lastOwner[room]; prev != "" && prev != l.Owner && byID[prev].frozen {
					teeth.takeoverOfFrozen++
				}
				lastOwner[room] = l.Owner
			}
		}
		for r := range open {
			if r.node.frozen {
				continue // a frozen process observes nothing until it wakes
			}
			select {
			case <-r.ended:
				// The node ended the stream because its ownership ended. Allowed only if something
				// disturbed it; on a healthy node that is renewal failing.
				if !r.node.link.down && r.node.disturbed.Before(r.opened) {
					t.Fatalf("seed %d at %v after %s: %s ended an undisturbed reader on %s (opened %v)",
						seed, now, what, r.node.id, r.room, r.opened)
				}
				teeth.streamsEnded++
				r.closeFn()
				delete(open, r)
				continue
			default:
			}
			if r.node.link.down || !r.node.disturbed.Before(r.opened) {
				// Frozen, cut off, or disturbed since it opened: losing the room is allowed, not a
				// renewal bug. Cut off counts even for a reader opened DURING the split — a request
				// on a room whose confirmed lease has more than TTL/2 left is served without asking
				// the store, so a reader can open on a node whose renewals are already failing.
				continue
			}
			teeth.livenessChecks++
			if !r.node.rt.HoldsLease(r.room) {
				t.Fatalf("seed %d at %v after %s: %s has an undisturbed reader on %s (opened %v) but no "+
					"longer owns it — renewal failed on a healthy node", seed, now, what, r.node.id, r.room, r.opened)
			}
		}
	}
	at := func(d time.Duration, what string, fn func()) {
		s.Schedule(d, func() {
			note("%v %s", s.Now().UnixNano(), what)
			fn()
			check(what)
		})
	}
	for _, n := range nodes {
		n.link.later = func(d time.Duration, write func()) { at(d, "late write lands "+n.id, write) }
	}

	// route picks the node a gateway would send a request to: the store's owner if it is up, else any
	// node that is up. ok is false when the owner is frozen (the request waits it out).
	route := func(room string) (*rnNode, bool) {
		l, held, err := truth.Current(ctx, room, s.Now())
		if err != nil {
			t.Fatalf("seed %d: truth.Current: %v", seed, err)
		}
		if held {
			n := byID[l.Owner]
			return n, !n.frozen
		}
		var up []*rnNode
		for _, n := range nodes {
			if !n.frozen {
				up = append(up, n)
			}
		}
		if len(up) == 0 {
			return nil, false
		}
		return up[rng.Intn(len(up))], true
	}

	// Renewal: each node runs a pass every TTL/3, at its own phase, unless frozen.
	for _, n := range nodes {
		var tick func()
		tick = func() {
			if !n.frozen {
				st := n.rt.RenewOwned(ctx)
				teeth.renewed += st.Renewed
				teeth.lost += st.Lost
				teeth.unknown += st.Unknown
				teeth.expired += st.Expired
				note("renew %s %+v", n.id, st)
			}
			if s.Now().Before(end) || len(open) > 0 { // the loop runs for as long as anyone reads
				at(rnInterval, "renew "+n.id, tick)
			}
		}
		at(time.Duration(rng.Int63n(int64(rnInterval))), "renew "+n.id, tick)
	}

	// Readers: open a stream on the routed node (retrying while the room is unservable), hold it, close.
	for range rnReaders {
		room := rooms[rng.Intn(len(rooms))]
		hold := time.Second + time.Duration(rng.Int63n(int64(90*time.Second)))
		var attempt func()
		attempt = func() {
			if !s.Now().Before(end) {
				return
			}
			n, ok := route(room)
			if ok {
				if ended, closeFn, err := n.rt.OpenStream(ctx, room); err == nil {
					r := &rnReader{room: room, node: n, opened: s.Now(), ended: ended, closeFn: closeFn}
					open[r] = true
					teeth.readsOpened++
					var closeIt func()
					closeIt = func() {
						if r.node.frozen { // a frozen process cannot close a stream; it does once awake
							at(time.Second, "close-late "+room, closeIt)
							return
						}
						if open[r] {
							r.closeFn()
							delete(open, r)
						}
					}
					at(hold, "close "+room, closeIt)
					return
				}
			}
			at(200*time.Millisecond, "retry-open "+room, attempt)
		}
		at(time.Duration(rng.Int63n(int64(rnHorizon))), "open "+room, attempt)
	}

	// Writers: one client per room, sequential client_seqs, retried until applied.
	nextSeq := map[string]uint64{}
	for range rnWrites {
		room := rooms[rng.Intn(len(rooms))]
		at(time.Duration(rng.Int63n(int64(rnHorizon))), "write "+room, func() {
			n, ok := route(room)
			if !ok {
				return
			}
			seq := nextSeq[room] + 1
			_, applied, err := n.rt.Commit(ctx, room, "writer-"+room, seq, kvBody("k", strconv.FormatUint(seq, 10)))
			switch {
			case err == nil:
				nextSeq[room] = seq // applied, or a dedup of an earlier attempt that landed
				if applied {
					teeth.commits++
				}
			case errors.Is(err, roomruntime.ErrNotOwner), errors.Is(err, roomruntime.ErrCoordUnavailable),
				errors.Is(err, logstore.ErrConflict):
				// expected under churn; the next write retries the same seq
			default:
				t.Fatalf("seed %d: commit on %s: %v", seed, n.id, err)
			}
		})
	}

	// Freezes and partitions.
	for range rnFreezes {
		n := nodes[rng.Intn(len(nodes))]
		dur := time.Second + time.Duration(rng.Int63n(int64(3*rnTTL)))
		at(time.Duration(rng.Int63n(int64(rnHorizon))), "freeze "+n.id, func() {
			if n.frozen {
				return
			}
			n.frozen, n.disturbed = true, s.Now()
			teeth.freezes++
			at(dur, "wake "+n.id, func() { n.frozen, n.disturbed = false, s.Now() })
		})
	}
	for range rnSplits {
		n := nodes[rng.Intn(len(nodes))]
		dur := 500*time.Millisecond + time.Duration(rng.Int63n(int64(2*rnTTL)))
		at(time.Duration(rng.Int63n(int64(rnHorizon))), "split "+n.id, func() {
			if n.link.down {
				return
			}
			n.link.down, n.disturbed = true, s.Now()
			teeth.splits++
			at(dur, "heal "+n.id, func() { n.link.down, n.disturbed = false, s.Now() })
		})
	}

	if steps := s.Run(5_000_000); steps == 5_000_000 {
		t.Fatalf("seed %d: simulation hit the step cap", seed)
	}

	// Wind down cleanly: heal everything, close every reader, shut every node down. Every lease must
	// then be released — nothing left for a survivor to wait out.
	for _, n := range nodes {
		n.frozen, n.link.down, n.link.loseP, n.link.lateP = false, false, 0, 0
	}
	for r := range open {
		r.closeFn()
	}
	for _, n := range nodes {
		if err := n.rt.Shutdown(ctx); err != nil {
			t.Fatalf("seed %d: %s Shutdown: %v", seed, n.id, err)
		}
	}
	for _, room := range rooms {
		if l, held, _ := truth.Current(ctx, room, s.Now()); held {
			t.Fatalf("seed %d: %s still leased to %s after every node shut down", seed, room, l.Owner)
		}
	}
	return teeth, trace.Sum64()
}
