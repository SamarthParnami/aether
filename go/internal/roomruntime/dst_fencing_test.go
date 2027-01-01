package roomruntime_test

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/fanout"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/roomcore"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
	"github.com/SamarthParnami/aether/go/internal/sim"
)

// Deterministic simulation of the HARD ownership guard: lease-token fencing of log writes.
//
// The soft guard (the lease) is made to fail on purpose, two ways at once:
//
//   - clocks that disagree: every node reads the simulator's clock plus its own fixed skew of up to
//     ±fzMaxSkew (3s), and the slowest and fastest are always a whole TTL apart — far beyond the
//     slack a 6s TTL leaves. A fast node sees a lease lapse
//     seconds before its holder does, takes the room, and the holder goes on believing it owns it;
//   - a process that freezes and wakes: a write can freeze AFTER its ownership check, with its
//     event already numbered, and wake up to 2×TTL later to send its Append — by which time the
//     room has usually changed hands, often to a node that has only served reads.
//
// So two nodes regularly believe they own one room (counted, not forbidden). What must still hold:
//
//   - no write lands from a term older than one that has already served: once any node has been
//     acknowledged a Join or a Commit under epoch e, nothing below e ever lands — checked on every
//     Append the store accepts, which is exactly what a missing Fence would violate even while the
//     new owner has not written yet. The epoch a node served under is the token the COORDINATOR
//     granted it (its latest Claim), not anything the runtime reports about itself: a runtime that
//     skipped or mis-numbered its fence would report that wrong number too;
//   - one writer per epoch: every Append the store accepts at epoch e, in a room, comes from the one
//     node that was granted token e. A node that wrote at an epoch of its own making (a local
//     counter, a bump past the fencer on ErrFenced) shares an epoch with another node's term;
//   - after the run (everyone woken, every write retried to completion): the log's room_seqs are
//     contiguous, every acknowledged write is in it exactly once, nothing unacknowledged is, and
//     the epochs along it never decrease;
//   - every state that a Join hands out is what the log up to there makes, and so is what a node that
//     comes last restores.
//
// With snapshots, every owner writes one after a few events, late: a term may be over by the time its snapshot
// reaches the store. The log is then compacted all the time, so what was written is taken down separately.
//
// AETHER_DST_SEEDS overrides the seed count.

const (
	fzNodes     = 3
	fzRooms     = 2
	fzTTL       = 6 * time.Second
	fzHorizon   = 3 * time.Minute
	fzWrites    = 100
	fzJoins     = 120
	fzFreezeP   = 0.25 // chance a write freezes between its ownership check and its Append
	fzMaxSkew   = 3 * time.Second
	fzMisrouteP = 0.15 // chance a request goes to a random node, not the directory's answer
	fzStaleP    = 0.2  // chance it goes to a node that still believes it owns the room (stale cache)
)

type fzTeeth struct {
	commits, joins       int
	freezes              int
	fencedAfterWake      int // a woken frozen writer was refused by the log
	fencedWhileBelieving int // a non-frozen node, still believing it owned the room, was refused
	takeoverDuringFreeze int // a room changed hands while its writer was frozen mid-commit
	doubleBelief         int // two nodes believed they owned one room at once
	retries              int
	snapshots            int // that the store took
	lateSnapshots        int // that it refused, because their term was over
}

func (a *fzTeeth) add(b fzTeeth) {
	a.commits += b.commits
	a.joins += b.joins
	a.freezes += b.freezes
	a.fencedAfterWake += b.fencedAfterWake
	a.fencedWhileBelieving += b.fencedWhileBelieving
	a.takeoverDuringFreeze += b.takeoverDuringFreeze
	a.doubleBelief += b.doubleBelief
	a.retries += b.retries
	a.snapshots += b.snapshots
	a.lateSnapshots += b.lateSnapshots
}

func TestDST_FrozenWriterIsFenced(t *testing.T) {
	for _, snapshots := range []bool{false, true} {
		t.Run(fmt.Sprint("snapshots: ", snapshots), func(t *testing.T) { testFrozenWriterIsFenced(t, snapshots) })
	}
}

func testFrozenWriterIsFenced(t *testing.T, snapshots bool) {
	var total fzTeeth
	seeds := dstSeeds(t, 200)
	for seed := int64(1); seed <= int64(seeds); seed++ {
		teeth, _ := runFencingScenario(t, seed, snapshots)
		total.add(teeth)
	}
	t.Logf("teeth over %d seeds: %+v", seeds, total)

	if total.freezes == 0 || total.takeoverDuringFreeze == 0 {
		t.Errorf("no room changed hands under a frozen writer — the case this guards was never built: %+v", total)
	}
	if total.fencedAfterWake == 0 {
		t.Errorf("no woken writer was ever fenced: %+v", total)
	}
	if total.doubleBelief == 0 || total.fencedWhileBelieving == 0 {
		t.Errorf("clock skew never produced two believers, or never a refused one: %+v", total)
	}
	if total.commits == 0 || total.joins == 0 || total.retries == 0 {
		t.Errorf("no traffic: %+v", total)
	}
	if snapshots != (total.snapshots > 0) || snapshots != (total.lateSnapshots > 0) {
		t.Errorf("snapshots %v, and yet %+v", snapshots, total)
	}
}

func TestDST_FrozenWriterIsFencedIsDeterministic(t *testing.T) {
	for _, seed := range []int64{1, 7, 42} {
		_, a := runFencingScenario(t, seed, true)
		_, b := runFencingScenario(t, seed, true)
		if a != b {
			t.Fatalf("seed %d: two runs produced different traces (%x vs %x)", seed, a, b)
		}
	}
}

// fzLog is one node's view of the shared log. If park is set, the node's next Append freezes until
// wake is closed. Every Append the store accepts is reported to landed.
type fzLog struct {
	logstore.LogStore
	park   bool
	parked chan struct{}
	wake   chan struct{}
	landed func(room string, epoch uint64, ev *aetherv1.Event)
}

func (l *fzLog) Append(ctx context.Context, roomID string, seq, epoch uint64, ev *aetherv1.Event) error {
	if l.park {
		l.park = false
		close(l.parked)
		<-l.wake
	}
	err := l.LogStore.Append(ctx, roomID, seq, epoch, ev)
	if err == nil {
		l.landed(roomID, epoch, ev)
	}
	return err
}

// fzGrantCoord is one node's view of the shared coordinator. It reports every lease it grants to
// that node, so the scenario knows each node's term from the coordinator itself.
type fzGrantCoord struct {
	coord.Coordinator
	granted func(room string, token uint64)
}

func (c *fzGrantCoord) Claim(
	ctx context.Context, roomID, owner, addr string, now time.Time, ttl time.Duration,
) (coord.Lease, bool, error) {
	l, ok, err := c.Coordinator.Claim(ctx, roomID, owner, addr, now, ttl)
	if ok && err == nil {
		c.granted(roomID, l.Token)
	}
	return l, ok, err
}

type fzNode struct {
	id     string
	rt     *roomruntime.Runtime
	log    *fzLog
	skew   time.Duration
	frozen bool
}

type fzOp struct {
	room   string
	client string
	acked  bool
	landed bool
}

func runFencingScenario(t *testing.T, seed int64, snapshots bool) (fzTeeth, uint64) {
	t.Helper()
	ctx := context.Background()
	var teeth fzTeeth
	trace := fnv.New64a()
	note := func(format string, args ...any) { fmt.Fprintf(trace, format+"\n", args...) }

	s := sim.New(seed)
	rng := s.Rand()
	truth := coord.NewMemory()
	mem := logstore.NewMemory()

	rooms := make([]string, fzRooms)
	for i := range rooms {
		rooms[i] = fmt.Sprintf("room-%d", i)
	}
	violation := ""                            // the first broken invariant, found on whichever goroutine ran the Append
	served := map[string]uint64{}              // highest epoch any node was acknowledged a Join/Commit under
	grants := map[string]map[string]uint64{}   // node -> room -> token of its latest grant
	writerAt := map[string]map[uint64]string{} // room -> epoch -> the node whose Append landed at it
	byClient := map[string]*fzOp{}             // what each write's client knows
	landedBy := map[string]uint64{}            // client -> room_seq it landed at
	written := map[string][]logstore.EpochEvent{}
	stateAt := func(room string, seq uint64) *aetherv1.RoomState {
		made := roomcore.New()
		for _, w := range written[room][:seq] {
			made.Apply(w.Event.GetOriginClientId(), w.Event.GetOriginClientSeq(), w.Event.GetBody())
		}
		return made.State()
	}

	nodes := make([]*fzNode, fzNodes)
	for i := range nodes {
		n := &fzNode{id: fmt.Sprintf("node-%d", i)}
		// The first node runs slowest and the last fastest, so every seed has a pair a whole TTL
		// apart; the ones between are random.
		switch i {
		case 0:
			n.skew = -fzMaxSkew
		case fzNodes - 1:
			n.skew = fzMaxSkew
		default:
			n.skew = time.Duration(rng.Int63n(int64(2*fzMaxSkew)+1)) - fzMaxSkew
		}
		n.log = &fzLog{LogStore: mem}
		// This can run on a frozen commit's own goroutine, where t.Fatal would only end that
		// goroutine (and leave the simulator waiting on it forever); so it records the violation and
		// the simulator's goroutine reports it after the event.
		n.log.landed = func(room string, epoch uint64, ev *aetherv1.Event) {
			seq := ev.GetRoomSeq()
			written[room] = append(written[room], logstore.EpochEvent{Epoch: epoch, Event: proto.CloneOf(ev)})
			if epoch < served[room] && violation == "" {
				violation = fmt.Sprintf("seed %d at %v: %s landed %s seq %d at epoch %d, but a node was "+
					"already acknowledged under epoch %d — a deposed term wrote after its successor served",
					seed, s.Now(), n.id, room, seq, epoch, served[room])
			}
			if writerAt[room] == nil {
				writerAt[room] = map[uint64]string{}
			}
			if w := writerAt[room][epoch]; w != "" && w != n.id && violation == "" {
				violation = fmt.Sprintf("seed %d at %v: %s landed %s seq %d at epoch %d, which %s already "+
					"wrote at — two nodes under one epoch", seed, s.Now(), n.id, room, seq, epoch, w)
			}
			writerAt[room][epoch] = n.id
			note("landed %s %s %d@%d", n.id, room, seq, epoch)
		}
		grants[n.id] = map[string]uint64{}
		co := &fzGrantCoord{Coordinator: truth, granted: func(room string, token uint64) { grants[n.id][room] = token }}
		opts := []roomruntime.Option{
			roomruntime.WithNodeID(n.id),
			roomruntime.WithAddr(n.id + ":7001"),
			roomruntime.WithCoordinator(co),
			roomruntime.WithClock(func() time.Time { return s.Now().Add(n.skew) }),
			roomruntime.WithLeaseTTL(fzTTL),
			roomruntime.WithSnapshotEvery(0),
		}
		if snapshots {
			opts = append(opts, roomruntime.WithSnapshotEvery(4), roomruntime.WithSnapshotKeep(2),
				roomruntime.WithLogger(slog.New(slog.DiscardHandler)),
				roomruntime.WithSnapshotRunner(func(write func()) {
					s.Schedule(time.Duration(rng.Int63n(int64(3*time.Second))), func() {
						before := n.rt.SnapshotCounters()
						write()
						after := n.rt.SnapshotCounters()
						teeth.snapshots += int(after.Written - before.Written)
						teeth.lateSnapshots += int(after.Failed - before.Failed)
						note("snapshot %s %+v", n.id, after)
					})
				}))
		}
		n.rt = roomruntime.New(n.log, fanout.NewMemory(), opts...)
		nodes[i] = n
	}

	// pick routes a request: usually to the directory's owner (as the gateway does); sometimes to a
	// node that still believes it owns the room (a gateway whose cached directory entry predates a
	// takeover); sometimes to a random node. Frozen nodes take nothing.
	pick := func(room string) *fzNode {
		var awake, believers []*fzNode
		for _, n := range nodes {
			if !n.frozen {
				awake = append(awake, n)
				if n.rt.HoldsLease(room) {
					believers = append(believers, n)
				}
			}
		}
		if len(awake) == 0 {
			return nil
		}
		if len(believers) > 0 && rng.Float64() < fzStaleP {
			return believers[rng.Intn(len(believers))]
		}
		if rng.Float64() >= fzMisrouteP {
			if l, ok, _ := truth.Current(ctx, room, s.Now()); ok {
				for _, n := range awake {
					if n.id == l.Owner {
						return n
					}
				}
			}
		}
		return awake[rng.Intn(len(awake))]
	}

	// checkBeliefs counts rooms two awake nodes believe they own at once — the soft guard failing,
	// which this scenario provokes on purpose and the hard guard must make harmless.
	checkBeliefs := func() {
		for _, room := range rooms {
			believers := 0
			for _, n := range nodes {
				if !n.frozen && n.rt.HoldsLease(room) {
					believers++
				}
			}
			if believers > 1 {
				teeth.doubleBelief++
			}
		}
	}

	var attempt func(op *fzOp)
	var attemptOn func(op *fzOp, n *fzNode)
	extra := 0

	// markServed records the epoch a node was just acknowledged under. When that moves the room to a
	// new node, a gateway whose cached directory entry still names the previous one may send it a
	// write moments later — the window in which a skewed old owner still believes it owns the room.
	lastServer := map[string]*fzNode{}
	markServed := func(n *fzNode, room string) {
		if e := grants[n.id][room]; e > served[room] {
			served[room] = e
		}
		prev := lastServer[room]
		lastServer[room] = n
		if prev == nil || prev == n || rng.Float64() >= fzStaleP {
			return
		}
		op := &fzOp{room: room, client: fmt.Sprintf("stale-%d", extra)}
		extra++
		byClient[op.client] = op
		s.Schedule(time.Duration(rng.Int63n(int64(1500*time.Millisecond))), func() {
			if prev.frozen {
				attempt(op)
				return
			}
			attemptOn(op, prev)
		})
	}
	retry := func(op *fzOp) {
		teeth.retries++
		s.Schedule(time.Duration(100+rng.Intn(900))*time.Millisecond, func() { attempt(op) })
	}

	// finish applies a write's outcome. believed is whether the node held the room when the write was
	// sent; frozen is whether the write froze in between.
	finish := func(n *fzNode, op *fzOp, ev *aetherv1.Event, applied bool, err error, frozen bool) {
		if violation != "" {
			t.Fatal(violation)
		}
		switch {
		case errors.Is(err, roomruntime.ErrNotOwner):
			if errors.Is(err, logstore.ErrFenced) {
				if frozen {
					teeth.fencedAfterWake++
				} else {
					teeth.fencedWhileBelieving++
				}
			}
			note("refused %s %s %s", n.id, op.client, err)
			retry(op)
		case errors.Is(err, logstore.ErrConflict):
			note("conflict %s %s", n.id, op.client)
			retry(op)
		case err != nil:
			t.Fatalf("seed %d: %s commit %s: unexpected error %v", seed, n.id, op.client, err)
		case applied:
			op.acked = true
			landedBy[op.client] = ev.GetRoomSeq()
			teeth.commits++
			markServed(n, op.room)
			note("acked %s %s %d", n.id, op.client, ev.GetRoomSeq())
		default:
			// Deduplicated: only possible if an earlier attempt landed and its ack was lost — which
			// this model never does, so a dedup here is a write applied twice or a phantom.
			t.Fatalf("seed %d: %s commit %s was deduplicated without ever landing", seed, n.id, op.client)
		}
		checkBeliefs()
	}

	attempt = func(op *fzOp) {
		n := pick(op.room)
		if n == nil {
			retry(op)
			return
		}
		attemptOn(op, n)
	}

	attemptOn = func(op *fzOp, n *fzNode) {
		body := kvBody("k", op.client)
		if rng.Float64() >= fzFreezeP {
			ev, applied, err := n.rt.Commit(ctx, op.room, op.client, 1, body)
			finish(n, op, ev, applied, err, false)
			return
		}

		// Freeze this write after its ownership check: the commit runs on its own goroutine and
		// parks in its Append. Exactly one goroutine runs at a time — the simulator waits for the
		// commit to either park or finish — so the run stays deterministic.
		n.log.park = true
		n.log.parked, n.log.wake = make(chan struct{}), make(chan struct{})
		type result struct {
			ev      *aetherv1.Event
			applied bool
			err     error
		}
		done := make(chan result, 1)
		go func() {
			ev, applied, err := n.rt.Commit(ctx, op.room, op.client, 1, body)
			done <- result{ev, applied, err}
		}()
		select {
		case res := <-done: // refused before it reached the Append: nothing to freeze
			n.log.park = false
			finish(n, op, res.ev, res.applied, res.err, false)
			return
		case <-n.log.parked:
		}
		n.frozen = true
		teeth.freezes++
		owner := ""
		if l, ok, _ := truth.Current(ctx, op.room, s.Now()); ok {
			owner = l.Owner
		}
		note("freeze %s %s", n.id, op.client)
		s.Schedule(time.Second+time.Duration(rng.Int63n(int64(2*fzTTL))), func() {
			// (A lease that merely lapsed, with nobody claiming, is not a takeover: the woken write
			// may still be the newest term, and landing is then correct.)
			if l, ok, _ := truth.Current(ctx, op.room, s.Now()); ok && l.Owner != owner {
				teeth.takeoverDuringFreeze++
			}
			close(n.log.wake)
			res := <-done
			n.frozen = false
			note("wake %s %s", n.id, op.client)
			finish(n, op, res.ev, res.applied, res.err, true)
		})
	}

	for i := range fzWrites {
		op := &fzOp{room: rooms[rng.Intn(fzRooms)], client: fmt.Sprintf("c-%d", i)}
		byClient[op.client] = op
		s.Schedule(time.Duration(rng.Int63n(int64(fzHorizon))), func() { attempt(op) })
	}
	for range fzJoins {
		room := rooms[rng.Intn(fzRooms)]
		s.Schedule(time.Duration(rng.Int63n(int64(fzHorizon))), func() {
			n := pick(room)
			if n == nil {
				return
			}
			joined, err := n.rt.Join(ctx, room)
			switch {
			case errors.Is(err, roomruntime.ErrNotOwner):
				note("join refused %s %s", n.id, room)
			case err != nil:
				t.Fatalf("seed %d: %s join %s: %v", seed, n.id, room, err)
			default:
				teeth.joins++
				if got := joined.GetSnapshot(); !proto.Equal(got.GetState(), stateAt(room, got.GetRoomSeq())) {
					t.Fatalf("seed %d: %s served %s at %d as %v, and its log makes it %v",
						seed, n.id, room, got.GetRoomSeq(), got.GetState(), stateAt(room, got.GetRoomSeq()))
				}
				markServed(n, room)
				note("joined %s %s %d", n.id, room, joined.GetCurrentSeq())
			}
			checkBeliefs()
		})
	}

	if steps := s.Run(5_000_000); violation != "" {
		t.Fatal(violation)
	} else if steps == 5_000_000 {
		t.Fatalf("seed %d: simulation hit the step cap", seed)
	}

	// Every write was retried to completion; now the log must be exactly the acknowledged writes.
	for _, room := range rooms {
		floor, err := mem.Floor(ctx, room)
		if err != nil {
			t.Fatal(err)
		}
		kept, err := mem.ReadWithEpochs(ctx, room, floor)
		if err != nil {
			t.Fatalf("seed %d: read %s: %v", seed, room, err)
		}
		stored := written[room]
		if uint64(len(stored)) != floor+uint64(len(kept)) {
			t.Fatalf("seed %d: %s took %d events, and keeps %d above %d", seed, room, len(stored), len(kept), floor)
		}
		for i, se := range kept {
			if was := stored[floor+uint64(i)]; was.Epoch != se.Epoch || !proto.Equal(was.Event, se.Event) {
				t.Fatalf("seed %d: %s holds %v, and took %v", seed, room, se, was)
			}
		}
		last := roomruntime.New(mem, fanout.NewMemory(), roomruntime.WithNodeID("last"), roomruntime.WithCoordinator(truth),
			roomruntime.WithClock(func() time.Time { return s.Now().Add(time.Hour) }))
		if joined, err := last.Join(ctx, room); err != nil || joined.GetCurrentSeq() != uint64(len(stored)) ||
			!proto.Equal(joined.GetSnapshot().GetState(), stateAt(room, uint64(len(stored)))) {
			t.Fatalf("seed %d: a last node restores %s as %v, %v", seed, room, joined, err)
		}
		var prevEpoch uint64
		for i, se := range stored {
			ev := se.Event
			if ev.GetRoomSeq() != uint64(i+1) {
				t.Fatalf("seed %d: %s room_seq at %d = %d (gap or overwrite)", seed, room, i, ev.GetRoomSeq())
			}
			if se.Epoch < prevEpoch {
				t.Fatalf("seed %d: %s epoch fell from %d to %d at seq %d", seed, room, prevEpoch, se.Epoch, ev.GetRoomSeq())
			}
			prevEpoch = se.Epoch
			op := byClient[ev.GetOriginClientId()]
			if op == nil || op.room != room {
				t.Fatalf("seed %d: %s holds a write nobody sent: %v", seed, room, ev)
			}
			if op.landed {
				t.Fatalf("seed %d: %s landed twice", seed, op.client)
			}
			op.landed = true
			if !op.acked || landedBy[op.client] != ev.GetRoomSeq() {
				t.Fatalf("seed %d: %s is in the log at %d but was acked=%v at %d", seed, op.client,
					ev.GetRoomSeq(), op.acked, landedBy[op.client])
			}
		}
	}
	for _, op := range byClient {
		if !op.acked || !op.landed {
			t.Fatalf("seed %d: write %s acked=%v landed=%v — lost", seed, op.client, op.acked, op.landed)
		}
	}
	return teeth, trace.Sum64()
}
