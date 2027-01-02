package roomruntime_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/fanout"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

// The DSTs run one call at a time, so they cannot see what a node does with many store calls out at
// once. TestConcurrentRequestsUnderRandomFaults can: three nodes share a few rooms, and every kind of
// request runs at the same time over a store whose calls are slow, lost, or applied with the answer
// lost. Time is synctest's, so a run of 12 s takes a fraction of one. The faults are drawn from the
// seed, but goroutines are scheduled freely: a failing seed is likely to fail again, not certain to.

// faultyStore draws what happens to each store call.
type faultyStore struct {
	mu   sync.Mutex
	rng  *rand.Rand
	calm atomic.Bool // no faults from now on
}

var errNoAnswer = errors.New("the store did not answer")

// call runs op, a store call, under a random fault: up to 40 ms on the way there and back, once in a
// while up to 1.5 s more; 1 in 25 never arrives, 1 in 25 is applied and its answer lost. A caller that
// leaves while the call is on its way back leaves an applied call behind, as with a real store.
func (f *faultyStore) call(ctx context.Context, op func(context.Context) error) error {
	there, back, lost, noAnswer := time.Millisecond, time.Millisecond, false, false
	if !f.calm.Load() {
		f.mu.Lock()
		delay := func() time.Duration {
			d := time.Duration(f.rng.IntN(40)) * time.Millisecond
			if f.rng.IntN(12) == 0 {
				d += time.Duration(f.rng.IntN(1500)) * time.Millisecond
			}
			return d
		}
		there, back, lost, noAnswer = delay(), delay(), f.rng.IntN(25) == 0, f.rng.IntN(25) == 0
		f.mu.Unlock()
	}
	if err := sleepCtx(ctx, there); err != nil {
		return err
	}
	if lost {
		return errNoAnswer
	}
	err := op(context.WithoutCancel(ctx))
	if werr := sleepCtx(ctx, back); werr != nil {
		return werr
	}
	if noAnswer {
		return errNoAnswer
	}
	return err
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	select {
	case <-time.After(d):
		return ctx.Err()
	case <-ctx.Done():
		return ctx.Err()
	}
}

type faultyLog struct {
	logstore.LogStore
	f *faultyStore
}

func (l faultyLog) Append(ctx context.Context, room string, seq, epoch uint64, ev *aetherv1.Event) error {
	return l.f.call(ctx, func(ctx context.Context) error { return l.LogStore.Append(ctx, room, seq, epoch, ev) })
}

func (l faultyLog) Fence(ctx context.Context, room string, epoch uint64) error {
	return l.f.call(ctx, func(ctx context.Context) error { return l.LogStore.Fence(ctx, room, epoch) })
}

func (l faultyLog) Read(ctx context.Context, room string, from uint64) (evs []*aetherv1.Event, err error) {
	err = l.f.call(ctx, func(ctx context.Context) (err error) {
		evs, err = l.LogStore.Read(ctx, room, from)
		return err
	})
	return evs, err
}

type faultyLeases struct {
	coord.Coordinator
	f   *faultyStore
	out *atomic.Int64 // this node's Claims and Renews whose answer is not back yet
}

func (c faultyLeases) lease(
	ctx context.Context, op func(context.Context) (coord.Lease, bool, error),
) (l coord.Lease, ok bool, err error) {
	c.out.Add(1)
	defer c.out.Add(-1)
	if err = c.f.call(ctx, func(ctx context.Context) (err error) { l, ok, err = op(ctx); return err }); err != nil {
		return coord.Lease{}, false, err
	}
	return l, ok, nil
}

func (c faultyLeases) Claim(
	ctx context.Context, room, owner, addr string, now time.Time, ttl time.Duration,
) (coord.Lease, bool, error) {
	return c.lease(ctx, func(ctx context.Context) (coord.Lease, bool, error) {
		return c.Coordinator.Claim(ctx, room, owner, addr, now, ttl)
	})
}

func (c faultyLeases) Renew(
	ctx context.Context, room, owner string, now time.Time, ttl time.Duration,
) (coord.Lease, bool, error) {
	return c.lease(ctx, func(ctx context.Context) (coord.Lease, bool, error) {
		return c.Coordinator.Renew(ctx, room, owner, now, ttl)
	})
}

func (c faultyLeases) Current(ctx context.Context, room string, now time.Time) (coord.Lease, bool, error) {
	return c.lease(ctx, func(ctx context.Context) (coord.Lease, bool, error) {
		return c.Coordinator.Current(ctx, room, now)
	})
}

func (c faultyLeases) Release(ctx context.Context, room, owner string) error {
	return c.f.call(ctx, func(ctx context.Context) error { return c.Coordinator.Release(ctx, room, owner) })
}

func TestConcurrentRequestsUnderRandomFaults(t *testing.T) {
	var did faultCounts
	for seed := range uint64(6) {
		t.Run(fmt.Sprint("seed=", seed), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				run := &faultRun{t: t, seed: seed, did: &did, faults: &faultyStore{rng: rand.New(rand.NewPCG(seed, 1))}, log: logstore.NewMemory()}
				switch seed % 3 {
				case 0:
					run.leases = coord.NewMemory()
				case 1:
					run.leases, run.theft = coord.NewMemory(), true
				case 2:
					run.leases, run.lww = newLWW(), true // late_renew_test.go
				}
				run.play()
			})
		})
	}
	// The runs together must have done what they are for.
	if did.commits.Load() < 500 || did.ended.Load() == 0 || did.released.Load() == 0 || did.stolen.Load() == 0 ||
		did.caughtUp.Load() == 0 || did.compared.Load() == 0 {
		t.Errorf("too tame")
	}
	t.Logf("%d commits confirmed, %d streams ended, %d rooms released, %d leases taken away, "+
		"%d rooms caught up after a write without an answer, %d joins compared with the log",
		did.commits.Load(), did.ended.Load(), did.released.Load(), did.stolen.Load(), did.caughtUp.Load(), did.compared.Load())
}

type faultCounts struct{ commits, ended, released, stolen, caughtUp, compared atomic.Int64 }

const (
	faultNodes, faultRooms, faultClients = 3, 5, 3
	faultTTL                             = 2 * time.Second
)

type faultRun struct {
	t      *testing.T
	seed   uint64
	faults *faultyStore
	log    *logstore.Memory
	leases coord.Coordinator
	theft  bool // leases vanish behind their owner's back
	lww    bool // a late write can shorten a lease
	nodes  [faultNodes]*roomruntime.Runtime
	out    [faultNodes]atomic.Int64 // see faultyLeases
	// confirmed[room][client] is how many commits the client was told are in the log.
	confirmed [faultRooms][faultClients]uint64
	did       *faultCounts
}

func faultRoom(i int) string { return fmt.Sprint("room-", i) }

func (f *faultRun) play() {
	for i := range f.nodes {
		f.nodes[i] = roomruntime.New(faultyLog{f.log, f.faults}, fanout.NewMemory(),
			roomruntime.WithNodeID(fmt.Sprint("N", i)), roomruntime.WithAddr("n.example:7001"),
			roomruntime.WithCoordinator(faultyLeases{f.leases, f.faults, &f.out[i]}), roomruntime.WithLeaseTTL(faultTTL),
			roomruntime.WithMaxRooms(faultRooms-1), roomruntime.WithLeaseParallelism(3))
		f.nodes[i].Start()
	}
	ctx, stop := context.WithCancel(bg)
	var all sync.WaitGroup
	loop := func(id uint64, step func(ctx context.Context, r *rand.Rand)) {
		r := rand.New(rand.NewPCG(f.seed, 100+id))
		all.Go(func() {
			for ctx.Err() == nil {
				step(ctx, r)
			}
		})
	}
	for room := range faultRooms {
		id := uint64(room * 10)
		for client := range faultClients {
			loop(id+uint64(client), f.commitStep(room, client))
		}
		loop(id+7, f.joinStep(room))
		loop(id+8, f.tailStep(room))
		loop(id+9, f.cursorStep(room))
	}
	loop(90, f.operatorStep)
	loop(91, f.watchStep)
	time.Sleep(12 * time.Second) // six leases long
	stop()
	all.Wait()
	f.finish()
}

// node picks where a request goes: mostly to the owner the directory names, sometimes anywhere.
func (f *faultRun) node(r *rand.Rand, room int) *roomruntime.Runtime {
	if l, ok, _ := f.leases.Current(bg, faultRoom(room), time.Now()); ok && r.IntN(20) != 0 {
		for i, n := range f.nodes {
			if l.Owner == fmt.Sprint("N", i) {
				return n
			}
		}
	}
	return f.nodes[r.IntN(faultNodes)]
}

// commitStep sends the client's next commit, and the same one again until it is confirmed, giving up
// on each try after a while as the gateway does.
func (f *faultRun) commitStep(room, client int) func(context.Context, *rand.Rand) {
	return func(ctx context.Context, r *rand.Rand) {
		seq := f.confirmed[room][client] + 1
		cctx, cancel := context.WithTimeout(ctx, time.Duration(200+r.IntN(1500))*time.Millisecond)
		defer cancel()
		if err := commitErr(cctx, f.node(r, room), faultRoom(room), fmt.Sprint("c", client), seq); err == nil {
			f.confirmed[room][client] = seq
			f.did.commits.Add(1)
		}
		time.Sleep(time.Duration(r.IntN(60)) * time.Millisecond)
	}
}

func (f *faultRun) joinStep(room int) func(context.Context, *rand.Rand) {
	return func(ctx context.Context, r *rand.Rand) {
		cctx, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		if j, err := f.node(r, room).Join(cctx, faultRoom(room), roomruntime.ForClient("c0")); err == nil {
			if head, _ := f.log.Head(bg, faultRoom(room)); j.GetCurrentSeq() > head {
				f.t.Errorf("a join of %s at %d, past the log's head %d", faultRoom(room), j.GetCurrentSeq(), head)
			}
			f.compare(room, j)
		}
		time.Sleep(time.Duration(r.IntN(80)) * time.Millisecond)
	}
}

// compare checks that what a join was given is the log up to there, whatever became of the writes in between.
func (f *faultRun) compare(room int, j *aetherv1.Joined) {
	events, err := f.log.Read(bg, faultRoom(room), 0)
	if err != nil {
		return // compacted by now
	}
	var mark uint64
	state := map[string]string{}
	for _, ev := range events[:min(int(j.GetCurrentSeq()), len(events))] { //nolint:gosec // small
		if ev.GetOriginClientId() == "c0" {
			mark = ev.GetOriginClientSeq()
		}
		state[ev.GetBody().GetKvSet().GetKey()] = string(ev.GetBody().GetKvSet().GetValue())
	}
	got := map[string]string{}
	for k, v := range j.GetSnapshot().GetState().GetEntries() {
		got[k] = string(v)
	}
	if j.GetLastClientSeq() != mark || !maps.Equal(got, state) {
		f.t.Errorf("a join of %s at %d has %v and c0's mark %d; the log up to there has %v and %d",
			faultRoom(room), j.GetCurrentSeq(), got, j.GetLastClientSeq(), state, mark)
	}
	f.did.compared.Add(1)
}

// tailStep follows the room from node to node, resuming from its cursor.
func (f *faultRun) tailStep(room int) func(context.Context, *rand.Rand) {
	last := uint64(0)
	return func(ctx context.Context, r *rand.Rand) {
		cctx, cancel := context.WithTimeout(ctx, time.Duration(1+r.IntN(6))*time.Second)
		defer cancel()
		err := f.node(r, room).Tail(cctx, faultRoom(room), last, func(ev *aetherv1.Event) error {
			if ev.GetRoomSeq() != last+1 {
				f.t.Errorf("a reader of %s got room_seq %d after %d", faultRoom(room), ev.GetRoomSeq(), last)
			}
			last = ev.GetRoomSeq()
			return nil
		})
		if errors.Is(err, roomruntime.ErrNotOwner) {
			f.did.ended.Add(1)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (f *faultRun) cursorStep(room int) func(context.Context, *rand.Rand) {
	return func(ctx context.Context, r *rand.Rand) {
		cctx, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		_ = f.node(r, room).Broadcast(cctx, faultRoom(room), "p", presenceBody(&aetherv1.Presence{ParticipantId: "p"}))
		time.Sleep(time.Duration(5+r.IntN(30)) * time.Millisecond)
	}
}

// operatorStep releases rooms, starts and cancels drains and, under theft, takes a lease away.
func (f *faultRun) operatorStep(ctx context.Context, r *rand.Rand) {
	n, room := f.nodes[r.IntN(faultNodes)], faultRoom(r.IntN(faultRooms))
	switch r.IntN(4) {
	case 0, 1:
		cctx, cancel := context.WithTimeout(ctx, time.Duration(50+r.IntN(800))*time.Millisecond)
		defer cancel()
		if n.Release(cctx, room) == nil {
			f.did.released.Add(1)
		}
	case 2:
		n.SetDraining(true)
		time.Sleep(300 * time.Millisecond)
		n.SetDraining(false)
	case 3:
		if l, ok, _ := f.leases.Current(bg, room, time.Now()); ok && f.theft {
			_ = f.leases.Release(bg, room, l.Owner)
			f.did.stolen.Add(1)
		}
	}
	time.Sleep(time.Duration(r.IntN(400)) * time.Millisecond)
}

// watchStep checks what must hold whenever every goroutine of the run is waiting for something:
//   - a node keeps no copy of a room it has no lease record of;
//   - a node that believes it holds a room is the owner the store names. Two exceptions. Under theft
//     belief says nothing. And where a late write can shorten a lease, the node learns of it from the
//     answer, so there it must hold once no Claim or Renew of the node is out.
func (f *faultRun) watchStep(context.Context, *rand.Rand) {
	time.Sleep(23 * time.Millisecond)
	synctest.Wait()
	for i, n := range f.nodes {
		records := n.LeaseRecords()
		for _, room := range n.MaterializedRooms() {
			if !slices.Contains(records, room) {
				f.t.Errorf("N%d keeps a copy of %s with no lease record", i, room)
			}
		}
		if f.theft || (f.lww && f.out[i].Load() > 0) {
			continue
		}
		for room := range faultRooms {
			if !n.HoldsLease(faultRoom(room)) {
				continue
			}
			if l, ok, _ := f.leases.Current(bg, faultRoom(room), time.Now()); !ok || l.Owner != fmt.Sprint("N", i) {
				f.t.Errorf("N%d believes it holds %s, the store names %q (held=%v)", i, faultRoom(room), l.Owner, ok)
			}
		}
	}
}

// finish shuts the nodes down with the store healthy again, and checks what is left.
func (f *faultRun) finish() {
	f.faults.calm.Store(true)
	time.Sleep(4 * time.Second)    // calls still on their way land
	for room := range faultRooms { // that also outlasted every lease: give Shutdown some to hand back
		if err := commitErr(bg, f.nodes[room%faultNodes], faultRoom(room), "last", 1); err != nil {
			f.t.Errorf("a commit with the store healthy again: %v", err)
		}
	}
	for _, n := range f.nodes {
		f.did.caughtUp.Add(int64(n.StoreCounters().CaughtUp)) //nolint:gosec // small
		ctx, cancel := context.WithTimeout(bg, 5*time.Second)
		if err := n.Shutdown(ctx); err != nil {
			f.t.Errorf("Shutdown: %v", err)
		}
		cancel()
		if locks := n.RoomLocks(); locks != 0 {
			f.t.Errorf("%d room locks left after Shutdown", locks)
		}
	}
	for room := range faultRooms {
		name := faultRoom(room)
		if l, ok, _ := f.leases.Current(bg, name, time.Now()); ok {
			f.t.Errorf("%s is still leased to %s after every node shut down", name, l.Owner)
		}
		events, err := f.log.Read(bg, name, 0)
		if err != nil {
			f.t.Fatal(err)
		}
		next := map[string]uint64{}
		for i, ev := range events {
			client := ev.GetOriginClientId()
			next[client]++
			if ev.GetRoomSeq() != uint64(i+1) || ev.GetOriginClientSeq() != next[client] {
				f.t.Fatalf("%s: event %d is room_seq %d, %s/%d; want its commit %d", name, i+1,
					ev.GetRoomSeq(), client, ev.GetOriginClientSeq(), next[client])
			}
		}
		for client, want := range f.confirmed[room] {
			if got := next[fmt.Sprint("c", client)]; got < want {
				f.t.Errorf("%s: c%d was told %d commits are in the log; it has %d", name, client, want, got)
			}
		}
	}
}
