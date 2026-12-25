package roomruntime_test

import (
	"context"
	"errors"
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

// slowLog makes every full read (the rebuild of a room) take delay, honouring the read's context
// the way a real SDK call does: a cancelled read fails.
type slowLog struct {
	logstore.LogStore
	delay     time.Duration
	fullReads atomic.Int64
}

func (l *slowLog) Read(ctx context.Context, roomID string, fromSeq uint64) ([]*aetherv1.Event, error) {
	if fromSeq == 0 {
		l.fullReads.Add(1)
		select {
		case <-time.After(l.delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return l.LogStore.Read(ctx, roomID, fromSeq)
}

// heldRead is one full read parked by gatedLog until the test lets it go.
type heldRead struct {
	room    string
	release chan struct{}
}

// gatedLog parks every full read of the rooms in held until the test releases that read.
type gatedLog struct {
	logstore.LogStore
	held    map[string]bool
	entered chan heldRead

	mu        sync.Mutex
	fullReads map[string]int
}

func newGatedLog(inner logstore.LogStore, rooms ...string) *gatedLog {
	g := &gatedLog{LogStore: inner, held: map[string]bool{}, entered: make(chan heldRead, 16), fullReads: map[string]int{}}
	for _, room := range rooms {
		g.held[room] = true
	}
	return g
}

func (g *gatedLog) Read(ctx context.Context, roomID string, fromSeq uint64) ([]*aetherv1.Event, error) {
	if fromSeq == 0 {
		g.mu.Lock()
		g.fullReads[roomID]++
		g.mu.Unlock()
		if g.held[roomID] {
			h := heldRead{roomID, make(chan struct{})}
			g.entered <- h
			select {
			case <-h.release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
	}
	return g.LogStore.Read(ctx, roomID, fromSeq)
}

func (g *gatedLog) reads(roomID string) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.fullReads[roomID]
}

func (g *gatedLog) next(t *testing.T) heldRead {
	t.Helper()
	select {
	case h := <-g.entered:
		return h
	case <-time.After(5 * time.Second):
		t.Fatal("no full read started")
		return heldRead{}
	}
}

// seedRoom writes n events to the room through a throwaway node, then hands the lease back, so the
// node under test has to rebuild the room from the log.
func seedRoom(t *testing.T, log logstore.LogStore, co coord.Coordinator, room string, n int) {
	t.Helper()
	seeder := roomruntime.New(log, fanout.NewMemory(), roomruntime.WithNodeID("seeder"), roomruntime.WithCoordinator(co))
	for i := range n {
		mustCommit(t, seeder, room, "s", uint64(i+1))
	}
	if err := seeder.Release(context.Background(), room); err != nil {
		t.Fatal(err)
	}
}

// The reviewer's case for #76: the gateway bounds an owner call at 5s, and the room takes 6s to read.
// The first call gives up at 5s (the gateway answers UNAVAILABLE). The read must not die with it: it
// runs on under the owner's own bound, the gateway's retry joins it, and the room is read ONCE. If
// the read died with its caller, every retry would start it again from zero and the room would
// never come back.
func TestARebuildOutlivesTheCallerThatGaveUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mem, co := logstore.NewMemory(), coord.NewMemory()
		seedRoom(t, mem, co, "room", 3)
		slow := &slowLog{LogStore: mem, delay: 6 * time.Second}
		a := roomruntime.New(slow, fanout.NewMemory(), roomruntime.WithNodeID("A"), roomruntime.WithCoordinator(co))
		a.Start() // a 6s read outlasts the 6s lease; the loop renews a room while it is being rebuilt
		defer a.Stop()

		first, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := a.Join(first, "room")
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("first Join (5s bound, 6s read) = %v, want its deadline exceeded", err)
		}

		retry, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		joined, err := a.Join(retry, "room")
		if err != nil {
			t.Fatalf("retry Join = %v, want the room once the first read lands", err)
		}
		if joined.GetCurrentSeq() != 3 {
			t.Fatalf("retry joined at seq %d, want 3", joined.GetCurrentSeq())
		}
		if _, err := a.Join(retry, "room"); err != nil {
			t.Fatalf("third Join = %v", err)
		}
		if got := slow.fullReads.Load(); got != 1 {
			t.Fatalf("full reads = %d, want 1 — the retry started the read again instead of joining it", got)
		}
	})
}

// One room's slow rebuild must not stall the node. The node lock is the whole node's, so a full Read
// held under it would freeze every other room's commits and joins behind one room's read.
func TestASlowRebuildDoesNotStallOtherRooms(t *testing.T) {
	ctx := context.Background()
	mem, co := logstore.NewMemory(), coord.NewMemory()
	seedRoom(t, mem, co, "slow", 2)
	gated := newGatedLog(mem, "slow")
	a := roomruntime.New(gated, fanout.NewMemory(), roomruntime.WithNodeID("A"), roomruntime.WithCoordinator(co))

	slowJoined := make(chan error, 1)
	go func() {
		_, err := a.Join(ctx, "slow")
		slowJoined <- err
	}()
	held := gated.next(t)

	other := make(chan error, 1)
	go func() {
		if _, _, err := a.Commit(ctx, "fast", "x", 1, kvBody("k", "v")); err != nil {
			other <- err
			return
		}
		_, err := a.Join(ctx, "fast")
		other <- err
	}()
	select {
	case err := <-other:
		if err != nil {
			t.Fatalf("another room while one rebuilds: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("another room's Commit/Join stalled behind one room's rebuild — the read holds the node lock")
	}

	close(held.release)
	if err := <-slowJoined; err != nil {
		t.Fatalf("the slow room's Join = %v", err)
	}
}

// A read started in one term is never served in a later one. A's Join starts reading the room under
// its first term; while the read is parked, A releases the room, B takes it and writes seq 3, and A
// takes it back under a new token (a second Join). The first read predates the new term's fence and
// misses B's write. It must be thrown away: both Joins have to come back with B's write in them.
func TestARebuildFromAnEndedTermIsNotServed(t *testing.T) {
	ctx := context.Background()
	mem, co := logstore.NewMemory(), coord.NewMemory()
	seedRoom(t, mem, co, "room", 2)
	gated := newGatedLog(mem, "room")
	a := roomruntime.New(gated, fanout.NewMemory(), roomruntime.WithNodeID("A"), roomruntime.WithCoordinator(co))
	b := roomruntime.New(mem, fanout.NewMemory(), roomruntime.WithNodeID("B"), roomruntime.WithCoordinator(co))

	type result struct {
		seq uint64
		err error
	}
	join := func() <-chan result {
		ch := make(chan result, 1)
		go func() {
			j, err := a.Join(ctx, "room")
			ch <- result{j.GetCurrentSeq(), err}
		}()
		return ch
	}
	firstJoin := join()
	oldRead := gated.next(t) // the first term's read, parked
	firstTerm := a.FencedEpoch("room")

	if err := a.Release(ctx, "room"); err != nil {
		t.Fatal(err)
	}
	mustCommit(t, b, "room", "b", 1) // seq 3, under B's term
	if err := b.Release(ctx, "room"); err != nil {
		t.Fatal(err)
	}
	secondJoin := join()
	newRead := gated.next(t) // the new term's own read, after its fence
	if a.FencedEpoch("room") <= firstTerm {
		t.Fatalf("A's second term is at epoch %d, want above its first, %d", a.FencedEpoch("room"), firstTerm)
	}

	close(oldRead.release) // the stale read lands first
	waitFor(t, "the first Join to wait on the new term's read", func() bool { return a.RebuildWaiters("room") == 2 })
	close(newRead.release)

	for i, ch := range []<-chan result{firstJoin, secondJoin} {
		r := <-ch
		if r.err != nil || r.seq != 3 {
			t.Fatalf("Join %d = seq %d, err %v; want seq 3 — a read from an ended term was served", i+1, r.seq, r.err)
		}
	}
	if got := gated.reads("room"); got != 2 {
		t.Fatalf("full reads = %d, want 2 (one per term)", got)
	}
}

// A read can outlast the lease. A 6s lease and an 8s read, with one caller willing to wait: while
// the read runs nobody else touches the room, so only the renewal loop can keep the term alive. If
// it lapsed, the caller's next look would re-claim under a new token, throw the read away and start
// it again, and an 8s room would never be served on a 6s lease.
func TestARebuildLongerThanTheLeaseKeepsItsTerm(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mem, co := logstore.NewMemory(), coord.NewMemory()
		seedRoom(t, mem, co, "room", 3)
		slow := &slowLog{LogStore: mem, delay: 8 * time.Second}
		a := roomruntime.New(slow, fanout.NewMemory(), roomruntime.WithNodeID("A"), roomruntime.WithCoordinator(co))
		a.Start()
		defer a.Stop()

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		joined, err := a.Join(ctx, "room")
		if err != nil || joined.GetCurrentSeq() != 3 {
			t.Fatalf("Join over an 8s read on a 6s lease = seq %d, err %v; want seq 3", joined.GetCurrentSeq(), err)
		}
		if got := slow.fullReads.Load(); got != 1 {
			t.Fatalf("full reads = %d, want 1 — the lease lapsed under the read and the term changed", got)
		}
	})
}
