package gateway

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect"

	"github.com/SamarthParnami/aether/go/gen/aether/v1/aetherv1connect"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/membership"
)

// snapThenParkDir answers each read from the store as it was when the read STARTED (a GetItem that
// has reached the server), then parks the read until released: a read whose answer predates whatever
// happens while it is in flight. (Based on the #145 review's repro.)
type snapThenParkDir struct {
	coord.Coordinator
	mu    sync.Mutex
	gates []chan struct{} // one per read, in call order
	freed int             // gates released so far
}

func (d *snapThenParkDir) Current(ctx context.Context, roomID string, now time.Time) (coord.Lease, bool, error) {
	l, ok, err := d.Coordinator.Current(ctx, roomID, now)
	g := make(chan struct{})
	d.mu.Lock()
	d.gates = append(d.gates, g)
	d.mu.Unlock()
	select {
	case <-g:
	case <-ctx.Done():
		return coord.Lease{}, false, ctx.Err()
	}
	return l, ok, err
}

func (d *snapThenParkDir) reads() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.gates)
}

// releaseAll lets every read started so far answer.
func (d *snapThenParkDir) releaseAll() {
	d.mu.Lock()
	defer d.mu.Unlock()
	for ; d.freed < len(d.gates); d.freed++ {
		close(d.gates[d.freed])
	}
}

type resolvedAddr struct {
	addr string
	err  error
}

// A plain resolve may share a read in flight, so its answer can predate its own call (the documented
// staleness). A resolve carrying a read mark never does: it waits out the older read and takes the
// next one. Every marked caller shares that one next read, so they stay coalesced.
func TestLocatorMarkedResolveTakesOnlyAReadStartedAfterTheMark(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		base := coord.NewMemory()
		dir := &snapThenParkDir{Coordinator: base}
		loc := NewOwnerLocator(dir)
		bg := context.Background()
		owner := func(ctx context.Context, out chan<- resolvedAddr) {
			_, addr, err := loc.Owner(ctx, "class")
			out <- resolvedAddr{addr, err}
		}

		first := make(chan resolvedAddr, 1)
		go owner(bg, first)
		synctest.Wait() // read 1 is in flight; the store told it "unowned"

		if _, ok, err := base.Claim(bg, "class", "node-b", "10.0.0.2:9090", time.Now(), time.Hour); err != nil || !ok {
			t.Fatalf("claim: %v %v", ok, err)
		}
		mark := loc.readMark() // e.g. the moment the placed node answered FAILED_PRECONDITION

		plain := make(chan resolvedAddr, 1)
		go owner(bg, plain)
		const n = 5
		marked := make(chan resolvedAddr, n)
		for range n {
			go owner(withReadsAfter(bg, mark), marked)
		}
		synctest.Wait()
		if got := dir.reads(); got != 1 {
			t.Fatalf("%d reads while the pre-mark read is in flight, want 1 (marked callers wait it out)", got)
		}

		dir.releaseAll()
		synctest.Wait()
		for _, ch := range []chan resolvedAddr{first, plain} {
			if r := <-ch; !errors.Is(r.err, ErrNoOwner) {
				t.Fatalf("a caller of the pre-claim read got %q, %v; want its answer, ErrNoOwner", r.addr, r.err)
			}
		}
		if got := dir.reads(); got != 2 {
			t.Fatalf("%d marked callers started %d reads in all, want 2 (one shared read after the mark)", n, got)
		}
		dir.releaseAll()
		synctest.Wait()
		for range n {
			if r := <-marked; r.err != nil || r.addr != "10.0.0.2:9090" {
				t.Fatalf("a marked resolve got %q, %v; want the owner since the claim, 10.0.0.2:9090", r.addr, r.err)
			}
		}
	})
}

// The placement-loser race with a stale read in flight: this gateway places the room on node A, A
// refuses (B's claim landed first), and while A was answering, another connection started a
// directory read from before B's claim. The re-resolve must not take that read's "unowned" and ask
// A again: it takes a read from after the refusal and lands on B with its next attempt, keeping
// maxResolveAttempts' spare for a lease that moves again.
func TestWithOwnerReResolveAfterARefusalSkipsAPreRefusalRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		bg := context.Background()
		base := coord.NewMemory()
		dir := &snapThenParkDir{Coordinator: base}
		reg := membership.NewMemory()
		if _, err := reg.Register(bg, membership.Node{ID: "node-a", Addr: "10.0.0.1:9090"}, time.Now(), time.Hour); err != nil {
			t.Fatal(err)
		}
		loc := NewOwnerLocator(dir, WithPlacement(reg, time.Second)) // this gateway's view lacks node-b
		if err := loc.RefreshView(bg); err != nil {
			t.Fatal(err)
		}
		c := &conn{srv: NewServer(DevAuthenticator{Header: "X"}, loc)}
		nodeA, nodeB := loc.clientFor("10.0.0.1:9090"), loc.clientFor("10.0.0.2:9090")

		var mu sync.Mutex
		var asked []string
		aAnswers := make(chan struct{})
		call := func(o aetherv1connect.RoomServiceClient) error {
			mu.Lock()
			switch o {
			case nodeA:
				asked = append(asked, "A")
			case nodeB:
				asked = append(asked, "B")
			default:
				asked = append(asked, "?")
			}
			mu.Unlock()
			if o != nodeA {
				return nil
			}
			<-aAnswers
			return connect.NewWireError(connect.CodeFailedPrecondition, errors.New("not owner: node-b holds the room"))
		}

		done := make(chan error, 1)
		go func() { done <- c.srv.withOwner(bg, "class", failFast, call) }()
		synctest.Wait()
		dir.releaseAll() // read 1: unowned → placed on A, which is now answering
		synctest.Wait()

		stale := make(chan resolvedAddr, 1)
		go func() { // another connection's resolve: read 2 starts from before B's claim
			_, addr, err := loc.Owner(bg, "class")
			stale <- resolvedAddr{addr, err}
		}()
		synctest.Wait()
		if _, ok, err := base.Claim(bg, "class", "node-b", "10.0.0.2:9090", time.Now(), time.Hour); err != nil || !ok {
			t.Fatalf("claim: %v %v", ok, err)
		}
		close(aAnswers) // A refuses: B won

		for range 10 {
			synctest.Wait()
			dir.releaseAll()
		}
		if err := <-done; err != nil {
			t.Fatalf("withOwner = %v, want the request served by the winner", err)
		}
		<-stale
		if want := []string{"A", "B"}; !slices.Equal(asked, want) {
			t.Fatalf("nodes asked = %v, want %v: the re-resolve after the refusal took a read from before it", asked, want)
		}
	})
}
