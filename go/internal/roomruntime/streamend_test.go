package roomruntime_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/coord/coordtest"
	"github.com/SamarthParnami/aether/go/internal/fanout"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

// When a node's ownership of a room ends, its streams on that room are handed back with
// ErrNotOwner so each gateway re-resolves and re-subscribes at the new owner. Left open, a durable
// reader trails the new owner through the log poll — a poll late on every event — and an ephemeral
// one goes silent for good, because that tier has no log to fall back on.

func startEphemeralReader(ctx context.Context, t *testing.T, rt *roomruntime.Runtime, room string) <-chan error {
	t.Helper()
	done := make(chan error, 1)
	opened := make(chan struct{})
	go func() {
		done <- rt.TailEphemeral(ctx, room, func(*aetherv1.Ephemeral) error {
			select {
			case <-opened:
			default:
				close(opened)
			}
			return nil
		})
	}()
	// TailEphemeral has no catch-up, so prove the subscription is live with a broadcast of our own.
	deadline := time.After(5 * time.Second)
	for {
		if err := rt.Broadcast(ctx, room, "probe", cursor(0)); err != nil {
			t.Fatalf("probe broadcast: %v", err)
		}
		select {
		case <-opened:
			return done
		case err := <-done:
			t.Fatalf("ephemeral reader ended before it was established: %v", err)
		case <-deadline:
			t.Fatal("ephemeral reader never established")
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// The case renewal cannot see by itself: the node was cut off from the coordinator until its
// confirmed lease ran out, so it no longer renews the room (Renew never gets to say "false"), and
// another node took it over meanwhile. The first pass once the node can reach the directory again
// asks about the room it is still streaming, and ends the streams — within one pass, both tiers.
func TestStreamsEndWithinOnePassOfATakeover(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	mem := coord.NewMemory()
	cutOff := coordtest.New(mem) // A's link to the coordinator; B's is fine
	c := newCluster(mem)
	a, b := c.node("A", roomruntime.WithCoordinator(cutOff)), c.node("B")

	mustCommit(t, a, "room", "x", 1)
	events := startReader(ctx, t, a, "room")
	ephemerals := startEphemeralReader(ctx, t, a, "room")

	cutOff.FailAll(errors.New("dynamodb: unreachable"))
	for i := range 4 { // past A's confirmed lease
		c.clk.advance(testTTL / 3)
		if stats := a.RenewOwned(ctx); stats.Ended != 0 {
			t.Fatalf("pass %d, cut off: %+v — streams ended on no information", i, stats)
		}
	}
	if a.HoldsLease("room") {
		t.Fatal("A still believes it holds a lease it could not renew for over a TTL")
	}

	mustCommit(t, b, "room", "y", 1) // B takes the room over
	cutOff.FailAll(nil)
	if stats := a.RenewOwned(ctx); stats.Ended != 1 { // ONE pass after A can see again
		t.Fatalf("first pass after the takeover: %+v, want the room's streams ended", stats)
	}
	endsWithNotOwner(t, events, "a takeover by another node")
	endsWithNotOwner(t, ephemerals, "a takeover by another node (ephemeral tier)")
}

// While the directory cannot answer, a stream on a room whose lease lapsed is left alone — ending it
// would aim every reader on the node at a coordinator that is already failing. Once the directory
// answers that nobody owns the room, it is ended, so its gateway re-subscribes and the room gets an
// owner again (a reader alone never claims).
func TestAStreamOnALapsedRoomWaitsForTheDirectory(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	faulty := coordtest.New(coord.NewMemory())
	c := newCluster(faulty)
	a := c.node("A")

	mustCommit(t, a, "room", "x", 1)
	events := startReader(ctx, t, a, "room")

	faulty.FailAll(errors.New("dynamodb: unreachable"))
	for range 9 { // three lease lifetimes with no coordinator at all
		c.clk.advance(testTTL / 3)
		if stats := a.RenewOwned(ctx); stats.Ended != 0 {
			t.Fatalf("pass with the directory down ended streams: %+v", stats)
		}
	}
	stillStreaming(t, events, "a coordinator outage")

	faulty.FailAll(nil)
	if stats := a.RenewOwned(ctx); stats.Ended != 1 {
		t.Fatalf("pass once the directory answers 'nobody': %+v, want the streams ended", stats)
	}
	endsWithNotOwner(t, events, "a room nobody owns")
}

// lostRenewAnswers applies every Renew at the store and then, while lose is set, loses the answer:
// the store extended the lease, the node never hears so.
type lostRenewAnswers struct {
	coord.Coordinator
	lose atomic.Bool
}

func (l *lostRenewAnswers) Renew(
	ctx context.Context, roomID, owner string, now time.Time, ttl time.Duration,
) (coord.Lease, bool, error) {
	lease, ok, err := l.Coordinator.Renew(ctx, roomID, owner, now, ttl)
	if err == nil && l.lose.Load() {
		return coord.Lease{}, false, errors.New("dynamodb: request timed out (the write was applied)")
	}
	return lease, ok, err
}

// A stream on a room this node still owns by the store is never ended, however far the node's own
// bookkeeping lags behind. Here every Renew lands at the store but its answer is lost, so by A's
// own record the confirmed lease runs out while the store has kept extending it. The directory
// still names A: the stream stays, and the next request takes the room up again.
func TestAStreamIsNotEndedWhileTheDirectoryNamesThisNode(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	co := &lostRenewAnswers{Coordinator: coord.NewMemory()}
	c := newCluster(co)
	a := c.node("A")

	mustCommit(t, a, "room", "x", 1)
	events := startReader(ctx, t, a, "room")
	c.passTime(ctx, 2*testTTL, a)
	stillStreaming(t, events, "healthy renewal")

	co.lose.Store(true)
	c.clk.advance(testTTL / 3)
	if stats := a.RenewOwned(ctx); stats.Unknown != 1 {
		t.Fatalf("stats = %+v, want the renewal's answer lost", stats)
	}
	c.clk.advance(testTTL - testTTL/3) // A's confirmed lease has run out; the store's has not
	if a.HoldsLease("room") {
		t.Fatal("A believes it holds the room past the lease it saw confirmed")
	}
	if got := c.owner(t, "room"); got != "A" {
		t.Fatalf("directory owner = %q, want A — the lost Renew landed", got)
	}
	if stats := a.RenewOwned(ctx); stats.Ended != 0 {
		t.Fatalf("stats = %+v: the streams were ended while the directory names this node", stats)
	}
	stillStreaming(t, events, "a room the directory still says is ours")

	co.lose.Store(false)
	if _, err := a.Join(ctx, "room"); err != nil {
		t.Fatalf("Join on a room the store still gives A = %v", err)
	}
	if !a.HoldsLease("room") {
		t.Fatal("A did not take the room up again")
	}
	stillStreaming(t, events, "taking the room up again")
}

// Losing a Claim — a request finds another node holding the room — ends the streams too.
func TestStreamsEndWhenAClaimFindsAnotherOwner(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := newCluster(coord.NewMemory())
	a, b := c.node("A"), c.node("B")

	mustCommit(t, a, "room", "x", 1)
	events := startReader(ctx, t, a, "room")
	c.clk.advance(testTTL + time.Second) // A stalled: no pass ran, its lease lapsed
	mustCommit(t, b, "room", "y", 1)

	if _, _, err := a.Commit(ctx, "room", "x", 2, kvBody("k", "v")); !errors.Is(err, roomruntime.ErrNotOwner) {
		t.Fatalf("A commit after B took over = %v, want ErrNotOwner", err)
	}
	endsWithNotOwner(t, events, "a lost claim")
}

// Release hands each room's streams back as it goes, so a drain migrates readers one room at a time;
// Shutdown ends whatever is left. Neither leaves a stream open on a node that no longer owns it.
func TestReleaseAndShutdownEndStreams(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := newCluster(coord.NewMemory())
	a := c.node("A")

	mustCommit(t, a, "room-1", "x", 1)
	mustCommit(t, a, "room-2", "x", 1)
	r1 := startReader(ctx, t, a, "room-1")
	e1 := startEphemeralReader(ctx, t, a, "room-1")
	r2 := startReader(ctx, t, a, "room-2")
	e2 := startEphemeralReader(ctx, t, a, "room-2")

	if err := a.Release(ctx, "room-1"); err != nil {
		t.Fatalf("Release: %v", err)
	}
	endsWithNotOwner(t, r1, "Release")
	endsWithNotOwner(t, e1, "Release (ephemeral tier)")
	stillStreaming(t, r2, "releasing a different room")

	if err := a.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	endsWithNotOwner(t, r2, "Shutdown")
	endsWithNotOwner(t, e2, "Shutdown (ephemeral tier)")
}

// stalledCurrent answers Current from the store at call time, then, while armed, holds that answer
// until the test lets it go — an answer that is stale by the time it arrives.
type stalledCurrent struct {
	coord.Coordinator
	armed   atomic.Bool
	entered chan struct{}
	gate    chan struct{}
}

func (s *stalledCurrent) Current(ctx context.Context, roomID string, now time.Time) (coord.Lease, bool, error) {
	l, ok, err := s.Coordinator.Current(ctx, roomID, now)
	if s.armed.Load() {
		s.entered <- struct{}{}
		<-s.gate
	}
	return l, ok, err
}

// The directory's answer is about the moment it was asked. If a request takes the room back while
// the question is in flight, "nobody owns it" is stale when it lands, and must not end streams on a
// room this node holds again.
func TestAStaleDirectoryAnswerDoesNotEndStreamsOnARoomTakenBack(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	co := &stalledCurrent{Coordinator: coord.NewMemory(), entered: make(chan struct{}), gate: make(chan struct{})}
	c := newCluster(co)
	a := c.node("A")

	mustCommit(t, a, "room", "x", 1)
	events := startReader(ctx, t, a, "room")
	c.clk.advance(testTTL) // nothing renewed it: the lease lapsed and nobody holds the room

	co.armed.Store(true)
	pass := make(chan roomruntime.RenewStats, 1)
	go func() { pass <- a.RenewOwned(ctx) }()
	select {
	case <-co.entered: // the pass asked; the store said "nobody"; the answer is held
	case <-time.After(5 * time.Second):
		t.Fatal("the pass never asked the directory about the lapsed room")
	}
	co.armed.Store(false)
	if _, err := a.Join(ctx, "room"); err != nil { // a request takes the room back meanwhile
		t.Fatalf("Join while the question is in flight = %v", err)
	}
	close(co.gate)

	if stats := <-pass; stats.Ended != 0 {
		t.Fatalf("stats = %+v: a stale \"nobody\" ended the streams of a room this node holds again", stats)
	}
	if !a.HoldsLease("room") {
		t.Fatal("A lost the room it took back")
	}
	stillStreaming(t, events, "a stale directory answer")
}

// TestAStreamThatLeavesLateDoesNotTouchTheNextOnes: a stream can take a while to notice that it was
// ended (it may be parked in a slow send). By then the node may have taken the room again and have new
// readers on it. Those are a set of their own: not ended with the old one, and not closed by it.
func TestAStreamThatLeavesLateDoesNotTouchTheNextOnes(t *testing.T) {
	ctx := context.Background()
	c := newCluster(coord.NewMemory())
	a := c.node("A")
	endedOld, closeOld, err := a.OpenStream(ctx, "room")
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Release(ctx, "room"); err != nil {
		t.Fatal(err)
	}
	<-endedOld
	endedNew, closeNew, err := a.OpenStream(ctx, "room")
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-endedNew:
		t.Fatal("a stream opened after the end joined the ended set")
	default:
	}
	closeOld()
	c.clk.advance(testTTL / 3)
	if st := a.RenewOwned(ctx); st.Renewed != 1 {
		t.Fatalf("a pass after the old stream left: %+v, want the room renewed for the new one", st)
	}
	closeNew()
	c.clk.advance(testTTL / 3)
	if st := a.RenewOwned(ctx); st != (roomruntime.RenewStats{}) {
		t.Fatalf("a pass with no stream open: %+v, want nothing to do", st)
	}
}

// sickCoord is a lease table part of which does not answer: once sick, a Renew of a "sick" room fails
// and a Current on one hangs until its adapter's own bound (a second) runs out.
type sickCoord struct {
	coord.Coordinator
	sick  atomic.Bool
	mu    sync.Mutex
	asked map[string]bool
}

func (c *sickCoord) down(roomID string) bool {
	return c.sick.Load() && strings.HasPrefix(roomID, "sick")
}

func (c *sickCoord) Renew(
	ctx context.Context, roomID, owner string, now time.Time, ttl time.Duration,
) (coord.Lease, bool, error) {
	if c.down(roomID) {
		return coord.Lease{}, false, errors.New("throttled")
	}
	return c.Coordinator.Renew(ctx, roomID, owner, now, ttl)
}

func (c *sickCoord) Current(ctx context.Context, roomID string, now time.Time) (coord.Lease, bool, error) {
	if c.down(roomID) {
		c.mu.Lock()
		c.asked[roomID] = true
		c.mu.Unlock()
		select {
		case <-time.After(time.Second):
			return coord.Lease{}, false, errors.New("timed out")
		case <-ctx.Done():
			return coord.Lease{}, false, ctx.Err()
		}
	}
	return c.Coordinator.Current(ctx, roomID, now)
}

// TestRoomsTheDirectoryIsSilentAboutCostTheOthersNothing: 100 watched rooms have lapsed and the
// directory does not answer about them. Asking takes 16 at a time, a second each: seven seconds a
// pass, longer than a lease. The healthy rooms on the node must be renewed on time all the same, and
// every silent room must still get its turn to be asked about.
func TestRoomsTheDirectoryIsSilentAboutCostTheOthersNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		const ttl, healthy, sick = 6 * time.Second, 20, 100
		co := &sickCoord{Coordinator: coord.NewMemory(), asked: map[string]bool{}}
		a := roomruntime.New(logstore.NewMemory(), fanout.NewMemory(), roomruntime.WithNodeID("A"),
			roomruntime.WithAddr("a.example:7001"), roomruntime.WithCoordinator(co), roomruntime.WithLeaseTTL(ttl))
		a.Start()
		defer a.Stop()
		open := func(room string) <-chan struct{} {
			ended, closeFn, err := a.OpenStream(ctx, room)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(closeFn)
			return ended
		}
		var streams []<-chan struct{}
		for i := range healthy {
			streams = append(streams, open(fmt.Sprintf("healthy-%d", i)))
		}
		for i := range sick {
			streams = append(streams, open(fmt.Sprintf("sick-%d", i)))
		}
		co.sick.Store(true)
		for range 600 { // a minute, ten leases long
			time.Sleep(100 * time.Millisecond)
			for i := range healthy {
				if room := fmt.Sprintf("healthy-%d", i); !a.HoldsLease(room) {
					t.Fatalf("%s lost its lease while the directory was silent about other rooms", room)
				}
			}
		}
		for i, ended := range streams {
			select {
			case <-ended:
				t.Fatalf("stream %d was ended, and nobody said its room had moved", i)
			default:
			}
		}
		co.mu.Lock()
		asked := len(co.asked)
		co.mu.Unlock()
		if asked != sick {
			t.Fatalf("%d of the %d silent rooms were ever asked about", asked, sick)
		}

		// The table is back: the lapsed rooms are nobody's, and their readers are sent on at once.
		co.sick.Store(false)
		time.Sleep(ttl/3 + 100*time.Millisecond)
		for i, ended := range streams[healthy:] {
			select {
			case <-ended:
			default:
				t.Fatalf("the reader of sick-%d is still waiting a pass after the directory answered", i)
			}
		}
	})
}
