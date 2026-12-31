package roomruntime_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"sync"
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

// ---- test seams ------------------------------------------------------------------------------

// fakeTicker is a Ticker whose ticks the test delivers by hand. Its channel is unbuffered, so a send
// completes only when the ticker's owner is actually waiting for it.
type fakeTicker struct {
	c       chan time.Time
	stopped atomic.Bool
}

func (f *fakeTicker) C() <-chan time.Time { return f.c }
func (f *fakeTicker) Reset(time.Duration) {}
func (f *fakeTicker) Stop()               { f.stopped.Store(true) }

// send delivers one tick, failing the test if nobody takes it.
func (f *fakeTicker) send(t *testing.T) {
	t.Helper()
	select {
	case f.c <- time.Time{}:
	case <-time.After(5 * time.Second):
		t.Fatal("nobody is waiting on this ticker")
	}
}

// settle delivers two ticks. The second can only be taken once the receiver has finished handling
// the first and is back waiting, so on return the first tick has been fully processed.
func (f *fakeTicker) settle(t *testing.T) {
	t.Helper()
	f.send(t)
	f.send(t)
}

// tickers hands out fakeTickers and lets the test collect them in creation order.
type tickers struct{ made chan *fakeTicker }

func newTickers() *tickers { return &tickers{made: make(chan *fakeTicker, 256)} }

func (ts *tickers) option() roomruntime.Option {
	return roomruntime.WithTicker(func(time.Duration) roomruntime.Ticker {
		ft := &fakeTicker{c: make(chan time.Time)}
		ts.made <- ft
		return ft
	})
}

func (ts *tickers) next(t *testing.T) *fakeTicker {
	t.Helper()
	select {
	case ft := <-ts.made:
		return ft
	case <-time.After(5 * time.Second):
		t.Fatal("no ticker was created")
		return nil
	}
}

// countingCoord counts calls per method — "how many writes hit the lease row" is the question the
// per-subscriber renewal got wrong.
type countingCoord struct {
	coord.Coordinator
	claims, renews, releases atomic.Int64
}

func (c *countingCoord) Claim(
	ctx context.Context, roomID, owner, addr string, now time.Time, ttl time.Duration,
) (coord.Lease, bool, error) {
	c.claims.Add(1)
	return c.Coordinator.Claim(ctx, roomID, owner, addr, now, ttl)
}

func (c *countingCoord) Renew(
	ctx context.Context, roomID, owner string, now time.Time, ttl time.Duration,
) (coord.Lease, bool, error) {
	c.renews.Add(1)
	return c.Coordinator.Renew(ctx, roomID, owner, now, ttl)
}

func (c *countingCoord) Release(ctx context.Context, roomID, owner string) error {
	c.releases.Add(1)
	return c.Coordinator.Release(ctx, roomID, owner)
}

// cluster is a set of runtimes sharing one log, one coordinator and one virtual clock.
type cluster struct {
	log *countingLog
	co  coord.Coordinator
	clk *fakeClock
}

func newCluster(co coord.Coordinator) *cluster {
	return &cluster{
		log: &countingLog{LogStore: logstore.NewMemory()},
		co:  co,
		clk: &fakeClock{t: time.Unix(1000, 0)},
	}
}

func (c *cluster) node(id string, opts ...roomruntime.Option) *roomruntime.Runtime {
	opts = append([]roomruntime.Option{
		roomruntime.WithNodeID(id),
		roomruntime.WithAddr(id + ".example:7001"),
		roomruntime.WithCoordinator(c.co),
		roomruntime.WithClock(c.clk.now),
		roomruntime.WithLeaseTTL(testTTL),
	}, opts...)
	return roomruntime.New(c.log, fanout.NewMemory(), opts...)
}

// owner returns who the directory names for the room right now ("" if nobody).
func (c *cluster) owner(t *testing.T, roomID string) string {
	t.Helper()
	l, ok, err := c.co.Current(context.Background(), roomID, c.clk.now())
	if err != nil {
		t.Fatalf("coord.Current: %v", err)
	}
	if !ok {
		return ""
	}
	return l.Owner
}

// passTime advances the clock in TTL/3 steps for d, running a renewal pass on each runtime at every
// step — what the background loop does in production.
func (c *cluster) passTime(ctx context.Context, d time.Duration, rts ...*roomruntime.Runtime) {
	step := testTTL / 3
	for elapsed := time.Duration(0); elapsed < d; elapsed += step {
		c.clk.advance(step)
		for _, rt := range rts {
			rt.RenewOwned(ctx)
		}
	}
}

func mustCommit(t *testing.T, rt *roomruntime.Runtime, roomID, client string, seq uint64) {
	t.Helper()
	_, applied, err := rt.Commit(context.Background(), roomID, client, seq, kvBody("k", fmt.Sprint(seq)))
	if err != nil || !applied {
		t.Fatalf("commit %s %s/%d: applied=%v err=%v", roomID, client, seq, applied, err)
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// endsWithNotOwner waits for a stream to end and checks it ended with ErrNotOwner — the node handing
// the reader back because its ownership of the room is over.
func endsWithNotOwner(t *testing.T, done <-chan error, what string) {
	t.Helper()
	select {
	case err := <-done:
		if !errors.Is(err, roomruntime.ErrNotOwner) {
			t.Fatalf("%s: the stream ended with %v, want ErrNotOwner", what, err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("%s: the stream was not ended — its gateway would trail the new owner through the "+
			"log poll and lose its ephemerals", what)
	}
}

func stillStreaming(t *testing.T, done <-chan error, what string) {
	t.Helper()
	select {
	case err := <-done:
		t.Fatalf("%s cut an established reader: %v", what, err)
	default:
	}
}

// ---- renewal keeps exactly the rooms being served ----------------------------------------------

// The point of the loop: a room with readers and no writers stays owned for as long as it is read.
// Without renewal its lease lapses one TTL after the last write while this node keeps streaming it,
// and the next node to be asked takes it over from under the readers.
func TestRenewalKeepsARoomWithOnlyReadersOwned(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := newCluster(coord.NewMemory())
	ts := newTickers()
	a, b := c.node("A", ts.option()), c.node("B")

	mustCommit(t, a, "room", "x", 1)
	startReader(ctx, t, a, "room")

	c.passTime(ctx, 4*testTTL, a) // several lease lifetimes, no writes

	if got := c.owner(t, "room"); got != "A" {
		t.Fatalf("directory owner = %q, want A — the read-held room's lease was not renewed", got)
	}
	if !a.HoldsLease("room") {
		t.Fatal("A no longer believes it owns the room it is streaming")
	}
	if _, err := b.Join(ctx, "room"); !errors.Is(err, roomruntime.ErrNotOwner) {
		t.Fatalf("B Join = %v, want ErrNotOwner — B took over a room A is still serving", err)
	}
}

// An ephemeral stream counts as serving the room too: cursors and presence are published on the
// owner's bus, so the owner must stay put while anyone listens.
func TestRenewalKeepsARoomWithAnEphemeralReaderOwned(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := newCluster(coord.NewMemory())
	a := c.node("A")

	mustCommit(t, a, "room", "x", 1)
	got := make(chan struct{}, 1)
	go func() {
		_ = a.TailEphemeral(ctx, "room", func(*aetherv1.Ephemeral) error {
			select {
			case got <- struct{}{}:
			default:
			}
			return nil
		})
	}()
	// Receiving an ephemeral proves the stream subscribed, which it does only after registering.
	waitFor(t, "the ephemeral stream to be established", func() bool {
		if err := a.Broadcast(ctx, "room", "x", &aetherv1.EphemeralBody{}); err != nil {
			t.Fatalf("Broadcast: %v", err)
		}
		select {
		case <-got:
			return true
		default:
			return false
		}
	})

	c.passTime(ctx, 4*testTTL, a)

	if got := c.owner(t, "room"); got != "A" {
		t.Fatalf("directory owner = %q, want A — an ephemeral reader did not keep the room owned", got)
	}
}

// Rooms are classes and classes end. Once the last reader leaves, renewal must stop so the lease
// lapses and the node forgets the room — otherwise the loop pins every room it ever served and the
// capacity cap becomes a lifetime counter again.
func TestRenewalLetsARoomLapseWhenItsLastReaderLeaves(t *testing.T) {
	ctx := context.Background()
	c := newCluster(coord.NewMemory())
	a, b := c.node("A"), c.node("B")

	mustCommit(t, a, "room", "x", 1)
	readerCtx, stopReader := context.WithCancel(ctx)
	done := startReader(readerCtx, t, a, "room")
	c.passTime(ctx, 2*testTTL, a)
	stopReader()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("reader ended with %v, want context.Canceled", err)
	}

	c.passTime(ctx, testTTL+testTTL/3, a)

	if got := c.owner(t, "room"); got != "" {
		t.Fatalf("directory owner = %q after the class ended, want none — renewal is pinning a room "+
			"nobody reads", got)
	}
	if recs := a.LeaseRecords(); len(recs) != 0 {
		t.Fatalf("A still tracks %v after the lease lapsed", recs)
	}
	if rooms := a.MaterializedRooms(); len(rooms) != 0 {
		t.Fatalf("A still holds %v in memory after the lease lapsed", rooms)
	}
	if _, err := b.Join(ctx, "room"); err != nil {
		t.Fatalf("B Join after the room lapsed = %v, want success", err)
	}
}

// The amplification #53 deferred: renewal ran once per SUBSCRIBER, so a 30-student class meant 30
// conditional writes per interval against one lease row — the row every gateway reads to route.
// It must be one Renew per room per pass, and never a Claim.
func TestRenewalIsOnePerRoomNotPerSubscriber(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	co := &countingCoord{Coordinator: coord.NewMemory()}
	c := newCluster(co)
	ts := newTickers()
	a := c.node("A", ts.option())

	mustCommit(t, a, "room", "x", 1)
	var polls []*fakeTicker
	for range 30 {
		startReader(ctx, t, a, "room")
		polls = append(polls, ts.next(t))
	}
	claimsBefore := co.claims.Load()

	c.clk.advance(testTTL / 3)
	for _, p := range polls { // every subscriber's poll fires: none of them may touch the lease
		p.settle(t)
	}
	stats := a.RenewOwned(ctx)

	if got := co.renews.Load(); got != 1 {
		t.Errorf("Renew calls for one room with 30 subscribers = %d, want 1", got)
	}
	if got := co.claims.Load() - claimsBefore; got != 0 {
		t.Errorf("Claim calls from polls and renewal = %d, want 0 — renewal must never claim", got)
	}
	if stats.Renewed != 1 {
		t.Errorf("stats = %+v, want exactly one renewal", stats)
	}
}

// ---- renewal can never TAKE a room (#53 B1) ----------------------------------------------------

// A graceful Release must stay released even though this node still has a reader on the room. A
// renewal that claims lets the node's own reader undo the Release within one interval, and the pod
// exits still holding a lease that names an address about to go dark.
func TestRenewalNeverRetakesAReleasedRoom(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := newCluster(coord.NewMemory())
	ts := newTickers()
	a, b := c.node("A", ts.option()), c.node("B")

	mustCommit(t, a, "room", "x", 1)
	done := startReader(ctx, t, a, "room")
	ts.next(t) // the reader's poll ticker

	if err := a.Release(ctx, "room"); err != nil { // NOT draining: nothing else stops a re-take
		t.Fatalf("Release: %v", err)
	}
	// The release hands the reader back (its gateway re-subscribes at whoever owns the room next),
	// so its poll can no longer tick; renewal passes still run.
	endsWithNotOwner(t, done, "the release")
	for range 3 {
		c.clk.advance(testTTL / 3)
		a.RenewOwned(ctx)
	}

	if got := c.owner(t, "room"); got != "" {
		t.Fatalf("directory owner = %q after Release, want none — A's reader re-took the room", got)
	}
	if _, err := b.Join(ctx, "room"); err != nil {
		t.Fatalf("B Join after A released = %v, want success", err)
	}
}

// The other half of B1: a node whose lease LAPSED (it stalled past the TTL) must not take the room
// back merely because it still has a reader on it. Renew fails on a lapsed lease; Claim would win.
func TestRenewalNeverRetakesALapsedRoom(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := newCluster(coord.NewMemory())
	ts := newTickers()
	a := c.node("A", ts.option())

	mustCommit(t, a, "room", "x", 1)
	startReader(ctx, t, a, "room")
	poll := ts.next(t)

	c.clk.advance(testTTL + time.Second) // A stalled: no renewal ran, the lease lapsed
	poll.settle(t)
	a.RenewOwned(ctx)

	if got := c.owner(t, "room"); got != "" {
		t.Fatalf("directory owner = %q, want none — a lapsed lease was re-taken by a renewal", got)
	}
	if a.HoldsLease("room") {
		t.Fatal("A believes it owns a room whose lease lapsed")
	}
}

// ---- what each Renew answer means --------------------------------------------------------------

// renewSaysLost answers "not held" for chosen rooms, as a store with a different view would.
type renewSaysLost struct {
	coord.Coordinator
	lost atomic.Bool
}

func (r *renewSaysLost) Renew(
	ctx context.Context, roomID, owner string, now time.Time, ttl time.Duration,
) (coord.Lease, bool, error) {
	if r.lost.Load() {
		return coord.Lease{}, false, nil
	}
	return r.Coordinator.Renew(ctx, roomID, owner, now, ttl)
}

// A definite "you do not hold this" drops the room: stop acting as owner, forget the materialized
// copy (another node may be writing), and end its streams with ErrNotOwner so their gateways
// re-subscribe at the real owner. Left alone, a reader would trail the new owner through the log
// poll (a poll late on every event) and its paired ephemeral stream would go silent for good.
func TestRenewFalseDropsTheRoomAndEndsItsStreams(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	co := &renewSaysLost{Coordinator: coord.NewMemory()}
	c := newCluster(co)
	a := c.node("A")

	mustCommit(t, a, "room", "x", 1)
	done := startReader(ctx, t, a, "room")

	co.lost.Store(true)
	c.clk.advance(testTTL / 3)
	if stats := a.RenewOwned(ctx); stats.Lost != 1 {
		t.Fatalf("stats = %+v, want one lost lease", stats)
	}
	if a.HoldsLease("room") {
		t.Fatal("A still believes it owns a room the store says it lost")
	}
	if rooms := a.MaterializedRooms(); len(rooms) != 0 {
		t.Fatalf("A kept %v materialized after losing the lease — a later write would start from it", rooms)
	}
	endsWithNotOwner(t, done, "losing the lease")
}

// An unanswered Renew is NOT a loss. The node keeps serving on the lease it already has — dropping
// would turn a store blip into a re-home of every room on the node — and stops believing only when
// the confirmed lease runs out, which is exactly when another node may claim it.
func TestRenewErrorKeepsServingUntilTheConfirmedLeaseRunsOut(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	faulty := coordtest.New(coord.NewMemory())
	c := newCluster(faulty)
	a, b := c.node("A"), c.node("B")

	mustCommit(t, a, "room", "x", 1)
	done := startReader(ctx, t, a, "room")
	readsBefore := c.log.reads.Load()

	faulty.FailRenew(errors.New("dynamodb: throttled"))
	c.clk.advance(testTTL / 3)
	if stats := a.RenewOwned(ctx); stats.Unknown != 1 || stats.Lost != 0 {
		t.Fatalf("stats = %+v, want one unknown and no loss", stats)
	}
	if !a.HoldsLease("room") {
		t.Fatal("an unanswered Renew made A stop serving a room it still holds")
	}
	if rooms := a.MaterializedRooms(); !slices.Equal(rooms, []string{"room"}) {
		t.Fatalf("materialized = %v, want [room] — an unanswered Renew dropped the room's state", rooms)
	}
	stillStreaming(t, done, "an unanswered Renew on a lease that is still confirmed")

	// Still failing as the confirmed lease runs out: A must stop believing at its expiry, not later.
	// The directory still answers and names nobody, so the pass also ends A's stream: its gateway
	// re-resolves instead of trailing whichever node takes the room next.
	c.clk.advance(testTTL - testTTL/3)
	if stats := a.RenewOwned(ctx); stats.Ended != 1 {
		t.Fatalf("stats = %+v, want the lapsed room's streams ended", stats)
	}
	if a.HoldsLease("room") {
		t.Fatal("A believes it owns the room past the lease the store confirmed — ambiguity must " +
			"freeze, never assume ownership")
	}
	endsWithNotOwner(t, done, "A's confirmed lease running out")
	if _, err := b.Join(ctx, "room"); err != nil {
		t.Fatalf("B Join after A's confirmed lease ran out = %v, want success", err)
	}
	if c.log.reads.Load() == readsBefore {
		t.Fatal("expected B's takeover to rebuild from the log")
	}
}

// blockingRenew holds every Renew until released, then passes it through — or, with answer set,
// answers *answer without touching the store. Enough to interleave other calls with a pass in flight.
type blockingRenew struct {
	coord.Coordinator
	entered chan struct{}
	release chan struct{}
	answer  *bool
}

func (b *blockingRenew) Renew(
	ctx context.Context, roomID, owner string, now time.Time, ttl time.Duration,
) (coord.Lease, bool, error) {
	b.entered <- struct{}{}
	<-b.release
	if b.answer != nil {
		return coord.Lease{}, *b.answer, nil
	}
	return b.Coordinator.Renew(ctx, roomID, owner, now, ttl)
}

// #53 S1: a renewal pass must not hold the node-wide lock across the coord round-trip, or a slow
// store convoys every commit on the node behind it.
func TestRenewalDoesNotHoldTheNodeLockAcrossTheStore(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	br := &blockingRenew{
		Coordinator: coord.NewMemory(),
		entered:     make(chan struct{}, 1),
		release:     make(chan struct{}),
	}
	c := newCluster(br)
	a := c.node("A")

	mustCommit(t, a, "room", "x", 1)
	startReader(ctx, t, a, "room")

	passDone := make(chan struct{})
	go func() { a.RenewOwned(ctx); close(passDone) }()
	<-br.entered // the pass is now inside coord.Renew

	commitDone := make(chan error, 1)
	go func() {
		_, _, err := a.Commit(ctx, "other-room", "y", 1, kvBody("k", "v"))
		commitDone <- err
	}()
	select {
	case err := <-commitDone:
		close(br.release)
		if err != nil {
			t.Fatalf("commit during a renewal pass: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Error("a commit on another room waited for a renewal pass's coord call — the pass holds " +
			"the node-wide lock across the store")
		close(br.release)
		<-commitDone
	}
	<-passDone
}

// An answer is about the lease it renewed. If that record was released and re-granted while the
// Renew was in flight, a stale "lost" must not drop the NEW grant.
func TestRenewAnswerNeverAppliesToANewerGrant(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	lost := false
	br := &blockingRenew{
		Coordinator: coord.NewMemory(),
		entered:     make(chan struct{}, 1),
		release:     make(chan struct{}),
		answer:      &lost,
	}
	c := newCluster(br)
	a := c.node("A")

	mustCommit(t, a, "room", "x", 1)
	startReader(ctx, t, a, "room")

	passDone := make(chan struct{})
	go func() { a.RenewOwned(ctx); close(passDone) }()
	<-br.entered

	// Meanwhile the room is released and re-claimed: a fresh grant with a new fencing token.
	if err := a.Release(ctx, "room"); err != nil {
		t.Fatalf("Release: %v", err)
	}
	mustCommit(t, a, "room", "x", 2)

	close(br.release) // the stale pass now answers "lost"
	<-passDone

	if !a.HoldsLease("room") {
		t.Fatal("a stale Renew answer dropped a newer grant of the same room")
	}
}

// ---- Shutdown (#51 review findings) ------------------------------------------------------------

// (a) A release that failed must be retried by the next Shutdown. Forgetting the room on failure
// made a retried Shutdown return nil while the lease was still held — a clean-looking exit that
// strands the room for a full TTL.
func TestShutdownRetriesAFailedRelease(t *testing.T) {
	ctx := context.Background()
	faulty := coordtest.New(coord.NewMemory())
	c := newCluster(faulty)
	a, b := c.node("A"), c.node("B")

	mustCommit(t, a, "room", "x", 1)

	faulty.FailRelease(errStore)
	if err := a.Shutdown(ctx); !errors.Is(err, errStore) {
		t.Fatalf("first Shutdown = %v, want it to wrap %v", err, errStore)
	}
	faulty.FailRelease(nil) // the store recovers

	if err := a.Shutdown(ctx); err != nil {
		t.Fatalf("retried Shutdown = %v, want nil", err)
	}
	// No clock advance: B can have the room now only if the retry really released it.
	if _, err := b.Join(ctx, "room"); err != nil {
		t.Fatalf("B Join after the retried Shutdown = %v — the retry returned nil without "+
			"releasing the lease", err)
	}
}

// A single Release that fails is retried by Shutdown too, and its room is not served meanwhile.
func TestShutdownRetriesAFailedSingleRelease(t *testing.T) {
	ctx := context.Background()
	faulty := coordtest.New(coord.NewMemory())
	c := newCluster(faulty)
	a, b := c.node("A"), c.node("B")

	mustCommit(t, a, "room", "x", 1)
	faulty.FailRelease(errStore)
	if err := a.Release(ctx, "room"); !errors.Is(err, errStore) {
		t.Fatalf("Release = %v, want it to wrap %v", err, errStore)
	}
	if a.HoldsLease("room") {
		t.Fatal("A still acts as owner of a room it is releasing")
	}
	faulty.FailRelease(nil)

	if err := a.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown = %v", err)
	}
	if _, err := b.Join(ctx, "room"); err != nil {
		t.Fatalf("B Join = %v — Shutdown forgot the room whose release had failed", err)
	}
}

// blockingRelease parks every Release until gate closes, tracking how many are in flight at once.
type blockingRelease struct {
	coord.Coordinator
	gate    chan struct{}
	want    int
	reached chan struct{} // closed once `want` releases are in flight together
	once    sync.Once

	mu       sync.Mutex
	inflight int
	peak     int
}

func newBlockingRelease(want int) *blockingRelease {
	return &blockingRelease{
		Coordinator: coord.NewMemory(),
		gate:        make(chan struct{}),
		want:        want,
		reached:     make(chan struct{}),
	}
}

func (b *blockingRelease) Release(ctx context.Context, roomID, owner string) error {
	b.mu.Lock()
	b.inflight++
	b.peak = max(b.peak, b.inflight)
	if b.inflight == b.want {
		b.once.Do(func() { close(b.reached) })
	}
	b.mu.Unlock()

	<-b.gate

	b.mu.Lock()
	b.inflight--
	b.mu.Unlock()
	return b.Coordinator.Release(ctx, roomID, owner)
}

// (b) Shutdown must not hold the node-wide lock while it waits on the store, or a slow release
// stalls every other call on the node — including the drain calls the binary makes meanwhile.
func TestShutdownDoesNotHoldTheNodeLockAcrossReleases(t *testing.T) {
	ctx := context.Background()
	br := newBlockingRelease(1)
	c := newCluster(br)
	a := c.node("A")
	mustCommit(t, a, "room", "x", 1)

	shutdownDone := make(chan error, 1)
	go func() { shutdownDone <- a.Shutdown(ctx) }()
	<-br.reached // a release is in flight

	callDone := make(chan error, 1)
	go func() {
		a.SetDraining(true)
		_, err := a.Join(ctx, "room")
		callDone <- err
	}()
	select {
	case err := <-callDone:
		close(br.gate)
		if !errors.Is(err, roomruntime.ErrNotOwner) {
			t.Errorf("Join on a shutting-down node = %v, want ErrNotOwner", err)
		}
	case <-time.After(2 * time.Second):
		t.Error("a call into the node waited for Shutdown's release — Shutdown holds the node-wide " +
			"lock across the store")
		close(br.gate)
		<-callDone
	}
	if err := <-shutdownDone; err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
}

// Releases go out in parallel, bounded. Serial release spends the drain budget on latency (500 rooms
// at 5ms is 2.5s); unbounded aims one request per room at the store at once.
func TestShutdownReleasesInParallelWithinTheBound(t *testing.T) {
	ctx := context.Background()
	const bound = 4
	br := newBlockingRelease(bound)
	c := newCluster(br)
	a := c.node("A", roomruntime.WithLeaseParallelism(bound))
	for i := range 3 * bound {
		mustCommit(t, a, fmt.Sprintf("room-%d", i), "x", 1)
	}

	shutdownDone := make(chan error, 1)
	go func() { shutdownDone <- a.Shutdown(ctx) }()
	select {
	case <-br.reached:
	case <-time.After(2 * time.Second):
		t.Errorf("never saw %d releases in flight together — Shutdown releases serially", bound)
	}
	// Give any release beyond the bound the chance to start before the gate opens. Within the bound
	// none can start until one returns, so this wait can only ever expose an excess, never invent
	// one — without it the gate opened the instant the bound was reached and an unbounded fan-out
	// passed whenever its extra goroutines had not been scheduled yet.
	for deadline := time.Now().Add(200 * time.Millisecond); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		br.mu.Lock()
		over := br.peak > bound
		br.mu.Unlock()
		if over {
			break
		}
	}
	close(br.gate)
	if err := <-shutdownDone; err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	br.mu.Lock()
	defer br.mu.Unlock()
	if br.peak > bound {
		t.Fatalf("peak releases in flight = %d, want at most %d", br.peak, bound)
	}
}

// lostAnswerClaim applies Claim to the store and then reports a timeout: the write landed, the
// answer did not — what a durable adapter's own per-call deadline produces.
type lostAnswerClaim struct {
	coord.Coordinator
	lose atomic.Bool
}

func (l *lostAnswerClaim) Claim(
	ctx context.Context, roomID, owner, addr string, now time.Time, ttl time.Duration,
) (coord.Lease, bool, error) {
	lease, ok, err := l.Coordinator.Claim(ctx, roomID, owner, addr, now, ttl)
	if l.lose.Load() {
		return coord.Lease{}, false, fmt.Errorf("dynamo call timed out: %w", context.DeadlineExceeded)
	}
	return lease, ok, err
}

// (c) An unanswered Claim may have WON the room. Shutdown must still release it — a no-op at the
// store if the claim never landed, and the only way to hand the room back at once if it did.
func TestShutdownReleasesARoomWhoseClaimWentUnanswered(t *testing.T) {
	ctx := context.Background()
	co := &lostAnswerClaim{Coordinator: coord.NewMemory()}
	c := newCluster(co)
	a, b := c.node("A"), c.node("B")

	co.lose.Store(true)
	if _, _, err := a.Commit(ctx, "room", "x", 1, kvBody("k", "v")); !errors.Is(err, roomruntime.ErrCoordUnavailable) {
		t.Fatalf("commit with its claim unanswered = %v, want ErrCoordUnavailable", err)
	}
	co.lose.Store(false)
	if got := c.owner(t, "room"); got != "A" {
		t.Fatalf("setup: directory owner = %q, want A (the lost-answer claim landed)", got)
	}
	if a.HoldsLease("room") {
		t.Fatal("A acts as owner on an unanswered claim")
	}

	if err := a.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if _, err := b.Join(ctx, "room"); err != nil {
		t.Fatalf("B Join after A's Shutdown = %v — the room A may have claimed was never released", err)
	}
}

// Shutdown drops the materialized state of rooms whose lease had already lapsed — they are skipped
// for Release, and used to be skipped for the cleanup too.
func TestShutdownDropsLapsedRoomsState(t *testing.T) {
	ctx := context.Background()
	c := newCluster(coord.NewMemory())
	a := c.node("A")
	mustCommit(t, a, "room", "x", 1)
	c.clk.advance(testTTL + time.Second)

	if err := a.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if rooms := a.MaterializedRooms(); len(rooms) != 0 {
		t.Fatalf("materialized after Shutdown = %v, want none", rooms)
	}
	if recs := a.LeaseRecords(); len(recs) != 0 {
		t.Fatalf("lease records after Shutdown = %v, want none", recs)
	}
}

// Without a cap nothing used to prune owned or rooms, so a long-lived node kept every room it ever
// served. A renewal pass is the sweeper.
func TestRenewalPassForgetsEveryLapsedRoom(t *testing.T) {
	ctx := context.Background()
	c := newCluster(coord.NewMemory())
	a := c.node("A") // no WithMaxRooms

	for i := range 50 {
		mustCommit(t, a, fmt.Sprintf("class-%d", i), "x", 1)
		c.clk.advance(time.Second)
	}
	c.clk.advance(testTTL)
	stats := a.RenewOwned(ctx)

	if stats.Expired != 50 {
		t.Errorf("stats = %+v, want 50 expired", stats)
	}
	if recs := a.LeaseRecords(); len(recs) != 0 {
		t.Fatalf("lease records after the sweep = %d, want 0", len(recs))
	}
	if rooms := a.MaterializedRooms(); len(rooms) != 0 {
		t.Fatalf("materialized rooms after the sweep = %d, want 0", len(rooms))
	}
}

// ---- the background loop's lifecycle -----------------------------------------------------------

// Start runs a renewal pass on every tick; Stop waits for the in-flight pass; Shutdown stops the loop
// for good.
func TestStartRenewsOnEveryTickAndShutdownStopsIt(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	co := &countingCoord{Coordinator: coord.NewMemory()}
	c := newCluster(co)
	ts := newTickers()
	a := c.node("A", ts.option())

	mustCommit(t, a, "room", "x", 1)
	startReader(ctx, t, a, "room")
	_ = ts.next(t) // the reader's poll ticker

	a.Start()
	a.Start() // idempotent: still one loop
	loop := ts.next(t)
	for range 3 {
		loop.send(t)
	}
	a.Stop() // waits for the pass the last tick started
	if got := co.renews.Load(); got != 3 {
		t.Fatalf("Renew calls after 3 ticks = %d, want 3", got)
	}
	if !loop.stopped.Load() {
		t.Fatal("Stop left the loop's ticker running")
	}

	a.Start() // restartable
	loop = ts.next(t)
	loop.send(t)
	if err := a.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if !loop.stopped.Load() {
		t.Fatal("Shutdown left the renewal loop running")
	}

	a.Start() // a shut-down node never restarts the loop
	select {
	case <-ts.made:
		t.Fatal("Start after Shutdown created a ticker — the loop restarted")
	default:
	}
	a.Stop() // idempotent, and safe with no loop
}

// After Shutdown no goroutine the runtime started may remain: not the loop, not a stream, not a
// release worker.
func TestRenewalLoopAndStreamsLeaveNoGoroutinesBehind(t *testing.T) {
	baseline := runtime.NumGoroutine()

	ctx, cancel := context.WithCancel(context.Background())
	c := newCluster(coord.NewMemory())
	a := c.node("A", roomruntime.WithTailPollInterval(5*time.Millisecond))
	for i := range 10 {
		mustCommit(t, a, fmt.Sprintf("room-%d", i), "x", 1)
	}
	var readers []<-chan error
	for i := range 10 {
		for range 5 {
			readers = append(readers, startReader(ctx, t, a, fmt.Sprintf("room-%d", i)))
		}
	}
	a.Start()
	for range 20 {
		c.clk.advance(testTTL / 3)
		a.RenewOwned(ctx)
	}
	cancel()
	for _, done := range readers {
		<-done
	}
	if err := a.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	waitFor(t, "goroutines to return to the baseline", func() bool {
		return runtime.NumGoroutine() <= baseline
	})
}
