package node

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/coord/coordtest"
	"github.com/SamarthParnami/aether/go/internal/gateway"
	"github.com/SamarthParnami/aether/go/internal/membership"
)

// A room is placed on its rendezvous primary, not where its first client connected (the withdrawn
// localPlacement). Each node here serves the first Join of a room whose primary is the NEXT node, and
// the room must end up owned by that primary, reached over the owner RPC.
func TestClusterPlacesARoomOnItsPrimaryNotOnTheFirstClientsNode(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	b := MemoryBackends()
	nodes := []*Node{
		startNode(t, testConfig(t, "node-1", nil), WithBackends(b)),
		startNode(t, testConfig(t, "node-2", nil), WithBackends(b)),
		startNode(t, testConfig(t, "node-3", nil), WithBackends(b)),
	}
	// Every gateway's view must hold all three before a room is placed, or an early view would
	// rank the room over fewer nodes.
	for _, n := range nodes {
		eventually(t, 5*time.Second, n.ID()+" seeing the whole fleet", func() bool {
			return n.locator.PlacementView().Len() == len(nodes)
		})
	}
	for i, via := range nodes {
		primary := nodes[(i+1)%len(nodes)]
		room := roomWithPrimary(t, b.Members, primary.ID(), "class-via-"+via.cfg.NodeID)
		c := dialNode(ctx, t, via, "teacher")
		c.join(ctx, room, "n", 0)
		if j := c.mustRecv(ctx).GetJoined(); j == nil {
			t.Fatalf("Join of %s through %s was not answered with Joined", room, via.ID())
		}
		l, ok, err := b.Coord.Current(ctx, room, time.Now())
		if err != nil || !ok || l.Owner != primary.ID() {
			t.Fatalf("%s joined through %s: owner %+v ok=%v err=%v, want its primary %s",
				room, via.ID(), l, ok, err, primary.ID())
		}
	}
}

// claimCounter counts every Claim that reaches the lease store, from any node.
type claimCounter struct {
	coord.Coordinator
	claims atomic.Int64
}

func (c *claimCounter) Claim(
	ctx context.Context, roomID, owner, addr string, now time.Time, ttl time.Duration,
) (coord.Lease, bool, error) {
	c.claims.Add(1)
	return c.Coordinator.Claim(ctx, roomID, owner, addr, now, ttl)
}

// Only a DEFINITE "no live lease" places a room (#51's rule, which localPlacement held in the node
// and the gateway's OwnerOrPlace holds now): with the lease directory failing, a fresh Join is
// refused UNAVAILABLE and nothing claims the room, so a coord brownout cannot become a claim storm
// against the store that is failing. Once the directory answers again, the same Join is placed.
func TestANodeNeverPlacesARoomOnADirectoryError(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	b := MemoryBackends()
	faulty := coordtest.New(b.Coord)
	counter := &claimCounter{Coordinator: faulty}
	b.Coord = counter
	n := startNode(t, testConfig(t, "node-1", nil), WithBackends(b))

	faulty.FailCurrent(errors.New("throttled"))
	c := dialNode(ctx, t, n, "alice")
	c.join(ctx, "room-1", "n", 0)
	m := c.mustRecv(ctx)
	if e := m.GetError(); e == nil || e.GetCode() != "UNAVAILABLE" {
		t.Fatalf("Join with the directory failing = %v, want an UNAVAILABLE error", m)
	}
	if got := counter.claims.Load(); got != 0 {
		t.Fatalf("%d claims with the directory failing, want 0: a read error placed the room", got)
	}

	faulty.FailCurrent(nil)
	c2 := dialNode(ctx, t, n, "alice")
	c2.join(ctx, "room-1", "n", 0)
	if j := c2.mustRecv(ctx).GetJoined(); j == nil {
		t.Fatal("Join after the directory recovered was not placed")
	}
	if l, ok, err := faulty.Current(ctx, "room-1", time.Now()); err != nil || !ok || l.Owner != n.ID() {
		t.Fatalf("owner after recovery = %+v ok=%v err=%v, want %s", l, ok, err, n.ID())
	}
}

// gatedRegistry holds every Register until the test opens the gate, like a slow first write to the
// membership table at boot.
type gatedRegistry struct {
	membership.Registry
	gate     chan struct{}
	arrived  chan struct{} // closed when the first Register arrives
	arriveOK atomic.Bool
	views    atomic.Int64 // View calls (fleet-view Scans) so far
}

func (g *gatedRegistry) View(ctx context.Context, now time.Time) (membership.View, error) {
	g.views.Add(1)
	return g.Registry.View(ctx, now)
}

func (g *gatedRegistry) Register(ctx context.Context, n membership.Node, now time.Time, ttl time.Duration) (uint64, error) {
	if g.arriveOK.CompareAndSwap(false, true) {
		close(g.arrived)
	}
	select {
	case <-g.gate:
	case <-ctx.Done():
		return 0, ctx.Err()
	}
	return g.Registry.Register(ctx, n, now, ttl)
}

// Start returns, and /readyz reports ready, only once the node sees itself in its own placement
// view. Before that its gateway cannot place a room (no view, or one without itself, while peers do
// not rank it yet), so a load balancer that sent it clients would freeze their new rooms.
func TestStartWaitsUntilTheNodeSeesItselfInItsFleetView(t *testing.T) {
	b := MemoryBackends()
	reg := &gatedRegistry{Registry: b.Members, gate: make(chan struct{}), arrived: make(chan struct{})}
	b.Members = reg
	cfg := testConfig(t, "node-1", nil)
	started := make(chan *Node, 1)
	errc := make(chan error, 1)
	go func() {
		n, err := Start(context.Background(), cfg, WithBackends(b), WithLogger(testLogger(t)))
		if err != nil {
			errc <- err
			return
		}
		started <- n
	}()
	select {
	case <-reg.arrived:
	case <-time.After(10 * time.Second):
		t.Fatal("the node never registered")
	}
	// The Register is held: Start must still be waiting. (A negative check, so it can only miss a
	// bug, never report a false one.)
	select {
	case n := <-started:
		t.Cleanup(n.Close)
		t.Fatal("Start returned before the node's registration landed")
	case err := <-errc:
		t.Fatalf("Start: %v", err)
	case <-time.After(300 * time.Millisecond):
	}
	close(reg.gate)
	var n *Node
	select {
	case n = <-started:
		t.Cleanup(n.Close)
	case err := <-errc:
		t.Fatalf("Start: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("Start did not return after the registration landed")
	}
	if !inView(n.locator.PlacementView(), n.ID()) {
		t.Fatalf("Start returned with a placement view of %v, want it to hold %s", n.locator.PlacementView().Nodes(), n.ID())
	}
	if got := httpStatus(t, "http://"+n.HTTPAddr().String()+PathReadyz); got != http.StatusOK {
		t.Fatalf("/readyz = %d after Start, want 200", got)
	}
}

// While a node waits to see itself, its re-reads of the fleet view back off to one per refresh, so
// a node booting into a store that answers reads but holds its Register does not Scan the
// membership table every few milliseconds. With a 1s refresh and the Register held for 1.5s, the
// whole node reads the view about 9 times (the refresh loop about twice, Start's own reads at 20,
// 40, 80, ... ms); polling every 20ms instead would be about 75.
func TestStartBacksOffItsFleetViewReadsWhileItWaits(t *testing.T) {
	b := MemoryBackends()
	reg := &gatedRegistry{Registry: b.Members, gate: make(chan struct{}), arrived: make(chan struct{})}
	b.Members = reg
	cfg := testConfig(t, "node-1", map[string]string{"AETHER_VIEW_REFRESH": "1s"})
	done := make(chan *Node, 1)
	go func() {
		n, err := Start(context.Background(), cfg, WithBackends(b), WithLogger(testLogger(t)))
		if err != nil {
			t.Errorf("Start: %v", err)
		}
		done <- n
	}()
	select {
	case <-reg.arrived:
	case <-time.After(10 * time.Second):
		t.Fatal("the node never registered")
	}
	time.Sleep(1500 * time.Millisecond)
	views := reg.views.Load()
	close(reg.gate)
	if n := <-done; n != nil {
		t.Cleanup(n.Close)
	}
	t.Logf("%d fleet-view reads while the Register was held", views)
	if views > 20 {
		t.Fatalf("%d fleet-view reads while the Register was held for 1.5s at a 1s refresh, want at most 20", views)
	}
}

// blindRegistry registers fine but can never read the fleet back, like a membership table whose
// Scan is denied.
type blindRegistry struct{ membership.Registry }

func (blindRegistry) View(context.Context, time.Time) (membership.View, error) {
	return membership.View{}, errors.New("scan denied")
}

// A node that never sees itself fails to start, within its bound, and leaves the fleet on the way
// out: a registration left behind would be ranked for new rooms by every peer until it lapsed.
func TestStartFailsAndDeregistersWhenTheNodeNeverSeesItself(t *testing.T) {
	b := MemoryBackends()
	underlying := b.Members
	events := &eventLog{}
	b.Members = blindRegistry{Registry: recordingRegistry{Registry: underlying, log: events}}
	begin := time.Now()
	n, err := Start(context.Background(), testConfig(t, "node-1", nil), WithBackends(b), WithLogger(testLogger(t)),
		func(o *options) { o.viewBound = 500 * time.Millisecond })
	if err == nil {
		t.Cleanup(n.Close)
		t.Fatal("Start succeeded with a registry whose view can never be read")
	}
	if !strings.Contains(err.Error(), "did not see itself in its fleet view") {
		t.Fatalf("Start err = %v, want the fleet-view wait named", err)
	}
	if took := time.Since(begin); took > 5*time.Second {
		t.Fatalf("Start took %v to fail, want about its 500ms bound", took)
	}
	reg, dereg := events.index("register "), events.index("deregister ")
	if reg < 0 || dereg < reg {
		t.Fatalf("membership calls %v, want a Register and then a Deregister", events.snapshot())
	}
	if v, err := underlying.View(context.Background(), time.Now()); err != nil || v.Len() != 0 {
		t.Fatalf("fleet after the failed start: %v err=%v, want empty", v.Nodes(), err)
	}
}

// Until placement walks the ranking on a refusal (P6), a node at its room cap refuses every room
// placed on it and the room freezes, so a cap is a configuration error: exit 2, like any other.
func TestARoomCapIsRefusedWhilePlacementIsOn(t *testing.T) {
	if _, err := Load(Flags{Dev: true}, MapEnv(testEnv("node-1", map[string]string{"AETHER_MAX_ROOMS": "500"}))); err == nil ||
		!strings.Contains(err.Error(), "AETHER_MAX_ROOMS") || !strings.Contains(err.Error(), "must be 0") {
		t.Fatalf("Load with AETHER_MAX_ROOMS=500: err = %v, want it refused", err)
	}
	var stderr bytes.Buffer
	if code := Main([]string{"-dev"}, MapEnv(testEnv("node-1", map[string]string{"AETHER_MAX_ROOMS": "500"})), io.Discard, &stderr); code != 2 {
		t.Fatalf("Main with AETHER_MAX_ROOMS=500 exited %d, want 2; stderr:\n%s", code, stderr.String())
	}
	if _, err := Load(Flags{Dev: true}, MapEnv(testEnv("node-1", map[string]string{"AETHER_MAX_ROOMS": "0"}))); err != nil {
		t.Fatalf("Load with AETHER_MAX_ROOMS=0: %v", err)
	}
}

// The drain waits out every gateway's fleet view before it refuses new rooms: a gateway keeps placing
// on its last good view for up to gateway.ViewMaxAge after reading it, and that read can have been in
// flight (one refresh) when this node deregistered. Shorter, and a peer can place a new room here
// after SetDraining, whose Join then answers UNAVAILABLE.
func TestTheDrainWaitsOutEveryGatewaysFleetView(t *testing.T) {
	for _, refresh := range []time.Duration{50 * time.Millisecond, 500 * time.Millisecond, 2 * time.Second} {
		cfg := Config{ViewRefresh: refresh, DrainCloseSpread: 5 * time.Second}
		want := gateway.ViewMaxAge(refresh) + refresh
		if got := cfg.viewWait(); got != want || got < 4*refresh {
			t.Fatalf("refresh %v: view wait %v, want ViewMaxAge+refresh = %v", refresh, got, want)
		}
		if got := cfg.drainFloor(); got != want+cfg.DrainCloseSpread {
			t.Fatalf("refresh %v: drain floor %v, want the view wait plus the close spread (%v)", refresh, got, want+cfg.DrainCloseSpread)
		}
	}
	n := startNode(t, testConfig(t, "node-1", map[string]string{"AETHER_VIEW_REFRESH": "150ms"}), WithBackends(MemoryBackends()))
	if got, want := n.plan().viewWait, n.cfg.viewWait(); got != want {
		t.Fatalf("the drain plan waits %v for the view, want %v", got, want)
	}
}

// Every node crashed, and the first one comes back when all their registrations have lapsed. The membership
// table answers that the fleet has expired. That is an answer: the node has to start, or none ever would.
func TestTheStoreProbeTakesALapsedFleetForAnAnswer(t *testing.T) {
	b := MemoryBackends()
	long := time.Now().Add(-time.Minute)
	if _, err := b.Members.Register(t.Context(), membership.Node{ID: "crashed", Addr: "10.0.0.1:7001"}, long, time.Second); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Members.View(t.Context(), time.Now()); !errors.Is(err, membership.ErrFleetExpired) {
		t.Fatalf("the view = %v, so this tests nothing", err)
	}
	start := time.Now()
	if err := probeStore(t.Context(), b, Config{}); err != nil || time.Since(start) > time.Second {
		t.Fatalf("the probe = %v after %v", err, time.Since(start))
	}
}
