package gateway_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/coord/coordtest"
	"github.com/SamarthParnami/aether/go/internal/gateway"
	"github.com/SamarthParnami/aether/go/internal/membership"
)

// The locator-level contract of OwnerOrPlace. None of these dial anything — OwnerOrPlace only picks
// an address — so the fleet's addresses are plain strings. The end-to-end behaviour, with real
// owners claiming what they are asked to, is in placement_e2e_test.go.

var errRegistry = errors.New("membership store unreachable")

// fleetNodes is a five-node fleet with distinct ids and addresses.
func fleetNodes() []membership.Node {
	nodes := make([]membership.Node, 5)
	for i := range nodes {
		nodes[i] = membership.Node{ID: fmt.Sprintf("node-%d", i), Addr: fmt.Sprintf("10.0.0.%d:9090", i+1)}
	}
	return nodes
}

// registryOf returns a Memory registry holding nodes, registered at now for a long TTL.
func registryOf(t *testing.T, now time.Time, nodes ...membership.Node) *membership.Memory {
	t.Helper()
	reg := membership.NewMemory()
	for _, n := range nodes {
		if _, err := reg.Register(context.Background(), n, now, time.Hour); err != nil {
			t.Fatalf("Register(%v): %v", n, err)
		}
	}
	return reg
}

// placingLocator returns a locator with placement over reg whose view has been loaded once.
func placingLocator(
	t *testing.T, co coord.Coordinator, reg membership.Registry, opts ...gateway.LocatorOption,
) *gateway.OwnerLocator {
	t.Helper()
	loc := gateway.NewOwnerLocator(co, append([]gateway.LocatorOption{gateway.WithPlacement(reg, time.Second)}, opts...)...)
	if err := loc.RefreshView(context.Background()); err != nil {
		t.Fatalf("RefreshView: %v", err)
	}
	return loc
}

// flakyRegistry fails View on demand, and counts calls.
type flakyRegistry struct {
	membership.Registry

	mu    sync.Mutex
	err   error
	calls int
}

func (f *flakyRegistry) fail(err error) { f.mu.Lock(); f.err = err; f.mu.Unlock() }

func (f *flakyRegistry) View(ctx context.Context, now time.Time) (membership.View, error) {
	f.mu.Lock()
	f.calls++
	err := f.err
	f.mu.Unlock()
	if err != nil {
		return membership.View{}, err
	}
	return f.Registry.View(ctx, now)
}

// An unowned room goes to the node the rendezvous ranking puts first — checked against the ranking
// computed independently from the same fleet, not against another gateway (two gateways agreeing on
// a WRONG node is still wrong). Several distinct nodes must come up across the rooms, so a resolver
// that always returns, say, the first node in ID order cannot pass.
func TestOwnerOrPlacePlacesAnUnownedRoomOnTheTopRankedNode(t *testing.T) {
	nodes := fleetNodes()
	co := coord.NewMemory()
	loc := placingLocator(t, co, registryOf(t, time.Now(), nodes...))
	want := membership.NewView(nodes)

	chosen := map[string]bool{}
	for i := range 64 {
		room := fmt.Sprintf("room-%d", i)
		_, addr, err := loc.OwnerOrPlace(t.Context(), room)
		if err != nil {
			t.Fatalf("OwnerOrPlace(%q): %v", room, err)
		}
		if top := want.Rank(room)[0]; addr != top.Addr {
			t.Fatalf("OwnerOrPlace(%q) = %q, want the top-ranked node %s at %q", room, addr, top.ID, top.Addr)
		}
		chosen[addr] = true
	}
	if len(chosen) < 3 {
		t.Fatalf("64 rooms were placed on only %d distinct nodes — placement is not spreading", len(chosen))
	}

	// Placement decides who to ASK. It must not have claimed anything on anyone's behalf.
	for i := range 64 {
		if _, ok, _ := co.Current(t.Context(), fmt.Sprintf("room-%d", i), time.Now()); ok {
			t.Fatalf("room-%d has a lease after OwnerOrPlace — resolving must never claim", i)
		}
	}
}

// A live lease wins over the ranking, even for a node the view does not know about: ownership is
// coord's answer, placement only applies when there is no owner.
func TestOwnerOrPlaceRoutesToTheLeaseHolderNotThePlacement(t *testing.T) {
	co := coord.NewMemory()
	mustClaim(t, co, "room", "outsider", "192.0.2.7:9090", time.Now(), time.Hour)
	loc := placingLocator(t, co, registryOf(t, time.Now(), fleetNodes()...))

	_, addr, err := loc.OwnerOrPlace(t.Context(), "room")
	if err != nil || addr != "192.0.2.7:9090" {
		t.Fatalf("OwnerOrPlace = %q, %v; want the lease holder 192.0.2.7:9090", addr, err)
	}
}

// P1's whole point, pinned on the branch that would break it. An unreadable directory says nothing
// about whether the room is owned, so it must freeze — never fall through to the ranking, where a
// fleet-wide brownout would turn every resolve into a claim aimed at the store that is failing.
func TestOwnerOrPlaceNeverPlacesWhenTheDirectoryIsUnreadable(t *testing.T) {
	co := coordtest.New(coord.NewMemory())
	mustClaim(t, co, "owned-room", "owner", "192.0.2.7:9090", time.Now(), time.Hour)
	loc := placingLocator(t, co, registryOf(t, time.Now(), fleetNodes()...))
	co.FailCurrent(errDirectory)

	for _, room := range []string{"owned-room", "unowned-room"} {
		client, addr, err := loc.OwnerOrPlace(t.Context(), room)
		if client != nil || addr != "" {
			t.Fatalf("OwnerOrPlace(%q) during a directory brownout returned a target %q — it placed on no evidence", room, addr)
		}
		if !errors.Is(err, gateway.ErrDirectoryUnavailable) || !errors.Is(err, errDirectory) {
			t.Fatalf("OwnerOrPlace(%q) err = %v, want ErrDirectoryUnavailable wrapping the store error", room, err)
		}
		if errors.Is(err, gateway.ErrNoOwner) || errors.Is(err, gateway.ErrNoPlacement) {
			t.Fatalf("OwnerOrPlace(%q) err = %v: an unanswered read rendered as a definite answer", room, err)
		}
	}
}

// No usable fleet view means freeze. Three ways to get there, all the same to OwnerOrPlace: nothing
// loaded yet, a genuinely empty fleet, and a reader whose clock runs past every registration. Since
// #71 the registry tells the last apart ("rows, all expired" is membership.ErrFleetExpired, which
// RefreshView returns for alerting), but placement freezes on it all the same.
func TestOwnerOrPlaceFreezesWithoutAFleet(t *testing.T) {
	t0 := time.Unix(1000, 0)
	cases := map[string]func(t *testing.T) *gateway.OwnerLocator{
		"never refreshed": func(t *testing.T) *gateway.OwnerLocator {
			return gateway.NewOwnerLocator(coord.NewMemory(),
				gateway.WithPlacement(registryOf(t, time.Now(), fleetNodes()...), time.Second))
		},
		"empty fleet": func(t *testing.T) *gateway.OwnerLocator {
			return placingLocator(t, coord.NewMemory(), membership.NewMemory())
		},
		"reader clock past every registration": func(t *testing.T) *gateway.OwnerLocator {
			reg := registryOf(t, t0, fleetNodes()...) // live until t0+1h
			loc := gateway.NewOwnerLocator(coord.NewMemory(), gateway.WithPlacement(reg, time.Second),
				gateway.WithLocatorClock(func() time.Time { return t0.Add(2 * time.Hour) }))
			if err := loc.RefreshView(t.Context()); !errors.Is(err, membership.ErrFleetExpired) {
				t.Fatalf("RefreshView with the reader past every registration = %v, want ErrFleetExpired", err)
			}
			return loc
		},
	}
	for name, build := range cases {
		t.Run(name, func(t *testing.T) {
			loc := build(t)
			client, addr, err := loc.OwnerOrPlace(t.Context(), "room")
			if !errors.Is(err, gateway.ErrNoPlacement) || client != nil || addr != "" {
				t.Fatalf("OwnerOrPlace = (%v, %q, %v), want ErrNoPlacement and no target", client, addr, err)
			}
		})
	}
}

// A live lease with an empty Addr is OWNED, just unroutably. Placing it would send the request to a
// node whose claim can only bounce off that lease, round after round — so it stays ErrNoOwner.
func TestOwnerOrPlaceDoesNotPlaceARoomOwnedWithoutAnAddr(t *testing.T) {
	co := coord.NewMemory()
	mustClaim(t, co, "room", "owner-without-addr", "", time.Now(), time.Hour)
	loc := placingLocator(t, co, registryOf(t, time.Now(), fleetNodes()...))

	if _, addr, err := loc.OwnerOrPlace(t.Context(), "room"); !errors.Is(err, gateway.ErrNoOwner) {
		t.Fatalf("OwnerOrPlace of a room owned without an addr = %q, %v; want ErrNoOwner", addr, err)
	}
}

// Without placement configured, OwnerOrPlace is Owner: an unowned room is ErrNoOwner.
func TestOwnerOrPlaceWithoutPlacementIsOwner(t *testing.T) {
	for name, loc := range map[string]*gateway.OwnerLocator{
		"no option":    gateway.NewOwnerLocator(coord.NewMemory()),
		"nil registry": gateway.NewOwnerLocator(coord.NewMemory(), gateway.WithPlacement(nil, time.Second)),
	} {
		if _, _, err := loc.OwnerOrPlace(t.Context(), "room"); !errors.Is(err, gateway.ErrNoOwner) {
			t.Fatalf("%s: OwnerOrPlace of an unowned room = %v, want ErrNoOwner", name, err)
		}
	}
}

// Two gateways that read the same fleet — here from two registries filled in opposite orders, the
// way two gateways see one table through unordered scans — place every room on the same node, AND
// that node is the one the ranking names (agreement alone would pass if both were wrong together).
func TestTwoGatewaysWithTheSameFleetPlaceEveryRoomOnTheSameNode(t *testing.T) {
	nodes := fleetNodes()
	reversed := make([]membership.Node, len(nodes))
	for i, n := range nodes {
		reversed[len(nodes)-1-i] = n
	}
	a := placingLocator(t, coord.NewMemory(), registryOf(t, time.Now(), nodes...))
	b := placingLocator(t, coord.NewMemory(), registryOf(t, time.Now(), reversed...))
	want := membership.NewView(nodes)

	for i := range 200 {
		room := fmt.Sprintf("class-%d", i)
		_, addrA, errA := a.OwnerOrPlace(t.Context(), room)
		_, addrB, errB := b.OwnerOrPlace(t.Context(), room)
		if errA != nil || errB != nil {
			t.Fatalf("OwnerOrPlace(%q): a=%v b=%v", room, errA, errB)
		}
		top, _ := want.Primary(room)
		if addrA != top.Addr || addrB != top.Addr {
			t.Fatalf("room %q: gateway A asks %q, gateway B asks %q, the ranking names %q", room, addrA, addrB, top.Addr)
		}
	}
}

// One failed refresh keeps the last good view — a registry blip must not freeze every new room when
// the fleet has not changed — but only for viewStaleRefreshes (3) intervals. Both edges are pinned.
func TestPlacementViewSurvivesARefreshFailureThenAgesOut(t *testing.T) {
	t0 := time.Unix(1000, 0)
	now := t0
	reg := &flakyRegistry{Registry: registryOf(t, t0, fleetNodes()...)}
	loc := gateway.NewOwnerLocator(coord.NewMemory(),
		gateway.WithPlacement(reg, time.Second),
		gateway.WithLocatorClock(func() time.Time { return now }))
	if err := loc.RefreshView(t.Context()); err != nil {
		t.Fatalf("first RefreshView: %v", err)
	}

	reg.fail(errRegistry)
	now = t0.Add(time.Second)
	if err := loc.RefreshView(t.Context()); !errors.Is(err, errRegistry) {
		t.Fatalf("RefreshView against a failing registry = %v, want it to wrap %v", err, errRegistry)
	}
	now = t0.Add(3*time.Second - time.Nanosecond) // last instant the view read at t0 is usable
	if _, _, err := loc.OwnerOrPlace(t.Context(), "room"); err != nil {
		t.Fatalf("OwnerOrPlace within the staleness bound = %v, want the last good view used", err)
	}
	now = t0.Add(3 * time.Second)
	if _, _, err := loc.OwnerOrPlace(t.Context(), "room"); !errors.Is(err, gateway.ErrNoPlacement) {
		t.Fatalf("OwnerOrPlace at the staleness bound = %v, want ErrNoPlacement", err)
	}

	reg.fail(nil)
	if err := loc.RefreshView(t.Context()); err != nil {
		t.Fatalf("RefreshView after recovery: %v", err)
	}
	if _, _, err := loc.OwnerOrPlace(t.Context(), "room"); err != nil {
		t.Fatalf("OwnerOrPlace after the registry recovered = %v, want placement back", err)
	}
}

// orderedRegistry answers View with a fleet chosen per call and lets the test hold one call open,
// to make two refreshes finish out of order.
type orderedRegistry struct {
	views   map[time.Time]membership.View
	hold    time.Time     // a View at this now blocks until release is closed
	release chan struct{} // closed to let the held View return
	entered chan struct{} // closed once the held View is in progress
}

func (o *orderedRegistry) Register(context.Context, membership.Node, time.Time, time.Duration) (uint64, error) {
	return 1, nil
}

func (o *orderedRegistry) Heartbeat(context.Context, string, uint64, time.Time, time.Duration) error {
	return nil
}

func (o *orderedRegistry) Deregister(context.Context, string, uint64, time.Time) error { return nil }

func (o *orderedRegistry) View(_ context.Context, now time.Time) (membership.View, error) {
	if now.Equal(o.hold) {
		close(o.entered)
		<-o.release
	}
	return o.views[now], nil
}

// The refresh loop and a direct RefreshView can overlap. An older read that finishes late must not
// overwrite a newer one, or the cache would step back to a fleet that has since changed.
func TestRefreshViewNeverRegressesToAnOlderRead(t *testing.T) {
	t0, t1 := time.Unix(1000, 0), time.Unix(1001, 0)
	oldNode := membership.Node{ID: "old", Addr: "10.0.0.1:9090"}
	newNode := membership.Node{ID: "new", Addr: "10.0.0.2:9090"}
	reg := &orderedRegistry{
		views:   map[time.Time]membership.View{t0: membership.NewView([]membership.Node{oldNode}), t1: membership.NewView([]membership.Node{newNode})},
		hold:    t0,
		release: make(chan struct{}),
		entered: make(chan struct{}),
	}
	var mu sync.Mutex
	now := t0
	loc := gateway.NewOwnerLocator(coord.NewMemory(), gateway.WithPlacement(reg, time.Second),
		gateway.WithLocatorClock(func() time.Time { mu.Lock(); defer mu.Unlock(); return now }))

	done := make(chan error)
	go func() { done <- loc.RefreshView(context.Background()) }() // reads at t0, then blocks
	<-reg.entered
	mu.Lock()
	now = t1
	mu.Unlock()
	if err := loc.RefreshView(t.Context()); err != nil { // reads at t1 and lands first
		t.Fatalf("RefreshView at t1: %v", err)
	}
	close(reg.release)
	if err := <-done; err != nil {
		t.Fatalf("RefreshView at t0: %v", err)
	}

	if _, addr, err := loc.OwnerOrPlace(t.Context(), "room"); err != nil || addr != newNode.Addr {
		t.Fatalf("after an out-of-order refresh OwnerOrPlace = %q, %v; want the newer fleet's %q", addr, err, newNode.Addr)
	}
}

// RunPlacement loads a view at once, follows the fleet on its interval, and exits on cancel — driven
// on synctest's fake clock, so the interval is exact and a leaked loop fails the bubble.
func TestRunPlacementFollowsTheFleetUntilCancelled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reg := membership.NewMemory()
		loc := gateway.NewOwnerLocator(coord.NewMemory(), gateway.WithPlacement(reg, time.Second))
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() { defer close(done); loc.RunPlacement(ctx) }()

		synctest.Wait() // the initial refresh has run, against an empty fleet
		if _, _, err := loc.OwnerOrPlace(ctx, "room"); !errors.Is(err, gateway.ErrNoPlacement) {
			t.Fatalf("OwnerOrPlace with an empty fleet = %v, want ErrNoPlacement", err)
		}

		n := membership.Node{ID: "node-0", Addr: "10.0.0.1:9090"}
		if _, err := reg.Register(ctx, n, time.Now(), time.Hour); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second - time.Nanosecond)
		synctest.Wait()
		if _, _, err := loc.OwnerOrPlace(ctx, "room"); !errors.Is(err, gateway.ErrNoPlacement) {
			t.Fatalf("a node registered mid-interval was placed on before the next refresh (err=%v)", err)
		}
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		if _, addr, err := loc.OwnerOrPlace(ctx, "room"); err != nil || addr != n.Addr {
			t.Fatalf("after one refresh interval OwnerOrPlace = %q, %v; want %q", addr, err, n.Addr)
		}

		cancel()
		<-done
	})
}

// hangingRegistry's View blocks until its context ends — a registry that never answers.
type hangingRegistry struct {
	membership.Registry
	mu    sync.Mutex
	calls int
}

func (h *hangingRegistry) View(ctx context.Context, _ time.Time) (membership.View, error) {
	h.mu.Lock()
	h.calls++
	h.mu.Unlock()
	<-ctx.Done()
	return membership.View{}, ctx.Err()
}

// A registry that hangs must not stall the refresh loop: every refresh is bounded by the interval,
// so the loop keeps trying on schedule and picks the fleet up the moment the store answers again.
func TestRunPlacementBoundsAHangingRegistry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reg := &hangingRegistry{Registry: membership.NewMemory()}
		loc := gateway.NewOwnerLocator(coord.NewMemory(), gateway.WithPlacement(reg, time.Second))
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() { defer close(done); loc.RunPlacement(ctx) }()

		time.Sleep(10*time.Second + time.Millisecond)
		synctest.Wait()
		reg.mu.Lock()
		calls := reg.calls
		reg.mu.Unlock()
		if calls < 10 {
			t.Fatalf("registry was asked %d times in 10 refresh intervals — a hung read stalled the loop", calls)
		}
		cancel()
		<-done
	})
}

// A clock that steps BACKWARD (a skew corrected, or any injected clock without a monotonic reading)
// must not pin the view. Refreshes are ordered by when they started, not by their clock reading, so
// every refresh after the step lands; and the view read "in the future" is stale the moment the
// clock steps back, so it is not used even before the next refresh.
func TestBackwardClockStepDoesNotPinTheView(t *testing.T) {
	var mu sync.Mutex
	t0 := time.Unix(10_000, 0)
	now := t0.Add(30 * time.Minute) // starts 30 min fast
	clock := func() time.Time { mu.Lock(); defer mu.Unlock(); return now }
	set := func(t time.Time) { mu.Lock(); now = t; mu.Unlock() }

	reg := membership.NewMemory()
	oldNode := membership.Node{ID: "old", Addr: "10.0.0.1:9090"}
	newNode := membership.Node{ID: "new", Addr: "10.0.0.2:9090"}
	oldEpoch, err := reg.Register(t.Context(), oldNode, t0, 48*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	loc := gateway.NewOwnerLocator(coord.NewMemory(), gateway.WithLocatorClock(clock), gateway.WithPlacement(reg, time.Second))
	if err := loc.RefreshView(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, addr, err := loc.OwnerOrPlace(t.Context(), "room"); err != nil || addr != oldNode.Addr {
		t.Fatalf("before the step OwnerOrPlace = %q, %v; want %q", addr, err, oldNode.Addr)
	}

	// The skew is corrected: the clock steps back 30 minutes, and the fleet changes.
	set(t0)
	if _, addr, err := loc.OwnerOrPlace(t.Context(), "room"); !errors.Is(err, gateway.ErrNoPlacement) {
		t.Fatalf("right after a backward step OwnerOrPlace = %q, %v; want ErrNoPlacement (a view read in the future has no known age)", addr, err)
	}
	if err := reg.Deregister(t.Context(), "old", oldEpoch, t0); err != nil {
		t.Fatal(err)
	}
	if _, err := reg.Register(t.Context(), newNode, t0, 48*time.Hour); err != nil {
		t.Fatal(err)
	}
	set(t0.Add(time.Second))
	if err := loc.RefreshView(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, addr, err := loc.OwnerOrPlace(t.Context(), "room"); err != nil || addr != newNode.Addr {
		t.Fatalf("one refresh after a backward step OwnerOrPlace = %q, %v; want the current fleet's %q", addr, err, newNode.Addr)
	}
}

// A fleet that empties (every node deregistered or expired) freezes new rooms at the next refresh:
// the empty view replaces the last non-empty one, it is not treated as a failed read.
func TestFleetGoingEmptyFreezesPlacement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reg := membership.NewMemory()
		n := membership.Node{ID: "node-0", Addr: "10.0.0.1:9090"}
		epoch, err := reg.Register(t.Context(), n, time.Now(), time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		loc := gateway.NewOwnerLocator(coord.NewMemory(), gateway.WithPlacement(reg, time.Second))
		if err := loc.RefreshView(t.Context()); err != nil {
			t.Fatal(err)
		}
		if _, addr, err := loc.OwnerOrPlace(t.Context(), "room"); err != nil || addr != n.Addr {
			t.Fatalf("OwnerOrPlace = %q, %v; want %q", addr, err, n.Addr)
		}
		if err := reg.Deregister(t.Context(), n.ID, epoch, time.Now()); err != nil {
			t.Fatal(err)
		}
		if err := loc.RefreshView(t.Context()); err != nil {
			t.Fatal(err)
		}
		if _, addr, err := loc.OwnerOrPlace(t.Context(), "room"); !errors.Is(err, gateway.ErrNoPlacement) {
			t.Fatalf("after the fleet emptied OwnerOrPlace = %q, %v; want ErrNoPlacement", addr, err)
		}
	})
}

// ViewMaxAge is the bound a draining node waits out (with one refresh for a read in flight) before it
// refuses new rooms; it must be exactly the age at which the locator stops using a view.
func TestViewMaxAgeIsWhenAViewStopsBeingUsed(t *testing.T) {
	for _, refresh := range []time.Duration{0, time.Second, 2 * time.Second} {
		synctest.Test(t, func(t *testing.T) {
			reg := &flakyRegistry{Registry: membership.NewMemory()}
			n := membership.Node{ID: "node-0", Addr: "10.0.0.1:9090"}
			if _, err := reg.Register(t.Context(), n, time.Now(), time.Hour); err != nil {
				t.Fatal(err)
			}
			loc := gateway.NewOwnerLocator(coord.NewMemory(), gateway.WithPlacement(reg, refresh))
			if err := loc.RefreshView(t.Context()); err != nil {
				t.Fatal(err)
			}
			reg.fail(errors.New("registry down")) // every later refresh fails: the last good view ages
			maxAge := gateway.ViewMaxAge(refresh)
			time.Sleep(maxAge - time.Nanosecond)
			_ = loc.RefreshView(t.Context())
			if _, _, err := loc.OwnerOrPlace(t.Context(), "room"); err != nil {
				t.Fatalf("refresh %v: a view %v old is unusable (%v), want usable until ViewMaxAge %v", refresh, maxAge-time.Nanosecond, err, maxAge)
			}
			time.Sleep(time.Nanosecond)
			if _, _, err := loc.OwnerOrPlace(t.Context(), "room"); !errors.Is(err, gateway.ErrNoPlacement) {
				t.Fatalf("refresh %v: a view ViewMaxAge (%v) old = %v, want ErrNoPlacement", refresh, maxAge, err)
			}
		})
	}
	if got := gateway.ViewMaxAge(0); got != 3*time.Second {
		t.Fatalf("ViewMaxAge(0) = %v, want the default refresh's 3s", got)
	}
}

// membership.ErrFleetExpired (every registration lapsed) is an answer, not a failed read: the view
// empties at once instead of the last good view being kept for ViewMaxAge, so placement never asks
// a node whose registration has lapsed. The error is still returned, for alerting.
func TestFleetExpiredEmptiesTheViewAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reg := membership.NewMemory()
		n := membership.Node{ID: "node-0", Addr: "10.0.0.1:9090"}
		if _, err := reg.Register(t.Context(), n, time.Now(), time.Second); err != nil {
			t.Fatal(err)
		}
		loc := gateway.NewOwnerLocator(coord.NewMemory(), gateway.WithPlacement(reg, time.Second))
		if err := loc.RefreshView(t.Context()); err != nil {
			t.Fatal(err)
		}
		time.Sleep(1500 * time.Millisecond) // the registration lapses; the cached view is only 1.5s old
		if err := loc.RefreshView(t.Context()); !errors.Is(err, membership.ErrFleetExpired) {
			t.Fatalf("RefreshView over a lapsed fleet = %v, want ErrFleetExpired", err)
		}
		if _, addr, err := loc.OwnerOrPlace(t.Context(), "room"); !errors.Is(err, gateway.ErrNoPlacement) {
			t.Fatalf("after the fleet expired OwnerOrPlace = %q, %v; want ErrNoPlacement at once", addr, err)
		}

		// Recovery: the node registers again (a new epoch; a lapsed one cannot be heartbeated back)
		// and the next refresh places on it.
		if _, err := reg.Register(t.Context(), n, time.Now(), time.Hour); err != nil {
			t.Fatal(err)
		}
		if err := loc.RefreshView(t.Context()); err != nil {
			t.Fatalf("RefreshView after the node re-registered = %v, want nil", err)
		}
		if _, addr, err := loc.OwnerOrPlace(t.Context(), "room"); err != nil || addr != n.Addr {
			t.Fatalf("after the fleet came back OwnerOrPlace = %q, %v; want %q", addr, err, n.Addr)
		}
	})
}

// PlacementView is exactly the view OwnerOrPlace ranks over: empty before any view has loaded, the
// fleet once one has, and empty again once that view is ViewMaxAge old with every refresh failing.
// Without WithPlacement it is always empty. aether-node waits on it before reporting ready.
func TestPlacementViewIsTheViewPlacementRanksOver(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reg := &flakyRegistry{Registry: registryOf(t, time.Now(), fleetNodes()...)}
		loc := gateway.NewOwnerLocator(coord.NewMemory(), gateway.WithPlacement(reg, time.Second))
		if got := loc.PlacementView().Len(); got != 0 {
			t.Fatalf("before any refresh: PlacementView has %d nodes, want 0", got)
		}
		if err := loc.RefreshView(t.Context()); err != nil {
			t.Fatal(err)
		}
		v := loc.PlacementView()
		if v.Len() != len(fleetNodes()) {
			t.Fatalf("after a refresh: PlacementView has %d nodes, want %d", v.Len(), len(fleetNodes()))
		}
		p, _ := v.Primary("room")
		if _, addr, err := loc.OwnerOrPlace(t.Context(), "room"); err != nil || addr != p.Addr {
			t.Fatalf("OwnerOrPlace = %q, %v; want the PlacementView primary %s", addr, err, p.Addr)
		}
		reg.fail(errRegistry)
		time.Sleep(gateway.ViewMaxAge(time.Second))
		_ = loc.RefreshView(t.Context())
		if got := loc.PlacementView().Len(); got != 0 {
			t.Fatalf("a view ViewMaxAge old: PlacementView has %d nodes, want 0", got)
		}
		if _, _, err := loc.OwnerOrPlace(t.Context(), "room"); !errors.Is(err, gateway.ErrNoPlacement) {
			t.Fatalf("OwnerOrPlace on the aged view = %v, want ErrNoPlacement", err)
		}
	})
	if got := gateway.NewOwnerLocator(coord.NewMemory()).PlacementView().Len(); got != 0 {
		t.Fatalf("without WithPlacement: PlacementView has %d nodes, want 0", got)
	}
}
