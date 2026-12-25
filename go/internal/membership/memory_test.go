package membership_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/SamarthParnami/aether/go/internal/membership"
	"github.com/SamarthParnami/aether/go/internal/membership/membershiptest"
)

// t0 is an arbitrary, fixed base instant for the unit tests.
var t0 = time.Unix(1000, 0)

// TestMemoryConformance holds the in-memory registry to the same contract as the durable one.
func TestMemoryConformance(t *testing.T) {
	membershiptest.Run(t, func(_ *testing.T, retention time.Duration) membershiptest.Subject {
		m := membership.NewMemory(membership.WithRetention(retention))
		return membershiptest.Subject{Registry: m, Reap: m.Reap}
	})
}

func mustView(t *testing.T, r *membership.Memory, now time.Time) membership.View {
	t.Helper()
	v, err := r.View(context.Background(), now)
	if err != nil {
		t.Fatalf("View: %v", err)
	}
	return v
}

func mustRegister(t *testing.T, r *membership.Memory, n membership.Node, now time.Time, ttl time.Duration) uint64 {
	t.Helper()
	epoch, err := r.Register(context.Background(), n, now, ttl)
	if err != nil {
		t.Fatalf("Register(%+v): %v", n, err)
	}
	return epoch
}

func TestHeartbeatIsVisibleUntilItExpires(t *testing.T) {
	r := membership.NewMemory()
	ctx := context.Background()
	// Registered with a short ttl, so it is the heartbeat's ttl that the view honours below.
	epoch := mustRegister(t, r, membership.Node{ID: "a", Addr: "10.0.0.1:7001"}, t0, time.Second)
	if err := r.Heartbeat(ctx, "a", epoch, t0, 10*time.Second); err != nil {
		t.Fatalf("Heartbeat: %v", err)
	}

	if got := mustView(t, r, t0.Add(9*time.Second)).Len(); got != 1 {
		t.Errorf("view within ttl holds %d nodes, want 1", got)
	}
	// Expiry is evaluated caller-side against `now`, exactly as coord.Current does. A fleet whose
	// every registration has lapsed is reported, not silently empty.
	v, err := r.View(ctx, t0.Add(10*time.Second))
	if got := v.Len(); got != 0 {
		t.Errorf("view at expiry holds %d nodes, want 0", got)
	}
	if !errors.Is(err, membership.ErrFleetExpired) {
		t.Errorf("View at expiry error = %v, want ErrFleetExpired", err)
	}
}

// TestRegisterRejectsUnroutableNode — the enforcement point for the hazard NewView also
// defends against. A node with no address must never enter the fleet view. (It was
// TestHeartbeatRejectsUnroutableNode; Register is now the call that publishes a node.)
func TestRegisterRejectsUnroutableNode(t *testing.T) {
	r := membership.NewMemory()
	ctx := context.Background()

	for _, n := range []membership.Node{
		{ID: "a", Addr: ""},
		{ID: "", Addr: "10.0.0.1:7001"},
	} {
		_, err := r.Register(ctx, n, t0, 10*time.Second)
		if !errors.Is(err, membership.ErrInvalidNode) {
			t.Errorf("Register(%+v) error = %v, want ErrInvalidNode", n, err)
		}
	}

	if got := mustView(t, r, t0).Len(); got != 0 {
		t.Errorf("rejected nodes still landed in the view (%d nodes)", got)
	}
}

// TestDeregisterTakesEffectImmediately is the property the whole drain ordering rests on: a
// departing node must leave the view without waiting out its heartbeat ttl, or gateways keep
// placing rooms onto a pod that is already exiting.
func TestDeregisterTakesEffectImmediately(t *testing.T) {
	r := membership.NewMemory()
	ctx := context.Background()
	epochA := mustRegister(t, r, membership.Node{ID: "a", Addr: "10.0.0.1:7001"}, t0, 10*time.Second)
	mustRegister(t, r, membership.Node{ID: "b", Addr: "10.0.0.2:7001"}, t0, 10*time.Second)

	if err := r.Deregister(ctx, "a", epochA, t0.Add(time.Second)); err != nil {
		t.Fatalf("Deregister: %v", err)
	}

	// Well inside a's ttl, which is the point.
	v := mustView(t, r, t0.Add(2*time.Second))
	if v.Len() != 1 {
		t.Fatalf("view holds %d nodes, want 1: %+v", v.Len(), v.Nodes())
	}
	if got := v.Nodes()[0].ID; got != "b" {
		t.Errorf("surviving node = %q, want \"b\"", got)
	}
}

func TestDeregisterUnknownNodeIsANoOp(t *testing.T) {
	r := membership.NewMemory()
	if err := r.Deregister(context.Background(), "never-registered", 1, t0); err != nil {
		t.Errorf("Deregister of an unknown node = %v, want nil", err)
	}
}

// TestHeartbeatAfterDeregisterDoesNotRevive is the un-drain trap, closed. It replaces
// TestHeartbeatAfterDeregisterRejoins, which asserted the opposite: that a heartbeat after
// Deregister brings the node back. That revival is exactly what let a heartbeat still in flight
// during a drain silently undo it, so it now belongs to Register alone (next test).
func TestHeartbeatAfterDeregisterDoesNotRevive(t *testing.T) {
	r := membership.NewMemory()
	ctx := context.Background()
	n := membership.Node{ID: "a", Addr: "10.0.0.1:7001"}

	epoch := mustRegister(t, r, n, t0, 10*time.Second)
	if err := r.Deregister(ctx, "a", epoch, t0); err != nil {
		t.Fatalf("Deregister: %v", err)
	}
	if got := mustView(t, r, t0).Len(); got != 0 {
		t.Fatalf("view after deregister holds %d nodes, want 0", got)
	}

	err := r.Heartbeat(ctx, "a", epoch, t0.Add(time.Second), 10*time.Second)
	if !errors.Is(err, membership.ErrNotRegistered) {
		t.Errorf("Heartbeat after Deregister = %v, want ErrNotRegistered", err)
	}
	if got := mustView(t, r, t0.Add(2*time.Second)).Len(); got != 0 {
		t.Errorf("view after a post-drain heartbeat holds %d nodes, want 0 (the drain was undone)", got)
	}
}

// TestRegisterAfterDeregisterRejoins — an aborted drain must still not need operator
// intervention to clear: the node calls Register, deliberately, and is back.
func TestRegisterAfterDeregisterRejoins(t *testing.T) {
	r := membership.NewMemory()
	ctx := context.Background()
	n := membership.Node{ID: "a", Addr: "10.0.0.1:7001"}

	first := mustRegister(t, r, n, t0, 10*time.Second)
	if err := r.Deregister(ctx, "a", first, t0); err != nil {
		t.Fatalf("Deregister: %v", err)
	}
	if got := mustView(t, r, t0).Len(); got != 0 {
		t.Fatalf("view after deregister holds %d nodes, want 0", got)
	}

	second := mustRegister(t, r, n, t0.Add(time.Second), 10*time.Second)
	if second <= first {
		t.Errorf("rejoin epoch %d is not greater than the drained epoch %d", second, first)
	}
	if got := mustView(t, r, t0.Add(2*time.Second)).Len(); got != 1 {
		t.Errorf("view after Register holds %d nodes, want 1 (draining mark not cleared)", got)
	}
}

// TestViewIsSortedAndReflectsTheLatestAddress — a node that restarts on a new address must be
// dialable at the new one, and the view must not leak map iteration order.
func TestViewIsSortedAndReflectsTheLatestAddress(t *testing.T) {
	r := membership.NewMemory()
	for _, id := range []string{"c", "a", "b"} {
		mustRegister(t, r, membership.Node{ID: id, Addr: "10.0.0.9:7001"}, t0, 10*time.Second)
	}
	mustRegister(t, r, membership.Node{ID: "b", Addr: "10.0.0.2:7002"}, t0, 10*time.Second)

	nodes := mustView(t, r, t0).Nodes()
	if len(nodes) != 3 {
		t.Fatalf("view holds %d nodes, want 3", len(nodes))
	}
	for i, want := range []string{"a", "b", "c"} {
		if nodes[i].ID != want {
			t.Fatalf("view not sorted by ID: %+v", nodes)
		}
	}
	if got := nodes[1].Addr; got != "10.0.0.2:7002" {
		t.Errorf("node b addr = %q, want the re-registered address", got)
	}
}

// TestRegistryFeedsPlacement is the small end-to-end this package owes: register a fleet, take a
// view, and get a stable placement target — with a drained node never selected.
func TestRegistryFeedsPlacement(t *testing.T) {
	r := membership.NewMemory()
	ctx := context.Background()
	epochs := map[string]uint64{}
	for _, id := range []string{"owner-0", "owner-1", "owner-2"} {
		epochs[id] = mustRegister(t, r, membership.Node{ID: id, Addr: id + ":7001"}, t0, 10*time.Second)
	}

	const room = "class-721363"
	primary, ok := mustView(t, r, t0).Primary(room)
	if !ok {
		t.Fatal("no primary for a three-node fleet")
	}
	if primary.Addr == "" {
		t.Fatal("placement target has no dialable address")
	}

	// Drain the chosen node: placement must move, and must not pick it again.
	if err := r.Deregister(ctx, primary.ID, epochs[primary.ID], t0); err != nil {
		t.Fatalf("Deregister: %v", err)
	}
	next, ok := mustView(t, r, t0).Primary(room)
	if !ok {
		t.Fatal("no primary after draining one of three nodes")
	}
	if next.ID == primary.ID {
		t.Errorf("placement still selects the drained node %q", primary.ID)
	}
}

// TestMemoryReapsAfterRetention — Memory used to keep every node it had ever seen. Reap now
// deletes a row a retention after it lapses or is drained; a heartbeat for a reaped row is refused
// like any unknown node, and registering again still yields a strictly greater epoch, because a
// fresh row's epoch is seeded from the clock (which has moved on by at least the retention).
//
// Reaping used to happen inside View and Register, against the CALLER's now, and a row past
// retention read as absent to every call. That let a reader running hours ahead delete live rows
// (TestMemoryCallsNeverReap); the sweeper is now a separate call on one trusted clock.
func TestMemoryReapsAfterRetention(t *testing.T) {
	const retention = time.Hour
	r := membership.NewMemory(membership.WithRetention(retention))
	ctx := context.Background()
	n := membership.Node{ID: "a", Addr: "10.0.0.1:7001"}

	first := mustRegister(t, r, n, t0, 10*time.Second)
	lapsedAt := t0.Add(10 * time.Second)

	// Just inside retention the lapsed row is still there, so the view reports it as lapsed.
	if got := r.Reap(lapsedAt.Add(retention - time.Millisecond)); got != 0 {
		t.Fatalf("Reap inside retention deleted %d rows, want 0", got)
	}
	if _, err := r.View(ctx, lapsedAt.Add(retention-time.Millisecond)); !errors.Is(err, membership.ErrFleetExpired) {
		t.Fatalf("View inside retention = %v, want ErrFleetExpired (lapsed row still held)", err)
	}

	// At retention the sweeper deletes it: the old epoch's heartbeat finds nothing to extend, a late
	// Deregister of it is a no-op, and the view has no row at all, so it is empty with no error.
	reaped := lapsedAt.Add(retention)
	if got := r.Reap(reaped); got != 1 {
		t.Fatalf("Reap at retention deleted %d rows, want 1", got)
	}
	if err := r.Heartbeat(ctx, "a", first, reaped, 10*time.Second); !errors.Is(err, membership.ErrNotRegistered) {
		t.Errorf("Heartbeat of a reaped row = %v, want ErrNotRegistered", err)
	}
	if err := r.Deregister(ctx, "a", first, reaped); err != nil {
		t.Fatalf("Deregister of a reaped row: %v", err)
	}
	if v, err := r.View(ctx, reaped); err != nil || v.Len() != 0 {
		t.Fatalf("View after retention = (%d nodes, %v), want (0, nil)", v.Len(), err)
	}

	second := mustRegister(t, r, n, reaped, 10*time.Second)
	if want := membership.EpochSeed(reaped) + 1; second != want {
		t.Errorf("epoch after reap = %d, want %d (a fresh, clock-seeded row)", second, want)
	}
	if second <= first {
		t.Errorf("epoch after reap = %d, not greater than %d — a frozen old incarnation could match it", second, first)
	}
}

// TestMemoryReapsDrainedRows — the drained-row leak specifically. Deregister keeps the row (so the
// drain stays observable) for one retention counted from the DRAIN, not from the registration's
// original expiry: a node registered for an hour and drained after a second is reaped a retention
// after the second, which is the same clock the durable registry's TTL attribute follows.
func TestMemoryReapsDrainedRows(t *testing.T) {
	const retention = time.Minute
	r := membership.NewMemory(membership.WithRetention(retention))
	ctx := context.Background()
	n := membership.Node{ID: "a", Addr: "10.0.0.1:7001"}
	epoch := mustRegister(t, r, n, t0, time.Hour)
	if err := r.Deregister(ctx, "a", epoch, t0.Add(time.Second)); err != nil {
		t.Fatalf("Deregister: %v", err)
	}

	// Just inside retention the drained row is still held, so a rejoin continues its count.
	inside := t0.Add(time.Second + retention - time.Millisecond)
	if got := r.Reap(inside); got != 0 {
		t.Fatalf("Reap inside the drained row's retention deleted %d rows, want 0", got)
	}
	if got := mustRegister(t, r, n, inside, 10*time.Second); got != epoch+1 {
		t.Fatalf("rejoin inside retention: epoch = %d, want %d (the held row's next)", got, epoch+1)
	}
	if err := r.Deregister(ctx, "a", epoch+1, inside); err != nil {
		t.Fatalf("Deregister: %v", err)
	}

	// A retention after that drain, the row is reaped: the next Register starts afresh, seeded from
	// the clock, and is still strictly greater than everything the old row held.
	reaped := inside.Add(retention)
	if got := r.Reap(reaped.Add(-time.Millisecond)); got != 0 {
		t.Fatalf("Reap 1ms before the second drain's retention deleted %d rows, want 0", got)
	}
	if got := r.Reap(reaped); got != 1 {
		t.Fatalf("Reap at the second drain's retention deleted %d rows, want 1", got)
	}
	again := mustRegister(t, r, n, reaped, 10*time.Second)
	if want := membership.EpochSeed(reaped) + 1; again != want {
		t.Errorf("epoch after the drained row's retention = %d, want %d (a fresh, clock-seeded row)", again, want)
	}
	if again <= epoch+1 {
		t.Errorf("epoch after reaping the drained row = %d, want > %d", again, epoch+1)
	}
}

// TestMemoryCallsNeverReap — the coordinator's W15 finding on the first cut of this PR. View and
// Register reaped against the caller's clock, so a reader two hours ahead got (0 nodes, nil) —
// silence instead of ErrFleetExpired — and in the same call DELETED the live row, after which the
// honest node's next heartbeat was refused. No call reaps now: a row past retention that the
// sweeper has not reached is still a row to every call.
func TestMemoryCallsNeverReap(t *testing.T) {
	const retention = time.Minute
	r := membership.NewMemory(membership.WithRetention(retention))
	ctx := context.Background()
	n := membership.Node{ID: "a", Addr: "10.0.0.1:7001"}
	epoch := mustRegister(t, r, n, t0, 10*time.Second)
	farAhead := t0.Add(2 * time.Hour)

	if v, err := r.View(ctx, farAhead); !errors.Is(err, membership.ErrFleetExpired) || v.Len() != 0 {
		t.Fatalf("View 2h ahead = (%d nodes, %v), want (0, ErrFleetExpired)", v.Len(), err)
	}
	mustRegister(t, r, membership.Node{ID: "b", Addr: "10.0.0.2:7001"}, farAhead, 10*time.Second)
	if err := r.Heartbeat(ctx, "a", epoch, t0.Add(5*time.Second), 10*time.Second); err != nil {
		t.Fatalf("the honest node's heartbeat after callers 2h ahead: %v", err)
	}

	// Past its retention by the caller's clock but not swept, a drained row still continues its
	// epoch on Register rather than being reseeded.
	if err := r.Deregister(ctx, "a", epoch, t0.Add(6*time.Second)); err != nil {
		t.Fatalf("Deregister: %v", err)
	}
	if got := mustRegister(t, r, n, farAhead, 10*time.Second); got != epoch+1 {
		t.Fatalf("Register 2h after the drain, before any Reap: epoch = %d, want %d (the held row's next)", got, epoch+1)
	}
}

// TestMemoryRetentionOptionIgnoresNonPositive — WithRetention(0) or a negative value leaves the
// default, rather than reaping every row the moment it lapses.
func TestMemoryRetentionOptionIgnoresNonPositive(t *testing.T) {
	for _, d := range []time.Duration{0, -time.Minute} {
		r := membership.NewMemory(membership.WithRetention(d))
		mustRegister(t, r, membership.Node{ID: "a", Addr: "10.0.0.1:7001"}, t0, time.Second)
		lapsed := t0.Add(time.Second)
		if got := r.Reap(lapsed.Add(membership.DefaultRetention - time.Millisecond)); got != 0 {
			t.Fatalf("WithRetention(%s): Reap inside the default retention deleted %d rows", d, got)
		}
		if got := r.Reap(lapsed.Add(membership.DefaultRetention)); got != 1 {
			t.Fatalf("WithRetention(%s): Reap at the default retention deleted %d rows, want 1", d, got)
		}
	}
}
