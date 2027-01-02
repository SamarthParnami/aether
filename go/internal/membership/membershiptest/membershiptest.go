// Package membershiptest holds the conformance suite every membership.Registry must pass.
//
// The in-memory registry and the DynamoDB one are run against the same Run, so the contract the
// gateway and the node lifecycle build against is pinned once, in executable form, rather than
// re-derived per implementation. It is a separate package rather than a _test.go file so the
// durable adapter's tests, in another package, can call it.
package membershiptest

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/SamarthParnami/aether/go/internal/membership"
)

// Subject is one fresh, empty Registry under test, with the sweeper that reaps it.
type Subject struct {
	Registry membership.Registry

	// Reap deletes every row whose retention has run out at now and returns how many it deleted,
	// as the implementation's own sweeper would: Memory.Reap, or for DynamoDB a stand-in for the
	// TTL deleter (which on AWS runs on its own clock and lags by up to two days, so a test has
	// to play it). The suite calls it only where a case is about reaping; no Registry method may
	// reap on its own.
	Reap func(now time.Time) int
}

// Factory returns a fresh, empty Subject whose registry keeps a lapsed or drained row for
// retention before its sweeper may reap it. Run calls it once per subtest and once per property
// check, so no case can observe another's rows.
type Factory func(t *testing.T, retention time.Duration) Subject

// T0 is the suite's base instant: millisecond-aligned and recent, so a durable implementation's
// TTL attribute gets realistic values. Every instant the suite passes is T0 plus whole
// milliseconds, so a store that keeps expiry at millisecond resolution is exact here.
var T0 = time.UnixMilli(1_767_225_600_000) // 2026-01-01T00:00:00Z

const (
	ttl = 10 * time.Second

	// retention is what the suite asks every Factory for. A sweeper may reap a row anywhere in
	// [expiry+retention, expiry+retention+1s): the in-memory one at the instant, DynamoDB's TTL
	// attribute is whole seconds rounded up. Reaping cases only ask on either side of that window.
	retention = 10 * time.Minute
)

// Run holds newRegistry's registries to the membership.Registry contract.
//
// Rows are reaped only when a case calls its Subject's Reap; every other case sees exactly the
// rows it wrote, however far it moves the clock.
func Run(t *testing.T, newRegistry Factory) {
	t.Helper()
	cases := []struct {
		name string
		fn   func(*testing.T, membership.Registry)
	}{
		{"RegisterIsVisibleUntilExpiry", testRegisterIsVisibleUntilExpiry},
		{"RegisterRejectsUnroutableNode", testRegisterRejectsUnroutableNode},
		{"FirstEpochIsSeededFromTheClock", testFirstEpochIsSeededFromTheClock},
		{"ReRegisterStartsAGreaterEpochAndRepublishes", testReRegisterStartsAGreaterEpoch},
		{"HeartbeatExtends", testHeartbeatExtends},
		{"W16_FrozenNodeMustReRegister", testFrozenNodeMustReRegister},
		{"W15_ClockSkewReaderAheadIsReportedNotEmpty", testClockSkewReaderAhead},
		{"W15_ClockSkewFarAheadCallersReapNothing", testClockSkewFarAheadCallersReapNothing},
		{"W15_ClockSkewHeartbeaterAheadIsBoundedAndDrainIsImmediate", testClockSkewHeartbeaterAhead},
		{"HeartbeatRefusesAnyOtherEpoch", testHeartbeatRefusesAnyOtherEpoch},
		{"HeartbeatNeverCreatesARow", testHeartbeatNeverCreatesARow},
		{"DeregisterIsImmediate", testDeregisterIsImmediate},
		{"DeregisterUnknownIsANoOp", testDeregisterUnknownIsANoOp},
		{"DeregisterOfAnotherEpochIsRefusedAndChangesNothing", testDeregisterOfAnotherEpoch},
		{"W21_LateHeartbeatCannotUndoADrain", testLateHeartbeatCannotUndoADrain},
		{"RegisterAfterDeregisterRejoins", testRegisterAfterDeregisterRejoins},
		{"RegisterAfterDeregisterFromALaggingClockStillAdvances", testRejoinFromALaggingClock},
		{"W16_SupersededIncarnationIsFencedOut", testSupersededIncarnationIsFencedOut},
		{"Lifecycle_PlainRefusalsAreNotSuperseded", testPlainRefusalsAreNotSuperseded},
		{"Lifecycle_SupersededByALiveOtherProcessMustNotReclaim", testSupersededByLiveOther},
		{"Lifecycle_SupersededByItsOwnLateRegisterMayReclaim", testSupersededByOwnLateRegister},
		{"Lifecycle_SupersededByADrainedOrLapsedSuccessorMayReclaim", testSupersededByGoneSuccessor},
		{"ViewIsSortedByIDWithOneRowPerNode", testViewIsSortedByID},
		{"NodeIDsAreCaseSensitive", testNodeIDsAreCaseSensitive},
		{"FleetExpiredOnlyWhenRegistrationsLapsed", testFleetExpired},
		{"CancelledContextFailsAndChangesNothing", testCancelledContext},
		{"ConcurrentNodesAreEachVisibleOnce", testConcurrentNodes},
		{"ConcurrentRegisterOfOneIDLeavesOneCurrentEpoch", testConcurrentRegisterOfOneID},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) { c.fn(t, newRegistry(t, retention).Registry) })
	}
	t.Run("ReapKeepsRowsForTheRetentionThenDeletesThem", func(t *testing.T) {
		testReap(t, newRegistry(t, retention))
	})
	t.Run("Prop_MatchesReferenceModel", func(t *testing.T) { propMatchesModel(t, newRegistry) })
}

// ms is d whole milliseconds after T0.
func ms(d int) time.Time { return T0.Add(time.Duration(d) * time.Millisecond) }

func register(t *testing.T, r membership.Registry, n membership.Node, now time.Time, ttl time.Duration) uint64 {
	t.Helper()
	epoch, err := r.Register(t.Context(), n, now, ttl)
	if err != nil {
		t.Fatalf("Register(%+v): %v", n, err)
	}
	return epoch
}

// heartbeat extends registration epoch of id by the suite's ttl, failing on any error.
func heartbeat(t *testing.T, r membership.Registry, id string, epoch uint64, now time.Time) {
	t.Helper()
	if err := r.Heartbeat(t.Context(), id, epoch, now, ttl); err != nil {
		t.Fatalf("Heartbeat(%q, %d): %v", id, epoch, err)
	}
}

func deregister(t *testing.T, r membership.Registry, id string, epoch uint64, now time.Time) {
	t.Helper()
	if err := r.Deregister(t.Context(), id, epoch, now); err != nil {
		t.Fatalf("Deregister(%q, %d): %v", id, epoch, err)
	}
}

// view returns the view at now, failing on any error — including ErrFleetExpired, so a case that
// expects lapsed rows must use expectFleetExpired instead.
func view(t *testing.T, r membership.Registry, now time.Time) []membership.Node {
	t.Helper()
	v, err := r.View(t.Context(), now)
	if err != nil {
		t.Fatalf("View(%s): %v", now.Sub(T0), err)
	}
	return v.Nodes()
}

func expectFleetExpired(t *testing.T, r membership.Registry, now time.Time) {
	t.Helper()
	v, err := r.View(t.Context(), now)
	if !errors.Is(err, membership.ErrFleetExpired) {
		t.Fatalf("View(%s) error = %v, want ErrFleetExpired", now.Sub(T0), err)
	}
	if v.Len() != 0 {
		t.Fatalf("View(%s) returned %d nodes alongside ErrFleetExpired, want the empty view", now.Sub(T0), v.Len())
	}
}

func expectNotRegistered(t *testing.T, err error, what string) {
	t.Helper()
	if !errors.Is(err, membership.ErrNotRegistered) {
		t.Fatalf("%s: error = %v, want ErrNotRegistered", what, err)
	}
}

// expectSuperseded asserts err is a *SupersededError (matching ErrSuperseded and ErrNotRegistered)
// naming id and the refused epoch, and that it carries the registration now holding the id.
func expectSuperseded(t *testing.T, err error, what, id string, refused uint64, holder membership.Node, holderEpoch uint64, drained bool) membership.SupersededError {
	t.Helper()
	var se *membership.SupersededError
	if !errors.As(err, &se) || !errors.Is(err, membership.ErrSuperseded) || !errors.Is(err, membership.ErrNotRegistered) {
		t.Fatalf("%s: error = %v, want a *SupersededError matching ErrSuperseded and ErrNotRegistered", what, err)
	}
	if se.NodeID != id || se.Epoch != refused || se.Current.Node != holder || se.Current.Epoch != holderEpoch || se.Current.Drained != drained {
		t.Fatalf("%s: %+v, want node %q epoch %d held by %+v at epoch %d (drained=%t)", what, se, id, refused, holder, holderEpoch, drained)
	}
	return *se // a value, so callers that only assert need not discard an error
}

// expectPlainNotRegistered asserts err is ErrNotRegistered but NOT ErrSuperseded: nobody else
// holds the id, so the lifecycle may (must, unless draining) Register again.
func expectPlainNotRegistered(t *testing.T, err error, what string) {
	t.Helper()
	expectNotRegistered(t, err, what)
	if errors.Is(err, membership.ErrSuperseded) {
		t.Fatalf("%s: error = %v matches ErrSuperseded, but no other registration holds the id", what, err)
	}
}

func ids(nodes []membership.Node) []string {
	out := make([]string, len(nodes))
	for i, n := range nodes {
		out[i] = n.ID
	}
	return out
}

var (
	nodeA = membership.Node{ID: "node-a", Addr: "10.0.0.1:7001", Zone: "az-1"}
	nodeB = membership.Node{ID: "node-b", Addr: "10.0.0.2:7001", Zone: "az-2"}
)

func testRegisterIsVisibleUntilExpiry(t *testing.T, r membership.Registry) {
	register(t, r, nodeA, T0, ttl)

	if got := view(t, r, T0); len(got) != 1 || got[0] != nodeA {
		t.Fatalf("view at registration = %+v, want exactly %+v (Addr and Zone published as given)", got, nodeA)
	}
	if got := view(t, r, ms(int(ttl/time.Millisecond)-1)); len(got) != 1 {
		t.Fatalf("view 1ms before expiry holds %d nodes, want 1", len(got))
	}
	// At the expiry instant the registration has lapsed — the same half-open [now, now+ttl) that
	// coord leases use.
	expectFleetExpired(t, r, T0.Add(ttl))
}

func testRegisterRejectsUnroutableNode(t *testing.T, r membership.Registry) {
	for _, n := range []membership.Node{
		{ID: "node-a", Addr: ""},
		{ID: "", Addr: "10.0.0.1:7001"},
		{ID: "", Addr: "", Zone: "az-1"},
	} {
		if _, err := r.Register(t.Context(), n, T0, ttl); !errors.Is(err, membership.ErrInvalidNode) {
			t.Errorf("Register(%+v) error = %v, want ErrInvalidNode", n, err)
		}
	}
	if got := view(t, r, T0); len(got) != 0 {
		t.Fatalf("rejected nodes landed in the view: %+v", got)
	}
	// Zone is optional.
	register(t, r, membership.Node{ID: "node-z", Addr: "10.0.0.9:7001"}, T0, ttl)
	if got := view(t, r, T0); len(got) != 1 || got[0].Zone != "" {
		t.Fatalf("zone-less node view = %+v, want it registered with an empty Zone", got)
	}
}

// The first epoch of a row must be ahead of the clock in milliseconds. This is what keeps epochs
// strictly increasing across a TTL reap: a recreated row seeded from 1 could hand a new incarnation
// the very epoch a frozen old one is still heartbeating with.
func testFirstEpochIsSeededFromTheClock(t *testing.T, r membership.Registry) {
	epoch := register(t, r, nodeA, T0, ttl)
	if floor := uint64(T0.UnixMilli()); epoch <= floor {
		t.Fatalf("first epoch = %d, want > %d (now in Unix ms)", epoch, floor)
	}
}

func testReRegisterStartsAGreaterEpoch(t *testing.T, r membership.Registry) {
	first := register(t, r, nodeA, T0, ttl)
	moved := membership.Node{ID: nodeA.ID, Addr: "10.9.9.9:7009", Zone: "az-9"}
	second := register(t, r, moved, ms(1), ttl)
	if second <= first {
		t.Fatalf("re-register epoch %d is not greater than %d", second, first)
	}
	// Register is unconditional, so it must also work from a clock BEHIND the row's last write
	// and still move the epoch forward.
	third := register(t, r, moved, T0.Add(-time.Hour), 2*time.Hour)
	if third <= second {
		t.Fatalf("re-register from a lagging clock: epoch %d is not greater than %d", third, second)
	}
	if got := view(t, r, ms(2)); len(got) != 1 || got[0] != moved {
		t.Fatalf("view after re-register = %+v, want only %+v (the newest registration)", got, moved)
	}
}

func testHeartbeatExtends(t *testing.T, r membership.Registry) {
	epoch := register(t, r, nodeA, T0, time.Second)
	heartbeat(t, r, nodeA.ID, epoch, ms(500))

	if got := view(t, r, ms(500+10_000-1)); len(got) != 1 || got[0] != nodeA {
		t.Fatalf("view just inside the heartbeat's ttl = %+v, want %+v", got, nodeA)
	}
	expectFleetExpired(t, r, ms(500+10_000))
}

// W16 — a process that froze past its ttl wakes up. Its registration lapsed while it was gone and
// placement moved on; its next heartbeat must be REFUSED, so it comes back only by registering
// again (a deliberate step of its lifecycle, with a new epoch), never by a timer that happened to
// fire. A heartbeat stamped before the freeze whose write lands after it cannot revive it either:
// it extends to a deadline that has already passed.
func testFrozenNodeMustReRegister(t *testing.T, r membership.Registry) {
	epoch := register(t, r, nodeA, T0, ttl)

	// Stamped just inside the ttl, landing after the freeze: accepted, but it only moves expiry to
	// a point the reader's clock is already past.
	heartbeat(t, r, nodeA.ID, epoch, ms(9000))
	expectFleetExpired(t, r, ms(9000).Add(ttl))

	// Woken up after the lapse, the next heartbeat — including one exactly at the expiry instant —
	// is refused and changes nothing.
	lapsed := ms(9000).Add(ttl)
	for _, at := range []time.Time{lapsed, lapsed.Add(time.Minute)} {
		err := r.Heartbeat(t.Context(), nodeA.ID, epoch, at, ttl)
		expectNotRegistered(t, err, fmt.Sprintf("heartbeat %s after the registration lapsed", at.Sub(lapsed)))
	}
	expectFleetExpired(t, r, lapsed.Add(time.Minute))

	// Re-registering brings it back under a new epoch, and the frozen epoch stays dead.
	again := register(t, r, nodeA, lapsed.Add(time.Minute), ttl)
	if again <= epoch {
		t.Fatalf("re-register epoch %d is not greater than the lapsed %d", again, epoch)
	}
	if got := view(t, r, lapsed.Add(time.Minute)); len(got) != 1 || got[0] != nodeA {
		t.Fatalf("view after re-register = %+v, want %+v", got, nodeA)
	}
	expectNotRegistered(t, r.Heartbeat(t.Context(), nodeA.ID, epoch, lapsed.Add(time.Minute), ttl),
		"heartbeat of the lapsed epoch after re-register")
}

// W15 — clocks disagree. Expiry is written with the heartbeating node's clock and read with the
// reader's, so skew shifts liveness by the offset. Two directions, two different failures:
//
//   - reader AHEAD (or heartbeater behind) by more than the ttl: every node looks lapsed. The
//     registry must say so — ErrFleetExpired, not an innocent empty view — so the caller FREEZES
//     and alerts instead of reading "no nodes" as a fresh cluster and placing rooms anyway.
//   - reader BEHIND (or heartbeater ahead): a node that died stays placeable for the offset longer
//     than its ttl. That costs wasted RPCs, never safety — and a DRAIN must stay immediate whatever
//     the clocks say, because it is a mark, not a time.
func testClockSkewReaderAhead(t *testing.T, r membership.Registry) {
	// The node's clock reads T0; the gateway's runs ahead. Within the ttl it still sees the node…
	register(t, r, nodeA, T0, ttl)
	if got := view(t, r, T0.Add(ttl-time.Millisecond)); len(got) != 1 {
		t.Fatalf("reader ahead by less than the ttl: view = %+v, want the node", got)
	}
	// …beyond it, the whole fleet looks lapsed, and the registry must SAY so.
	expectFleetExpired(t, r, T0.Add(15*time.Second))
}

// W15, a reader (or any caller) running HOURS ahead — past any retention. It must only report:
// no call reaps (see "Reaping" on Registry). A View, a Register, a Heartbeat and a Deregister
// stamped two hours ahead delete nothing, the View says ErrFleetExpired, and the honest node's
// next heartbeat on its own clock still succeeds. One skewed process must not delete the fleet.
func testClockSkewFarAheadCallersReapNothing(t *testing.T, r membership.Registry) {
	epoch := register(t, r, nodeA, T0, ttl)
	ahead := T0.Add(2 * time.Hour)

	expectFleetExpired(t, r, ahead)
	expectNotRegistered(t, r.Heartbeat(t.Context(), "ghost", 1, ahead, ttl), "heartbeat of an unknown node from 2h ahead")
	deregister(t, r, "ghost", 1, ahead)
	expectFleetExpired(t, r, ahead)

	heartbeat(t, r, nodeA.ID, epoch, ms(5000))
	if got := view(t, r, ms(5000)); len(got) != 1 || got[0] != nodeA {
		t.Fatalf("after a reader 2h ahead, the honest node's view = %+v, want %+v", got, nodeA)
	}
	// A Register from the skewed clock (another node) reaps nothing either.
	register(t, r, nodeB, ahead, ttl)
	heartbeat(t, r, nodeA.ID, epoch, ms(6000))
	if got := view(t, r, ms(6000)); len(got) != 2 || got[0] != nodeA || got[1] != nodeB {
		t.Fatalf("view after a Register 2h ahead = %+v, want %+v and %+v", got, nodeA, nodeB)
	}
	// A drain stamped from that far ahead still finds the row — past its retention by the drainer's
	// clock, but not swept — and drains it, rather than treating it as already gone.
	deregister(t, r, nodeA.ID, epoch, ahead)
	if got := view(t, r, ms(6000)); len(got) != 1 || got[0] != nodeB {
		t.Fatalf("view after a Deregister stamped 2h ahead = %+v, want only %+v (the drain must land)", got, nodeB)
	}
}

func testClockSkewHeartbeaterAhead(t *testing.T, r membership.Registry) {
	// nodeB's clock is 30s fast. A reader on true time still sees it 30s after its own ttl would
	// have run out — bounded by the skew.
	const ahead = 30 * time.Second
	epoch := register(t, r, nodeB, T0.Add(ahead), ttl)
	for _, at := range []time.Time{T0, T0.Add(ttl + ahead - time.Millisecond)} {
		if got := view(t, r, at); len(got) != 1 || got[0] != nodeB {
			t.Fatalf("reader %s behind the heartbeater: view = %+v, want only %+v", T0.Add(ahead).Sub(at), got, nodeB)
		}
	}
	// Drained on its fast clock. A reader on true time — 31s "before" that drain by its own
	// reckoning — must not see it: the drain is a mark, not a time.
	deregister(t, r, nodeB.ID, epoch, T0.Add(ahead+time.Second))
	for _, at := range []time.Time{T0, T0.Add(time.Second), T0.Add(ahead)} {
		if got := view(t, r, at); len(got) != 0 {
			t.Fatalf("a drained node reappeared for a reader behind the drainer's clock: view(%s) = %+v", at.Sub(T0), got)
		}
	}
}

func testHeartbeatRefusesAnyOtherEpoch(t *testing.T, r membership.Registry) {
	epoch := register(t, r, nodeA, T0, ttl)
	for _, wrong := range []uint64{0, epoch - 1, epoch + 1, epoch + 1000} {
		err := r.Heartbeat(t.Context(), nodeA.ID, wrong, ms(5000), time.Hour)
		expectNotRegistered(t, err, fmt.Sprintf("Heartbeat with epoch %d (current %d)", wrong, epoch))
	}
	// None of them extended anything: the registration still lapses at its own expiry.
	expectFleetExpired(t, r, T0.Add(ttl))
}

func testHeartbeatNeverCreatesARow(t *testing.T, r membership.Registry) {
	for _, epoch := range []uint64{0, 1, uint64(T0.UnixMilli()) + 1} {
		err := r.Heartbeat(t.Context(), "ghost", epoch, T0, ttl)
		expectNotRegistered(t, err, fmt.Sprintf("Heartbeat of an unknown node (epoch %d)", epoch))
	}
	// No row at all, live or lapsed or drained-but-counted: View is empty WITHOUT ErrFleetExpired,
	// now and after any ttl the heartbeat might have written would have run out.
	for _, at := range []time.Time{T0, T0.Add(ttl), T0.Add(time.Minute)} {
		if got := view(t, r, at); len(got) != 0 {
			t.Fatalf("a refused heartbeat created a row: view(%s) = %+v", at.Sub(T0), got)
		}
	}
}

func testDeregisterIsImmediate(t *testing.T, r membership.Registry) {
	epochA := register(t, r, nodeA, T0, ttl)
	epochB := register(t, r, nodeB, T0, ttl)

	deregister(t, r, nodeA.ID, epochA, ms(1000))
	// Well inside a's ttl — which is the point.
	if got := view(t, r, ms(1000)); len(got) != 1 || got[0] != nodeB {
		t.Fatalf("view right after Deregister(a) = %+v, want only %+v", got, nodeB)
	}
	// A drained row is not a LAPSED one: with every node drained the view is empty and calm.
	deregister(t, r, nodeB.ID, epochB, ms(1000))
	if got := view(t, r, ms(1000)); len(got) != 0 {
		t.Fatalf("view with every node drained = %+v, want empty", got)
	}
	if got := view(t, r, T0.Add(time.Minute)); len(got) != 0 {
		t.Fatalf("view long after the drain = %+v, want empty (and no ErrFleetExpired)", got)
	}
	// Deregister is idempotent.
	deregister(t, r, nodeA.ID, epochA, ms(2000))
}

func testDeregisterUnknownIsANoOp(t *testing.T, r membership.Registry) {
	deregister(t, r, "never-registered", 7, T0)
	if got := view(t, r, T0); len(got) != 0 {
		t.Fatalf("Deregister of an unknown node created a visible row: %+v", got)
	}
	// It did not create a drained row either: a first Register is still seeded from the clock.
	if epoch := register(t, r, membership.Node{ID: "never-registered", Addr: "10.0.0.7:7001"}, T0, ttl); epoch <= uint64(T0.UnixMilli()) {
		t.Fatalf("Register after Deregister of an unknown node: epoch %d, want a clock-seeded first epoch", epoch)
	}
}

// Deregister names the epoch it drains. Any other epoch — one never issued, an older one, zero —
// is refused with ErrNotRegistered and changes nothing: the live registration stays in the view,
// keeps its expiry and keeps heartbeating.
func testDeregisterOfAnotherEpoch(t *testing.T, r membership.Registry) {
	epoch := register(t, r, nodeA, T0, ttl)
	for _, wrong := range []uint64{0, epoch - 1, epoch + 1, epoch + 1000} {
		err := r.Deregister(t.Context(), nodeA.ID, wrong, ms(1000))
		expectNotRegistered(t, err, fmt.Sprintf("Deregister with epoch %d (current %d)", wrong, epoch))
	}
	if got := view(t, r, ms(1000)); len(got) != 1 || got[0] != nodeA {
		t.Fatalf("a refused Deregister drained the node: view = %+v, want %+v", got, nodeA)
	}
	// Its expiry did not move either (a refused drain must not set it to "now").
	if got := view(t, r, ms(9999)); len(got) != 1 {
		t.Fatalf("a refused Deregister shortened the registration: view just before expiry = %+v", got)
	}
	heartbeat(t, r, nodeA.ID, epoch, ms(9999))
	deregister(t, r, nodeA.ID, epoch, ms(10_000))
	if got := view(t, r, ms(10_000)); len(got) != 0 {
		t.Fatalf("view after the right epoch's Deregister = %+v, want empty", got)
	}
}

// The un-drain race. The drain stops the heartbeat loop and then deregisters, but a heartbeat the
// loop had already sent — stamped with an earlier now, its store write still in flight — lands
// AFTER the Deregister. Whatever its timestamp, it must be refused and the node must stay out.
func testLateHeartbeatCannotUndoADrain(t *testing.T, r membership.Registry) {
	epoch := register(t, r, nodeA, T0, ttl)
	deregister(t, r, nodeA.ID, epoch, ms(2000))

	for _, stamped := range []time.Time{ms(1000), ms(2000), ms(3000)} {
		err := r.Heartbeat(t.Context(), nodeA.ID, epoch, stamped, ttl)
		expectNotRegistered(t, err, fmt.Sprintf("late heartbeat stamped %s after a drain", stamped.Sub(T0)))
	}
	for _, at := range []time.Time{ms(3000), ms(5000), ms(11_000), T0.Add(time.Minute)} {
		if got := view(t, r, at); len(got) != 0 {
			t.Fatalf("the drain was undone: view(%s) = %+v", at.Sub(T0), got)
		}
	}
}

func testRegisterAfterDeregisterRejoins(t *testing.T, r membership.Registry) {
	first := register(t, r, nodeA, T0, ttl)
	deregister(t, r, nodeA.ID, first, ms(1000))

	second := register(t, r, nodeA, ms(2000), ttl)
	if second <= first {
		t.Fatalf("rejoin epoch %d is not greater than the drained epoch %d", second, first)
	}
	if got := view(t, r, ms(2000)); len(got) != 1 || got[0] != nodeA {
		t.Fatalf("view after rejoin = %+v, want %+v", got, nodeA)
	}
	expectNotRegistered(t, r.Heartbeat(t.Context(), nodeA.ID, first, ms(3000), ttl), "heartbeat of the drained epoch")
	heartbeat(t, r, nodeA.ID, second, ms(3000))
	// The old epoch's (late) drain must not drain the rejoined registration — and must SAY it did
	// nothing, so a drain that lost a race with a Register cannot believe it is done.
	expectNotRegistered(t, r.Deregister(t.Context(), nodeA.ID, first, ms(4000)), "Deregister of the drained epoch after rejoin")
	if got := view(t, r, ms(4000)); len(got) != 1 {
		t.Fatalf("a stale Deregister drained the rejoined node: view = %+v", got)
	}
	heartbeat(t, r, nodeA.ID, second, ms(4000))
}

// Register, Deregister, Register again from a clock a second BEHIND the drain: the epoch still
// moves forward. This is what Deregister marking the row drained (rather than deleting it) buys —
// a deleted row would reseed from the lagging clock and hand back an epoch below the drained one,
// which a frozen old incarnation could then be heartbeating with.
func testRejoinFromALaggingClock(t *testing.T, r membership.Registry) {
	first := register(t, r, nodeA, ms(1000), ttl)
	deregister(t, r, nodeA.ID, first, ms(1000))

	second := register(t, r, nodeA, T0, ttl) // one second behind the drain
	if second <= first {
		t.Fatalf("rejoin from a clock 1s behind: epoch %d is not greater than the drained %d", second, first)
	}
	if got := view(t, r, T0); len(got) != 1 || got[0] != nodeA {
		t.Fatalf("view after the lagging rejoin = %+v, want %+v", got, nodeA)
	}
	expectNotRegistered(t, r.Heartbeat(t.Context(), nodeA.ID, first, T0, ttl), "heartbeat of the drained epoch")
	heartbeat(t, r, nodeA.ID, second, ms(500))
}

// Two processes claim one node id: the old one froze, the new one registered on a new address.
// The newest registration wins the row outright, and the old incarnation — woken up — can neither
// heartbeat its stale address back in nor drain its successor.
func testSupersededIncarnationIsFencedOut(t *testing.T, r membership.Registry) {
	old := register(t, r, nodeA, T0, ttl)
	successor := membership.Node{ID: nodeA.ID, Addr: "10.0.7.7:7001", Zone: "az-3"}
	current := register(t, r, successor, ms(500), ttl)

	expectSuperseded(t, r.Heartbeat(t.Context(), nodeA.ID, old, ms(1000), time.Hour), "old incarnation's heartbeat",
		nodeA.ID, old, successor, current, false)
	expectSuperseded(t, r.Deregister(t.Context(), nodeA.ID, old, ms(1000)), "old incarnation's Deregister",
		nodeA.ID, old, successor, current, false)

	if got := view(t, r, ms(1000)); len(got) != 1 || got[0] != successor {
		t.Fatalf("view after the old incarnation woke = %+v, want only the successor %+v", got, successor)
	}
	heartbeat(t, r, nodeA.ID, current, ms(2000))
	// And the old heartbeat's 1h ttl did not land: the successor lapses on its own schedule.
	expectFleetExpired(t, r, ms(2000).Add(ttl))
}

// The refusals that mean "nobody else holds this id" — the row is absent, or this process's own
// epoch lapsed or was drained — must NOT read as ErrSuperseded: in those cases the lifecycle must
// Register again (unless draining), and confusing them with a takeover would make it exit.
func testPlainRefusalsAreNotSuperseded(t *testing.T, r membership.Registry) {
	expectPlainNotRegistered(t, r.Heartbeat(t.Context(), "ghost", 1, T0, ttl), "heartbeat of an absent row")

	lapsing := register(t, r, nodeA, T0, ttl)
	expectPlainNotRegistered(t, r.Heartbeat(t.Context(), nodeA.ID, lapsing, T0.Add(ttl), ttl), "heartbeat of this process's own lapsed epoch")

	drained := register(t, r, nodeB, T0, ttl)
	deregister(t, r, nodeB.ID, drained, ms(1000))
	expectPlainNotRegistered(t, r.Heartbeat(t.Context(), nodeB.ID, drained, ms(2000), ttl), "heartbeat of this process's own drained epoch")
}

// W16 with a LIVE successor at another address. The woken old process must learn that another
// process holds the id, and MayReclaim must say no: re-registering would overwrite the
// successor's address and start the two fighting over the row. Its refused calls change nothing.
func testSupersededByLiveOther(t *testing.T, r membership.Registry) {
	old := register(t, r, nodeA, T0, ttl)
	successor := membership.Node{ID: nodeA.ID, Addr: "10.0.7.7:7001", Zone: "az-3"}
	current := register(t, r, successor, ms(500), ttl)

	se := expectSuperseded(t, r.Heartbeat(t.Context(), nodeA.ID, old, ms(1000), ttl), "old heartbeat",
		nodeA.ID, old, successor, current, false)
	if !se.Current.Expiry.Equal(ms(500).Add(ttl)) {
		t.Fatalf("superseding registration expiry = %s, want %s", se.Current.Expiry.Sub(T0), ms(500).Add(ttl).Sub(T0))
	}
	if se.MayReclaim(nodeA.Addr, ms(1000)) {
		t.Fatalf("MayReclaim(own addr %q) = true while another process serves the id live at %q", nodeA.Addr, successor.Addr)
	}
	expectSuperseded(t, r.Deregister(t.Context(), nodeA.ID, old, ms(1000)), "old drain", nodeA.ID, old, successor, current, false)

	heartbeat(t, r, nodeA.ID, current, ms(2000))
	if got := view(t, r, ms(2000)); len(got) != 1 || got[0] != successor {
		t.Fatalf("view = %+v, want only the successor %+v", got, successor)
	}
}

// The superseding registration is this process's OWN: a Register whose write landed after the call
// gave up (same address, newer epoch). MayReclaim says yes, and a drain that sees it deregisters
// the epoch the error names — no Register needed.
func testSupersededByOwnLateRegister(t *testing.T, r membership.Registry) {
	first := register(t, r, nodeA, T0, ttl)
	landed := register(t, r, nodeA, ms(500), ttl) // the "lost" Register: the lifecycle still holds first

	se := expectSuperseded(t, r.Heartbeat(t.Context(), nodeA.ID, first, ms(1000), ttl), "heartbeat of the epoch the lifecycle holds",
		nodeA.ID, first, nodeA, landed, false)
	if !se.MayReclaim(nodeA.Addr, ms(1000)) {
		t.Fatalf("MayReclaim(own addr) = false for this process's own late Register")
	}
	se = expectSuperseded(t, r.Deregister(t.Context(), nodeA.ID, first, ms(1000)), "drain of the epoch the lifecycle holds",
		nodeA.ID, first, nodeA, landed, false)
	deregister(t, r, nodeA.ID, se.Current.Epoch, ms(1000))
	if got := view(t, r, ms(1000)); len(got) != 0 {
		t.Fatalf("view after draining the epoch the error named = %+v, want empty", got)
	}
}

// The successor is gone — drained, or lapsed by the caller's clock. Nobody serves the id, so the
// old process may take it back, and its Register wins with a greater epoch.
func testSupersededByGoneSuccessor(t *testing.T, r membership.Registry) {
	old := register(t, r, nodeA, T0, ttl)
	successor := membership.Node{ID: nodeA.ID, Addr: "10.0.7.7:7001"}
	current := register(t, r, successor, ms(500), ttl)

	// Lapsed: the successor's registration ran out at T0+10.5s by the old process's clock.
	se := expectSuperseded(t, r.Heartbeat(t.Context(), nodeA.ID, old, ms(500).Add(ttl), ttl), "heartbeat after the successor lapsed",
		nodeA.ID, old, successor, current, false)
	if se.MayReclaim(nodeA.Addr, ms(500).Add(ttl-time.Millisecond)) || !se.MayReclaim(nodeA.Addr, ms(500).Add(ttl)) {
		t.Fatalf("MayReclaim must turn true exactly when the successor lapses (half-open, like View)")
	}

	// Drained: the successor deregistered. A late Deregister of the old epoch is still refused as
	// superseded — the row now holds a drained registration under ANOTHER epoch — and the refusal
	// says Drained, so the old process knows nobody is serving under the id. It changes nothing:
	// the heartbeat below still sees the successor's drain, at the successor's epoch.
	deregister(t, r, nodeA.ID, current, ms(1000))
	expectSuperseded(t, r.Deregister(t.Context(), nodeA.ID, old, ms(1000)), "deregister of the old epoch after the successor drained",
		nodeA.ID, old, successor, current, true)
	se = expectSuperseded(t, r.Heartbeat(t.Context(), nodeA.ID, old, ms(1000), ttl), "heartbeat after the successor drained",
		nodeA.ID, old, successor, current, true)
	// Asked from a clock 100ms behind the drainer's, the drained row's expiry (the drain instant)
	// is still ahead: it is the drain mark, not the time, that frees the id.
	if !se.MayReclaim(nodeA.Addr, ms(1000)) || !se.MayReclaim(nodeA.Addr, ms(900)) {
		t.Fatalf("MayReclaim = false although the successor is drained")
	}
	again := register(t, r, nodeA, ms(1000), ttl)
	if again <= current {
		t.Fatalf("reclaiming Register epoch %d is not greater than the successor's %d", again, current)
	}
	if got := view(t, r, ms(1000)); len(got) != 1 || got[0] != nodeA {
		t.Fatalf("view after reclaiming = %+v, want %+v", got, nodeA)
	}
}

func testViewIsSortedByID(t *testing.T, r membership.Registry) {
	order := []string{"node-c", "node-a", "node-d", "node-b"}
	for i, id := range order {
		register(t, r, membership.Node{ID: id, Addr: fmt.Sprintf("10.0.0.%d:7001", i+1)}, T0, ttl)
	}
	register(t, r, membership.Node{ID: "node-b", Addr: "10.0.0.99:7001"}, ms(1), ttl)

	got := view(t, r, ms(1))
	if want := []string{"node-a", "node-b", "node-c", "node-d"}; !slices.Equal(ids(got), want) {
		t.Fatalf("view ids = %v, want %v (sorted, one row per node)", ids(got), want)
	}
	if got[1].Addr != "10.0.0.99:7001" {
		t.Fatalf("node-b addr = %q, want the re-registered address", got[1].Addr)
	}
}

// Node ids are compared byte for byte. Two ids that differ only in case are two nodes: neither
// registration overwrites, heartbeats or drains the other.
func testNodeIDsAreCaseSensitive(t *testing.T, r membership.Registry) {
	lower := membership.Node{ID: "node-a", Addr: "10.0.0.1:7001"}
	upper := membership.Node{ID: "Node-A", Addr: "10.0.0.2:7001"}
	el := register(t, r, lower, T0, ttl)
	eu := register(t, r, upper, ms(1), ttl)

	if got := view(t, r, ms(1)); len(got) != 2 || got[0] != upper || got[1] != lower {
		t.Fatalf("view = %+v, want both %+v and %+v (byte order puts upper case first)", got, upper, lower)
	}
	deregister(t, r, upper.ID, eu, ms(2))
	if got := view(t, r, ms(2)); len(got) != 1 || got[0] != lower {
		t.Fatalf("draining %q touched %q: view = %+v", upper.ID, lower.ID, got)
	}
	heartbeat(t, r, lower.ID, el, ms(3))
	expectNotRegistered(t, r.Heartbeat(t.Context(), upper.ID, eu, ms(3), ttl), "heartbeat of the drained upper-case id")
}

func testFleetExpired(t *testing.T, r membership.Registry) {
	// No rows at all: a fresh cluster, not an alert.
	if got := view(t, r, T0); len(got) != 0 {
		t.Fatalf("fresh registry view = %+v", got)
	}
	// Only drained rows: an orderly empty fleet, not an alert either.
	drained := register(t, r, membership.Node{ID: "drained", Addr: "10.0.0.3:7001"}, T0, ttl)
	deregister(t, r, "drained", drained, T0)
	if got := view(t, r, ms(1)); len(got) != 0 {
		t.Fatalf("drained-only view = %+v", got)
	}
	// A lapsed, undrained row with nothing live: the alertable case.
	register(t, r, nodeA, T0, time.Second)
	expectFleetExpired(t, r, ms(1000))
	// Any live node turns it back into an ordinary view; the lapsed row is simply not in it.
	register(t, r, nodeB, ms(1000), ttl)
	if got := view(t, r, ms(1000)); len(got) != 1 || got[0] != nodeB {
		t.Fatalf("view with one lapsed and one live node = %+v, want only %+v", got, nodeB)
	}
}

func testCancelledContext(t *testing.T, r membership.Registry) {
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	expired, cancelExpired := context.WithDeadline(t.Context(), time.Unix(0, 0))
	defer cancelExpired()

	if _, err := r.Register(cancelled, nodeA, T0, ttl); !errors.Is(err, context.Canceled) {
		t.Fatalf("Register with a cancelled ctx = %v, want context.Canceled", err)
	}
	if got := view(t, r, T0); len(got) != 0 {
		t.Fatalf("a cancelled Register landed: %+v", got)
	}

	epoch := register(t, r, nodeB, T0, ttl)
	if err := r.Heartbeat(cancelled, nodeB.ID, epoch, ms(1000), time.Hour); !errors.Is(err, context.Canceled) {
		t.Fatalf("Heartbeat with a cancelled ctx = %v, want context.Canceled", err)
	}
	if err := r.Heartbeat(expired, nodeB.ID, epoch, ms(1000), time.Hour); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Heartbeat with an expired ctx = %v, want context.DeadlineExceeded", err)
	}
	if err := r.Deregister(cancelled, nodeB.ID, epoch, ms(1000)); !errors.Is(err, context.Canceled) {
		t.Fatalf("Deregister with a cancelled ctx = %v, want context.Canceled", err)
	}
	if _, err := r.View(cancelled, ms(1000)); !errors.Is(err, context.Canceled) {
		t.Fatalf("View with a cancelled ctx = %v, want context.Canceled", err)
	}
	// Neither the heartbeat's 1h nor the drain landed: b is still live, and lapses on its own ttl.
	if got := view(t, r, ms(1000)); len(got) != 1 || got[0] != nodeB {
		t.Fatalf("after cancelled calls the view = %+v, want %+v (untouched)", got, nodeB)
	}
	expectFleetExpired(t, r, T0.Add(ttl))
}

// Many nodes registering, heartbeating and reading at once. Run under -race; every node must end
// up visible exactly once at its own address, and no concurrent View may fail.
func testConcurrentNodes(t *testing.T, r membership.Registry) {
	const nodes, beats = 24, 4
	ctx := t.Context()
	var wg sync.WaitGroup
	errs := make(chan error, nodes*(beats+2))
	for i := range nodes {
		wg.Go(func() {
			n := membership.Node{ID: fmt.Sprintf("node-%02d", i), Addr: fmt.Sprintf("10.1.0.%d:7001", i)}
			epoch, err := r.Register(ctx, n, T0, ttl)
			if err != nil {
				errs <- fmt.Errorf("Register(%s): %w", n.ID, err)
				return
			}
			for b := range beats {
				if err := r.Heartbeat(ctx, n.ID, epoch, ms(b+1), ttl); err != nil {
					errs <- fmt.Errorf("Heartbeat(%s): %w", n.ID, err)
				}
				if _, err := r.View(ctx, ms(b+1)); err != nil {
					errs <- fmt.Errorf("concurrent View: %w", err)
				}
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}

	got := view(t, r, ms(beats+1))
	if len(got) != nodes {
		t.Fatalf("view holds %d nodes, want %d: %v", len(got), nodes, ids(got))
	}
	for i, n := range got {
		if want := fmt.Sprintf("node-%02d", i); n.ID != want || n.Addr != fmt.Sprintf("10.1.0.%d:7001", i) {
			t.Fatalf("view[%d] = %+v, want %s at its own address", i, n, want)
		}
	}
}

// Racing Registers of ONE node id: every caller gets a distinct epoch, and exactly one of them —
// the greatest — is the row's current registration. Every other racer's heartbeat is refused, so
// two processes started with the same id cannot both stay registered.
func testConcurrentRegisterOfOneID(t *testing.T, r membership.Registry) {
	const racers = 16
	ctx := t.Context()
	epochs := make([]uint64, racers)
	var wg sync.WaitGroup
	for i := range racers {
		wg.Go(func() {
			n := membership.Node{ID: nodeA.ID, Addr: fmt.Sprintf("10.2.0.%d:7001", i)}
			epoch, err := r.Register(ctx, n, T0, ttl)
			if err != nil {
				t.Errorf("racer %d Register: %v", i, err)
			}
			epochs[i] = epoch
		})
	}
	wg.Wait()
	if t.Failed() {
		return
	}

	sorted := slices.Clone(epochs)
	slices.Sort(sorted)
	if len(slices.Compact(slices.Clone(sorted))) != racers {
		t.Fatalf("racing Registers returned duplicate epochs: %v", sorted)
	}
	newest := sorted[racers-1]
	for i, epoch := range epochs {
		err := r.Heartbeat(ctx, nodeA.ID, epoch, ms(1), ttl)
		switch {
		case epoch == newest && err != nil:
			t.Errorf("racer %d holds the newest epoch %d but its heartbeat failed: %v", i, epoch, err)
		case epoch != newest && !errors.Is(err, membership.ErrNotRegistered):
			t.Errorf("racer %d's superseded epoch %d heartbeat = %v, want ErrNotRegistered", i, epoch, err)
		}
	}
	winner := slices.Index(epochs, newest)
	if got := view(t, r, ms(1)); len(got) != 1 || got[0].Addr != fmt.Sprintf("10.2.0.%d:7001", winner) {
		t.Fatalf("view = %+v, want only racer %d's address (the newest registration)", got, winner)
	}
}

// Reaping is the sweeper's job (see "Reaping" on Registry). A row is kept for the retention
// after its LAST expiry — the one its latest Register, Heartbeat or Deregister set — and is gone
// once the sweeper passes that point. A reaped row is simply absent: the fleet it leaves behind is
// genuinely empty rather than lapsed, a Deregister of it is a no-op, and its node's next Register
// seeds a fresh epoch that is still greater than the reaped one, even from a clock behind the
// sweeper's.
func testReap(t *testing.T, s Subject) {
	r := s.Registry
	reap := func(now time.Time, want int, why string) {
		t.Helper()
		if got := s.Reap(now); got != want {
			t.Fatalf("Reap(%s) deleted %d row(s), want %d: %s", now.Sub(T0), got, want, why)
		}
	}

	a := register(t, r, nodeA, T0, ttl)
	heartbeat(t, r, nodeA.ID, a, ms(5000)) // a's last expiry is now T0+15s, not the Register's T0+10s
	lapsedA := ms(5000).Add(ttl)
	b := register(t, r, nodeB, T0, ttl)
	deregister(t, r, nodeB.ID, b, ms(1000)) // b's retention counts from the drain at T0+1s
	drainedB := ms(1000)

	reap(drainedB.Add(retention-time.Millisecond), 0, "both rows are inside their retention")
	expectFleetExpired(t, r, drainedB.Add(retention-time.Millisecond))

	reap(drainedB.Add(retention+time.Second), 1, "b's retention, counted from its drain, has run out; a's has not")
	expectFleetExpired(t, r, drainedB.Add(retention+time.Second)) // a still counts as lapsed
	deregister(t, r, nodeB.ID, b, drainedB.Add(retention+time.Second))

	reap(lapsedA.Add(retention-time.Millisecond), 0, "a's retention counts from its heartbeat's expiry, not its Register's")
	expectFleetExpired(t, r, lapsedA.Add(retention-time.Millisecond))

	gone := lapsedA.Add(retention + time.Second)
	reap(gone, 1, "a's retention has run out")
	// Nothing left at all: a genuinely empty fleet, not an alert.
	if got := view(t, r, gone); len(got) != 0 {
		t.Fatalf("view after every row was reaped = %+v, want empty", got)
	}
	expectNotRegistered(t, r.Heartbeat(t.Context(), nodeA.ID, a, gone, ttl), "heartbeat of a reaped row")
	deregister(t, r, nodeA.ID, a, gone)
	reap(gone, 0, "nothing is left to reap")

	// The reaped node rejoins from a clock a minute behind the sweeper: its row is fresh (neither
	// the refused heartbeat nor the no-op Deregister above recreated it), so the epoch is seeded
	// from that clock — and is still ahead of the reaped epoch.
	rejoin := gone.Add(-time.Minute)
	again := register(t, r, nodeA, rejoin, ttl)
	if again <= uint64(rejoin.UnixMilli()) {
		t.Fatalf("epoch after reap = %d, want one seeded above the rejoining clock (%d ms) — the row was not reaped", again, rejoin.UnixMilli())
	}
	if again <= a {
		t.Fatalf("epoch after reap = %d, not greater than the reaped %d — a frozen old incarnation could match it", again, a)
	}
	expectNotRegistered(t, r.Heartbeat(t.Context(), nodeA.ID, a, rejoin, ttl), "heartbeat of the reaped epoch after rejoin")
	heartbeat(t, r, nodeA.ID, again, rejoin.Add(time.Second))
	if got := view(t, r, rejoin.Add(time.Second)); len(got) != 1 || got[0] != nodeA {
		t.Fatalf("view after the rejoin = %+v, want %+v", got, nodeA)
	}
	// And a LIVE row is never reaped, however long it has existed.
	reap(rejoin.Add(time.Second), 0, "a live row")
}

// --- model-based property ---------------------------------------------------------------------

type modelRow struct {
	node    membership.Node
	epoch   uint64
	expiry  time.Time
	drained bool
	old     []uint64 // epochs this row has held before (for stale heartbeats/drains)
}

type model map[string]*modelRow

// checkSuperseded fails unless err is the *SupersededError for a call naming epoch on this row.
func (row *modelRow) checkSuperseded(rt *rapid.T, what, id string, epoch uint64, err error) {
	var se *membership.SupersededError
	if !errors.As(err, &se) || !errors.Is(err, membership.ErrSuperseded) || !errors.Is(err, membership.ErrNotRegistered) {
		rt.Fatalf("%s(%s, epoch %d) on %+v = %v, want a *SupersededError matching ErrSuperseded and ErrNotRegistered", what, id, epoch, row, err)
	}
	want := membership.Registration{Node: row.node, Epoch: row.epoch, Expiry: row.expiry, Drained: row.drained}
	if se.NodeID != id || se.Epoch != epoch || se.Current.Node != want.Node || se.Current.Epoch != want.Epoch ||
		!se.Current.Expiry.Equal(want.Expiry) || se.Current.Drained != want.Drained {
		rt.Fatalf("%s(%s, epoch %d) = %+v, want current %+v", what, id, epoch, se, want)
	}
}

// view is what the registry must return at now: the live nodes in id order, and whether the
// result must be ErrFleetExpired.
func (m model) view(now time.Time) (live []membership.Node, fleetExpired bool) {
	lapsed := false
	for _, row := range m {
		switch {
		case row.drained:
		case now.Before(row.expiry):
			live = append(live, row.node)
		default:
			lapsed = true
		}
	}
	slices.SortFunc(live, func(a, b membership.Node) int {
		switch {
		case a.ID < b.ID:
			return -1
		case a.ID > b.ID:
			return 1
		}
		return 0
	})
	return live, len(live) == 0 && lapsed
}

// propMatchesModel drives one fresh registry per check through a random interleaving of
// Register, Heartbeat (with the current, a superseded, or a never-issued epoch), Deregister and
// View over a few node ids, with time moving forward, and checks every answer against a tiny
// reference model of the contract. The number of checks is rapid's -rapid.checks flag. Nothing
// reaps here (testReap covers that), so a row once registered stays in the model for good.
func propMatchesModel(t *testing.T, newRegistry Factory) {
	ctx := context.Background()
	nodeIDs := []string{"n0", "n1", "n2"}
	addrs := []string{"10.0.0.1:7001", "10.0.0.2:7001", ""} // "" is an invalid registration
	zones := []string{"", "az-1"}

	rapid.Check(t, func(rt *rapid.T) {
		r := newRegistry(t, retention).Registry
		m := model{}
		now := T0

		checkView := func(label string) {
			want, wantExpired := m.view(now)
			v, err := r.View(ctx, now)
			if wantExpired {
				if !errors.Is(err, membership.ErrFleetExpired) || v.Len() != 0 {
					rt.Fatalf("%s: View = (%v, %v), want (empty, ErrFleetExpired)", label, v.Nodes(), err)
				}
				return
			}
			if err != nil {
				rt.Fatalf("%s: View error %v, want %v", label, err, want)
			}
			if got := v.Nodes(); !slices.Equal(got, want) {
				rt.Fatalf("%s: View = %v, want %v", label, got, want)
			}
		}

		pickEpoch := func(row *modelRow) uint64 {
			choice := rapid.IntRange(0, 3).Draw(rt, "epochChoice")
			switch {
			case row == nil:
				return uint64(rapid.IntRange(0, 3).Draw(rt, "ghostEpoch"))
			case choice == 1 && len(row.old) > 0:
				return rapid.SampledFrom(row.old).Draw(rt, "staleEpoch")
			case choice == 2:
				return row.epoch + 1 // never issued
			case choice == 3:
				return 0
			}
			return row.epoch
		}

		steps := rapid.IntRange(1, 40).Draw(rt, "steps")
		for step := range steps {
			now = now.Add(time.Duration(rapid.IntRange(0, 4000).Draw(rt, "advanceMs")) * time.Millisecond)
			id := rapid.SampledFrom(nodeIDs).Draw(rt, "id")
			row := m[id]
			lifetime := time.Duration(rapid.IntRange(1, 6000).Draw(rt, "ttlMs")) * time.Millisecond
			label := fmt.Sprintf("step %d at +%s", step, now.Sub(T0))

			switch rapid.IntRange(0, 3).Draw(rt, "op") {
			case 0: // Register
				n := membership.Node{
					ID:   id,
					Addr: rapid.SampledFrom(addrs).Draw(rt, "addr"),
					Zone: rapid.SampledFrom(zones).Draw(rt, "zone"),
				}
				epoch, err := r.Register(ctx, n, now, lifetime)
				if n.Addr == "" {
					if !errors.Is(err, membership.ErrInvalidNode) {
						rt.Fatalf("%s: Register(%+v) = %v, want ErrInvalidNode", label, n, err)
					}
					break
				}
				if err != nil {
					rt.Fatalf("%s: Register(%+v): %v", label, n, err)
				}
				if row == nil {
					if epoch <= uint64(now.UnixMilli()) {
						rt.Fatalf("%s: first epoch %d not seeded above now (%d ms)", label, epoch, now.UnixMilli())
					}
					row = &modelRow{}
					m[id] = row
				} else {
					if epoch <= row.epoch {
						rt.Fatalf("%s: Register epoch %d not greater than the row's %d", label, epoch, row.epoch)
					}
					row.old = append(row.old, row.epoch)
				}
				row.node, row.epoch, row.expiry, row.drained = n, epoch, now.Add(lifetime), false
			case 1: // Heartbeat — stamped up to 2s in the past, as a heartbeat whose store write was
				// still in flight would be, so a late heartbeat can land after a drain or re-register.
				epoch := pickEpoch(row)
				stamp := now.Add(-time.Duration(rapid.IntRange(0, 2000).Draw(rt, "inFlightMs")) * time.Millisecond)
				if stamp.Before(T0) {
					stamp = T0
				}
				err := r.Heartbeat(ctx, id, epoch, stamp, lifetime)
				switch {
				case row != nil && epoch == row.epoch && !row.drained && stamp.Before(row.expiry):
					if err != nil {
						rt.Fatalf("%s: Heartbeat(%s, current epoch %d, stamped %s): %v", label, id, epoch, stamp.Sub(T0), err)
					}
					row.expiry = stamp.Add(lifetime)
				case row != nil && epoch != row.epoch:
					row.checkSuperseded(rt, label+": Heartbeat", id, epoch, err)
				case !errors.Is(err, membership.ErrNotRegistered) || errors.Is(err, membership.ErrSuperseded):
					rt.Fatalf("%s: Heartbeat(%s, epoch %d) on %+v = %v, want a plain ErrNotRegistered", label, id, epoch, row, err)
				}
			case 2: // Deregister: nil for an unknown node or the current epoch, refused for any other
				epoch := pickEpoch(row)
				err := r.Deregister(ctx, id, epoch, now)
				switch {
				case row == nil:
					if err != nil {
						rt.Fatalf("%s: Deregister(%s, %d) of an unknown node: %v", label, id, epoch, err)
					}
				case epoch == row.epoch:
					if err != nil {
						rt.Fatalf("%s: Deregister(%s, current epoch %d): %v", label, id, epoch, err)
					}
					row.drained, row.expiry = true, now
				default:
					row.checkSuperseded(rt, label+": Deregister", id, epoch, err)
				}
			case 3:
				checkView(label)
			}
		}
		checkView("final")
	})
}
