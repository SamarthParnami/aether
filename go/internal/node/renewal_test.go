package node

import (
	"context"
	"net/http"
	"testing"
	"time"
)

// The node runs the runtime's lease renewal loop from Start, and keeps clients off itself while the
// loop is not running: a node that streams rooms without renewing them loses each one a lease TTL
// after its last write. /readyz, aether_ready and aether_lease_renewal_loop_running say the same,
// and the renewal counters move once the loop has run a pass.
func TestReadyzFollowsTheLeaseRenewalLoop(t *testing.T) {
	n := startNode(t, testConfig(t, "node-1", map[string]string{"AETHER_LEASE_TTL": "300ms"}))
	readyz := "http://" + n.HTTPAddr().String() + PathReadyz

	if got := httpStatus(t, readyz); got != http.StatusOK {
		t.Fatalf("/readyz with the loop running = %d, want 200", got)
	}
	eventually(t, 5*time.Second, "a renewal pass to run", func() bool {
		return scrape(t, n)["aether_lease_renew_passes_total"] >= 1
	})
	m := scrape(t, n)
	if m["aether_lease_renewal_loop_running"] != 1 || m["aether_ready"] != 1 {
		t.Fatalf("loop running: aether_lease_renewal_loop_running=%v aether_ready=%v, want 1 and 1",
			m["aether_lease_renewal_loop_running"], m["aether_ready"])
	}
	for _, outcome := range []string{"renewed", "lost", "unknown", "expired", "ended"} {
		if _, ok := m[`aether_lease_renewals_total{outcome="`+outcome+`"}`]; !ok {
			t.Errorf("aether_lease_renewals_total{outcome=%q} is not exported", outcome)
		}
	}

	n.rt.Stop() // what a loop that never started, or died, looks like from outside
	if got := httpStatus(t, readyz); got != http.StatusServiceUnavailable {
		t.Fatalf("/readyz with the loop stopped = %d, want 503", got)
	}
	m = scrape(t, n)
	if m["aether_lease_renewal_loop_running"] != 0 || m["aether_ready"] != 0 {
		t.Fatalf("loop stopped: aether_lease_renewal_loop_running=%v aether_ready=%v, want 0 and 0",
			m["aether_lease_renewal_loop_running"], m["aether_ready"])
	}

	n.rt.Start()
	if got := httpStatus(t, readyz); got != http.StatusOK {
		t.Fatalf("/readyz with the loop restarted = %d, want 200", got)
	}
}

// End to end through the gateway: a client that only watches a room keeps it owned by this node for
// many lease lifetimes with no write — the relay's stream is a live reader, and the loop renews it.
// Before the loop, the Tail tick's per-reader claim did this; without either, the room would lapse
// one TTL after the Join and be re-homed from under its watchers.
func TestAWatchedRoomStaysOwnedWithoutWrites(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	b := MemoryBackends()
	n := startNode(t, testConfig(t, "node-1", map[string]string{"AETHER_LEASE_TTL": "300ms"}), WithBackends(b))
	c := dialNode(ctx, t, n, "alice")
	c.join(ctx, "room-1", "n", 0)
	c.mustRecv(ctx)
	deadline := time.Now().Add(10 * 300 * time.Millisecond) // ten lease lifetimes
	for time.Now().Before(deadline) {
		l, held, err := b.Coord.Current(ctx, "room-1", time.Now())
		if err != nil || !held || l.Owner != n.ID() {
			t.Fatalf("a watched room with no writes: lease %+v held=%v err=%v, want held by %s", l, held, err, n.ID())
		}
		time.Sleep(20 * time.Millisecond)
	}
}
