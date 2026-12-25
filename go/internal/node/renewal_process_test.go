package node

import (
	"context"
	"net/http"
	"strconv"
	"testing"
	"time"
)

// With #101's renewal loop the owner keeps its room for as long as it lives, not one TTL after its
// claim: the real binary on DynamoDB Local owns a room past 3×TTL with no client traffic at all,
// under the SAME fencing token (a renewal never re-claims), and a commit after the wait is served
// by that owner at the next room_seq. The renewal metrics show the loop running and renewing.
func TestProcessDynamoDBLeaseRenewedPastTTL(t *testing.T) {
	s := newDDBStore(t)
	const ttl = 2 * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	node := spawnDDB(t, s.with(map[string]string{"AETHER_LEASE_TTL": ttl.String()}), "-dev")

	alice := dialAddr(ctx, t, node.addrs["http"], "alice")
	joinAndConfirm(ctx, t, alice, "room", "nonce", 0)
	commitAndConfirm(ctx, t, alice, "room", 1, "k", "1")
	id := nodeID(t, node)
	owner, token, held := s.lease(ctx, t, "room")
	if !held || owner != id {
		t.Fatalf("after the first commit the lease is %q token %d (held %v), want %q", owner, token, held, id)
	}

	time.Sleep(3*ttl + time.Second) // no traffic: only the renewal loop can keep the lease alive

	if o, tok, ok := s.lease(ctx, t, "room"); !ok || o != id || tok != token {
		t.Fatalf("after 3×TTL the lease is %q token %d (held %v), want %q token %d still held", o, tok, ok, id, token)
	}
	if ev := commitAndConfirm(ctx, t, alice, "room", 2, "k", "2"); ev.GetRoomSeq() != 2 {
		t.Fatalf("commit after 3×TTL got room_seq %d, want 2", ev.GetRoomSeq())
	}
	if o, tok, _ := s.lease(ctx, t, "room"); o != id || tok < token {
		t.Fatalf("the commit after the wait moved the lease to %q token %d (was %q token %d)", o, tok, id, token)
	}
	if got := metric(t, node, "aether_lease_renewal_loop_running"); got != "1" {
		t.Fatalf("aether_lease_renewal_loop_running = %q, want 1", got)
	}
	if v, _ := strconv.Atoi(metric(t, node, `aether_lease_renewals_total{outcome="renewed"}`)); v < 3 {
		t.Fatalf(`aether_lease_renewals_total{outcome="renewed"} = %d, want ≥ 3 over 3×TTL (one per TTL/3)`, v)
	}
	if got := httpStatus(t, "http://"+node.addrs["http"]+PathReadyz); got != http.StatusOK {
		t.Fatalf("/readyz = %d with the renewal loop running", got)
	}
}
