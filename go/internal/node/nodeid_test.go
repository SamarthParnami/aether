package node

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"testing"
	"time"

	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

var processIDPattern = regexp.MustCompile(`^node-1-[0-9a-f]{8}$`)

// Two starts with the same AETHER_NODE_ID run under different ids, each the configured name plus
// "-" and 8 hex characters, and each registers, claims and reports exactly that id.
func TestEachStartGetsItsOwnNodeID(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	b := MemoryBackends()
	cfg := testConfig(t, "node-1", nil)
	n1 := startNode(t, cfg, WithBackends(b))
	n2 := startNode(t, cfg, WithBackends(b))

	if n1.ID() == n2.ID() {
		t.Fatalf("two starts with AETHER_NODE_ID=node-1 share the id %q", n1.ID())
	}
	for _, n := range []*Node{n1, n2} {
		if !processIDPattern.MatchString(n.ID()) {
			t.Fatalf("node id %q, want node-1-<8 hex>", n.ID())
		}
		// Registered in membership exactly as built.
		eventually(t, 2*time.Second, "registered under "+n.ID(), func() bool {
			return inViewAt(t, b.Members, n.ID(), time.Now())
		})
		// Reported on the admin listener for the chaos harness.
		id := readIdentity(t, n)
		if id.NodeID != n.ID() || id.ConfiguredID != "node-1" || id.AdvertiseRPC != n.AdvertisedRPC() {
			t.Fatalf("GET %s = %+v, want node_id %s, configured_id node-1, advertise_rpc %s",
				PathNode, id, n.ID(), n.AdvertisedRPC())
		}
	}
	// And the lease is claimed under it: a room whose rendezvous primary is n2, so placement asks n2.
	room := roomWithPrimary(t, b.Members, n2.ID(), "room")
	c := dialNode(ctx, t, n2, "alice")
	c.join(ctx, room, "n", 0)
	c.mustRecv(ctx)
	if l, ok, err := b.Coord.Current(ctx, room, time.Now()); err != nil || !ok || l.Owner != n2.ID() {
		t.Fatalf("lease = %+v ok=%v err=%v, want owned by %s", l, ok, err, n2.ID())
	}
}

// W16, the reason for the suffix. A second process under the same AETHER_NODE_ID — a replacement
// pod with the same name while the old one is frozen, a container restart inside the lease TTL —
// must not take over the rooms its predecessor still holds. Under one shared id coord sees a
// re-claim by the holder, renews the lease and hands back the SAME fencing token, so the two
// processes would write one room with one token and the log could not fence either.
func TestASecondProcessUnderTheSameNameCannotTakeALiveLease(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	b := MemoryBackends()
	cfg := testConfig(t, "node-1", nil) // lease TTL: the 6s default, far longer than this test
	old := startNode(t, cfg, WithBackends(b))
	c := dialNode(ctx, t, old, "alice")
	c.join(ctx, "room-1", "n", 0)
	c.mustRecv(ctx) // room-1 is owned by the first process
	before, ok, err := b.Coord.Current(ctx, "room-1", time.Now())
	if err != nil || !ok {
		t.Fatalf("lease after join: %+v ok=%v err=%v", before, ok, err)
	}

	successor := startNode(t, cfg, WithBackends(b))
	if _, err := successor.rt.Join(ctx, "room-1"); !errors.Is(err, roomruntime.ErrNotOwner) {
		t.Fatalf("successor Join on a room its predecessor holds: err = %v, want ErrNotOwner", err)
	}
	after, ok, err := b.Coord.Current(ctx, "room-1", time.Now())
	if err != nil || !ok || after.Owner != old.ID() || after.Token != before.Token {
		t.Fatalf("lease after the successor's attempt = %+v ok=%v err=%v, want still %+v", after, ok, err, before)
	}
}

func readIdentity(t *testing.T, n *Node) Identity {
	t.Helper()
	resp, err := http.Get("http://" + n.AdminAddr().String() + PathNode)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET %s: %s", PathNode, resp.Status)
	}
	var id Identity
	if err := json.NewDecoder(resp.Body).Decode(&id); err != nil {
		t.Fatal(err)
	}
	return id
}

func TestProcessNodeIDFormat(t *testing.T) {
	seen := map[string]bool{}
	for range 1000 {
		id := processNodeID("node-1")
		if !processIDPattern.MatchString(id) {
			t.Fatalf("processNodeID = %q, want node-1-<8 hex>", id)
		}
		if seen[id] {
			t.Fatalf("processNodeID repeated %q within 1000 draws", id)
		}
		seen[id] = true
	}
}
