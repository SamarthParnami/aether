package node

import (
	"context"
	"fmt"
	"time"

	"github.com/SamarthParnami/aether/go/internal/gateway"
	"github.com/SamarthParnami/aether/go/internal/membership"
)

// Placement wiring (07-design-placement). The gateway places a room nobody owns on the room's
// rendezvous primary in its cached fleet view (gateway.WithPlacement); this file holds what the node
// owes that view: it reports ready only once it is in it, and it leaves it slowly enough on a drain
// that no gateway is still sending it new rooms when it starts refusing them.

// startViewPoll is Start's first wait before it re-reads the fleet view to look for itself. Each
// later wait doubles, up to AETHER_VIEW_REFRESH, so a node booting into a store that answers reads
// but refuses its Register costs the store a dozen Scans over the whole bound, not one per poll.
const startViewPoll = 20 * time.Millisecond

// startViewBound is how long Start waits for this node to appear in its own fleet view before it
// gives up: at least 10s, and at least a membership TTL plus two refreshes, so a slow first
// Register or a store hiccup at boot has room for a few retries.
func (c *Config) startViewBound() time.Duration {
	return max(10*time.Second, c.MembershipTTL+2*c.ViewRefresh)
}

// viewWait is how long the drain waits between Deregister and SetDraining. Every gateway must have
// dropped this node from the view it places on by then, and a gateway keeps placing on its last good
// view for up to gateway.ViewMaxAge(refresh) after reading it, which can be one refresh after the
// Deregister if the read was in flight (each read is bounded by the refresh interval). So the wait
// is ViewMaxAge(refresh) plus one refresh: 8s at the 2s default. A shorter wait lets a gateway place
// a new room here after this node refuses new rooms, and that room's Join answers UNAVAILABLE until
// the gateway's view moves on.
func (c *Config) viewWait() time.Duration {
	return gateway.ViewMaxAge(c.ViewRefresh) + c.ViewRefresh
}

// awaitSelfInView blocks until this node's own placement view lists it. That is when the node may
// report ready:
//   - the view has loaded, so the first Join this node's gateway serves for an unowned room can be
//     placed (an unloaded view freezes every new room, 07 §11);
//   - this node's registration has landed and been read back, so peers rank it on their next
//     refresh.
//
// It is checked once, at start. Readiness does not follow the view afterwards: a membership store
// blip drops every node from every view at once, and readiness that followed it would take the
// whole fleet out of the load balancer at the same moment (the same reason /healthz ignores the
// store).
//
// Past startViewBound the start fails rather than serving a node that can place nothing; the
// orchestrator restarts it.
func (n *Node) awaitSelfInView(ctx context.Context, bound time.Duration) error {
	loc := n.locator
	ctx, cancel := context.WithTimeout(ctx, bound)
	defer cancel()
	wait := min(n.cfg.ViewRefresh, startViewPoll)
	for {
		if inView(loc.PlacementView(), n.self.ID) {
			return nil
		}
		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return fmt.Errorf("node %s did not see itself in its fleet view within %v "+
				"(the membership store is unreachable, or this node's clock is far off the store's): %w",
				n.self.ID, bound, ctx.Err())
		case <-t.C:
		}
		wait = min(2*wait, n.cfg.ViewRefresh)
		// Pull instead of waiting for RunPlacement's next tick: its first read usually ran before
		// the heartbeat's first Register landed.
		rctx, rcancel := context.WithTimeout(ctx, n.cfg.ViewRefresh)
		_ = loc.RefreshView(rctx) // a failed read keeps the last view; the loop just tries again
		rcancel()
	}
}

func inView(v membership.View, id string) bool {
	for _, nd := range v.Nodes() {
		if nd.ID == id {
			return true
		}
	}
	return false
}
