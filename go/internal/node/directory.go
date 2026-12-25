package node

import (
	"context"
	"errors"
	"time"

	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/gateway"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

// TODO(#92): delete localPlacement when #92 lands. It is the withdrawn place-locally behaviour
// (07 §11.1), and because the locator's Owner reads the same Current, a Broadcast lookup also
// places through it unless LookupOnly is honoured. The node then builds
// gateway.NewOwnerLocator(leaseCoord, gateway.WithPlacement(b.Members, cfg.ViewRefresh), ...) and
// runs `go locator.RunPlacement(ctx)` on a context that lives through the drain; until P6, config
// must refuse AETHER_MAX_ROOMS != 0 while placement is on, with exit 2 (#92 review S4).
//
// localPlacement is the directory the gateway resolves owners through until membership-based
// placement (07-design-placement's OwnerOrPlace) lands: when a room has NO live lease, the
// co-located runtime claims it, so the room is placed on whichever node first serves a client for
// it.
//
// That is exactly right for a single node. With several nodes it is still correct — the lease
// decides between racing claimants and the loser's directory re-read names the winner — but rooms
// land where their first client happened to connect rather than where rendezvous hashing would put
// them, so failover after a drain re-homes a room onto a survivor's gateway the same way. It is a
// stand-in, not a degradation mode: with real placement an empty fleet view freezes (07 §11).
//
// Only Join, the relay and Commit may place (07 §3.3); a Broadcast lookup (gateway.LookupOnly)
// gets the directory's answer as is, so an ephemeral can never claim a room.
//
// It never places on a failed read. A Current error means the directory did not answer, and
// placing then would turn a coord brownout into a claim storm against the store that is failing
// (#51's rule: only a definite "no live lease" authorizes placement).
type localPlacement struct {
	coord.Coordinator
	claim func(ctx context.Context, roomID string) error // the co-located runtime's claim-and-materialize
	now   func() time.Time
}

// Current implements coord.Coordinator for the gateway's OwnerLocator.
func (p localPlacement) Current(ctx context.Context, roomID string, now time.Time) (coord.Lease, bool, error) {
	l, ok, err := p.Coordinator.Current(ctx, roomID, now)
	if err != nil || ok || gateway.LookupOnly(ctx) {
		return l, ok, err
	}
	if err := p.claim(ctx, roomID); err != nil && errors.Is(err, roomruntime.ErrCoordUnavailable) {
		// Ownership is unknown, not absent — freeze rather than report "unowned".
		return coord.Lease{}, false, err
	}
	// Whether this node won, lost to a racing claimant, or refused (draining, at capacity), the
	// directory now says who owns the room, if anyone.
	return p.Coordinator.Current(ctx, roomID, p.now())
}

// claimVia adapts a Runtime's Join (claim + materialize from the log) to localPlacement.claim.
func claimVia(rt *roomruntime.Runtime) func(context.Context, string) error {
	return func(ctx context.Context, roomID string) error {
		_, err := rt.Join(ctx, roomID)
		return err
	}
}
