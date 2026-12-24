package node

import (
	"context"
	"errors"
	"time"

	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

// localPlacement is the directory the gateway resolves owners through until membership-based
// placement (gateway.WithPlacement) lands: when a room has NO live lease, the co-located runtime
// claims it, so the room is placed on whichever node first serves a client for it.
//
// That is the "place locally" degradation membership.Registry names for a caller with no usable
// view, and it is exactly right for a single node. With several nodes it is still correct — the
// lease decides between racing claimants and the loser's directory re-read names the winner — but
// rooms land where their first client happened to connect rather than where rendezvous hashing
// would put them, so failover after a drain re-homes a room onto a survivor's gateway the same way.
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
	if err != nil || ok {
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
