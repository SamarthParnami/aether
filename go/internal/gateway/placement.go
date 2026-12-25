package gateway

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/SamarthParnami/aether/go/gen/aether/v1/aetherv1connect"
	"github.com/SamarthParnami/aether/go/internal/membership"
)

// Placement: who to ASK to own a room nobody owns.
//
// Without it, a room with no live lease has nobody to claim it. A node claims only on serve
// (roomruntime.acquire), the gateway only routes to a lease holder, so an unowned room's resolve
// returns ErrNoOwner forever — the client sees UNAVAILABLE until something outside the gateway
// happens to touch the room. Placement closes that loop: when the directory says definitively
// "unowned", rank the live fleet for the room (membership.View.Rank — rendezvous hashing, so every
// gateway holding the same view picks the same node with no coordination) and route the request
// there. That node's own acquire claims the room on the first Join, Subscribe or Commit it serves.
//
// Placement decides who to ASK, never who OWNS. Nothing here writes to coord or the log. If two
// gateways with divergent views ask two different nodes, both nodes race the same conditional
// coord.Claim; the loser answers ErrNotOwner (FAILED_PRECONDITION) and the gateway re-resolves
// straight onto the winner's lease (see withOwner). A stale view therefore costs a wasted RPC, never
// a second owner — the lease and the log's conditional Append are the guards, exactly as before.
//
// Only a DEFINITE "no live lease" authorizes placement. An unreadable directory is not evidence the
// room is unowned (ErrDirectoryUnavailable), and an empty or stale view is not evidence of where to
// put it (ErrNoPlacement): both freeze. Placing on ambiguity is how a store brownout becomes a
// fleet-wide claim storm aimed at the store that is already failing.

// ErrNoPlacement is returned by OwnerOrPlace when a room is definitively unowned but there is no
// node to ask: no fleet view has loaded yet, the fleet view is empty (a genuinely empty fleet, or —
// indistinguishably at membership's interface — every registration expired, e.g. this gateway's clock
// running ahead of the heartbeating nodes'), or the last good view has aged out because the registry
// has stopped answering.
//
// It freezes, exactly like ErrNoOwner. It is deliberately NOT "place on this node": an empty view is
// usually a store blip, which is fleet-wide, so every gateway degrading to itself at once is N
// gateways each placing the same room on a different node — an N-way claim storm against an
// unhealthy store (see membership's package doc, which withdrew that advice for this reason).
var ErrNoPlacement = errors.New("gateway: room is unowned and no live node is known to place it on")

// defaultViewRefresh is the fleet-view refresh interval used when WithPlacement is given a
// non-positive one.
const defaultViewRefresh = time.Second

// viewStaleRefreshes is how many refresh intervals a fleet view stays usable after it was read.
//
// A failed refresh keeps the LAST GOOD view rather than emptying it: one registry blip should not
// freeze every new room when the fleet has not changed, and every gateway falls back to roughly the
// same last view, so their placements still agree. But a view is a statement about who was live when
// it was read, and that decays: past this bound (two consecutive refreshes missed, plus the interval
// in progress) the registry is persistently unreadable, which is the same fleet-wide condition an
// empty view signals — so the view is dropped and placement freezes. Kept small on purpose; the
// alternative failure (routing to nodes that left long ago) still converges via the relay's retry,
// but freezing is the answer the rest of this layer gives to "we do not know".
const viewStaleRefreshes = 3

// ViewMaxAge is the longest a gateway keeps placing new rooms on a fleet view after reading it, for a
// locator built with WithPlacement(_, refresh): viewStaleRefreshes refresh intervals. A view whose
// refreshes fail is kept that long, then dropped.
//
// A node leaving the fleet must therefore Deregister and then wait at least ViewMaxAge(refresh)
// plus one refresh (a read in flight when it deregistered) before it refuses new rooms
// (SetDraining): until then a gateway on its last good view may still ask it.
func ViewMaxAge(refresh time.Duration) time.Duration {
	if refresh <= 0 {
		refresh = defaultViewRefresh
	}
	return viewStaleRefreshes * refresh
}

// placement is the locator's cached fleet view. The cache is refreshed off the request path
// (RunPlacement, or RefreshView directly), so a resolve never waits on the registry.
type placement struct {
	registry membership.Registry
	refresh  time.Duration

	mu        sync.Mutex
	view      membership.View
	fetchedAt time.Time // the now the view was read at; zero means no view has ever loaded
	reads     uint64    // refreshes started so far; each takes the next number before it reads
	viewRead  uint64    // the number of the refresh that produced view
	answered  uint64    // the number of the newest refresh to have reported (it set the flags below)
	failing   bool      // last refresh errored (logged on the transition only)
	empty     bool      // last successful refresh returned an empty fleet (logged on the transition only)
	unloaded  bool      // a placement was refused because no view has ever loaded (logged once)
	expired   bool      // last answer was membership.ErrFleetExpired (logged on the transition only)
}

// WithPlacement enables placement of unowned rooms over the live fleet in registry, refreshed every
// refresh (defaultViewRefresh if non-positive). A nil registry leaves placement disabled, so
// OwnerOrPlace behaves exactly like Owner.
//
// The cache is filled by RunPlacement, which the process must run for the locator's lifetime, or by
// RefreshView (tests and the DST harness drive it synchronously). Until the first successful
// refresh the view is empty and placement freezes (ErrNoPlacement) rather than guessing.
//
// The fleet view's expiry is evaluated against the locator's clock (WithLocatorClock), the same
// clock that judges lease expiry — see membership's package doc for why a reader running ahead of
// the fleet by more than the registration TTL sees an empty fleet, and so freezes.
//
// Until P6 walks the ranking on a refusal, a node at its room cap (roomruntime.WithMaxRooms)
// refuses a room placed on it with RESOURCE_EXHAUSTED, and the request fails rather than moving to
// the next-ranked node: the Join answers UNAVAILABLE and the relay keeps asking the same node. Run
// with no room cap (WithMaxRooms(0); AETHER_MAX_ROOMS=0 in aether-node) while placement is on.
func WithPlacement(registry membership.Registry, refresh time.Duration) LocatorOption {
	return func(l *OwnerLocator) {
		if registry == nil {
			l.placement = nil
			return
		}
		if refresh <= 0 {
			refresh = defaultViewRefresh
		}
		l.placement = &placement{registry: registry, refresh: refresh}
	}
}

// RefreshView reads the fleet view from the registry once, synchronously, and caches it for
// placement. On error the previous view is kept (it ages out after viewStaleRefreshes intervals) and
// the error is returned. The exception is membership.ErrFleetExpired: the registry did answer, and
// its answer is that no registration is live, so the cached view becomes empty at once (placement
// freezes) and the error is still returned so the caller can alert. A no-op without WithPlacement.
//
// It is the hook tests and the DST harness use to make the cache deterministic; production runs it
// from RunPlacement.
func (l *OwnerLocator) RefreshView(ctx context.Context) error {
	p := l.placement
	if p == nil {
		return nil
	}
	now := l.now()
	p.mu.Lock()
	p.reads++
	read := p.reads
	p.mu.Unlock()
	v, err := p.registry.View(ctx, now)

	p.mu.Lock()
	defer p.mu.Unlock()
	// Two refreshes can be in flight at once (the loop and a direct call), and either can finish
	// first. Both orderings below go by when each read STARTED, not by clock: a clock stepped
	// backward (skew corrected) would otherwise make every later read look older than the cached
	// one and pin a view the fleet has left.
	//   - The flags (and so the transition log lines) follow the newest read to have reported.
	//   - The view follows the newest read to have produced one; an older read that finishes late
	//     never overwrites a newer view.
	newest := read >= p.answered
	if newest {
		p.answered = read
	}
	// ErrFleetExpired is not a failed read: the registry answered that every registration has
	// lapsed. That is a fleet-wide heartbeat stall or this gateway's clock running ahead of the
	// fleet's, and either way no node in the last good view is known to be live, so do not keep
	// asking them for ViewMaxAge. Freeze, loudly.
	expired := errors.Is(err, membership.ErrFleetExpired)
	if err != nil && !expired {
		if newest {
			if !p.failing {
				log.Printf("gateway: placement view refresh failing, keeping the last good view: %v", err)
			}
			p.failing = true
		}
		return fmt.Errorf("gateway: refresh placement view: %w", err)
	}
	if newest {
		if p.failing {
			log.Printf("gateway: placement view refresh recovered")
		}
		p.failing = false
		if p.expired != expired {
			if expired {
				log.Printf("gateway: placement view EXPIRED — every registration has lapsed (a fleet-wide heartbeat stall, or this gateway's clock runs ahead of the fleet); unowned rooms freeze: %v", err)
			} else {
				log.Printf("gateway: placement view no longer expired")
			}
			p.expired = expired
		}
		if empty := v.Len() == 0 && !expired; empty != p.empty {
			if empty {
				// "No rows", or only drained ones: a genuinely empty fleet. Worth a line on the
				// transition rather than a graph that stopped moving.
				log.Printf("gateway: placement view is EMPTY — unowned rooms will freeze until a node registers")
			}
			p.empty = empty
		}
	}
	if read >= p.viewRead {
		if expired {
			v = membership.View{}
		}
		p.view, p.fetchedAt, p.viewRead = v, now, read
	}
	if expired {
		return fmt.Errorf("gateway: refresh placement view: %w", err)
	}
	return nil
}

// RunPlacement keeps the fleet view fresh until ctx is cancelled: one refresh immediately, then one
// every refresh interval, each bounded by that interval so a hung registry cannot stall the loop. It
// blocks, so run it on its own goroutine for the locator's lifetime. A no-op without WithPlacement.
func (l *OwnerLocator) RunPlacement(ctx context.Context) {
	p := l.placement
	if p == nil {
		return
	}
	refresh := func() {
		rctx, cancel := context.WithTimeout(ctx, p.refresh)
		defer cancel()
		_ = l.RefreshView(rctx) // the error is logged on its transition and the last good view kept
	}
	t := time.NewTicker(p.refresh) // started first, so the cadence does not drift by the first read
	defer t.Stop()
	refresh()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			refresh()
		}
	}
}

// OwnerOrPlace resolves roomID to the node a request should be sent to, and that node's address
// (for Invalidate):
//
//   - the directory cannot be read → ErrDirectoryUnavailable. NEVER placement: an unanswered read
//     is not evidence the room is unowned.
//   - a live lease with a dialable Addr → that owner, whatever the view says.
//   - a live lease with an empty Addr → ErrNoOwner. The room IS owned, just not routably (a
//     misconfigured node), so asking anyone else would only bounce off the holder's lease.
//   - definitively unowned → the top-ranked node of the cached fleet view. Its acquire claims the
//     room on the first request it serves. No usable view → ErrNoPlacement.
//
// Without WithPlacement the last case is ErrNoOwner, i.e. OwnerOrPlace is exactly Owner.
func (l *OwnerLocator) OwnerOrPlace(
	ctx context.Context, roomID string,
) (aetherv1connect.RoomServiceClient, string, error) {
	now := l.now()
	addr, owned, err := l.lookup(ctx, roomID, now)
	switch {
	case err != nil:
		return nil, "", err
	case owned && addr != "":
		return l.clientFor(addr), addr, nil
	case owned, l.placement == nil:
		return nil, "", ErrNoOwner
	}
	node, ok := l.placement.usableView(now).Primary(roomID)
	if !ok {
		return nil, "", ErrNoPlacement
	}
	return l.clientFor(node.Addr), node.Addr, nil
}

// usableView returns the cached fleet view, or the empty view if none has loaded or it is older
// than viewStaleRefreshes refresh intervals at now. A view read "in the future" (the clock has since
// stepped backward) is stale too: its age is unknown, and the next refresh replaces it.
func (p *placement) usableView(now time.Time) membership.View {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.fetchedAt.IsZero() && !p.unloaded {
		// The likely cause is wiring, not the fleet: nothing runs RunPlacement. Say so once.
		log.Printf("gateway: placement asked before any fleet view has loaded — unowned rooms freeze until RunPlacement (or RefreshView) succeeds")
		p.unloaded = true
	}
	return p.viewAtLocked(now)
}

// PlacementView is the fleet view placement would rank an unowned room over right now: the cached
// view, or the empty view if none has loaded, it has aged out (ViewMaxAge), or placement is off. It
// is read-only and never logs, so a readiness probe may call it before the first refresh (aether-node
// reports ready only once it sees itself here).
func (l *OwnerLocator) PlacementView() membership.View {
	p := l.placement
	if p == nil {
		return membership.View{}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.viewAtLocked(l.now())
}

func (p *placement) viewAtLocked(now time.Time) membership.View {
	age := now.Sub(p.fetchedAt)
	if p.fetchedAt.IsZero() || age < 0 || age >= viewStaleRefreshes*p.refresh {
		return membership.View{}
	}
	return p.view
}
