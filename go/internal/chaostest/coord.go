package chaostest

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/SamarthParnami/aether/go/internal/coord"
)

// Injected errors. Every one is distinguishable from the real component's errors so a checker (or a
// reader of a failing seed's log) can tell an injected fault from a bug.
var (
	ErrThrottled = errors.New("chaostest: store throttled the request")
	ErrRefused   = errors.New("chaostest: store refused the write")
	ErrAmbiguous = errors.New("chaostest: request timed out (the write may have landed)")
	ErrNodeDead  = errors.New("chaostest: node is dead")
	ErrCoordDown = errors.New("chaostest: coordinator unavailable")
	// ErrCoordAmbiguous: the coordinator applied the call, but the reply was lost.
	ErrCoordAmbiguous = errors.New("chaostest: coordinator call timed out (it may have landed)")
	ErrFrozen         = errors.New("chaostest: node is frozen")
	ErrUnreachable    = errors.New("chaostest: store unreachable from this node (partitioned)")
	errHostDown       = errors.New("chaostest: host went down")
	errRefusedDial    = errors.New("chaostest: connection refused")
	errUnreachable    = errors.New("chaostest: no route to host (partitioned)")
	errDropped        = errors.New("chaostest: message dropped")
	errConnReset      = errors.New("chaostest: connection reset")
	errResponseLost   = errors.New("chaostest: reply lost")
)

// Grant is one successful Claim: who was granted which lease on which room, when (true time and the
// claimant's own clock).
type Grant struct {
	Room     string
	Node     string
	Token    uint64
	Expiry   time.Time // claimant's clock + ttl (coord contract requirement 3)
	NodeNow  time.Time
	TrueNow  time.Time
	Takeover bool // the room was free/expired (token bumped), not a re-claim
}

// CheckedCoord wraps the ONE coordinator a cluster shares and checks lease exclusivity atomically
// with every grant: a takeover granted while another node's lease is still live by the claimant's
// own clock is a coordinator bug (the only way two nodes can both be granted the room without clock
// skew or a pause). It also keeps the grant history the at-most-one-owner check and the
// "both believe they own" counter read.
//
// Every operation runs under one mutex, held only for the duration of the (in-memory, immediate)
// inner call, so the check-then-claim pair cannot be split by a concurrent Release.
type CheckedCoord struct {
	inner   coord.Coordinator
	clocks  *Clocks
	mu      sync.Mutex
	latest  map[string]map[string]Grant // room -> node -> latest grant
	history []Grant
	maxTok  map[string]uint64 // room -> highest token ever granted
	viol    []string
	dual    int // grants made while another node still believed (by its own clock) it held the room
}

// NewCheckedCoord wraps inner. clocks resolves each node's own clock for the dual-belief count; it
// may be nil (then dual beliefs are not counted).
func NewCheckedCoord(inner coord.Coordinator, clocks *Clocks) *CheckedCoord {
	return &CheckedCoord{
		inner:  inner,
		clocks: clocks,
		latest: map[string]map[string]Grant{},
		maxTok: map[string]uint64{},
	}
}

// Claim implements coord.Coordinator.
func (c *CheckedCoord) Claim(
	ctx context.Context, roomID, owner, addr string, now time.Time, ttl time.Duration,
) (coord.Lease, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	before, held, err := c.inner.Current(ctx, roomID, now)
	if err != nil {
		return coord.Lease{}, false, err
	}
	lease, ok, err := c.inner.Claim(ctx, roomID, owner, addr, now, ttl)
	if err != nil || !ok {
		return lease, ok, err
	}
	if held && before.Owner != owner {
		c.viol = append(c.viol, fmt.Sprintf(
			"coord granted room %q to %s (token %d) while %s held it until %v (claimant clock %v)",
			roomID, owner, lease.Token, before.Owner, before.Expiry, now))
	}
	if held && before.Owner == owner && lease.Token != before.Token {
		c.viol = append(c.viol, fmt.Sprintf(
			"coord changed %s's token on re-claim of %q: %d -> %d", owner, roomID, before.Token, lease.Token))
	}
	takeover := !held || before.Owner != owner
	if takeover && lease.Token <= c.maxTok[roomID] && c.maxTok[roomID] > 0 {
		c.viol = append(c.viol, fmt.Sprintf(
			"coord takeover of %q by %s did not bump the fencing token: %d after %d",
			roomID, owner, lease.Token, c.maxTok[roomID]))
	}
	if lease.Token > c.maxTok[roomID] {
		c.maxTok[roomID] = lease.Token
	}
	trueNow := now
	if c.clocks != nil {
		trueNow = c.clocks.True()
	}
	g := Grant{
		Room: roomID, Node: owner, Token: lease.Token, Expiry: lease.Expiry,
		NodeNow: now, TrueNow: trueNow, Takeover: takeover,
	}
	if takeover && c.clocks != nil {
		for other, og := range c.latest[roomID] {
			if other != owner && c.clocks.Now(other).Before(og.Expiry) {
				c.dual++ // `other` still believes it owns the room, by its own clock
				break
			}
		}
	}
	if c.latest[roomID] == nil {
		c.latest[roomID] = map[string]Grant{}
	}
	c.latest[roomID][owner] = g
	c.history = append(c.history, g)
	return lease, ok, nil
}

// Renew implements coord.Coordinator.
func (c *CheckedCoord) Renew(
	ctx context.Context, roomID, owner string, now time.Time, ttl time.Duration,
) (coord.Lease, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	lease, ok, err := c.inner.Renew(ctx, roomID, owner, now, ttl)
	if err == nil && ok {
		if g, found := c.latest[roomID][owner]; found {
			g.Expiry = lease.Expiry
			c.latest[roomID][owner] = g
		}
	}
	return lease, ok, err
}

// Release implements coord.Coordinator.
func (c *CheckedCoord) Release(ctx context.Context, roomID, owner string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	err := c.inner.Release(ctx, roomID, owner)
	if err == nil {
		if g, found := c.latest[roomID][owner]; found {
			g.Expiry = time.Time{} // the releaser no longer believes it holds the room
			c.latest[roomID][owner] = g
		}
	}
	return err
}

// Current implements coord.Coordinator.
func (c *CheckedCoord) Current(ctx context.Context, roomID string, now time.Time) (coord.Lease, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.inner.Current(ctx, roomID, now)
}

// Atomically runs fn inside the coordinator's critical section, with node's latest grant on room and
// the room's highest granted token as they stand: no Claim, Renew or Release can land while fn runs.
// The log wrapper lands an append inside it, so "was this writer already superseded?" is decided
// against the exact coordinator state at the instant of the write. fn must not block or call back
// into the coordinator.
func (c *CheckedCoord) Atomically(room, node string, fn func(latest Grant, granted bool, maxTok uint64)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	g, ok := c.latest[room][node]
	fn(g, ok, c.maxTok[room])
}

// Grants returns, for room, which node every fencing token was granted to.
func (c *CheckedCoord) Grants(room string) map[uint64]string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := map[uint64]string{}
	for _, g := range c.history {
		if g.Room == room {
			out[g.Token] = g.Node
		}
	}
	return out
}

// LatestGrant returns node's most recent grant on room (ok false if it was never granted it).
func (c *CheckedCoord) LatestGrant(room, node string) (Grant, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	g, ok := c.latest[room][node]
	return g, ok
}

// MaxToken returns the highest fencing token ever granted on room.
func (c *CheckedCoord) MaxToken(room string) uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.maxTok[room]
}

// Violations returns every exclusivity violation observed.
func (c *CheckedCoord) Violations() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.viol...)
}

// DualBeliefs counts takeovers granted while the previous holder still believed it owned the room.
// Not a violation — the conditional append exists for exactly this — but a scenario that is meant
// to create split-brain must make it non-zero.
func (c *CheckedCoord) DualBeliefs() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.dual
}

// Takeovers counts grants that moved a room to a new holder.
func (c *CheckedCoord) Takeovers() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, g := range c.history {
		if g.Takeover {
			n++
		}
	}
	return n
}

// History returns every grant, in grant order.
func (c *CheckedCoord) History() []Grant {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := append([]Grant(nil), c.history...)
	sort.SliceStable(out, func(i, j int) bool { return out[i].TrueNow.Before(out[j].TrueNow) })
	return out
}

var _ coord.Coordinator = (*CheckedCoord)(nil)

// CoordFaults is the shared fault profile for every node's view of the coordinator.
type CoordFaults struct {
	ErrProb float64 // each call fails with ErrCoordDown with this probability (a brownout)
	Down    bool    // every call fails with ErrCoordDown (an outage)
	// AmbiguousProb: a Claim or Renew LANDS at the store, then reports ErrCoordAmbiguous (the reply
	// timed out) — the caller holds a lease it does not know about.
	AmbiguousProb float64
}

// Coord is one node incarnation's view of the shared coordinator. Faults fail FAST — never block
// (Claim runs under the runtime mutex; see the package doc).
type Coord struct {
	inner coord.Coordinator
	rng   *Rand
	prof  *Profile

	mu        sync.Mutex
	dead      bool
	frozen    bool
	cut       bool
	errs      int
	ambiguous int
}

// NewCoord returns node's view of inner, drawing faults from prof with rng.
func NewCoord(inner coord.Coordinator, rng *Rand, prof *Profile) *Coord {
	return &Coord{inner: inner, rng: rng, prof: prof}
}

// Kill makes every later call fail (the process is gone; nothing it does reaches the store).
func (c *Coord) Kill() { c.mu.Lock(); c.dead = true; c.mu.Unlock() }

// SetFrozen makes calls fail while frozen: a frozen process cannot renew, so its leases lapse.
func (c *Coord) SetFrozen(f bool) { c.mu.Lock(); c.frozen = f; c.mu.Unlock() }

// SetCut partitions this node from the coordinator (calls fail fast) or heals it.
func (c *Coord) SetCut(cut bool) { c.mu.Lock(); c.cut = cut; c.mu.Unlock() }

// Errors counts injected failures.
func (c *Coord) Errors() int { c.mu.Lock(); defer c.mu.Unlock(); return c.errs }

// Ambiguous counts calls that landed but were reported as failed.
func (c *Coord) Ambiguous() int { c.mu.Lock(); defer c.mu.Unlock(); return c.ambiguous }

// landedButLost decides, after a call that landed, whether its reply is lost.
func (c *Coord) landedButLost(err error) error {
	if err != nil || !c.rng.Chance(c.prof.Coord().AmbiguousProb) {
		return err
	}
	c.mu.Lock()
	c.ambiguous++
	c.mu.Unlock()
	return ErrCoordAmbiguous
}

func (c *Coord) fault() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch {
	case c.dead:
		return ErrNodeDead
	case c.frozen:
		c.errs++
		return ErrFrozen
	case c.cut:
		c.errs++
		return ErrUnreachable
	}
	f := c.prof.Coord()
	if f.Down || c.rng.Chance(f.ErrProb) {
		c.errs++
		return ErrCoordDown
	}
	return nil
}

// Claim implements coord.Coordinator.
func (c *Coord) Claim(
	ctx context.Context, roomID, owner, addr string, now time.Time, ttl time.Duration,
) (coord.Lease, bool, error) {
	if err := c.fault(); err != nil {
		return coord.Lease{}, false, err
	}
	l, ok, err := c.inner.Claim(ctx, roomID, owner, addr, now, ttl)
	if err := c.landedButLost(err); err != nil {
		return coord.Lease{}, false, err
	}
	return l, ok, nil
}

// Renew implements coord.Coordinator.
func (c *Coord) Renew(
	ctx context.Context, roomID, owner string, now time.Time, ttl time.Duration,
) (coord.Lease, bool, error) {
	if err := c.fault(); err != nil {
		return coord.Lease{}, false, err
	}
	l, ok, err := c.inner.Renew(ctx, roomID, owner, now, ttl)
	if err := c.landedButLost(err); err != nil {
		return coord.Lease{}, false, err
	}
	return l, ok, nil
}

// Release implements coord.Coordinator.
func (c *Coord) Release(ctx context.Context, roomID, owner string) error {
	if err := c.fault(); err != nil {
		return err
	}
	return c.inner.Release(ctx, roomID, owner)
}

// Current implements coord.Coordinator.
func (c *Coord) Current(ctx context.Context, roomID string, now time.Time) (coord.Lease, bool, error) {
	if err := c.fault(); err != nil {
		return coord.Lease{}, false, err
	}
	return c.inner.Current(ctx, roomID, now)
}

var _ coord.Coordinator = (*Coord)(nil)
