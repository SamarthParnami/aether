package chaostest

import (
	"context"
	"sync"
	"time"
)

// Clocks hands every node its own clock: one shared base (time.Now inside a synctest bubble, the
// sim's virtual clock in the owner DST) plus a per-node skew the scenario can change at any time —
// NTP drift, a VM that resumed with a stale clock, a node whose clock jumped. The base is the "true"
// time the checker reasons in; a node only ever sees base+skew.
type Clocks struct {
	base func() time.Time

	mu   sync.Mutex
	skew map[string]time.Duration
}

// NewClocks returns per-node clocks over base, all initially unskewed.
func NewClocks(base func() time.Time) *Clocks {
	return &Clocks{base: base, skew: map[string]time.Duration{}}
}

// True returns the base (unskewed) time.
func (c *Clocks) True() time.Time { return c.base() }

// Now returns node's skewed time.
func (c *Clocks) Now(node string) time.Time {
	c.mu.Lock()
	d := c.skew[node]
	c.mu.Unlock()
	return c.base().Add(d)
}

// Func returns node's clock as a func, for roomruntime.WithClock / gateway.WithLocatorClock.
func (c *Clocks) Func(node string) func() time.Time {
	return func() time.Time { return c.Now(node) }
}

// Set skews node's clock by d (positive = ahead of true time).
func (c *Clocks) Set(node string, d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if d == 0 {
		delete(c.skew, node)
		return
	}
	c.skew[node] = d
}

// Skew returns node's current skew.
func (c *Clocks) Skew(node string) time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.skew[node]
}

// Reset resynchronises every clock (NTP recovers).
func (c *Clocks) Reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.skew = map[string]time.Duration{}
}

// Gate is a freeze control: while frozen, Wait parks its caller until Thaw. It is channel-based, so
// a parked goroutine is DURABLY blocked under synctest and the bubble's clock keeps running — which
// is the point: a frozen process wakes up to find time has moved on. See the package doc for where a
// Gate may and may not be waited on.
type Gate struct {
	mu      sync.Mutex
	frozen  bool
	thaw    chan struct{}
	freezes int
}

// NewGate returns a thawed gate.
func NewGate() *Gate { return &Gate{} }

// Freeze closes the gate. Idempotent.
func (g *Gate) Freeze() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.frozen {
		g.frozen = true
		g.thaw = make(chan struct{})
		g.freezes++
	}
}

// Thaw opens the gate and releases every parked caller. Idempotent.
func (g *Gate) Thaw() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.frozen {
		g.frozen = false
		close(g.thaw)
	}
}

// Frozen reports whether the gate is closed.
func (g *Gate) Frozen() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.frozen
}

// Freezes reports how many times the gate has been frozen.
func (g *Gate) Freezes() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.freezes
}

// Wait returns at once if the gate is open; otherwise it parks until Thaw, or until ctx or abort is
// done (a killed process's parked callers must fail, not wait forever).
func (g *Gate) Wait(ctx context.Context, abort <-chan struct{}) error {
	g.mu.Lock()
	if !g.frozen {
		g.mu.Unlock()
		return nil
	}
	ch := g.thaw
	g.mu.Unlock()
	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-abort:
		return errHostDown
	}
}
