package membership

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// DefaultRetention is how long a lapsed or drained registration is kept before the sweeper may
// reap it (Memory.Reap here; DynamoDB's TTL deleter for the durable registry, which uses the same
// default for its TTL attribute).
//
// An hour, not a day: every retained row is scanned by every View until it is reaped, so a
// rolling deploy that replaces 20 pods leaves 20 stale rows in every gateway's Scan for the
// retention (see "Timings, and what they cost" on Registry). What retention buys is a drain that
// stays observable for debugging, and the margin that keeps epochs monotonic across a reap (a
// recreated row's epoch is seeded from the clock, so it must be reaped long after any skew) — an
// hour is ample for both.
const DefaultRetention = time.Hour

// Memory is an in-memory Registry for tests and local development. Safe for concurrent use.
// The durable implementation (membership/dynamo) is held to the same contract by
// membershiptest.Run.
//
// It honours ctx like any other implementation: a cancelled context returns ctx.Err() and
// changes nothing, however fast the answer would have been — the same rule coord.Memory follows,
// so a caller passing a dead context fails here instead of first against the real store.
type Memory struct {
	mu        sync.Mutex
	nodes     map[string]registration
	retention time.Duration
}

type registration struct {
	node    Node
	epoch   uint64
	expiry  time.Time
	drained bool
}

// MemoryOption configures a Memory registry.
type MemoryOption func(*Memory)

// WithRetention sets how long Reap keeps a registration after it lapses or is drained (default
// DefaultRetention). Reaped rows are gone: a heartbeat for one is refused, and the next Register
// starts it afresh. Non-positive values are ignored.
//
// The retention is also the margin against a skewed reaper: Reap running ahead of a node's clock
// by more than about retention + TTL deletes that node's LIVE row. At the default hour that is
// ample; a short retention shrinks it to almost nothing (16s at a 10s retention and the binary's
// 6s TTL). Run Reap from the process's real clock, never from a clock skewed for testing.
func WithRetention(d time.Duration) MemoryOption {
	return func(m *Memory) {
		if d > 0 {
			m.retention = d
		}
	}
}

// NewMemory returns an empty in-memory registry.
func NewMemory(opts ...MemoryOption) *Memory {
	m := &Memory{nodes: map[string]registration{}, retention: DefaultRetention}
	for _, o := range opts {
		o(m)
	}
	return m
}

// Reap deletes every registration whose retention has run out at now — it lapsed or was drained
// at least the retention before now, its expiry being the last one a Register, Heartbeat or
// Deregister set — and reports how many it deleted. A reaped row is gone: a heartbeat for it is
// refused, a Deregister of it is a no-op, and its next Register seeds a fresh epoch.
//
// Reap is the in-memory stand-in for DynamoDB's TTL deleter, and like it must run on ONE trusted
// clock — a ticker owned by whoever owns this Memory — never on a caller's now. No Registry
// method reaps (see "Reaping" on Registry): a reader whose clock runs hours ahead must get
// ErrFleetExpired, not delete the fleet. A Reap clock running ahead by more than the retention
// would delete live rows, which is why the retention is an hour rather than a minute.
func (m *Memory) Reap(now time.Time) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	reaped := 0
	for id, r := range m.nodes {
		if !now.Before(r.expiry.Add(m.retention)) {
			delete(m.nodes, id)
			reaped++
		}
	}
	return reaped
}

// Register implements Registry.
//
// The first epoch of a row is seeded from now (in milliseconds) rather than from zero, and every
// later Register adds one. Seeding is what keeps epochs strictly increasing across a REAP: a
// durable row deleted by TTL and then recreated would otherwise restart at 1 and could collide
// with the epoch a frozen old incarnation is still heartbeating. A row is only reaped a full
// retention after it last lapsed, so the new seed is ahead of the old epoch by about that much.
func (m *Memory) Register(ctx context.Context, n Node, now time.Time, ttl time.Duration) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if n.ID == "" || n.Addr == "" {
		return 0, fmt.Errorf("%w (got id=%q addr=%q)", ErrInvalidNode, n.ID, n.Addr)
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	epoch := EpochSeed(now) + 1
	if prev, ok := m.nodes[n.ID]; ok {
		epoch = prev.epoch + 1
	}
	m.nodes[n.ID] = registration{node: n, epoch: epoch, expiry: now.Add(ttl)}
	return epoch, nil
}

// Heartbeat implements Registry. It extends the named epoch only, and only while it is live by
// the heartbeat's own clock — it cannot create a row, clear a drain, revive a registration that
// has lapsed by that clock or take over a newer epoch, which is what makes a heartbeat that lands
// after Deregister (or after a freeze) harmless.
func (m *Memory) Heartbeat(ctx context.Context, nodeID string, epoch uint64, now time.Time, ttl time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	r, ok := m.nodes[nodeID]
	switch {
	case !ok:
		return fmt.Errorf("%w: node %q is not registered", ErrNotRegistered, nodeID)
	case r.epoch != epoch:
		return r.superseded(nodeID, epoch)
	case r.drained:
		return fmt.Errorf("%w: node %q epoch %d is drained", ErrNotRegistered, nodeID, epoch)
	case !now.Before(r.expiry):
		return fmt.Errorf("%w: node %q epoch %d lapsed %s ago; Register again", ErrNotRegistered,
			nodeID, epoch, now.Sub(r.expiry))
	}
	r.expiry = now.Add(ttl)
	m.nodes[nodeID] = r
	return nil
}

// Deregister implements Registry. It marks the row drained rather than deleting it, mirroring
// coord.Release: a drain stays observable (View counts it as drained, not lapsed) until the
// sweeper reaps the row a retention later. Deleting it would also reseed the epoch on the next
// Register, from a clock that may be behind this one.
func (m *Memory) Deregister(ctx context.Context, nodeID string, epoch uint64, now time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	r, ok := m.nodes[nodeID]
	switch {
	case !ok:
		return nil
	case r.epoch != epoch:
		return r.superseded(nodeID, epoch) // this drain did not happen
	}
	r.expiry = now
	r.drained = true
	m.nodes[nodeID] = r
	return nil
}

// View implements Registry. Expiry is evaluated here, against the caller's now, rather than
// being left to the store's own reaping — the same rule coord.Current follows, and the one that
// keeps the durable port honest: DynamoDB TTL deletion lags by up to 48h, so it is garbage
// collection and must never carry expiry semantics. The converse holds too: the caller's now
// decides liveness only, and never deletes anything (see Reap).
func (m *Memory) View(ctx context.Context, now time.Time) (View, error) {
	if err := ctx.Err(); err != nil {
		return View{}, err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	rows := make([]Registration, 0, len(m.nodes))
	for _, r := range m.nodes {
		rows = append(rows, Registration{Node: r.node, Epoch: r.epoch, Expiry: r.expiry, Drained: r.drained})
	}
	return LiveView(rows, now) // NewView sorts, so map iteration order does not leak out
}

// superseded is the refusal for a call naming epoch on a row that holds another one.
func (r registration) superseded(nodeID string, epoch uint64) error {
	return &SupersededError{NodeID: nodeID, Epoch: epoch, Current: Registration{
		Node: r.node, Epoch: r.epoch, Expiry: r.expiry, Drained: r.drained,
	}}
}

// EpochSeed is the value a registry adds one to for the first epoch of a row it has never held:
// now in Unix milliseconds, clamped at zero. Both implementations use it so their epochs follow
// the same rule (see Memory.Register).
func EpochSeed(now time.Time) uint64 {
	if ms := now.UnixMilli(); ms > 0 {
		return uint64(ms)
	}
	return 0
}

var _ Registry = (*Memory)(nil)
