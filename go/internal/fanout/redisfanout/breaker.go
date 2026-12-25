package redisfanout

import (
	"sync/atomic"
	"time"
)

// breaker is the circuit breaker on the publish path. Closed, every batch goes to Redis. A batch
// that gets nothing through (an error or a timeout) opens it: from then on Publish drops the remote
// copy at once — no marshalling, no queueing, no network — so a dead or hung Redis costs the commit
// path nothing. After a cooldown the publisher probes Redis with a real (S)PUBLISH (half-open). A
// good probe closes the breaker; a failure re-opens it. Recovery needs no traffic and no restart.
//
// The cooldown doubles on every failure, up to a ceiling, and only a real batch getting through
// resets it to the floor — not a good probe. So a Redis that passes the small probe but fails real
// batches (overloaded, or an ACL or proxy that treats them differently) backs off towards the
// ceiling instead of flapping open and shut at the floor rate.
//
// Opening on the first failure is deliberate: a remote copy is only a wake-up, so dropping a
// cooldown's worth after a transient blip is cheap, while queueing behind a hung Redis is not.
//
// Only the publisher goroutine calls failure/probeOK/success/probeIn; open is read from any
// goroutine.
type breaker struct {
	min, max time.Duration
	now      func() time.Time

	isOpen    atomic.Bool
	outage    bool          // failed since the last real batch got through
	cooldown  time.Duration // the wait the next failure opens for
	openUntil time.Time
}

func newBreaker(lo, hi time.Duration, now func() time.Time) *breaker {
	lo, hi = backoffRange(lo, hi, defaultBreakerFloor, defaultBreakerCeil)
	return &breaker{min: lo, max: hi, now: now, cooldown: lo}
}

// open reports whether remote publishes are currently being dropped.
func (b *breaker) open() bool { return b.isOpen.Load() }

// failure records a batch or probe that got nothing through: the breaker (re)opens for the current
// cooldown, which then doubles for the next failure. opened is true on the transition from closed
// (counted), began on the first failure since a real batch last got through (logged).
func (b *breaker) failure() (opened, began bool) {
	opened, began = !b.isOpen.Load(), !b.outage
	b.outage = true
	b.openUntil = b.now().Add(b.cooldown)
	b.cooldown = min(b.cooldown*2, b.max)
	b.isOpen.Store(true)
	return opened, began
}

// probeOK records a good half-open probe: the breaker closes so traffic flows, but the cooldown is
// kept — the probe proves Redis answers, not that it takes our batches.
func (b *breaker) probeOK() { b.isOpen.Store(false) }

// success records a real batch Redis took: closed, cooldown back to the floor. ended is true if
// this ends an outage.
func (b *breaker) success() (ended bool) {
	ended = b.outage
	b.outage = false
	b.cooldown = b.min
	b.isOpen.Store(false)
	return ended
}

// probeIn is how long until the next half-open probe is due (0 if it is due now).
func (b *breaker) probeIn() time.Duration { return max(b.openUntil.Sub(b.now()), 0) }
