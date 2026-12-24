package redisfanout

import (
	"sync/atomic"
	"time"
)

// breaker is the circuit breaker on the publish path. Closed, every batch goes to Redis. The first
// failed batch (an error or a timeout) opens it: from then on Publish drops the remote copy at once
// — no marshalling, no queueing, no network — so a dead or hung Redis costs the commit path
// nothing. After a cooldown the publisher probes Redis with a PING (half-open); success closes the
// breaker, failure re-opens it with the cooldown doubled up to a ceiling. Recovery therefore needs
// no traffic and no restart.
//
// Opening on the first failure is deliberate: a remote copy is only a wake-up, so dropping a
// cooldown's worth after a transient blip is cheap, while queueing behind a hung Redis is not.
//
// Only the publisher goroutine calls failure/success/probeAt; open is read from any goroutine.
type breaker struct {
	min, max time.Duration
	now      func() time.Time

	isOpen    atomic.Bool
	cooldown  time.Duration
	openUntil time.Time
}

func newBreaker(lo, hi time.Duration, now func() time.Time) *breaker {
	return &breaker{min: lo, max: max(hi, lo), now: now, cooldown: lo}
}

// open reports whether remote publishes are currently being dropped.
func (b *breaker) open() bool { return b.isOpen.Load() }

// failure records a failed batch or probe and (re)opens the breaker. It returns true on the
// transition from closed, so the caller logs an outage once, not per failure.
func (b *breaker) failure() (opened bool) {
	if b.isOpen.Load() {
		b.cooldown = min(b.cooldown*2, b.max) // a failed probe: back off further
	} else {
		b.cooldown = b.min
		opened = true
	}
	b.openUntil = b.now().Add(b.cooldown)
	b.isOpen.Store(true)
	return opened
}

// success records a successful batch or probe and closes the breaker. It returns true on the
// transition from open.
func (b *breaker) success() (closed bool) {
	closed = b.isOpen.Load()
	b.cooldown = b.min
	b.isOpen.Store(false)
	return closed
}

// probeIn is how long until the next half-open probe is due (0 if it is due now).
func (b *breaker) probeIn() time.Duration { return max(b.openUntil.Sub(b.now()), 0) }
