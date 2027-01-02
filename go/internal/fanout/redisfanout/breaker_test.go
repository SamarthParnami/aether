package redisfanout

import (
	"testing"
	"time"
)

type fakeClock struct{ t time.Time }

func (f *fakeClock) now() time.Time          { return f.t }
func (f *fakeClock) advance(d time.Duration) { f.t = f.t.Add(d) }

func TestBreakerOpensOnFailureAndBacksOff(t *testing.T) {
	clk := &fakeClock{t: time.Unix(1000, 0)}
	b := newBreaker(100*time.Millisecond, 800*time.Millisecond, clk.now)

	if b.open() {
		t.Fatal("a new breaker must be closed")
	}
	if opened, began := b.failure(); !opened || !began || !b.open() {
		t.Fatalf("the first failure must open the breaker and begin an outage (opened %v, began %v)", opened, began)
	}
	if got := b.probeIn(); got != 100*time.Millisecond {
		t.Fatalf("probeIn = %v, want the 100ms floor", got)
	}
	clk.advance(60 * time.Millisecond)
	if got := b.probeIn(); got != 40*time.Millisecond {
		t.Fatalf("probeIn after 60ms = %v, want 40ms", got)
	}

	// Failed probes double the cooldown, and are neither new opens nor a new outage.
	for _, want := range []time.Duration{200, 400} {
		clk.advance(b.probeIn())
		if opened, began := b.failure(); opened || began {
			t.Fatal("a failed probe counted as a new open or a new outage")
		}
		if got := b.probeIn(); got != want*time.Millisecond {
			t.Fatalf("cooldown after a failed probe = %v, want %v", got, want*time.Millisecond)
		}
	}

	// A good probe closes the breaker but keeps the cooldown: if the next real batch fails, the
	// breaker re-opens for longer still (counted as an open, but not as a new outage).
	clk.advance(b.probeIn())
	b.probeOK()
	if b.open() {
		t.Fatal("a good probe must close the breaker")
	}
	if opened, began := b.failure(); !opened || began {
		t.Fatalf("a batch failing after a good probe: opened %v began %v; want a re-open within the same outage", opened, began)
	}
	if got := b.probeIn(); got != 800*time.Millisecond {
		t.Fatalf("cooldown after probe-ok-then-fail = %v, want 800ms (not reset to the floor)", got)
	}
	clk.advance(b.probeIn())
	b.failure()
	if got := b.probeIn(); got != 800*time.Millisecond {
		t.Fatalf("cooldown = %v, want the 800ms ceiling", got)
	}

	// Only a real batch getting through ends the outage and resets the cooldown.
	if !b.success() || b.open() {
		t.Fatal("a batch getting through must close the breaker and end the outage")
	}
	if b.success() {
		t.Fatal("success with no outage reported one ending")
	}
	if opened, began := b.failure(); !opened || !began {
		t.Fatal("a failure after recovery must begin a new outage")
	}
	if got := b.probeIn(); got != 100*time.Millisecond {
		t.Fatalf("cooldown of a new outage = %v, want the floor", got)
	}
}

func TestBreakerProbeInNeverNegative(t *testing.T) {
	clk := &fakeClock{t: time.Unix(1000, 0)}
	b := newBreaker(time.Second, time.Second, clk.now)
	b.failure()
	clk.advance(time.Hour)
	if got := b.probeIn(); got != 0 {
		t.Fatalf("probeIn long after the cooldown = %v, want 0", got)
	}
}

// A zero, negative or tiny cooldown would make the half-open probe loop spin.
func TestBreakerCooldownIsClamped(t *testing.T) {
	clk := &fakeClock{t: time.Unix(1000, 0)}
	for _, c := range []struct{ lo, hi, want time.Duration }{
		{0, 0, defaultBreakerFloor},
		{-time.Second, -time.Second, defaultBreakerFloor},
		{time.Nanosecond, time.Nanosecond, minBackoff},
	} {
		b := newBreaker(c.lo, c.hi, clk.now)
		b.failure()
		if got := b.probeIn(); got != c.want {
			t.Errorf("newBreaker(%v, %v): first cooldown %v, want %v", c.lo, c.hi, got, c.want)
		}
	}
}
