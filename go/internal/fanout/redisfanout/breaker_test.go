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
	b := newBreaker(100*time.Millisecond, 400*time.Millisecond, clk.now)

	if b.open() {
		t.Fatal("a new breaker must be closed")
	}
	if !b.failure() || !b.open() {
		t.Fatal("the first failure must open the breaker and report the transition")
	}
	if got := b.probeIn(); got != 100*time.Millisecond {
		t.Fatalf("probeIn = %v, want the 100ms floor", got)
	}
	clk.advance(60 * time.Millisecond)
	if got := b.probeIn(); got != 40*time.Millisecond {
		t.Fatalf("probeIn after 60ms = %v, want 40ms", got)
	}

	// Failed probes double the cooldown up to the ceiling, and are not new "opened" transitions.
	for _, want := range []time.Duration{200, 400, 400} {
		clk.advance(b.probeIn())
		if b.failure() {
			t.Fatal("a failed probe re-opened an already-open breaker as a new outage")
		}
		if got := b.probeIn(); got != want*time.Millisecond {
			t.Fatalf("cooldown after a failed probe = %v, want %v", got, want*time.Millisecond)
		}
	}

	if !b.success() || b.open() {
		t.Fatal("a successful probe must close the breaker and report the transition")
	}
	if b.success() {
		t.Fatal("success on a closed breaker is not a transition")
	}
	// A fresh outage starts again from the floor, not from the last ceiling.
	b.failure()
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
