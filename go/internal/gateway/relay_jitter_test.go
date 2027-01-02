package gateway

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/SamarthParnami/aether/go/internal/coord"
)

// extremeRand always draws the lowest value of a range, or always the highest.
type extremeRand struct{ highest bool }

func (r extremeRand) Int64N(n int64) int64 {
	if r.highest {
		return n - 1
	}
	return 0
}

// W17: the first relay retry after a failure is fully jittered, within [0, base], so a room's
// watchers freed by one failover spread their re-resolves and re-Subscribes over the whole window.
// Later retries keep half jitter, within [d/2, d], up to the cap. A Join's ride-out of a placement
// gap keeps half jitter around the base, so its attempts still span at least the base in all.
func TestRelayFirstRetryIsFullyJittered(t *testing.T) {
	retry := func(d time.Duration) func(*conn) bool {
		return func(c *conn) bool { return c.waitRetry(context.Background(), d) }
	}
	rideOut := func(c *conn) bool { return c.srv.rideOut(context.Background()) }
	cases := []struct {
		name    string
		wait    func(*conn) bool
		highest bool
		want    time.Duration
	}{
		{"first retry, lowest draw", retry(relayRetryBase), false, 0},
		{"first retry, highest draw", retry(relayRetryBase), true, relayRetryBase},
		{"second retry, lowest draw", retry(2 * relayRetryBase), false, relayRetryBase},
		{"second retry, highest draw", retry(2 * relayRetryBase), true, 2 * relayRetryBase},
		{"capped retry, lowest draw", retry(relayRetryCap), false, relayRetryCap / 2},
		{"join ride-out, lowest draw", rideOut, false, relayRetryBase / 2},
		{"join ride-out, highest draw", rideOut, true, relayRetryBase},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				srv := NewServer(DevAuthenticator{Header: "X"}, NewOwnerLocator(coord.NewMemory()),
					WithRand(extremeRand{highest: tc.highest}))
				c := &conn{srv: srv}
				start := time.Now()
				if !tc.wait(c) {
					t.Fatal("the wait reported a cancelled context")
				}
				if got := time.Since(start); got != tc.want {
					t.Fatalf("waited %v, want %v", got, tc.want)
				}
			})
		})
	}
}

// A cancelled context ends any wait at once.
func TestRelayRetryStopsOnCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := NewServer(DevAuthenticator{Header: "X"}, NewOwnerLocator(coord.NewMemory()),
			WithRand(extremeRand{highest: true}))
		c := &conn{srv: srv}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		start := time.Now()
		if c.waitRetry(ctx, relayRetryCap) || c.srv.rideOut(ctx) {
			t.Fatal("a wait on a cancelled context reported success")
		}
		if waited := time.Since(start); waited != 0 {
			t.Fatalf("waits on a cancelled context took %v, want 0", waited)
		}
	})
}
