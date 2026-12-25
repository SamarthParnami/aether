package membership

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestSweepDelayIsUniformOverHalfToOneAndAHalfIntervals(t *testing.T) {
	const every = time.Hour
	if got := sweepDelay(every, func(time.Duration) time.Duration { return 0 }); got != every/2 {
		t.Fatalf("shortest delay = %s, want %s", got, every/2)
	}
	if got := sweepDelay(every, func(n time.Duration) time.Duration { return n - 1 }); got != every+every/2-1 {
		t.Fatalf("longest delay = %s, want just under %s", got, every+every/2)
	}
	var asked time.Duration
	sweepDelay(every, func(n time.Duration) time.Duration { asked = n; return 0 })
	if asked != every {
		t.Fatalf("draw asked for [0, %s), want [0, %s)", asked, every)
	}
}

// The first sweep waits a jittered interval too, so a fleet restarted together does not sweep
// together: with an hour's interval nothing may run in the first moments, and cancelling returns.
func TestRunSweeperWaitsBeforeTheFirstSweepAndStopsWithCtx(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	called := make(chan struct{}, 1)
	go func() {
		defer close(done)
		RunSweeper(ctx, time.Hour, func(context.Context, time.Time) (int, error) {
			called <- struct{}{}
			return 0, nil
		}, nil)
	}()
	time.Sleep(50 * time.Millisecond)
	cancel()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("RunSweeper did not return after ctx was cancelled")
	}
	select {
	case <-called:
		t.Fatal("RunSweeper swept before its first jittered wait (at least 30 minutes) was over")
	default:
	}
}

// Each sweep gets the real clock, and a failing sweep neither stops the loop nor is hidden.
func TestRunSweeperUsesTheRealClockAndKeepsGoingAfterErrors(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	boom := errors.New("store refused")

	var mu sync.Mutex
	var reports []error
	enough := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		RunSweeper(ctx, time.Millisecond, func(_ context.Context, now time.Time) (int, error) {
			if d := time.Since(now); d < 0 || d > time.Minute {
				t.Errorf("sweep got now %s away from the real clock", d)
			}
			return 1, boom
		}, func(n int, err error) {
			mu.Lock()
			defer mu.Unlock()
			if n != 1 || !errors.Is(err, boom) {
				t.Errorf("report(%d, %v), want (1, %v)", n, err, boom)
			}
			reports = append(reports, err)
			if len(reports) == 3 {
				close(enough)
			}
		})
	}()
	select {
	case <-enough:
	case <-time.After(time.Minute):
		t.Fatal("fewer than 3 sweeps ran in a minute at a 1ms interval: the loop stopped after an error")
	}
	cancel()
	<-done
}

func TestRunSweeperNonPositiveIntervalMeansTheDefault(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		RunSweeper(ctx, 0, func(context.Context, time.Time) (int, error) {
			t.Error("swept at once: a zero interval must mean DefaultSweepInterval, not a busy loop")
			return 0, nil
		}, nil)
	}()
	time.Sleep(50 * time.Millisecond)
	cancel()
	<-done
}
