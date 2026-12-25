package node

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// recordingPlan is a drainPlan whose every step appends its name to a shared log, so a test reads
// the order the drain actually ran in.
type recordingPlan struct {
	mu    sync.Mutex
	calls []string
	ctxOK map[string]bool // whether the step's context was still live when it ran
}

func (r *recordingPlan) record(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, name)
}

// recordCtx also notes whether the step's context was still live when it ran.
func (r *recordingPlan) recordCtx(ctx context.Context, name string) {
	r.record(name)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ctxOK[name] = ctx.Err() == nil
}

func newRecordingPlan() (*recordingPlan, drainPlan) {
	r := &recordingPlan{ctxOK: map[string]bool{}}
	return r, drainPlan{
		setNotReady:   func() { r.record(stepNotReady) },
		stopHeartbeat: func(ctx context.Context) error { r.recordCtx(ctx, stepStopHeartbeat); return nil },
		deregister:    func(ctx context.Context) error { r.recordCtx(ctx, stepDeregister); return nil },
		storeBound:    time.Second,
		viewWait:      4 * time.Second,
		sleep: func(ctx context.Context, _ time.Duration) error {
			r.recordCtx(ctx, stepViewWait)
			return nil
		},
		setDraining: func() { r.record(stepSetDraining) },
		closeClients: func(ctx context.Context, _ time.Duration) error {
			r.recordCtx(ctx, stepCloseClients)
			return nil
		},
		spread:        time.Second,
		stopRPC:       func(ctx context.Context) error { r.recordCtx(ctx, stepStopRPC); return nil },
		releaseLeases: func(ctx context.Context) error { r.recordCtx(ctx, stepReleaseLeases); return nil },
	}
}

var drainOrder = []string{
	stepNotReady, stepStopHeartbeat, stepDeregister, stepViewWait, stepSetDraining,
	stepCloseClients, stepStopRPC, stepReleaseLeases,
}

// The drain runs its steps in the one documented order. Each adjacent pair is load-bearing — see
// runDrain — so the assertion is the whole sequence, not a few landmarks.
func TestDrainOrder(t *testing.T) {
	rec, plan := newRecordingPlan()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := runDrain(ctx, plan, testLogger(t)); err != nil {
		t.Fatalf("runDrain: %v", err)
	}
	if !slices.Equal(rec.calls, drainOrder) {
		t.Fatalf("drain order:\n got %v\nwant %v", rec.calls, drainOrder)
	}
	for step, live := range rec.ctxOK {
		if !live {
			t.Errorf("%s ran with an already-dead context", step)
		}
	}
}

// A failing step does not abort the drain: a Deregister that cannot reach the store, or a client
// close that overran, must still be followed by releasing the leases — skipping that is the costly
// failure (every room unroutable for a TTL). The failures are all reported.
func TestDrainRunsEveryStepDespiteFailures(t *testing.T) {
	rec, plan := newRecordingPlan()
	errDereg, errClose, errRelease := errors.New("store down"), errors.New("stuck socket"), errors.New("release failed")
	plan.deregister = func(context.Context) error { rec.record(stepDeregister); return errDereg }
	plan.closeClients = func(context.Context, time.Duration) error { rec.record(stepCloseClients); return errClose }
	plan.releaseLeases = func(context.Context) error { rec.record(stepReleaseLeases); return errRelease }

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err := runDrain(ctx, plan, testLogger(t))
	if !slices.Equal(rec.calls, drainOrder) {
		t.Fatalf("drain order with failures:\n got %v\nwant %v", rec.calls, drainOrder)
	}
	for _, want := range []error{errDereg, errClose, errRelease} {
		if !errors.Is(err, want) {
			t.Errorf("drain error %v does not carry %v", err, want)
		}
	}
	if errors.Is(err, ErrDrainTimeout) {
		t.Errorf("failures within budget reported as a timeout: %v", err)
	}
}

// When the early steps eat the whole budget, the reserved tail still gives the lease release a live
// context. Without the reserve a wedged client close would leave every lease to lapse on its TTL.
//
// In a synctest bubble: the budget, the early deadline and the reserve run on the bubble's clock,
// which moves only when every goroutine in it is blocked. On real time a loaded machine that
// stalled the drain goroutine for the 150ms between the early and stop-rpc deadlines failed this
// test (once, under -race at load ≈ 63) with nothing wrong in the drain.
func TestDrainReservesBudgetForLeaseRelease(t *testing.T) {
	synctest.Test(t, testDrainReservesBudgetForLeaseRelease)
}

func testDrainReservesBudgetForLeaseRelease(t *testing.T) {
	rec, plan := newRecordingPlan()
	plan.leaseReserve = 300 * time.Millisecond
	plan.sleep = sleepCtx
	plan.viewWait = time.Hour // a view wait that would blow the budget on its own
	plan.closeClients = func(ctx context.Context, _ time.Duration) error {
		rec.recordCtx(ctx, stepCloseClients)
		<-ctx.Done() // a client close that never finishes on its own
		return ctx.Err()
	}

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := runDrain(ctx, plan, testLogger(t))
	if took := time.Since(start); took > 2*time.Second {
		t.Fatalf("drain took %v; the early-phase deadline did not bound it", took)
	}
	if !rec.ctxOK[stepReleaseLeases] {
		t.Fatal("release-leases ran with a dead context: the reserve did not protect it")
	}
	if !rec.ctxOK[stepStopRPC] {
		t.Fatal("stop-rpc ran with a dead context: the reserve did not protect it")
	}
	if err == nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("drain err = %v, want the early-phase deadline reported", err)
	}
}

// Running out of the whole budget is a timeout, and Run turns it into a non-zero exit.
func TestDrainReportsTimeout(t *testing.T) {
	_, plan := newRecordingPlan()
	plan.releaseLeases = func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := runDrain(ctx, plan, testLogger(t)); !errors.Is(err, ErrDrainTimeout) {
		t.Fatalf("err = %v, want ErrDrainTimeout", err)
	}
}

// drainWithin runs runDrain in a goroutine and reports its error, or finished=false if it is still
// running after d (the goroutine is left behind: a wedged step never returns).
func drainWithin(ctx context.Context, p drainPlan, log *slog.Logger, d time.Duration) (finished bool, err error) {
	done := make(chan error, 1)
	go func() { done <- runDrain(ctx, p, log) }()
	select {
	case err := <-done:
		return true, err
	case <-time.After(d):
		return false, nil
	}
}

// A lease release that never returns — a lease store that ignores its context, or Runtime.Shutdown
// waiting on the runtime lock behind a wedged log Append — is abandoned at the drain's deadline:
// the drain returns ErrDrainTimeout with the release reported, instead of hanging past
// AETHER_DRAIN_TIMEOUT. In a synctest bubble, so the budget is not wall-clock (see
// TestDrainReservesBudgetForLeaseRelease): the wedged release is durably blocked, and the bubble's
// clock jumps to each deadline.
func TestDrainAbandonsAWedgedLeaseRelease(t *testing.T) {
	synctest.Test(t, testDrainAbandonsAWedgedLeaseRelease)
}

func testDrainAbandonsAWedgedLeaseRelease(t *testing.T) {
	rec, plan := newRecordingPlan()
	wedged, called := make(chan struct{}), make(chan struct{})
	defer close(wedged)
	plan.releaseLeases = func(context.Context) error {
		rec.record(stepReleaseLeases)
		close(called)
		<-wedged
		return nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	ok, err := drainWithin(ctx, plan, testLogger(t), 5*time.Second)
	if !ok {
		t.Fatal("drain still running 5s after its 200ms budget, behind a wedged lease release")
	}
	if !errors.Is(err, ErrDrainTimeout) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want ErrDrainTimeout with the abandoned release", err)
	}
	// The release runs on a goroutine nothing joins; it may not have started when the drain gave
	// up on it. It must have been called, once.
	select {
	case <-called:
	case <-time.After(5 * time.Second):
		t.Fatal("the lease release was never called")
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if !slices.Equal(rec.calls, drainOrder) {
		t.Fatalf("drain order:\n got %v\nwant %v", rec.calls, drainOrder)
	}
}

// SetDraining waits on the runtime lock, which a log Append that ignores its context holds: the
// drain abandons it at the early deadline and still runs every later step, instead of hanging
// past AETHER_DRAIN_TIMEOUT. In a synctest bubble, like TestDrainAbandonsAWedgedLeaseRelease.
func TestDrainAbandonsAWedgedSetDraining(t *testing.T) {
	synctest.Test(t, testDrainAbandonsAWedgedSetDraining)
}

func testDrainAbandonsAWedgedSetDraining(t *testing.T) {
	rec, plan := newRecordingPlan()
	wedged := make(chan struct{})
	defer close(wedged)
	plan.setDraining = func() { rec.record(stepSetDraining); <-wedged }
	// As in the real plan, the tail of the budget is kept for stop-rpc and the release, so the
	// wedge costs the early steps only: the release still runs, with a live context.
	plan.leaseReserve = time.Second

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	ok, err := drainWithin(ctx, plan, testLogger(t), 5*time.Second)
	if !ok {
		t.Fatal("drain still running 5s after its 2s budget, behind a wedged SetDraining")
	}
	if err == nil || !strings.Contains(err.Error(), stepSetDraining) || errors.Is(err, ErrDrainTimeout) {
		t.Fatalf("err = %v, want the abandoned set-draining reported, and no drain timeout", err)
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if !rec.ctxOK[stepReleaseLeases] {
		t.Fatal("release-leases ran with a dead context: the wedge ate the lease reserve")
	}
	if !slices.Equal(rec.calls, drainOrder) {
		t.Fatalf("drain order:\n got %v\nwant %v", rec.calls, drainOrder)
	}
}

// A membership call that never returns — it ignores its context, as a wedged store client can —
// costs the drain at most storeBound per call, never the rest of the sequence.
func TestDrainAbandonsAWedgedMembershipCall(t *testing.T) {
	rec, plan := newRecordingPlan()
	wedged := make(chan struct{})
	defer close(wedged)
	plan.storeBound = 100 * time.Millisecond
	plan.stopHeartbeat = func(context.Context) error { rec.record(stepStopHeartbeat); <-wedged; return nil }
	plan.deregister = func(context.Context) error { rec.record(stepDeregister); <-wedged; return nil }

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	// Liveness only, with a wide margin (the calls are bounded at 100ms each): unbounded, they
	// never return and neither does the drain. The ctx and order checks below are the proof. In a
	// goroutine, so an unbounded call fails here in 5s rather than at the test binary's timeout.
	ok, err := drainWithin(ctx, plan, testLogger(t), 5*time.Second)
	if !ok {
		t.Fatal("drain still running 5s behind two wedged membership calls")
	}
	if !slices.Equal(rec.calls, drainOrder) {
		t.Fatalf("drain order:\n got %v\nwant %v", rec.calls, drainOrder)
	}
	if !rec.ctxOK[stepReleaseLeases] {
		t.Fatal("release-leases ran with a dead context")
	}
	if err == nil || errors.Is(err, ErrDrainTimeout) {
		t.Fatalf("err = %v, want the two abandoned calls reported (and no timeout)", err)
	}
}
