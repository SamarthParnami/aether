package node

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"sync/atomic"
	"syscall"
	"time"
)

// Drain step names, in order. Exported through the step log so tests and operators read the same
// vocabulary.
const (
	stepNotReady      = "readyz-false"
	stepStopHeartbeat = "stop-heartbeat"
	stepDeregister    = "deregister"
	stepViewWait      = "wait-view-refresh"
	stepSetDraining   = "set-draining"
	stepCloseClients  = "close-clients"
	stepStopRPC       = "stop-rpc"
	stepReleaseLeases = "release-leases"
)

// ErrDrainTimeout is returned by Drain when AETHER_DRAIN_TIMEOUT ran out before every step finished.
var ErrDrainTimeout = errors.New("drain: timed out")

// drainPlan is the drain as data: one function per step, so the order is a single readable sequence
// and a test can substitute recording fakes for any step.
type drainPlan struct {
	setNotReady    func()
	stopHeartbeat  func(context.Context) error
	deregister     func(context.Context) error
	storeBound     time.Duration // cap on each of stop-heartbeat and deregister (0 = only the budget)
	viewWait       time.Duration
	setDraining    func()
	closeClients   func(ctx context.Context, spread time.Duration) error
	spread         time.Duration
	stopRPC        func(context.Context) error
	releaseLeases  func(context.Context) error
	sleep          func(context.Context, time.Duration) error
	leaseReserve   time.Duration // tail of the budget kept back for stop-rpc + release-leases
	onStepComplete func(step string, err error)
}

// runDrain executes the drain in its one correct order (NODE-CONTRACT.md, 01-design-backbone §6.5):
//
//  1. readyz=false — the load balancer stops sending new client connections at once. First, so no
//     store call below can delay it (a slow Deregister used to hold /readyz at 200);
//  2. stop the membership loop — cancel the Heartbeat or Register in flight and wait for it, so
//     nothing lands after step 3 (a late Register would put the node back in the fleet);
//  3. Deregister the registration's epoch — peers' next view refresh stops ranking this node for
//     new rooms. If that epoch was superseded by this node's own late Register, drain the epoch the
//     refusal names; never Register (see deregisterOwn). Steps 2 and 3 are each capped at storeBound and abandoned rather than waited out,
//     so a wedged registry costs at most that, never the view wait or the close spread;
//  4. wait out every gateway's fleet view (Config.viewWait: gateway.ViewMaxAge plus one refresh,
//     4 × AETHER_VIEW_REFRESH) — a gateway places on its last good view for up to ViewMaxAge after
//     reading it, so only then has none of them a view that still ranks this node;
//  5. SetDraining — a new room that still reaches this node is refused (ErrDraining, which the
//     owner RPC maps to RESOURCE_EXHAUSTED) and is not placed here; rooms already owned keep being
//     served. What the gateway does with the refusal is the gateway's business (#92);
//  6. refuse new WebSockets and close the existing ones gradually, so clients resume elsewhere as a
//     trickle rather than a herd;
//  7. stop the RPC server, which ends the owner streams other gateways hold to this node;
//  8. Runtime.Shutdown — release every lease so survivors claim at once instead of after the TTL.
//     Shutdown stops at ctx by itself and says which rooms it could not release. If the lease store
//     ignores ctx it does not: then it is abandoned abandonGrace after the deadline, rather than
//     hanging past AETHER_DRAIN_TIMEOUT. Either way the drain returns ErrDrainTimeout.
//
// Steps 1–6 run under a context that ends leaseReserve before ctx does, and step 7 under one that
// ends half of it before, so a stuck client close, a wedged RPC connection or a slow store can never
// eat the time step 8 needs: a drain that runs out of budget still releases its leases. Every step runs even when an earlier one failed — a failed Deregister only
// means peers drop this node on its membership TTL instead — and the failures are joined.
//
// Shutdown is called exactly once. A retried Shutdown can report success while a lease is still
// held (rooms are dropped locally on the first attempt), so a failure is reported, never retried.
func runDrain(ctx context.Context, p drainPlan, log *slog.Logger) error {
	early, rpc := ctx, ctx
	if deadline, ok := ctx.Deadline(); ok && p.leaseReserve > 0 {
		var cancelEarly, cancelRPC context.CancelFunc
		early, cancelEarly = context.WithDeadline(ctx, deadline.Add(-p.leaseReserve))
		defer cancelEarly()
		rpc, cancelRPC = context.WithDeadline(ctx, deadline.Add(-p.leaseReserve/2))
		defer cancelRPC()
	}

	var errs []error
	step := func(name string, err error) {
		if err != nil {
			log.Warn("drain step failed", "step", name, "err", err)
			errs = append(errs, fmt.Errorf("%s: %w", name, err))
		} else {
			log.Info("drain step done", "step", name)
		}
		if p.onStepComplete != nil {
			p.onStepComplete(name, err)
		}
	}

	p.setNotReady()
	step(stepNotReady, nil)
	step(stepStopHeartbeat, callBounded(early, p.storeBound, p.stopHeartbeat))
	step(stepDeregister, callBounded(early, p.storeBound, p.deregister))
	step(stepViewWait, p.sleep(early, p.viewWait))
	p.setDraining()
	step(stepSetDraining, nil)
	step(stepCloseClients, p.closeClients(early, p.spread))
	step(stepStopRPC, p.stopRPC(rpc))
	step(stepReleaseLeases, callBounded(ctx, 0, p.releaseLeases))

	err := errors.Join(errs...)
	if ctx.Err() != nil {
		err = errors.Join(ErrDrainTimeout, err)
	}
	return err
}

// Drain gracefully stops the node (see runDrain for the order). Pass a FRESH context bounded by the
// drain budget — never the signal context, which is already cancelled by the time a signal arrives
// and would fail every lease release (PR #51's "cancelled-Shutdown trap"). Run does this for you.
//
// Idempotent: later calls wait for and return the first drain's result.
func (n *Node) Drain(ctx context.Context) error {
	n.drainOnce.Do(func() {
		n.log.Info("drain started", "budget", remaining(ctx))
		n.m.draining.Store(true)
		n.drainErr = runDrain(ctx, n.plan(), n.log)
		n.finish()
		if n.drainErr != nil {
			n.log.Error("drain finished with errors", "err", n.drainErr)
		} else {
			n.log.Info("drain complete")
		}
	})
	return n.drainErr
}

func (n *Node) plan() drainPlan {
	var epoch atomic.Uint64 // the registration stop-heartbeat leaves for deregister to drain
	return drainPlan{
		setNotReady: func() { n.m.ready.Store(false) },
		stopHeartbeat: func(ctx context.Context) error {
			e, err := n.hb.stop(ctx)
			epoch.Store(e)
			return err
		},
		deregister:    func(ctx context.Context) error { return n.deregister(ctx, epoch.Load()) },
		storeBound:    drainStoreBound,
		viewWait:      n.cfg.viewWait(),
		setDraining:   func() { n.rt.SetDraining(true) },
		closeClients:  n.ws.drain,
		spread:        n.cfg.DrainCloseSpread,
		stopRPC:       n.stopRPC,
		releaseLeases: n.rt.Shutdown,
		sleep:         sleepCtx,
		// Releases are serial round-trips to the store, one per owned room, so the reserve scales
		// with the budget up to a ceiling rather than being a fixed sliver.
		leaseReserve: min(5*time.Second, n.cfg.DrainTimeout/4),
	}
}

// deregister drains this node's registration: epoch is the one the membership loop left, 0 if it
// holds none (every reply lost, or it lapsed). See deregisterOwn for how a superseding
// registration is followed. It never Registers: a Register to "learn the epoch" would, if another
// process held the id, overwrite that process's row and then drain it.
func (n *Node) deregister(ctx context.Context, epoch uint64) error {
	return deregisterOwn(ctx, n.b.Members, n.self, epoch, n.now, n.log)
}

// drainStoreBound caps each membership call in the drain. A healthy store answers in milliseconds;
// past 2s it is down or wedged, and the drain is better off without the call — a missed Deregister
// only means peers drop this node when its registration lapses (one membership TTL) instead.
const drainStoreBound = 2 * time.Second

// callBounded runs fn under ctx capped at d (d <= 0: ctx alone) and returns when fn does or when
// that context ends, whichever is first. A fn that ignores its context keeps running in the
// background; the caller does not wait for it.
func callBounded(ctx context.Context, d time.Duration, fn func(context.Context) error) error {
	if d > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, d)
		defer cancel()
	}
	done := make(chan error, 1)
	go func() { done <- fn(ctx) }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
	}
	if d > 0 {
		return fmt.Errorf("abandoned after %v: %w", d, ctx.Err())
	}
	// A fn that honours its context returns now too, and its error says more than this one.
	if finished, err := waitFor(done, abandonGrace); finished {
		return err
	}
	return fmt.Errorf("abandoned at the deadline: %w", ctx.Err())
}

// abandonGrace is how long callBounded gives a call without a cap of its own to answer that ctx has ended.
const abandonGrace = 250 * time.Millisecond

// stopRPC closes the RPC listener and ends every in-flight RPC, in bounded time.
//
// New requests are refused first — including ones arriving on an already-open HTTP/2 connection,
// which Shutdown does not stop — so a gateway re-subscribing during the drain gets UNAVAILABLE
// instead of a stream that opens and immediately ends (which it would report to its clients as a
// spurious LIVE). Unary calls already in flight get a short grace to finish (a Commit cut mid-append
// is safe — the client resubmits and dedup absorbs it — but finishing saves the round trip); streams
// are then ended by cancelling their base context, and after a second short grace the remaining
// connections are closed outright. That last step matters: http.Server.Shutdown polls for idle
// HTTP/2 connections at up to 500ms intervals, so waiting it out costs about a second of a budget the
// lease release needs more.
func (n *Node) stopRPC(ctx context.Context) error {
	n.rpcStopping.Store(true)
	done := make(chan error, 1)
	go func() { done <- n.rpcSrv.Shutdown(ctx) }()
	grace := min(rpcStopGrace, remaining(ctx)/4)
	if finished, err := waitFor(done, grace); finished {
		n.rpcStreamsCancel()
		return err
	}
	n.rpcStreamsCancel()
	if finished, err := waitFor(done, grace); finished {
		return err
	}
	// Every handler's context is cancelled; nothing left is worth waiting for.
	return n.rpcSrv.Close()
}

// rpcStopGrace bounds each of stopRPC's two waits.
const rpcStopGrace = 250 * time.Millisecond

// waitFor reports whether ch delivered within d, and what.
func waitFor(ch <-chan error, d time.Duration) (bool, error) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case err := <-ch:
		return true, err
	case <-t.C:
		return false, nil
	}
}

// refuseWhileStopping fronts the RPC handler with the stop gate (see stopRPC).
func (n *Node) refuseWhileStopping(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if n.rpcStopping.Load() {
			// Connect maps HTTP 503 to CodeUnavailable: the gateway backs off and re-resolves.
			http.Error(w, "node is draining", http.StatusServiceUnavailable)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// finish closes what the drain leaves running: the client HTTP listener (health and metrics stay
// up through the drain so probes and scrapes see it happen), the admin listener and the backends. The
// token address stays up as long: a token is good on every node.
func (n *Node) finish() {
	n.stopPlacement() // the gateway has no client left to place a room for
	n.stopWatching()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	for _, srv := range []*http.Server{n.httpSrv, n.metrics, n.tokens, n.admin} {
		if srv == nil {
			continue
		}
		if err := srv.Shutdown(ctx); err != nil {
			_ = srv.Close()
		}
	}
	if n.b.Close != nil {
		if err := n.b.Close(ctx); err != nil {
			n.log.Warn("closing backends", "err", err)
		}
	}
}

// Run serves until the first SIGTERM/SIGINT on sigs, then drains with a fresh context bounded by
// AETHER_DRAIN_TIMEOUT. It returns the process exit code: 0 for a clean drain; 1 for a drain error
// or timeout, a second signal (the operator insisting), a listener failure, another process found
// serving under this node id, or a drain still running drainHardSlack past its budget.
func Run(n *Node, sigs <-chan os.Signal) int {
	code, insist := 0, sigs
	select {
	case sig := <-sigs:
		n.log.Info("signal received; draining", "signal", sig.String())
	case err := <-n.Failed():
		n.log.Error("node failed; draining", "err", err)
		code, insist = 1, nil // a signal does not cut short a drain the node started itself
	}

	// FRESH context: nothing derived from the signal. See Drain.
	ctx, cancel := context.WithTimeout(context.Background(), n.cfg.DrainTimeout)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- n.Drain(ctx) }()
	hard := time.NewTimer(n.cfg.DrainTimeout + drainHardSlack)
	defer hard.Stop()

	select {
	case err := <-done:
		if err != nil {
			return 1
		}
		return code
	case sig := <-insist:
		n.log.Error("second signal during drain; exiting now", "signal", sig.String())
		return 1
	case <-hard.C:
		n.log.Error("drain still running past its budget; exiting with it unfinished",
			"budget", n.cfg.DrainTimeout, "slack", drainHardSlack)
		return 1
	}
}

// drainHardSlack is how long past AETHER_DRAIN_TIMEOUT Run waits for Drain before it exits 1
// anyway. Every drain step is bounded by the drain's context, but only as far as the code under it
// honours a context: finish() closes the backends after the steps, and a client Close that ignores
// its context would otherwise keep the process up until the kubelet's SIGKILL. The slack covers
// finish()'s own 1s after a drain that used its whole budget. Exiting with work unfinished costs
// what a crash costs: rooms whose leases were not released wait one lease TTL.
const drainHardSlack = 2 * time.Second

// ShutdownSignals are the signals that start a drain.
var ShutdownSignals = []os.Signal{syscall.SIGTERM, os.Interrupt}

func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func remaining(ctx context.Context) time.Duration {
	if d, ok := ctx.Deadline(); ok {
		return time.Until(d).Round(time.Millisecond)
	}
	return 0
}
