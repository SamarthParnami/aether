package node

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/SamarthParnami/aether/go/internal/membership"
)

// heartbeater owns this node's membership registration for as long as the node serves:
//
//   - Register once at start, which returns the registration EPOCH every later call names;
//   - Heartbeat that epoch every interval, each call bounded by the interval so a slow store cannot
//     stack them up;
//   - when the registry answers ErrNotRegistered — the row LAPSED (a store blip longer than the TTL,
//     or this process froze past it) or was reaped — Register again at once, for a new epoch.
//
// The re-Register is what brings a healthy node back after a long store blip without a restart;
// without it, every node would drop out of placement for good the first time the store was down
// for longer than the membership TTL. It never happens once stop has been called: a draining node
// stays out (membership.Registry: "a heartbeat loop that gets ErrNotRegistered must STOP ... if it is
// draining it stays out").
//
// stop cancels the call in flight and waits for it — bounded, because a registry that ignores its
// context (a wedged store client) must not hold the drain hostage. A Register that outlives that wait
// and returns later Deregisters its own new epoch before the loop exits, so a late registration
// cannot put a draining node back into the fleet.
type heartbeater struct {
	reg      membership.Registry
	self     membership.Node
	interval time.Duration
	ttl      time.Duration
	now      func() time.Time
	log      *slog.Logger
	m        *metrics

	mu    sync.Mutex
	epoch uint64 // the live registration epoch; 0 = not registered

	stopOnce sync.Once
	quit     chan struct{}
	done     chan struct{}
}

// errHeartbeatStuck is stop's error when the call in flight did not return within the bound.
var errHeartbeatStuck = errors.New("a membership call did not return in time; the drain continues without it")

// errStopping ends a call that was not made, or was undone, because stop had been called.
var errStopping = errors.New("membership loop stopping")

func startHeartbeat(
	reg membership.Registry, self membership.Node, interval, ttl time.Duration,
	now func() time.Time, log *slog.Logger, m *metrics,
) *heartbeater {
	h := &heartbeater{
		reg: reg, self: self, interval: interval, ttl: ttl, now: now, log: log, m: m,
		quit: make(chan struct{}), done: make(chan struct{}),
	}
	go h.run()
	return h
}

func (h *heartbeater) stopping() bool {
	select {
	case <-h.quit:
		return true
	default:
		return false
	}
}

func (h *heartbeater) run() {
	defer close(h.done)
	// Every call's context is cancelled by stop, so a call stuck on a slow store ends with the loop.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		select {
		case <-h.quit:
			cancel()
		case <-ctx.Done():
		}
	}()

	ticker := time.NewTicker(h.interval)
	defer ticker.Stop()
	failing := false
	for {
		var err error
		if h.currentEpoch() == 0 {
			err = h.register(ctx)
		} else {
			err = h.beat(ctx)
		}
		switch {
		case err == nil:
			if failing {
				h.log.Info("membership heartbeat recovered", "epoch", h.currentEpoch())
				failing = false
			}
		case h.stopping():
			return
		case errors.Is(err, membership.ErrNotRegistered):
			// Lapsed or reaped while we could not reach the store (or while frozen). Rejoin now
			// rather than a tick from now: every interval out of the view is placement lost.
			h.log.Warn("membership registration lapsed; registering again", "err", err)
			h.setEpoch(0)
			continue
		default:
			h.m.heartbeatErrors.Add(1)
			// Log the transition, not every failure: a store outage would otherwise log once per
			// interval per node. The counter carries the rate.
			if !failing {
				h.log.Warn("membership heartbeat failing; this node drops out of fleet views when its registration lapses",
					"err", err, "ttl", h.ttl)
				failing = true
			}
		}
		select {
		case <-h.quit:
			return
		case <-ticker.C:
		}
	}
}

func (h *heartbeater) register(ctx context.Context) error {
	// No "already stopping?" check first: stop can land at any point during the call anyway, so
	// the check after it is the one that keeps a late registration from surviving the drain.
	cctx, cancel := context.WithTimeout(ctx, h.interval)
	epoch, err := h.reg.Register(cctx, h.self, h.now(), h.ttl)
	cancel()
	if err != nil {
		return fmt.Errorf("register: %w", err)
	}
	if h.stopping() {
		// stop may have given up waiting for this call, and the drain gone on without it: undo it,
		// or the draining node sits in every view until the new registration lapses.
		dctx, dcancel := context.WithTimeout(context.Background(), h.interval)
		defer dcancel()
		switch derr := h.reg.Deregister(dctx, h.self.ID, epoch, h.now()); {
		case errors.Is(derr, membership.ErrNotRegistered):
			// A newer epoch is current: the drain's own Register-then-Deregister superseded this one.
			h.log.Info("a registration that landed during the drain was already superseded", "epoch", epoch)
		case derr != nil:
			h.log.Warn("could not deregister a registration that landed during the drain", "epoch", epoch, "err", derr)
		}
		return errStopping
	}
	h.setEpoch(epoch)
	h.m.registrations.Add(1)
	h.m.heartbeats.Add(1)
	h.log.Info("membership registered", "epoch", epoch, "addr", h.self.Addr)
	return nil
}

func (h *heartbeater) beat(ctx context.Context) error {
	cctx, cancel := context.WithTimeout(ctx, h.interval)
	defer cancel()
	if err := h.reg.Heartbeat(cctx, h.self.ID, h.currentEpoch(), h.now(), h.ttl); err != nil {
		return fmt.Errorf("heartbeat: %w", err)
	}
	h.m.heartbeats.Add(1)
	return nil
}

func (h *heartbeater) currentEpoch() uint64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.epoch
}

func (h *heartbeater) setEpoch(e uint64) {
	h.mu.Lock()
	h.epoch = e
	h.mu.Unlock()
}

// stop ends the loop: no Register or Heartbeat starts after it is called, and the one in flight is
// cancelled and waited for until ctx ends. It returns the epoch to Deregister (0 if the node holds
// no live registration) and errHeartbeatStuck if the call in flight outlived ctx. Idempotent.
func (h *heartbeater) stop(ctx context.Context) (uint64, error) {
	h.stopOnce.Do(func() { close(h.quit) })
	select {
	case <-h.done:
		return h.currentEpoch(), nil
	case <-ctx.Done():
		return h.currentEpoch(), errHeartbeatStuck
	}
}
