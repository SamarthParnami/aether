package node

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/SamarthParnami/aether/go/internal/membership"
)

// heartbeater keeps this node's membership row live: one Heartbeat immediately, then one per
// interval, each bounded by the interval so a slow store cannot stack them up.
//
// stop is synchronous — it returns only once no Heartbeat is in flight or will ever be sent again.
// The drain depends on that: a Deregister followed by a heartbeat that was already on the wire
// revives the node in the registry (membership.Memory does so deliberately, so an aborted drain
// needs no operator), and the drain silently un-drains while the process exits.
type heartbeater struct {
	reg      membership.Registry
	self     membership.Node
	interval time.Duration
	ttl      time.Duration
	now      func() time.Time
	log      *slog.Logger
	m        *metrics

	stopOnce sync.Once
	quit     chan struct{}
	done     chan struct{}
}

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

func (h *heartbeater) run() {
	defer close(h.done)
	// The beat's context is cancelled by stop, so a beat stuck on a slow store does not hold the
	// drain hostage for a whole interval.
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
		bctx, bcancel := context.WithTimeout(ctx, h.interval)
		err := h.reg.Heartbeat(bctx, h.self, h.now(), h.ttl)
		bcancel()
		switch {
		case err == nil:
			h.m.heartbeats.Add(1)
			if failing {
				h.log.Info("membership heartbeat recovered")
				failing = false
			}
		case ctx.Err() != nil:
			return // stopped mid-beat
		default:
			h.m.heartbeatErrors.Add(1)
			// Log the transition, not every failure: a store outage would otherwise log once per
			// interval per node. The counter carries the rate.
			if !failing {
				h.log.Warn("membership heartbeat failing; this node will drop out of fleet views when its row expires",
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

// stop ends the loop and waits until no heartbeat is in flight. Idempotent.
func (h *heartbeater) stop() {
	h.stopOnce.Do(func() { close(h.quit) })
	<-h.done
}
