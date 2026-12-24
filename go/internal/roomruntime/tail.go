package roomruntime

import (
	"context"
	"time"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
)

// Tail streams a room's committed events to send in strict room_seq order, gap-free, starting just
// after fromSeq: it replays history from the durable log and then continues live. It blocks until
// send returns an error or ctx is cancelled. This is the owner side of the gateway's Subscribe RPC
// — one call serves both resume catch-up and the live tail.
//
// The fan-out bus is used ONLY as a wakeup signal; the events themselves are always read from the
// log (the ordered source of truth). So the stream is inherently immune to fan-out reordering (the
// owner publishes outside the commit lock, so concurrent commits can fan out 6 before 5) and to a
// dropped or duplicated delivery — at worst a spurious wakeup costs one extra, empty log read. This
// is simpler than forwarding fan-out events and repairing their order, with the same guarantee.
//
// Ownership is confirmed once at the start: a non-owner returns ErrNotOwner so the caller (gateway)
// prefers the real owner, which has the live fan-out for low-latency delivery. The stream then runs
// without holding the room lock, and tolerates a mid-stream re-home: because the log is shared, a
// poll tick (tailPoll) re-reads it every interval even when no fan-out wake arrives — so if the room
// moves to another node (whose commits fire ITS fan-out, not ours), this reader still picks up the
// new owner's writes within one interval instead of freezing. That matters for the watcher-heavy
// shape (one presenter, many readers): watchers never commit, so there is no commit-path failover to
// rely on, and the old owner can keep serving a quiet tail it's no longer woken for. The shared Redis
// fan-out will later deliver cross-node wakes directly, but the poll stays the floor beneath it —
// re-reading the bus-independent log is what keeps reads correct even if Redis itself is down.
//
// (A fromSeq below the log floor — once compaction exists — will return a "too old" signal so the
// caller can fall back to a snapshot. No floor exists yet, so every fromSeq is replayable today.)
func (r *Runtime) Tail(
	ctx context.Context, roomID string, fromSeq uint64, send func(*aetherv1.Event) error, opts ...TailOption,
) error {
	var cfg tailConfig
	for _, o := range opts {
		o(&cfg)
	}

	r.mu.Lock()
	err := r.acquire(ctx, roomID)
	r.mu.Unlock()
	if err != nil {
		return err
	}

	// Subscribe BEFORE the first read so no commit slips through the replay→live seam. The handler
	// only signals "something changed" into a coalescing one-slot channel; the events are read from
	// the log below.
	wake := make(chan struct{}, 1)
	sub := r.fanout.Subscribe(roomID, func(*aetherv1.Event) {
		select {
		case wake <- struct{}{}:
		default: // a wake is already pending — coalesce
		}
	})
	defer sub.Cancel()

	// Held and subscribed: nothing committed from here on can be missed, so this is the moment the
	// subscription is real. Before the first read, so a caller hears it even for a room with no
	// events to replay and none arriving.
	if cfg.ready != nil {
		if err := cfg.ready(); err != nil {
			return err
		}
	}

	// A poll tick re-reads the log even with no wake, bounding read staleness if this node isn't
	// the one being woken (a re-home moved commits to another node's fan-out).
	ticker := time.NewTicker(r.tailPoll)
	defer ticker.Stop()

	next := fromSeq + 1 // the next room_seq we owe the caller
	for {
		events, err := r.log.Read(ctx, roomID, next-1) // events with room_seq > next-1
		if err != nil {
			return err
		}
		for _, ev := range events {
			if err := send(ev); err != nil {
				return err
			}
			next = ev.GetRoomSeq() + 1
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-wake:
			// A commit on this node fired its fan-out — read everything new, and push the poll out:
			// the backstop should only fire after tailPoll of actual silence, so a healthy
			// (wake-fed) stream does ~zero empty log reads. Only this goroutine touches the ticker.
			ticker.Reset(r.tailPoll)
		case <-ticker.C:
			// poll fallback — pick up another node's writes (after a re-home) or any missed wake
		}
	}
}

// TailOption configures one Tail call.
type TailOption func(*tailConfig)

type tailConfig struct {
	ready func() error
}

// WithTailReady has Tail call ready exactly once, after it has acquired the room and subscribed to
// its wake-ups and before it reads or sends any event — the point from which every commit reaches
// the stream. A refused Tail (not the owner, or acquire failed) never calls it. An error from ready
// ends Tail with that error.
//
// It exists because the caller cannot otherwise tell "serving" from "about to refuse": the gateway
// RPC (Subscribe) is a server stream, whose refusal only surfaces on the first Receive, and a quiet
// room may send nothing for minutes.
func WithTailReady(ready func() error) TailOption {
	return func(c *tailConfig) { c.ready = ready }
}
