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

	// A poll tick re-reads the log even with no wake, bounding read staleness if this node isn't
	// the one being woken (a re-home moved commits to another node's fan-out). It also RENEWS the
	// lease (see the tick branch below).
	//
	// NOT SIM-DRIVABLE, and this is the one timer in the package that isn't. WithClock injects
	// r.now, which time.NewTicker does not consult, so the DST harness cannot drive this loop —
	// which now matters more than it used to, because the renewal below decides whether a room held
	// only by readers keeps its lease. Every test of that has to sleep through real intervals, and
	// sleep-based timing tests go intermittent on a loaded box, where the natural response is to
	// raise the sleep rather than to notice the seam is missing.
	//
	// Deliberately not fixed here: the queued per-room renewal loop moves renewal OFF this tick
	// entirely, so the timer that needs to be injectable is that loop's, not this one. Doing it now
	// would build the seam around a caller about to move.
	//
	// When it does land, the seam must NOT be func(time.Duration) *time.Ticker. A fake has to
	// construct &time.Ticker{C: ch}, i.e. outside NewTicker, and on go1.26 that accepts Stop but
	// PANICS on Reset ("time: Reset called on uninitialized Ticker") — which this loop calls on
	// every fan-out wake, just below. So such a fake survives construction and teardown and then
	// dies on the first commit into the room, which is worse than having no seam. Pass a channel
	// plus a stop func instead.
	//
	// Note how narrow the failing case is, because it is what makes it hard to attribute: the wake
	// comes from THIS node's fan-out, so the panic needs a room committed to HERE. A room being read
	// here while it is written on another node never wakes, never calls Reset, and never fails — so
	// a re-homed room would survive such a fake entirely, and it would only surface once writes came
	// home.
	ticker := time.NewTicker(r.tailPoll)
	defer ticker.Stop()

	next := fromSeq + 1 // the next room_seq we owe the caller
	ready := cfg.ready  // fired once, then nil
	for {
		events, err := r.log.Read(ctx, roomID, next-1) // events with room_seq > next-1
		if err != nil {
			return err
		}
		// Held, subscribed, and read from fromSeq: from here this stream can serve every event, so
		// this — not the subscribe above — is the moment it is real. After the first SUCCESSFUL
		// read, because an owner that holds the lease but cannot read its log (a throttled store)
		// would otherwise confirm and then end the stream on every attempt. Before this read's
		// events are sent, and an empty read counts, so a quiet room still confirms at once.
		if ready != nil {
			if err := ready(); err != nil {
				return err
			}
			ready = nil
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
			// Poll fallback — pick up another node's writes (after a re-home) or any missed wake —
			// and RENEW, because reading is serving too.
			//
			// Ownership is claim-on-serve and only the write paths were serving, so a room with
			// readers and no writers — a class where everyone is subscribed and nobody is
			// committing — lost its lease after one TTL while this node went on streaming it.
			// Lease liveness and "is this node serving the room" had drifted apart, which is what
			// made WithMaxRooms under-count: rooms held and streamed, but invisible to a gate that
			// counts live leases.
			//
			// This is why tailPoll must stay comfortably under the lease TTL — the renewal interval
			// IS the poll interval, so a poll longer than the TTL lets an actively-read room lapse
			// between ticks and be re-admitted through the capacity gate.
			//
			// The renewal is BEST-EFFORT and never fatal to the stream. Every failure mode is a
			// reason to keep serving, not to stop:
			//
			//   - ErrNotOwner: a placement loser's watchers keep reading CORRECTLY, because Tail
			//     reads events from the shared log and never from fan-out, so the loser converges
			//     on the winner's commits within one poll tick. TestTailPollSurvivesReHome pins
			//     exactly that. (There is an argument for the opposite — a per-tick ownership check
			//     that stops a loser serving a lagging read path — but it would reverse a tested
			//     guarantee, so it wants deciding on its own, not as a side effect of a capacity
			//     fix. See Runtime.Shutdown, where the same tension is recorded.)
			//   - ErrCoordUnavailable: not knowing whether we still hold the lease is not evidence
			//     that we do not, exactly as acquire itself refuses to render an unanswered claim as
			//     ErrNotOwner. Returning here would let a store blip shorter than one poll interval
			//     disconnect every reader on the node at once — ambiguity must freeze, not drop.
			//   - ErrDraining / ErrAtCapacity: these gate ADMISSION. Letting them reach an
			//     established stream is precisely the "cut every live session the instant preStop
			//     fired" that gating admission-only exists to prevent.
			//
			// So the tick renews when it can and is silent when it cannot. Reads stay correct
			// regardless, because they come from the shared log rather than from ownership.
			//
			// TODO(observability): a renewal that never succeeds — coord down, or the room
			// permanently refused — silently returns this node to under-counting its own capacity,
			// which is the defect this renewal was added to fix, with no signal. The package has no
			// logger or metrics yet, so there is nowhere to put it; when observability lands this
			// wants a counter. Membership had the same shape of problem — a View that could not
			// tell "no rows" from "rows, all expired" — and now returns ErrFleetExpired for the
			// second; this wants the equivalent signal, since its only symptom is otherwise a
			// graph that stopped moving.
			//
			// RENEW, never TAKE. acquire claims, and a claim takes any room that is free or whose
			// lease lapsed — so an unguarded tick would let this node's own reader undo a Release
			// within one poll (the survivor that was promised the room loses it again), and let a
			// node whose lease lapsed seize the room back from whoever re-homed it, merely because
			// it still had a reader. Only a room this node still holds is renewed.
			r.mu.Lock()
			if r.holdsLocked(roomID, r.now()) {
				_ = r.acquire(ctx, roomID)
			}
			r.mu.Unlock()
		}
	}
}

// TailOption configures one Tail call.
type TailOption func(*tailConfig)

type tailConfig struct {
	ready func() error
}

// WithTailReady has Tail call ready exactly once, when the room is held, subscribed, and read from
// fromSeq: after it has acquired the room, subscribed to its wake-ups and completed its first
// successful log read, and before it sends any event — the point from which every commit reaches
// the stream. A refused Tail (not the owner, or acquire failed) never calls it, and neither does one
// whose first log read fails. An error from ready ends Tail with that error.
//
// It exists because the caller cannot otherwise tell "serving" from "about to refuse": the gateway
// RPC (Subscribe) is a server stream, whose refusal only surfaces on the first Receive, and a quiet
// room may send nothing for minutes.
func WithTailReady(ready func() error) TailOption {
	return func(c *tailConfig) { c.ready = ready }
}
