package roomruntime

import (
	"context"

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
// prefers the real owner, which has the live fan-out for low-latency delivery. The open stream is
// then registered with the node, and that registration is what keeps the room's lease renewed by
// the background loop (RenewOwned) for as long as anyone is reading — the stream itself never
// touches the coordinator again. The stream then runs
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
	ctx context.Context, roomID string, fromSeq uint64, send func(*aetherv1.Event) error,
) error {
	set, err := r.openStream(ctx, roomID)
	if err != nil {
		return err
	}
	defer r.closeStream(roomID, set)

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
	// the one being woken (a re-home moved commits to another node's fan-out). It runs on the
	// injectable Ticker (WithTicker), so a test can fire it by hand.
	ticker := r.newTicker(r.tailPoll)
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
		case <-set.ended:
			// This node's ownership of the room ended (lost, refused by the log, released, or
			// shutting down): hand the reader back so its gateway re-subscribes at the new owner.
			return termEnded(roomID)
		case <-wake:
			// A commit on this node fired its fan-out — read everything new, and push the poll out:
			// the backstop should only fire after tailPoll of actual silence, so a healthy
			// (wake-fed) stream does ~zero empty log reads. Only this goroutine touches the ticker.
			ticker.Reset(r.tailPoll)
		case <-ticker.C():
			// Poll fallback — pick up another node's writes (after a re-home) or any missed wake.
			//
			// It deliberately does NOT renew or re-acquire the lease. It used to, and three things
			// were wrong with that: acquire CLAIMS, so a reader undid a graceful Release within one
			// interval and a node whose lease had lapsed re-took the room just for having a reader;
			// the renewal ran once per SUBSCRIBER, so a 30-student class meant 30 conditional writes
			// per interval to one lease row; and each took the node-wide lock across a coord round-
			// trip. Renewal is now one coord.Renew per held room per pass, off this path entirely
			// (RenewOwned), driven by the stream registration above.
			//
			// So nothing here can fail on the coordinator: a coord brownout, a drain, a lost lease or
			// a full node cannot cut an established reader. A placement loser's watchers keep reading
			// CORRECTLY, because events come from the shared log and never from fan-out, so the loser
			// converges on the winner's commits within one poll tick (TestTailPollSurvivesReHome).
		}
	}
}
