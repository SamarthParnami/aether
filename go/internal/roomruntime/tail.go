package roomruntime

import (
	"context"
	"errors"
	"fmt"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/logstore"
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
// If the room's log starts over (it expired while it was open), Tail returns logstore.ErrCursorAhead, at
// the start or later on: the cursor is of a log that is gone, and the caller has to start from a snapshot.
// It returns logstore.ErrTooOld for the same if the events after the cursor are no longer kept: the log is
// compacted below its snapshots, and the cursor, or a reader that has fallen that far behind, is older.
func (r *Runtime) Tail(
	ctx context.Context, roomID string, fromSeq uint64, send func(*aetherv1.Event) error, opts ...TailOption,
) error {
	var cfg tailConfig
	for _, o := range opts {
		o(&cfg)
	}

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
	ready := cfg.ready  // fired once, then nil
	read := false       // whether the log has been read from this stream's cursor once
	for {
		events, err := r.log.Read(ctx, roomID, next-1) // events with room_seq > next-1
		if err != nil {
			if errors.Is(err, logstore.ErrCursorAhead) && read {
				// The log had this cursor when this stream last read. (In a first read it is only what
				// some client says, and proves nothing about the room.) If the stream's set is no longer
				// the room's, it has been ended already, and the streams there now are of the new log.
				r.mu.Lock()
				if r.active[roomID] == set {
					r.noteStartedOverLocked(roomID, next-1, 0)
				}
				r.mu.Unlock()
			}
			return err
		}
		// From here a log shorter than this ends the stream (ensureRoom), so it comes before ready.
		set.gave(next - 1 + uint64(len(events))) // a Read has no gaps
		if !read && fromSeq > 0 && cfg.mark != nil {
			// A start-over before this stream was opened did not end it. This node notes one before it writes
			// to the new log, so if this read has anything of that in it, the note is there by now.
			if mark := r.LogMark(roomID); mark != 0 && mark != *cfg.mark {
				return fmt.Errorf("room %q started over after the cursor %d was given out: %w", roomID, fromSeq, logstore.ErrCursorAhead)
			}
		}
		read = true
		select {
		case <-set.ended:
			// Before anything read is passed on: if the room started over, this read may be of the new
			// log, and the cursor is of the old one.
			return set.why
		default:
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
		case <-set.ended:
			// This node's ownership of the room ended (lost, refused by the log, released, or
			// shutting down): hand the reader back so its gateway re-subscribes at the new owner.
			return set.why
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
			// per interval to one lease row; and each held a lock across a coord round-trip. Renewal is now one coord.Renew per held room per pass, off this path entirely
			// (RenewOwned), driven by the stream registration above.
			//
			// So nothing on this path calls the coordinator, and a drain or a full node cannot cut an
			// established reader here. What ends a stream is the renewal pass, through set.ended
			// above, once this node's ownership has ended: the lease lost or refused by the log, or
			// a confirmed lease that ran out during a coord brownout
			// (TestRenewErrorKeepsServingUntilTheConfirmedLeaseRunsOut).
			// Until then a placement loser's watchers keep reading CORRECTLY, because events come
			// from the shared log and never from fan-out, so the loser converges on the winner's
			// commits within one poll tick (TestTailPollSurvivesReHome).
		}
	}
}

// TailOption configures one Tail call.
type TailOption func(*tailConfig)

type tailConfig struct {
	ready func() error
	mark  *uint64
}

// WithLogMark has Tail end with logstore.ErrCursorAhead if this node has seen the room start over since it gave
// out that LogMark: the cursor is then of the log before, however far the new one has got. Nil changes nothing.
func WithLogMark(mark *uint64) TailOption {
	return func(c *tailConfig) { c.mark = mark }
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
