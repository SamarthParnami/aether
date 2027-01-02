package roomruntime

import (
	"context"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/presence"
)

// ephemeralTailBuffer bounds the per-subscriber backlog TailEphemeral holds between the broadcaster
// and the (possibly slow) stream send. It absorbs a normal burst; on overflow the ephemeral is
// DROPPED rather than queued — the tier is lossy by design, and dropping is what keeps a slow
// subscriber from ever blocking the broadcaster (the fan-out bus invokes handlers synchronously).
const ephemeralTailBuffer = 64

// Broadcast fans an ephemeral message (cursor, presence, "typing…", reaction) to the room's
// current ephemeral subscribers. It is the owner side of the gateway's Broadcast RPC and the
// publish half of the best-effort tier: lossy, unordered, no ack, never persisted.
//
// Ownership is confirmed (claim-on-serve) exactly like a durable write, for one reason: the
// ephemeral bus is the owner's, so a broadcast must publish on the node whose TailEphemeral
// subscribers actually are — otherwise it would fan into a node nobody is listening on. A
// non-owner returns ErrNotOwner so the gateway re-resolves to the real owner.
//
// This is the hottest path on a node (every cursor move and presence ping), which is why acquire
// answers from memory while the held lease has more than TTL/2 left: a Claim per broadcast was one
// conditional store write per cursor message, the largest line in the running cost (docs/09-cost.md).
//
// The LOG FENCE runs here too. A new term is served only once its fence has landed (acquire,
// fence), and Broadcast and TailEphemeral are no exception. Invariant 6 keeps ephemeral DATA
// off the log: nothing ephemeral is ever appended to it or read from it. The fence is ownership
// bookkeeping, not data. It is one conditional log write per ownership TERM (a takeover), never per
// message, so cursor and presence traffic costs no log writes. Skipping it for ephemeral-only access
// was weighed and not taken (#118):
//   - Gain: one narrow case. A term that starts while the log store is down could relay cursors
//     before it could commit. Such a room cannot commit, join or tail either, so the class is
//     degraded anyway.
//   - Loss: the fence is also what tells a node holding a token below the log's epoch to stop and
//     hand the lease back (deposed). Without it, a node on a refused term would keep relaying
//     the room's ephemerals, and the directory would keep naming it, until a durable request
//     happened to reach it.
//   - "Nothing is served before the fence" stays one rule on one path, so one test checks it for
//     every entry point (TestNothingIsServedUntilTheTermsFenceLands covers Broadcast).
//
// The price: while the log store is down, a room that changes hands carries no ephemerals until
// the log answers.
//
// Somebody who was removed is refused (FromParticipant), from memory too. Only the first broadcast that says who
// it is from may find no copy of the room, and then has the log read, as the next Join would.
func (r *Runtime) Broadcast(
	ctx context.Context, roomID, originClientID string, body *aetherv1.EphemeralBody, opts ...CommitOption,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var from commitOptions
	for _, opt := range opts {
		opt(&from)
	}

	for removed, known := false, false; !known; {
		if err := r.confirm(ctx, roomID, func() {
			removed, known = r.removedLocked(roomID, from.participantID)
			if p := body.GetPresence(); p != nil && known && !removed {
				r.observePresenceLocked(roomID, originClientID, p, r.now()) // the owner works out who has left (presence.go)
			}
		}); err != nil {
			return err
		}
		if removed {
			return errRemovedFrom(roomID)
		}
		if !known {
			if err := r.admits(ctx, roomID, from.participantID); err != nil { // it leaves a copy behind
				return err
			}
		}
	}

	r.efanout.Publish(roomID, &aetherv1.Ephemeral{
		RoomId:         roomID,
		OriginClientId: originClientID,
		Body:           body,
	})
	if p := body.GetPresence(); p != nil && !p.GetLeaving() {
		// They may have been removed since, and then the others have had the leave before this beat.
		r.mu.Lock()
		removed, _ := r.removedLocked(roomID, from.participantID)
		r.mu.Unlock()
		if removed {
			r.publishLeaves(roomID, []presence.Gone{{ClientID: originClientID, ParticipantID: p.GetParticipantId()}})
		}
	}
	return nil
}

// TailEphemeral streams a room's live ephemerals to send until send errors or ctx is cancelled.
// It is the owner side of the gateway's SubscribeEphemeral RPC.
//
// Unlike the durable Tail there is NO log and NO poll backstop: ephemerals are never persisted, so
// there is nothing to replay — a subscriber receives only what is broadcast after it subscribes,
// and gets no catch-up. Two consequences follow from that:
//   - The fan-out handler must never block the broadcaster (the bus delivers synchronously), so it
//     hands off through a bounded channel and DROPS on overflow rather than applying backpressure.
//   - There is no shared store to self-heal a mid-stream re-home. What there is: when this node's
//     ownership of the room ends and it KNOWS (the store says another node holds it, the log
//     refused it, it was released, or the node is shutting down), the stream returns ErrNotOwner
//     so the subscriber re-homes. Until then — a node frozen or cut off past its lease, which by
//     definition learns nothing — the stream stays open and SILENT (no error, no event, and no log
//     to re-read). For that window a client's ephemeral subscription must stay PAIRED with an event
//     subscription (Join sets up both): the event path's re-home detection (G10) re-subscribes BOTH
//     streams together, as a unit. So an ephemeral stream must never be opened without a paired
//     event stream.
//
// Ownership is confirmed once at the start so the subscription lands on the node that actually
// receives this room's broadcasts; a non-owner returns ErrNotOwner for the gateway to re-resolve.
func (r *Runtime) TailEphemeral(
	ctx context.Context, roomID string, send func(*aetherv1.Ephemeral) error,
) error {
	set, err := r.openStream(ctx, roomID)
	if err != nil {
		return err
	}
	defer r.closeStream(roomID, set) // registered like a durable Tail: an open stream keeps the lease renewed

	// The handler runs in the broadcaster's goroutine, so it must not block: hand off to a bounded
	// channel and drop on overflow (lossy by design).
	ch := make(chan *aetherv1.Ephemeral, ephemeralTailBuffer)
	sub := r.efanout.Subscribe(roomID, func(e *aetherv1.Ephemeral) {
		select {
		case ch <- e:
		default: // backlog full — drop, never block the broadcaster
		}
	})
	defer sub.Cancel()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-set.ended:
			// Ownership moved: this node's bus no longer carries the room's broadcasts, and with no log
			// behind this tier nothing else would ever tell the subscriber. Hand it back to re-home.
			return set.why
		case e := <-ch:
			if err := send(e); err != nil {
				return err
			}
		}
	}
}
