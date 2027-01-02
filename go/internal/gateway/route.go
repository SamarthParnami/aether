package gateway

import (
	"context"
	"errors"

	"connectrpc.com/connect"

	"github.com/SamarthParnami/aether/go/gen/aether/v1/aetherv1connect"
)

// maxResolveAttempts bounds how many times one client request resolves its room and asks the
// resulting node, before the gateway gives up and answers the client with a transient failure
// (UNAVAILABLE error / Nack) — it never parks the request. The gateway holds no commit it could
// lose (05-design-gateway §7: the SDK owns the buffer and resubmits), so a short bounded retry here
// only rides out a quick race, and anything longer is the client's to retry.
//
// Three covers the race placement creates: ask the placed node (attempt 1), lose the claim to a
// gateway with a different view and re-resolve onto the winner's lease (attempt 2), with one to
// spare for a lease that lapsed or moved in between.
const maxResolveAttempts = 3

// resolvePolicy says what withOwner does when the room resolves to NO node at all.
type resolvePolicy int

const (
	// failFast answers a resolve error at once. Commit uses it: the SDK re-drives an un-acked commit
	// on its own timer (07-design-placement §3.3), and the ops worker should not sleep on a write.
	failFast resolvePolicy = iota
	// rideOutGap waits a short jittered interval and resolves again on ErrNoOwner / ErrNoPlacement —
	// the bounded Join retry 05-design-gateway §7 specifies, for a room caught between owners. Never
	// on ErrDirectoryUnavailable: the store is failing, and re-reading it at once only adds load to
	// it; the client's own reconnect backoff is the right pace for that.
	rideOutGap
)

// withOwner resolves roomID (OwnerOrPlace: its lease holder, or the node placement would ask) and
// runs call against that node, within maxResolveAttempts.
//
// FAILED_PRECONDITION (the runtime's ErrNotOwner, or a lost conditional append) is the expected
// answer from a placement loser: another node's claim landed first, so the directory now names the
// winner and the very next resolve routes there — no wait needed, the answer is already in coord
// (05-design-gateway §6: on not-owner, re-resolve and retry). Retrying a Commit on it is safe:
// neither cause appended anything, and dedup on (client_id, client_seq) makes a resubmission a no-op
// even if it had.
//
// Any other failure from the node is returned as is. A transport failure (the error was synthesized
// by the client, not sent by the node) drops the pooled client so the next resolve re-dials, rather
// than reusing a dead connection; an error the node itself sent leaves the healthy connection pooled.
//
// Resolve errors (ErrDirectoryUnavailable, ErrNoOwner, ErrNoPlacement) are returned unwrapped so
// callers can tell "could not find a node" from "the node failed the request" (isResolveError).
func (s *Server) withOwner(
	ctx context.Context, roomID string, policy resolvePolicy, call func(aetherv1connect.RoomServiceClient) error,
) error {
	var err error
	// The resolve's ctx. After a refusal it carries a read mark (see current, STALENESS): time passed
	// during the call, so a read in flight now may predate the refusal. A failed resolve needs none:
	// its answer came from a read that has already ended, and every read the next attempt can join
	// started after that one.
	rctx := ctx
	for attempt := 1; attempt <= maxResolveAttempts; attempt++ {
		owner, addr, rerr := s.locator.OwnerOrPlace(rctx, roomID)
		if rerr != nil {
			gap := errors.Is(rerr, ErrNoOwner) || errors.Is(rerr, ErrNoPlacement)
			if policy != rideOutGap || !gap || attempt == maxResolveAttempts || !s.rideOut(ctx) {
				return rerr
			}
			continue
		}
		if err = call(owner); err == nil {
			return nil
		}
		if connect.IsWireError(err) && connect.CodeOf(err) == connect.CodeFailedPrecondition {
			// "Not me": the directory names whoever is — re-resolve onto it, from a read that started
			// after this refusal (a shared read from before it would name the refuser again).
			rctx = withReadsAfter(ctx, s.locator.readMark())
			continue
		}
		if !connect.IsWireError(err) && ctx.Err() == nil {
			s.locator.Invalidate(addr)
		}
		return err
	}
	return err
}

// isResolveError reports whether err means no node could be found to ask (as opposed to a node
// that was asked and failed).
func isResolveError(err error) bool {
	return errors.Is(err, ErrNoOwner) || errors.Is(err, ErrDirectoryUnavailable) ||
		errors.Is(err, ErrNoPlacement)
}

// rideOut waits out a brief placement gap (see rideOutGap): half jitter around relayRetryBase, so the
// attempts of one Join span at least relayRetryBase in all.
func (s *Server) rideOut(ctx context.Context) bool {
	return sleepJittered(ctx, relayRetryBase, s.rng)
}
