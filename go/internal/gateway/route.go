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

// withOwner resolves roomID (OwnerOrPlace: its lease holder, or the node placement would ask) and
// runs call against that node, re-resolving when the node answers "not the owner".
//
// FAILED_PRECONDITION (the runtime's ErrNotOwner, or a lost conditional append) is the expected
// answer from a placement loser: another node's claim landed first, so the directory now names the
// winner and the very next resolve routes there — no backoff needed, the information is already in
// coord. Retrying a Commit on it is safe: neither cause appended anything, and dedup on
// (client_id, client_seq) makes a resubmission a no-op even if it had.
//
// Any other failure is returned as is. A transport failure (the error was synthesized by the client,
// not sent by the node) drops the pooled client so the next resolve re-dials, rather than reusing a
// dead connection; an error the node itself sent leaves the healthy connection pooled.
//
// Resolve errors (ErrDirectoryUnavailable, ErrNoOwner, ErrNoPlacement) are returned unwrapped so
// callers can tell "could not find a node" from "the node failed the request" (isResolveError).
func (c *conn) withOwner(
	ctx context.Context, roomID string, call func(aetherv1connect.RoomServiceClient) error,
) error {
	var err error
	for range maxResolveAttempts {
		owner, addr, rerr := c.srv.locator.OwnerOrPlace(ctx, roomID)
		if rerr != nil {
			return rerr
		}
		if err = call(owner); err == nil {
			return nil
		}
		if connect.IsWireError(err) && connect.CodeOf(err) == connect.CodeFailedPrecondition {
			continue // "not me": the directory names whoever is — re-resolve onto it
		}
		if !connect.IsWireError(err) && ctx.Err() == nil {
			c.srv.locator.Invalidate(addr)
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
