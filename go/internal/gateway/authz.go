package gateway

import (
	"context"
	"errors"
	"time"

	"github.com/coder/websocket"
	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
)

// ErrForbidden is returned by an Authorizer to deny an action. Any other error is treated as a
// transient failure to decide (the client may retry), never as permission.
var ErrForbidden = errors.New("gateway: forbidden")

// Action is what a principal is trying to do in a room.
type Action string

// The room actions the gateway authorizes.
const (
	ActionJoin      Action = "join"
	ActionCommit    Action = "commit"
	ActionBroadcast Action = "broadcast"
)

// Authorizer decides whether a principal may perform an action in a room. The gateway asks it on
// every Join, Commit and Broadcast, before anything reaches the room's owner; a denial is answered
// PERMISSION_DENIED and never forwarded. body is the frame's payload — the *aetherv1.EventBody of a
// Commit, the *aetherv1.EphemeralBody of a Broadcast, nil for a Join — so content rules (e.g. only
// a tutor moves the slide; a student lowers only their own hand) can be layered in behind this hook
// without transport changes.
type Authorizer interface {
	Authorize(ctx context.Context, p Principal, roomID string, action Action, body proto.Message) error
}

// RoomScopeAuthorizer is the default Authorizer: a principal may do anything in exactly the rooms
// its credentials name (Principal.MayAccess), and nothing elsewhere.
type RoomScopeAuthorizer struct{}

// Authorize implements Authorizer.
func (RoomScopeAuthorizer) Authorize(_ context.Context, p Principal, roomID string, _ Action, _ proto.Message) error {
	if p.MayAccess(roomID) {
		return nil
	}
	return ErrForbidden
}

// MayAccess reports whether the principal's credentials cover roomID: Rooms names it or holds
// AllRooms. Nil or empty Rooms covers nothing (fail closed — see Principal.Rooms).
func (p Principal) MayAccess(roomID string) bool {
	for _, r := range p.Rooms {
		if r == AllRooms || r == roomID {
			return true
		}
	}
	return false
}

var _ Authorizer = RoomScopeAuthorizer{}

// Client-facing outcome codes of an authorization check (Error.code; mapped to a NackReason for
// commits).
const (
	codePermissionDenied = "PERMISSION_DENIED"
	codeUnavailable      = "UNAVAILABLE"
)

// authorize asks the server's Authorizer about an action in a room and returns "" when it is
// allowed, codePermissionDenied when it is denied, or codeUnavailable when the Authorizer could not
// decide (any error other than ErrForbidden — transient, so the client may retry).
//
// The call runs under the same deadline as an owner call (the locator's owner-call timeout,
// DefaultOwnerCallTimeout unless configured): it runs on the connection's single ops worker, and a
// roster lookup that hangs would otherwise park every later frame (the W16 failure #76 fixed for
// owner calls). A timeout is transient: UNAVAILABLE. An Authorizer that does I/O must honour ctx.
func (c *conn) authorize(ctx context.Context, roomID string, action Action, body proto.Message) string {
	if d := c.srv.locator.callTimeout; d > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, d)
		defer cancel()
	}
	err := c.srv.authz.Authorize(ctx, c.principal, roomID, action, body)
	switch {
	case err == nil:
		return ""
	case errors.Is(err, ErrForbidden):
		return codePermissionDenied
	default:
		return codeUnavailable
	}
}

// nackReasonFor maps an authorize code to the Nack reason a refused Commit carries.
func nackReasonFor(code string) aetherv1.NackReason {
	if code == codePermissionDenied {
		return aetherv1.NackReason_NACK_REASON_PERMISSION_DENIED
	}
	return aetherv1.NackReason_NACK_REASON_UNAVAILABLE
}

// CloseTokenExpired is the WebSocket close code sent, with reason CloseTokenExpiredReason, when a
// connection's credentials expire (private range 4000–4999; mirrors HTTP 401). The client should
// obtain a fresh token, then reconnect and resume from its cursor — nothing durable is lost.
const (
	CloseTokenExpired       websocket.StatusCode = 4401
	CloseTokenExpiredReason                      = "token expired"
)

// ExpiryClock is the time source for closing a connection at Principal.ExpiresAt.
type ExpiryClock interface {
	Now() time.Time
	After(d time.Duration) <-chan time.Time
}

type realClock struct{}

func (realClock) Now() time.Time                         { return time.Now() }
func (realClock) After(d time.Duration) <-chan time.Time { return time.After(d) }

// statusCloser is implemented by transports that can close with a WebSocket status (wsFrameConn).
type statusCloser interface {
	closeWithStatus(code websocket.StatusCode, reason string) error
}

// expiryGrace is how long after Principal.ExpiresAt a frame READ before it may still be served: it
// arrived under a valid credential and was only queued behind a slow one. A frame read at or after
// ExpiresAt is never served, and nothing at all is served once the grace has passed.
const expiryGrace = time.Second

// closeAtExpiry closes the connection when its principal's credentials expire (Principal.ExpiresAt),
// so a token's lifetime bounds the session it opened rather than only the handshake.
func (c *conn) closeAtExpiry(ctx context.Context) {
	select {
	case <-ctx.Done():
		return
	case <-c.srv.clock.After(c.principal.ExpiresAt.Sub(c.srv.clock.Now())):
	}
	c.expire()
}

// expiredAt reports whether a frame read at t arrived at or after the credential's expiry.
func (c *conn) expiredAt(t time.Time) bool {
	return !c.principal.ExpiresAt.IsZero() && !t.Before(c.principal.ExpiresAt)
}

// pastExpiryGrace reports whether, at t, even a frame read before expiry may no longer be served.
func (c *conn) pastExpiryGrace(t time.Time) bool {
	return !c.principal.ExpiresAt.IsZero() && !t.Before(c.principal.ExpiresAt.Add(expiryGrace))
}

// expire ends a session whose credential has expired. It sends close code CloseTokenExpired where the
// transport supports it, then tears the connection down. The close handshake can block for seconds,
// so serving does not wait for it: the read loop refuses every frame it reads from ExpiresAt on, and
// the ops worker refuses every frame once expiryGrace has passed (both call expire, which is
// idempotent: whichever comes first, the timer or a refused frame, runs the close). A refused frame
// gets no answer. The client reconnects with a fresh token and re-sends any commit that was never
// acknowledged; dedup keeps that exactly-once. A PERMISSION_DENIED Nack would instead be final and
// make the SDK drop a write that was merely late.
func (c *conn) expire() {
	c.expireOnce.Do(func() {
		// The order is load-bearing: close first, then cancel. coder/websocket closes the connection
		// (context.AfterFunc) as soon as a Read's context is cancelled, so cancelling first races the
		// 4401 close frame and the client may see an abnormal close instead of "token expired".
		if sc, ok := c.ft.(statusCloser); ok {
			_ = sc.closeWithStatus(CloseTokenExpired, CloseTokenExpiredReason)
		}
		c.cancel()
	})
}
