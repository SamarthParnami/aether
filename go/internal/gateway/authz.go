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
// AllRooms, or Rooms is nil (an unrestricted dev/in-process principal — see Principal.Rooms).
func (p Principal) MayAccess(roomID string) bool {
	if p.Rooms == nil {
		return true
	}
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
func (c *conn) authorize(ctx context.Context, roomID string, action Action, body proto.Message) string {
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

// closeAtExpiry closes the connection when its principal's credentials expire (Principal.ExpiresAt),
// so a token's lifetime bounds the session it opened rather than only the handshake. It sends close
// code closeExpired where the transport supports it, then tears the connection down.
func (c *conn) closeAtExpiry(ctx context.Context) {
	select {
	case <-ctx.Done():
		return
	case <-c.srv.clock.After(c.principal.ExpiresAt.Sub(c.srv.clock.Now())):
	}
	if sc, ok := c.ft.(statusCloser); ok {
		_ = sc.closeWithStatus(CloseTokenExpired, CloseTokenExpiredReason)
	}
	c.cancel()
}
