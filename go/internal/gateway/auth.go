package gateway

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"
)

// ErrUnauthenticated is returned by an Authenticator when a handshake carries no valid identity.
var ErrUnauthenticated = errors.New("gateway: unauthenticated")

// Roles a principal may hold (the JWT `role` claim). Role-based write rules (e.g. only a tutor may
// move the slide) are app semantics layered on top; the gateway only carries the role through.
const (
	RoleStudent = "student"
	RoleTutor   = "tutor"
	RoleAdmin   = "admin"
)

// AllRooms is the Rooms entry that grants access to every room (an admin's scope).
const AllRooms = "*"

// Principal is the authenticated identity behind a connection. ID is the stable basis from which a
// client_id is derived (principal + session nonce) — see 05-design-gateway.md §5.
type Principal struct {
	ID   string
	Name string // display name; may be empty
	Role string // RoleStudent | RoleTutor | RoleAdmin ("" only for principals built in-process)

	// Rooms are the room ids this principal may access; an AllRooms entry grants every room. A nil
	// slice means the authenticator imposes NO room restriction — only DevAuthenticator and
	// in-process tests produce that. Every real authenticator must set it: JWTAuthenticator always
	// returns a non-nil slice (empty when the token names no rooms, which grants none).
	Rooms []string

	// ExpiresAt is when this authentication stops being valid (the token's exp plus the verifier's
	// clock-skew leeway). Zero means it never expires (DevAuthenticator).
	ExpiresAt time.Time
}

// ParseRole validates a role claim. An absent role ("") defaults to RoleStudent — the least
// privileged — so an identity provider that emits no roles still works; an unrecognised non-empty
// role is rejected (fail closed: a typo or a new role must not silently become some other role).
func ParseRole(s string) (string, error) {
	switch s {
	case "":
		return RoleStudent, nil
	case RoleStudent, RoleTutor, RoleAdmin:
		return s, nil
	default:
		return "", fmt.Errorf("%w: unknown role %q", ErrUnauthenticated, s)
	}
}

// Authenticator verifies a WebSocket handshake and returns the principal behind it.
// JWTAuthenticator is the real implementation; DevAuthenticator is the local/test stub.
type Authenticator interface {
	Authenticate(ctx context.Context, r *http.Request) (Principal, error)
}

// DevAuthenticator is the dev/test stub: it trusts a principal id passed in a request header. It
// does NO signature verification and must never be used in production. Its principals are
// unrestricted (every room) and never expire.
type DevAuthenticator struct {
	Header string // request header carrying the principal id (e.g. "X-Aether-Principal")
	// RoleHeader, if set, names a request header carrying the principal's role (validated by
	// ParseRole; absent → RoleStudent). Unset → the principal has no role.
	RoleHeader string
}

// Authenticate implements Authenticator.
func (d DevAuthenticator) Authenticate(_ context.Context, r *http.Request) (Principal, error) {
	id := r.Header.Get(d.Header)
	if id == "" {
		return Principal{}, ErrUnauthenticated
	}
	p := Principal{ID: id}
	if d.RoleHeader != "" {
		role, err := ParseRole(r.Header.Get(d.RoleHeader))
		if err != nil {
			return Principal{}, err
		}
		p.Role = role
	}
	return p, nil
}

var _ Authenticator = DevAuthenticator{}
