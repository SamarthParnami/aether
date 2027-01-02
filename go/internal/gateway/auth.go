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

// ErrWildcardNotAdmin is why JWTAuthenticator refuses a token whose rooms claim holds AllRooms when
// its role is not admin: a mis-minted student or tutor token must not open every room. It arrives
// wrapped in ErrUnauthenticated (the handshake gets 401); errors.Is tells it apart for a log line
// or a metric. Like every authentication error, it never contains the token.
var ErrWildcardNotAdmin = errors.New(`token rooms "*" requires role admin`)

// Roles a principal may hold (the JWT `role` claim). Role-based write rules (e.g. only a tutor may
// move the slide) are app semantics layered on top; the gateway only carries the role through.
const (
	RoleStudent = "student"
	RoleTutor   = "tutor"
	RoleAdmin   = "admin"
)

// AllRooms is the Rooms entry that grants access to every room (an admin's scope). Only an admin
// token may carry it: JWTAuthenticator refuses it for any other role (ErrWildcardNotAdmin), and the
// classroom policy denies it to non-admins on its own. The gateway's room-scope check honours it
// for any principal, so in-process and DevAuthenticator principals keep working.
const AllRooms = "*"

// Principal is the authenticated identity behind a connection. ID is the stable basis from which a
// client_id is derived (principal + session nonce) — see 05-design-gateway.md §5.
type Principal struct {
	ID   string
	Name string // display name; may be empty
	Role string // RoleStudent | RoleTutor | RoleAdmin ("" only for principals built in-process)

	// Rooms are the room ids this principal may access; an AllRooms entry grants every room. Nil or
	// empty grants NO room (fail closed): an authenticator must name rooms explicitly. Unrestricted
	// access is the explicit []string{AllRooms} — what DevAuthenticator returns.
	Rooms []string

	// ExpiresAt is when this authentication stops being valid (the token's exp plus the verifier's
	// clock-skew leeway). Zero means it never expires (DevAuthenticator).
	ExpiresAt time.Time

	// Credential names what vouched for this principal, such as the id of the secret that its token was
	// made with (JWTConfig.CredentialClaim). Empty when nothing does. It is not secret.
	Credential string

	// Revoked is closed when this authentication is taken back before ExpiresAt, such as when the
	// secret that the token was made with has leaked. The connection is then closed as if the token had
	// ended, at a random moment within the revoke spread. Nil means that it never is. An Authenticator
	// must itself refuse a credential that is revoked already: the gateway would still serve it that long.
	Revoked <-chan struct{}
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
		return "", fmt.Errorf("%w: unknown role (want student, tutor or admin, exact spelling)", ErrUnauthenticated)
	}
}

// Authenticator verifies a WebSocket handshake and returns the principal behind it.
// JWTAuthenticator is the real implementation; DevAuthenticator is the local/test stub.
type Authenticator interface {
	Authenticate(ctx context.Context, r *http.Request) (Principal, error)
}

// DevAuthenticator is the dev/test stub: it trusts a principal id passed in a request header. It
// does NO signature verification and must never be used in production. It is a total bypass:
// any caller can be any principal. Its principals hold every room (Rooms = [AllRooms]) whatever
// their role, and never expire. Holding AllRooms back from a non-admin would add nothing to a stub
// that already lets the caller pick the identity, so the admin-only rule for "*" is enforced where
// identities are real: in JWTAuthenticator and in the classroom policy.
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
	p := Principal{ID: id, Rooms: []string{AllRooms}}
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
