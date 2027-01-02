package node

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/SamarthParnami/aether/go/internal/gateway"
	"github.com/SamarthParnami/aether/go/internal/policy/classroom"
	"github.com/SamarthParnami/aether/go/internal/signin"
)

// Dev-auth handshake inputs. Browsers cannot set headers on a WebSocket handshake, so the local
// classroom demo passes the principal as a query parameter; tools and tests may use the header.
const (
	DevPrincipalHeader = "X-Aether-Principal"
	DevPrincipalQuery  = "principal"
)

// minClientIDSecret is the shortest accepted client_id HMAC key: the HMAC-SHA256 block of security
// needs a key at least as long as its output.
const minClientIDSecret = 32

// errNotWired marks a configuration this build parses and validates but cannot serve yet, because
// the adapter it needs has not landed. It is a startup error, never a silent fallback: a node told
// to use DynamoDB that quietly ran in memory would lose every event on restart.
var errNotWired = errors.New("not available in this build yet")

// devAuthenticator trusts the principal named in the handshake. NO verification — Config refuses it
// unless AETHER_ALLOW_DEV_AUTH=1 or -dev.
type devAuthenticator struct{ header gateway.DevAuthenticator }

func newDevAuthenticator() devAuthenticator {
	return devAuthenticator{header: gateway.DevAuthenticator{Header: DevPrincipalHeader}}
}

func (d devAuthenticator) Authenticate(ctx context.Context, r *http.Request) (gateway.Principal, error) {
	if p, err := d.header.Authenticate(ctx, r); err == nil {
		return p, nil
	}
	if id := r.URL.Query().Get(DevPrincipalQuery); id != "" {
		// Every room, as gateway.DevAuthenticator grants: a principal with no Rooms may join none
		// (fail closed, #66), and dev auth already lets the caller pick any identity.
		return gateway.Principal{ID: id, Rooms: []string{gateway.AllRooms}}, nil
	}
	return gateway.Principal{}, gateway.ErrUnauthenticated
}

// signIn is what the auth mode comes down to.
type signIn struct {
	auth           gateway.Authenticator
	clientIDSecret []byte // HMAC secret; nil = the gateway's dev secret, which it warns about

	// With AuthSecret only.
	tokens *signin.Tokens             // makes tokens
	files  map[string]*signin.Watched // by the name that the metrics give them
}

// buildAuth sets sign-in up. now is the node's clock: the JWT verifier checks exp/nbf/iat on it, so a
// chaos clock skew moves sign-in with the lease clock, as on a real skewed host.
func buildAuth(cfg Config, now func() time.Time, m *metrics) (signIn, error) {
	var in signIn
	if cfg.ClientIDSecretFile != "" {
		s, err := readSecretFile(cfg.ClientIDSecretFile)
		if err != nil {
			return signIn{}, fmt.Errorf("AETHER_CLIENT_ID_SECRET_FILE: %w", err)
		}
		in.clientIDSecret = s
	}
	switch cfg.AuthMode {
	case AuthDev:
		in.auth = newDevAuthenticator()
	case AuthJWT:
		keys, err := jwtKeys(cfg.JWT)
		if err != nil {
			return signIn{}, err
		}
		// Leeway (10s) and the longest accepted token lifetime (24h) keep the gateway defaults.
		in.auth, err = gateway.NewJWTAuthenticator(gateway.JWTConfig{
			Issuer: cfg.JWT.Issuer, Audience: cfg.JWT.Audience, Keys: keys, Now: now,
		})
		if err != nil {
			return signIn{}, fmt.Errorf("AETHER_JWT_*: %w", err)
		}
	case AuthSecret:
		secrets, keys := signin.NewSecrets(), signin.NewKeys(now, keyHoldRefreshes*cfg.SignIn.Refresh)
		secretsFile, err := signin.Watch(cfg.SignIn.SecretsFile, secrets.Load)
		if err != nil {
			return signIn{}, fmt.Errorf("AETHER_SECRETS_FILE: %s: %w", cfg.SignIn.SecretsFile, err)
		}
		keysFile, err := signin.Watch(cfg.SignIn.SigningKeysFile, keys.Load)
		if err != nil {
			return signIn{}, fmt.Errorf("AETHER_SIGNING_KEYS_FILE: %s: %w", cfg.SignIn.SigningKeysFile, err)
		}
		tokens, err := signin.NewTokens(secrets, keys, now, m.countToken)
		if err != nil {
			return signIn{}, fmt.Errorf("AETHER_AUTH_MODE=secret: %w", err)
		}
		in.auth, in.tokens = tokens, tokens
		in.files = map[string]*signin.Watched{"secrets": secretsFile, "signing_keys": keysFile}
	default:
		return signIn{}, fmt.Errorf("AETHER_AUTH_MODE: unknown mode %q", cfg.AuthMode)
	}
	return in, nil
}

// authorizerFor is the per-room permission check for the auth mode. Signed-in principals (jwt,
// secret) get the classroom policy: deny by default, role- and room-scoped (policy/classroom). Dev principals
// keep the gateway's RoomScopeAuthorizer: they name their own identity and carry no role, which the
// classroom policy would deny everything, and a dev node is already open to whoever connects.
func authorizerFor(cfg Config) gateway.Authorizer {
	if cfg.AuthMode != AuthDev {
		return classroomAuthorizer{}
	}
	return nil // the gateway's default, gateway.RoomScopeAuthorizer
}

// classroomAuthorizer applies policy/classroom to every Join, Commit and Broadcast. A denial is a
// gateway.ErrForbidden carrying the policy's reason, sent to the client as PERMISSION_DENIED (it
// is not logged). The policy is pure and in memory: no running cost.
type classroomAuthorizer struct{}

func (classroomAuthorizer) Authorize(_ context.Context, p gateway.Principal, roomID string, a gateway.Action, body proto.Message) error {
	s := classroom.Subject{ID: p.ID, Role: p.Role, Rooms: p.Rooms}
	if d := classroom.Decide(s, roomID, classroom.Action(a), body); !d.Allow {
		return fmt.Errorf("%w: %s", gateway.ErrForbidden, d.Reason)
	}
	return nil
}

// jwtKeys loads the one verification key Config.Validate allows. The key is read once, here: a
// rotated key needs a restart (a rolling deploy) until the JWKS source lands.
func jwtKeys(c JWTConfig) (gateway.KeySource, error) {
	switch {
	case c.HS256SecretFile != "":
		// The file holds the shared secret as text (base64 or hex, as issuers configure it); a
		// trailing newline is not part of it. NewHS256Key refuses a secret under 32 bytes and one
		// that is recognisably a public key — the alg-confusion setup.
		b, err := readSecretFile(c.HS256SecretFile)
		if err != nil {
			return nil, fmt.Errorf("AETHER_JWT_HS256_SECRET_FILE: %w", err)
		}
		k, err := gateway.NewHS256Key(b)
		if err != nil {
			return nil, fmt.Errorf("AETHER_JWT_HS256_SECRET_FILE: %s: %w", c.HS256SecretFile, err)
		}
		return k, nil
	case c.PublicKeyFile != "":
		b, err := os.ReadFile(c.PublicKeyFile) //nolint:gosec // the path is operator configuration
		if err != nil {
			return nil, fmt.Errorf("AETHER_JWT_PUBLIC_KEY_FILE: %w", err)
		}
		k, err := gateway.ParsePublicKeyPEM(b) // Ed25519 → EdDSA only, RSA ≥ 2048 → RS256 only
		if err != nil {
			return nil, fmt.Errorf("AETHER_JWT_PUBLIC_KEY_FILE: %s: %w", c.PublicKeyFile, err)
		}
		return k, nil
	case c.JWKSURL != "":
		return nil, fmt.Errorf("AETHER_JWT_JWKS_URL: %w (use AETHER_JWT_PUBLIC_KEY_FILE or AETHER_JWT_HS256_SECRET_FILE)", errNotWired)
	}
	return nil, errors.New("AETHER_JWT_*: no key source") // Validate refuses this first
}

// expiryClock is the gateway's ExpiryClock on the node's clock: a connection closes (4401) when
// its token expires by the same clock that verified it. After is relative, so the real timer serves.
type expiryClock struct{ now func() time.Time }

func (c expiryClock) Now() time.Time                         { return c.now() }
func (c expiryClock) After(d time.Duration) <-chan time.Time { return time.After(d) }

// readSecretFile reads a mounted secret, trimming the trailing newline editors and `echo` add, and
// rejects one too short to be a real key.
func readSecretFile(path string) ([]byte, error) {
	b, err := os.ReadFile(path) //nolint:gosec // the path is operator configuration, not request input
	if err != nil {
		return nil, err
	}
	b = bytes.TrimRight(b, "\r\n")
	if len(b) < minClientIDSecret {
		return nil, fmt.Errorf("%s holds %d bytes; need at least %d", path, len(b), minClientIDSecret)
	}
	return b, nil
}
