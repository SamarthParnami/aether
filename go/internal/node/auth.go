package node

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"

	"github.com/SamarthParnami/aether/go/internal/gateway"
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

// buildAuth returns the handshake authenticator and the client_id HMAC secret (nil = the gateway's
// dev secret, which it warns about).
func buildAuth(cfg Config) (gateway.Authenticator, []byte, error) {
	var secret []byte
	if cfg.ClientIDSecretFile != "" {
		s, err := readSecretFile(cfg.ClientIDSecretFile)
		if err != nil {
			return nil, nil, fmt.Errorf("AETHER_CLIENT_ID_SECRET_FILE: %w", err)
		}
		secret = s
	}
	switch cfg.AuthMode {
	case AuthDev:
		return newDevAuthenticator(), secret, nil
	case AuthJWT:
		// Seam: the JWT verifier (gateway.JWTAuthenticator) lands with the auth lane; this case
		// becomes a constructor call over cfg.JWT.
		return nil, nil, fmt.Errorf("AETHER_AUTH_MODE=jwt: %w (use AETHER_AUTH_MODE=dev with AETHER_ALLOW_DEV_AUTH=1 for local runs)", errNotWired)
	default:
		return nil, nil, fmt.Errorf("AETHER_AUTH_MODE: unknown mode %q", cfg.AuthMode)
	}
}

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
