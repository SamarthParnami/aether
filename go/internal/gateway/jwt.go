package gateway

import (
	"context"
	"crypto/ed25519"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

// JWS algorithms the gateway can verify. Which one a given key accepts is fixed by the key's type
// (VerificationKey.Alg), never by the token header — that is what defeats alg confusion.
const (
	AlgHS256 = "HS256" // HMAC-SHA256 with a shared secret
	AlgEdDSA = "EdDSA" // Ed25519 public key
	AlgRS256 = "RS256" // RSA PKCS#1 v1.5 SHA-256 public key
)

const (
	// DefaultJWTLeeway is the clock-skew allowance on exp/nbf/iat when JWTConfig.Leeway is zero.
	DefaultJWTLeeway = 10 * time.Second
	// maxTokenBytes caps a presented token before any parsing (a compact JWS this big is abuse).
	maxTokenBytes = 8 << 10
	// minHS256SecretBytes is the shortest accepted HMAC secret (RFC 7518 §3.2: key ≥ hash size).
	minHS256SecretBytes = 32
	// minRSABits is the smallest accepted RSA modulus.
	minRSABits = 2048
	// accessTokenParam is the query parameter carrying the token for browser WebSockets, which cannot
	// set an Authorization header (RFC 6750 §2.3).
	accessTokenParam = "access_token"
)

// VerificationKey is a key plus the single JWS algorithm it may verify.
type VerificationKey struct {
	Alg string // AlgHS256 | AlgEdDSA | AlgRS256
	Key any    // []byte (HS256) | ed25519.PublicKey (EdDSA) | *rsa.PublicKey (RS256)
}

// KeySource resolves the key that verifies a token.
type KeySource interface {
	// Algorithms is the allow-list of every algorithm this source can ever verify.
	Algorithms() []string
	// VerificationKey returns the key for the token's `kid` header ("" when the token has none).
	VerificationKey(ctx context.Context, kid string) (VerificationKey, error)
}

// StaticKey is a KeySource holding one fixed key; it ignores `kid`.
type StaticKey struct{ key VerificationKey }

// Algorithms implements KeySource.
func (s StaticKey) Algorithms() []string { return []string{s.key.Alg} }

// VerificationKey implements KeySource.
func (s StaticKey) VerificationKey(context.Context, string) (VerificationKey, error) {
	return s.key, nil
}

// NewHS256Key returns a KeySource verifying HS256 tokens with a shared secret (≥ 32 bytes).
func NewHS256Key(secret []byte) (StaticKey, error) {
	if len(secret) < minHS256SecretBytes {
		return StaticKey{}, fmt.Errorf("gateway: HS256 secret is %d bytes, need ≥ %d", len(secret), minHS256SecretBytes)
	}
	return StaticKey{key: VerificationKey{Alg: AlgHS256, Key: append([]byte(nil), secret...)}}, nil
}

// ParsePublicKeyPEM returns a KeySource for a PEM "PUBLIC KEY" (PKIX): an Ed25519 key verifies
// EdDSA only, an RSA key (≥ 2048 bits) RS256 only.
func ParsePublicKeyPEM(data []byte) (StaticKey, error) {
	block, _ := pem.Decode(data)
	if block == nil || block.Type != "PUBLIC KEY" {
		return StaticKey{}, errors.New(`gateway: expected a PEM "PUBLIC KEY" block`)
	}
	pub, err := x509.ParsePKIXPublicKey(block.Bytes)
	if err != nil {
		return StaticKey{}, fmt.Errorf("gateway: parse public key: %w", err)
	}
	key, err := verificationKeyFor(pub)
	if err != nil {
		return StaticKey{}, err
	}
	return StaticKey{key: key}, nil
}

// verificationKeyFor binds a public key to the one algorithm its type permits.
func verificationKeyFor(pub any) (VerificationKey, error) {
	switch k := pub.(type) {
	case ed25519.PublicKey:
		return VerificationKey{Alg: AlgEdDSA, Key: k}, nil
	case *rsa.PublicKey:
		if k.N.BitLen() < minRSABits {
			return VerificationKey{}, fmt.Errorf("gateway: RSA key is %d bits, need ≥ %d", k.N.BitLen(), minRSABits)
		}
		return VerificationKey{Alg: AlgRS256, Key: k}, nil
	default:
		return VerificationKey{}, fmt.Errorf("gateway: unsupported public key type %T", pub)
	}
}

// JWTConfig configures a JWTAuthenticator.
type JWTConfig struct {
	Issuer   string    // required: the `iss` every token must carry
	Audience string    // required: a value the token's `aud` must contain
	Keys     KeySource // required: verification key(s)
	// Leeway is the clock-skew allowance on exp/nbf/iat. 0 → DefaultJWTLeeway; negative → none.
	Leeway time.Duration
	// Now is the verifier's clock. nil → time.Now.
	Now func() time.Time
}

// JWTAuthenticator authenticates a WebSocket handshake by verifying a compact-JWS bearer token.
//
// The token is taken from `Authorization: Bearer <token>` or, for browsers (whose WebSocket API
// cannot set headers), the `access_token` query parameter; presenting both, or either twice, is
// rejected (RFC 6750 §2). Tokens in a URL can land in proxy/load-balancer access logs, so keep them
// short-lived and strip query strings from such logs. The gateway itself never logs a token.
//
// A token is accepted only if: its algorithm is the one the resolved key's type permits (so
// `alg: none`, and HS256 signed with an RSA/Ed25519 public key as the secret, both fail); the
// signature verifies; `iss` equals Issuer; `aud` contains Audience; `exp` is present and not past;
// `nbf`/`iat` are not in the future (each within Leeway); `sub` is non-empty; and `role` is absent
// (→ student) or one of student|tutor|admin. Claims carried into the Principal: sub → ID, name →
// Name, role → Role, rooms → Rooms (always non-nil), exp + Leeway → ExpiresAt.
type JWTAuthenticator struct {
	keys   KeySource
	leeway time.Duration
	parser *jwt.Parser
}

// jwtClaims is the token payload the gateway reads.
type jwtClaims struct {
	jwt.RegisteredClaims
	Name  string   `json:"name,omitempty"`
	Role  string   `json:"role,omitempty"`
	Rooms []string `json:"rooms,omitempty"`
}

// NewJWTAuthenticator validates cfg and returns the authenticator.
func NewJWTAuthenticator(cfg JWTConfig) (*JWTAuthenticator, error) {
	switch {
	case cfg.Issuer == "":
		return nil, errors.New("gateway: JWTConfig.Issuer is required")
	case cfg.Audience == "":
		return nil, errors.New("gateway: JWTConfig.Audience is required")
	case cfg.Keys == nil:
		return nil, errors.New("gateway: JWTConfig.Keys is required")
	}
	leeway := cfg.Leeway
	switch {
	case leeway == 0:
		leeway = DefaultJWTLeeway
	case leeway < 0:
		leeway = 0
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	return &JWTAuthenticator{
		keys:   cfg.Keys,
		leeway: leeway,
		parser: jwt.NewParser(
			jwt.WithValidMethods(cfg.Keys.Algorithms()),
			jwt.WithIssuer(cfg.Issuer),
			jwt.WithAudience(cfg.Audience),
			jwt.WithExpirationRequired(),
			jwt.WithIssuedAt(),
			jwt.WithLeeway(leeway),
			jwt.WithTimeFunc(now),
		),
	}, nil
}

// Authenticate implements Authenticator.
func (a *JWTAuthenticator) Authenticate(ctx context.Context, r *http.Request) (Principal, error) {
	token, err := bearerToken(r)
	if err != nil {
		return Principal{}, err
	}
	return a.Verify(ctx, token)
}

// Verify checks a compact-JWS token and returns its principal. Errors wrap ErrUnauthenticated (and
// the jwt library's sentinel, e.g. jwt.ErrTokenExpired) and never contain the token.
func (a *JWTAuthenticator) Verify(ctx context.Context, token string) (Principal, error) {
	if len(token) > maxTokenBytes {
		return Principal{}, fmt.Errorf("%w: token exceeds %d bytes", ErrUnauthenticated, maxTokenBytes)
	}
	var claims jwtClaims
	if _, err := a.parser.ParseWithClaims(token, &claims, func(t *jwt.Token) (any, error) {
		kid, ok := t.Header["kid"].(string)
		if !ok && t.Header["kid"] != nil {
			return nil, errors.New("token kid is not a string")
		}
		key, err := a.keys.VerificationKey(ctx, kid)
		if err != nil {
			return nil, err
		}
		// The key's type fixes the algorithm; the header may only agree with it. (The parser's
		// allow-list already rejected algorithms no key supports; this pins it per key.)
		if t.Method.Alg() != key.Alg {
			return nil, fmt.Errorf("token alg %q does not match the key's %q", t.Method.Alg(), key.Alg)
		}
		return key.Key, nil
	}); err != nil {
		return Principal{}, fmt.Errorf("%w: %w", ErrUnauthenticated, err)
	}
	if claims.Subject == "" {
		return Principal{}, fmt.Errorf("%w: token has no sub", ErrUnauthenticated)
	}
	role, err := ParseRole(claims.Role)
	if err != nil {
		return Principal{}, err
	}
	rooms := claims.Rooms
	if rooms == nil {
		rooms = []string{} // non-nil: a JWT principal is always room-scoped (nil means unrestricted)
	}
	return Principal{
		ID:        claims.Subject,
		Name:      claims.Name,
		Role:      role,
		Rooms:     rooms,
		ExpiresAt: claims.ExpiresAt.Add(a.leeway), // exp is required, so non-nil here
	}, nil
}

// bearerToken extracts the one token a handshake presents (see JWTAuthenticator).
func bearerToken(r *http.Request) (string, error) {
	headers := r.Header.Values("Authorization")
	params := r.URL.Query()[accessTokenParam]
	switch {
	case len(headers)+len(params) == 0:
		return "", fmt.Errorf("%w: no bearer token", ErrUnauthenticated)
	case len(headers)+len(params) > 1:
		return "", fmt.Errorf("%w: more than one token presented", ErrUnauthenticated)
	case len(params) == 1:
		if params[0] == "" {
			return "", fmt.Errorf("%w: empty %s", ErrUnauthenticated, accessTokenParam)
		}
		return params[0], nil
	}
	scheme, token, ok := strings.Cut(headers[0], " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") || strings.TrimSpace(token) == "" {
		return "", fmt.Errorf("%w: Authorization is not a Bearer token", ErrUnauthenticated)
	}
	return strings.TrimSpace(token), nil
}

var _ Authenticator = (*JWTAuthenticator)(nil)
