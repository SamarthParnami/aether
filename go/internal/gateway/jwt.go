package gateway

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/golang-jwt/jwt/v5"
)

// JWS algorithms the gateway can verify. Which one a given key accepts is fixed by the key's type
// (VerificationKey.Alg, checked against the Go type of the key), never by the token header — that
// is what defeats alg confusion.
const (
	AlgHS256 = "HS256" // HMAC-SHA256 with a shared secret
	AlgEdDSA = "EdDSA" // Ed25519 public key
	AlgRS256 = "RS256" // RSA PKCS#1 v1.5 SHA-256 public key
)

const (
	// DefaultJWTLeeway is the clock-skew allowance on exp/nbf/iat when JWTConfig.Leeway is zero.
	DefaultJWTLeeway = 10 * time.Second
	// MaxJWTLeeway caps JWTConfig.Leeway: more is not clock skew, it is a longer token lifetime.
	MaxJWTLeeway = 5 * time.Minute
	// DefaultMaxTokenLifetime is the longest exp−iat (and exp−now) accepted when
	// JWTConfig.MaxLifetime is zero.
	DefaultMaxTokenLifetime = 24 * time.Hour

	maxTokenBytes       = 8 << 10 // a compact JWS this big is abuse; checked before any parsing
	maxSubjectBytes     = 256
	maxNameBytes        = 256
	minHS256SecretBytes = 32   // RFC 7518 §3.2: key ≥ hash size
	minRSABits          = 2048 // smallest accepted RSA modulus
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
	// Algorithms is the allow-list of every algorithm this source can ever verify: non-empty, a
	// subset of {HS256, EdDSA, RS256}, and HS256 only on its own (a shared secret never sits beside
	// public keys — mixing them is how alg confusion happens).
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

// NewHS256Key returns a KeySource verifying HS256 tokens with a shared secret (≥ 32 bytes, and not
// something that is recognisably a public key or certificate).
func NewHS256Key(secret []byte) (StaticKey, error) {
	key := VerificationKey{Alg: AlgHS256, Key: append([]byte(nil), secret...)}
	if err := checkKey(key); err != nil {
		return StaticKey{}, err
	}
	return StaticKey{key: key}, nil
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
	var key VerificationKey
	switch k := pub.(type) {
	case ed25519.PublicKey:
		key = VerificationKey{Alg: AlgEdDSA, Key: k}
	case *rsa.PublicKey:
		key = VerificationKey{Alg: AlgRS256, Key: k}
	default:
		return VerificationKey{}, fmt.Errorf("gateway: unsupported public key type %T", pub)
	}
	return key, checkKey(key)
}

// checkKey verifies that a key's Go type (and strength) is the one its Alg requires. It runs on
// every key a KeySource hands out, so a buggy source — e.g. one mapping HS256 to a public key's PEM
// bytes, the classic naive-JWKS bug — cannot make the verifier accept a token "signed" with public
// material.
func checkKey(k VerificationKey) error {
	switch k.Alg {
	case AlgHS256:
		b, ok := k.Key.([]byte)
		switch {
		case !ok:
			return fmt.Errorf("gateway: HS256 key is %T, want []byte", k.Key)
		case len(b) < minHS256SecretBytes:
			return fmt.Errorf("gateway: HS256 secret is %d bytes, need ≥ %d", len(b), minHS256SecretBytes)
		case looksLikePublicKey(b):
			return errors.New("gateway: HS256 secret is a public key or certificate, not a secret")
		}
	case AlgEdDSA:
		if pk, ok := k.Key.(ed25519.PublicKey); !ok || len(pk) != ed25519.PublicKeySize {
			return fmt.Errorf("gateway: EdDSA key is %T, want a 32-byte ed25519.PublicKey", k.Key)
		}
	case AlgRS256:
		pk, ok := k.Key.(*rsa.PublicKey)
		if !ok || pk == nil || pk.N == nil {
			return fmt.Errorf("gateway: RS256 key is %T, want *rsa.PublicKey", k.Key)
		}
		if pk.N.BitLen() < minRSABits {
			return fmt.Errorf("gateway: RSA key is %d bits, need ≥ %d", pk.N.BitLen(), minRSABits)
		}
	default:
		return fmt.Errorf("gateway: unsupported algorithm %q", k.Alg)
	}
	return nil
}

// looksLikePublicKey reports whether HMAC "secret" bytes are recognisably public material: PEM
// text, or DER that parses as a public key or certificate.
func looksLikePublicKey(b []byte) bool {
	if bytes.Contains(b, []byte("-----BEGIN")) {
		return true
	}
	if _, err := x509.ParsePKIXPublicKey(b); err == nil {
		return true
	}
	if _, err := x509.ParsePKCS1PublicKey(b); err == nil {
		return true
	}
	_, err := x509.ParseCertificate(b)
	return err == nil
}

// checkAlgorithms validates a KeySource's allow-list (see KeySource.Algorithms).
func checkAlgorithms(algs []string) error {
	if len(algs) == 0 {
		return errors.New("gateway: KeySource.Algorithms is empty")
	}
	for _, a := range algs {
		if a != AlgHS256 && a != AlgEdDSA && a != AlgRS256 {
			return fmt.Errorf("gateway: KeySource algorithm %q is not supported", a)
		}
		if a == AlgHS256 && slices.ContainsFunc(algs, func(b string) bool { return b != AlgHS256 }) {
			return errors.New("gateway: HS256 cannot share a KeySource with public-key algorithms")
		}
	}
	return nil
}

// JWTConfig configures a JWTAuthenticator.
type JWTConfig struct {
	Issuer   string    // required: the `iss` every token must carry
	Audience string    // required: a value the token's `aud` must contain
	Keys     KeySource // required: verification key(s)
	// Leeway is the clock-skew allowance on exp/nbf/iat: 0 → DefaultJWTLeeway; negative → none;
	// at most MaxJWTLeeway.
	Leeway time.Duration
	// MaxLifetime bounds exp−iat and exp−now (0 → DefaultMaxTokenLifetime), so a token minted with a
	// far-future exp is refused rather than honoured for years.
	MaxLifetime time.Duration
	// Now is the verifier's clock. nil → time.Now.
	Now func() time.Time
}

// JWTAuthenticator authenticates a WebSocket handshake by verifying a compact-JWS bearer token.
//
// Token sources. `Authorization: Bearer <token>` or, for browsers (whose WebSocket API cannot set
// headers), the `access_token` query parameter. Presenting both, or either twice, is refused 401
// (RFC 6750 §2) — note that a browser behind a host that itself uses HTTP Basic auth re-sends
// `Authorization: Basic` on the upgrade, which together with ?access_token= is two credentials:
// terminate Basic auth at the proxy and strip the header. After reading it, Authenticate removes
// access_token from the request URL so access logs written afterwards don't record it; the gateway
// never logs a token. Tokens in URLs can still reach logs upstream of the gateway (load balancer),
// so keep them short-lived.
//
// Acceptance. A token is accepted only if: its header has no duplicate keys, no `crit`, and a `typ`
// (if any) of JWT or at+jwt; its payload has no duplicate keys; its algorithm is the one the
// resolved key's type permits (so `alg: none`, and HS256 signed with a public key as the secret,
// both fail); the signature verifies (strict base64); `iss` equals Issuer; `aud` contains Audience;
// `exp` is present and not past; `nbf`/`iat` are not in the future (each within Leeway); exp−iat and
// exp−now are within MaxLifetime; and the payload claims below are well-formed.
//
// Claims are read by EXACT, case-sensitive key (never via struct tags: encoding/json would also bind
// "ROLE" or "Rooms", a parser differential with JS/Python verifiers):
//   - sub (string, required, not blank, ≤ 256 bytes) → Principal.ID
//   - role (string; absent → student; else student|tutor|admin) → Principal.Role
//   - name (string, optional; control characters stripped, cut to 256 bytes) → Principal.Name
//   - rooms (array of strings, optional; null and "" entries dropped; "*" only with role admin) →
//     Principal.Rooms (empty when absent: no rooms)
//   - exp + Leeway → Principal.ExpiresAt
type JWTAuthenticator struct {
	keys        KeySource
	leeway      time.Duration
	maxLifetime time.Duration
	now         func() time.Time
	parser      *jwt.Parser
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
	case cfg.Leeway > MaxJWTLeeway:
		return nil, fmt.Errorf("gateway: JWTConfig.Leeway %v exceeds %v", cfg.Leeway, MaxJWTLeeway)
	case cfg.MaxLifetime < 0:
		return nil, errors.New("gateway: JWTConfig.MaxLifetime is negative")
	}
	algs := slices.Clone(cfg.Keys.Algorithms())
	if err := checkAlgorithms(algs); err != nil {
		return nil, err
	}
	leeway := cfg.Leeway
	switch {
	case leeway == 0:
		leeway = DefaultJWTLeeway
	case leeway < 0:
		leeway = 0
	}
	maxLifetime := cfg.MaxLifetime
	if maxLifetime == 0 {
		maxLifetime = DefaultMaxTokenLifetime
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	return &JWTAuthenticator{
		keys:        cfg.Keys,
		leeway:      leeway,
		maxLifetime: maxLifetime,
		now:         now,
		parser: jwt.NewParser(
			jwt.WithValidMethods(algs),
			jwt.WithIssuer(cfg.Issuer),
			jwt.WithAudience(cfg.Audience),
			jwt.WithExpirationRequired(),
			jwt.WithIssuedAt(),
			jwt.WithLeeway(leeway),
			jwt.WithTimeFunc(now),
			jwt.WithStrictDecoding(),
		),
	}, nil
}

// Authenticate implements Authenticator.
func (a *JWTAuthenticator) Authenticate(ctx context.Context, r *http.Request) (Principal, error) {
	token, err := bearerToken(r)
	redactAccessToken(r) // accepted or not, a token must not reach an access log
	if err != nil {
		return Principal{}, err
	}
	return a.Verify(ctx, token)
}

// Verify checks a compact-JWS token and returns its principal. Errors wrap ErrUnauthenticated (and,
// where the jwt library produced them, its sentinels, e.g. jwt.ErrTokenExpired) and never contain
// the token.
func (a *JWTAuthenticator) Verify(ctx context.Context, token string) (Principal, error) {
	if len(token) > maxTokenBytes {
		return Principal{}, fmt.Errorf("%w: token exceeds %d bytes", ErrUnauthenticated, maxTokenBytes)
	}
	if err := checkSegments(token); err != nil {
		return Principal{}, fmt.Errorf("%w: %w: %w", ErrUnauthenticated, jwt.ErrTokenMalformed, err)
	}
	claims := jwt.MapClaims{}
	if _, err := a.parser.ParseWithClaims(token, claims, a.keyFunc(ctx)); err != nil {
		return Principal{}, fmt.Errorf("%w: %w", ErrUnauthenticated, err)
	}
	p, err := a.principal(claims)
	if err != nil {
		return Principal{}, fmt.Errorf("%w: %w", ErrUnauthenticated, err)
	}
	return p, nil
}

// keyFunc resolves and vets the verification key for a parsed (not yet verified) token.
func (a *JWTAuthenticator) keyFunc(ctx context.Context) jwt.Keyfunc {
	return func(t *jwt.Token) (any, error) {
		if _, ok := t.Header["crit"]; ok {
			return nil, errors.New("token has a crit header (no extensions are understood)")
		}
		if typ, ok := t.Header["typ"]; ok {
			if s, isStr := typ.(string); !isStr || !acceptedTyp(s) {
				return nil, errors.New("token typ is not JWT or at+jwt")
			}
		}
		kid, ok := t.Header["kid"].(string)
		if !ok && t.Header["kid"] != nil {
			return nil, errors.New("token kid is not a string")
		}
		key, err := a.keys.VerificationKey(ctx, kid)
		if err != nil {
			return nil, err
		}
		// The key's type fixes the algorithm; the header may only agree with it. checkKey also runs
		// here (not just at construction) because a dynamic source hands out keys per token.
		// (The parser's allow-list already holds the token alg to the source's; with the pin below,
		// key.Alg is in it too. The pin is also implied by the library's own key-type check once
		// checkKey has tied key.Alg to the key's Go type — it stays as the explicit statement.)
		if err := checkKey(key); err != nil {
			return nil, err
		}
		if t.Method.Alg() != key.Alg {
			return nil, fmt.Errorf("token alg %q does not match the key's %q", t.Method.Alg(), key.Alg)
		}
		return key.Key, nil
	}
}

// acceptedTyp: a JWT access token (RFC 9068 at+jwt) or a plain JWT; anything else (dpop+jwt,
// logout+jwt, …) is a different kind of token that merely shares the signing key.
func acceptedTyp(s string) bool {
	return strings.EqualFold(s, "JWT") || strings.EqualFold(s, "at+jwt") || strings.EqualFold(s, "application/at+jwt")
}

// principal maps verified claims to a Principal, reading exact keys with type checks.
func (a *JWTAuthenticator) principal(c jwt.MapClaims) (Principal, error) {
	sub, ok := c["sub"].(string)
	if !ok || strings.TrimSpace(sub) == "" {
		return Principal{}, errors.New("token sub is missing, blank or not a string")
	}
	if len(sub) > maxSubjectBytes {
		return Principal{}, fmt.Errorf("token sub exceeds %d bytes", maxSubjectBytes)
	}
	exp, err := c.GetExpirationTime() // present: the parser requires it
	if err != nil || exp == nil {
		return Principal{}, errors.New("token exp is invalid")
	}
	if exp.Sub(a.now()) > a.maxLifetime+a.leeway {
		return Principal{}, fmt.Errorf("token exp is more than %v away", a.maxLifetime)
	}
	if iat, err := c.GetIssuedAt(); err == nil && iat != nil && exp.Sub(iat.Time) > a.maxLifetime {
		return Principal{}, fmt.Errorf("token lifetime exceeds %v", a.maxLifetime)
	}

	roleClaim := ""
	if v, present := c["role"]; present {
		if roleClaim, ok = v.(string); !ok {
			return Principal{}, errors.New("token role is not a string")
		}
	}
	role, err := ParseRole(roleClaim)
	if err != nil {
		return Principal{}, fmt.Errorf("token role %q is not student, tutor or admin", roleClaim)
	}

	name := ""
	if v, present := c["name"]; present && v != nil {
		if name, ok = v.(string); !ok {
			return Principal{}, errors.New("token name is not a string")
		}
		name = sanitizeName(name)
	}

	rooms := []string{}
	if v, present := c["rooms"]; present && v != nil {
		list, ok := v.([]any)
		if !ok {
			return Principal{}, errors.New("token rooms is not an array")
		}
		for _, e := range list {
			switch r := e.(type) {
			case nil:
			case string:
				if r == "" {
					continue
				}
				if r == AllRooms && role != RoleAdmin {
					return Principal{}, errors.New(`token rooms "*" requires role admin`)
				}
				rooms = append(rooms, r)
			default:
				return Principal{}, errors.New("token rooms has a non-string entry")
			}
		}
	}

	return Principal{ID: sub, Name: name, Role: role, Rooms: rooms, ExpiresAt: exp.Add(a.leeway)}, nil
}

// sanitizeName drops control characters and invalid UTF-8 from a display name and cuts it to
// maxNameBytes on a rune boundary.
func sanitizeName(s string) string {
	var b strings.Builder
	for _, r := range s {
		if r == utf8.RuneError || r < 0x20 || (r >= 0x7f && r < 0xa0) {
			continue
		}
		if b.Len()+utf8.RuneLen(r) > maxNameBytes {
			break
		}
		b.WriteRune(r)
	}
	return b.String()
}

// checkSegments rejects a compact JWS whose header or payload JSON object repeats a key: parsers
// disagree on which duplicate wins, so a duplicate is a parser differential, never legitimate.
func checkSegments(token string) error {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return errors.New("token is not three segments")
	}
	for _, seg := range parts[:2] {
		raw, err := base64.RawURLEncoding.Strict().DecodeString(seg)
		if err != nil {
			return errors.New("token segment is not base64url")
		}
		if err := noDuplicateKeys(raw); err != nil {
			return err
		}
	}
	return nil
}

// noDuplicateKeys checks that raw is a JSON object with unique top-level keys.
func noDuplicateKeys(raw []byte) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
		return errors.New("token segment is not a JSON object")
	}
	seen := map[string]struct{}{}
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			return errors.New("token segment is not valid JSON")
		}
		key, _ := tok.(string)
		if _, dup := seen[key]; dup {
			return fmt.Errorf("token segment repeats key %q", key)
		}
		seen[key] = struct{}{}
		var skip json.RawMessage
		if err := dec.Decode(&skip); err != nil {
			return errors.New("token segment is not valid JSON")
		}
	}
	return nil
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

// redactAccessToken removes the access_token query parameter from r's URL (and RequestURI), so
// anything that logs the request after authentication never sees the token.
func redactAccessToken(r *http.Request) {
	q := r.URL.Query()
	if !q.Has(accessTokenParam) {
		return
	}
	q.Del(accessTokenParam)
	r.URL.RawQuery = q.Encode()
	r.RequestURI = r.URL.RequestURI()
}

var _ Authenticator = (*JWTAuthenticator)(nil)
