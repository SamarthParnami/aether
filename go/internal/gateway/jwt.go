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
	"unicode"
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
	// MaxTokenLifetimeCap caps JWTConfig.MaxLifetime. A week is already far longer than an access
	// token should live, and the cap keeps maxLifetime+leeway far from time.Duration overflow.
	MaxTokenLifetimeCap = 7 * 24 * time.Hour
	// MaxTokenBytes is the longest token read: a bigger one is abuse, and is refused before any parsing.
	MaxTokenBytes = 8 << 10

	maxSubjectBytes     = 256
	maxNameBytes        = 256
	maxRoomIDBytes      = 128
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
// every key a KeySource hands out, as one of two independent guards (with the alg pin in keyFunc)
// against a buggy source — e.g. one mapping HS256 to a public key's PEM bytes, the classic
// naive-JWKS bug. The HS256 public-material check is a heuristic: it recognises PEM text and DER
// public keys or certificates, not every encoding of public material (a JWK's JSON, a bare RSA
// modulus, …), so a source must still hand out real secrets.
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
	// MaxLifetime bounds exp−iat, and exp−now up to Leeway more (0 → DefaultMaxTokenLifetime; at
	// most MaxTokenLifetimeCap), so a token minted with a far-future exp is refused rather than
	// honoured for years.
	MaxLifetime time.Duration
	// CredentialClaim names the claim that becomes Principal.Credential. If it is set, a token without
	// it is refused. "" (the default) reads no such claim.
	CredentialClaim string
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
// (if any) of JWT or at+jwt (optionally application/-prefixed); its payload has no duplicate keys; its algorithm is the one the
// resolved key's type permits (so `alg: none`, and HS256 signed with a public key as the secret,
// both fail); the signature verifies (strict base64); `iss` equals Issuer; `aud` contains Audience;
// `exp` is present and not past; `nbf`/`iat` are not in the future (each within Leeway); exp−iat and
// exp−now are within MaxLifetime (exp−now gets Leeway on top); and the payload claims below are
// well-formed.
//
// Claims are read by EXACT, case-sensitive key (never via struct tags: encoding/json would also bind
// "ROLE" or "Rooms", a parser differential with JS/Python verifiers):
//   - sub (string, required, not blank, ≤ 256 bytes) → Principal.ID
//   - role (string; absent → student; else student|tutor|admin) → Principal.Role
//   - name (string, optional; control characters stripped, cut to 256 bytes) → Principal.Name
//   - rooms (array of strings, optional; null and "" entries dropped; "*" only with role admin, else
//     ErrWildcardNotAdmin; any other entry must pass ValidRoomID, else the token is refused) →
//     Principal.Rooms (empty when absent: no rooms)
//   - exp + Leeway → Principal.ExpiresAt
type JWTAuthenticator struct {
	keys            KeySource
	leeway          time.Duration
	maxLifetime     time.Duration
	credentialClaim string
	now             func() time.Time
	parser          *jwt.Parser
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
	case cfg.MaxLifetime > MaxTokenLifetimeCap:
		return nil, fmt.Errorf("gateway: JWTConfig.MaxLifetime %v exceeds %v", cfg.MaxLifetime, MaxTokenLifetimeCap)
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
		keys:            cfg.Keys,
		leeway:          leeway,
		maxLifetime:     maxLifetime,
		credentialClaim: cfg.CredentialClaim,
		now:             now,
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
	if len(token) > MaxTokenBytes {
		return Principal{}, fmt.Errorf("%w: token exceeds %d bytes", ErrUnauthenticated, MaxTokenBytes)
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
		// The pin below and checkKey back each other up. checkKey ties key.Alg to the key's Go type;
		// the pin ties the token's alg to key.Alg. Either alone stops an HS256 token from being
		// verified with public material: e.g. a source that labels a public key's PEM bytes EdDSA.
		// The library does not: its HS256 method accepts any []byte, so if both checks were dropped
		// that token would verify (TestJWTKeyTypeCheckedPerToken pins this).
		if err := checkKey(key); err != nil {
			return nil, err
		}
		if t.Method.Alg() != key.Alg {
			return nil, fmt.Errorf("token alg %q does not match the key's %q", t.Method.Alg(), key.Alg)
		}
		return key.Key, nil
	}
}

// acceptedTyp: a JWT access token (RFC 9068 at+jwt) or a plain JWT, each with or without the
// "application/" prefix RFC 7515 §4.1.9 lets a typ omit; anything else (dpop+jwt, logout+jwt, …)
// is a different kind of token that merely shares the signing key.
func acceptedTyp(s string) bool {
	s = strings.ToLower(s)
	s = strings.TrimPrefix(s, "application/")
	return s == "jwt" || s == "at+jwt"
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
		// The claim's value is not echoed: it is the issuer's (or an attacker's) free text.
		return Principal{}, errors.New("token role is not student, tutor or admin (exact spelling)")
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
				if r == AllRooms {
					if role != RoleAdmin {
						return Principal{}, ErrWildcardNotAdmin
					}
				} else if !ValidRoomID(r) {
					return Principal{}, errors.New("token rooms has a malformed entry")
				}
				rooms = append(rooms, r)
			default:
				return Principal{}, errors.New("token rooms has a non-string entry")
			}
		}
	}

	credential := ""
	if a.credentialClaim != "" {
		if credential, _ = c[a.credentialClaim].(string); credential == "" {
			return Principal{}, fmt.Errorf("token %s is missing or not a string", a.credentialClaim)
		}
	}

	return Principal{
		ID: sub, Name: name, Role: role, Rooms: rooms, ExpiresAt: exp.Add(a.leeway), Credential: credential,
	}, nil
}

// ValidRoomID reports whether id is shaped like a room id: not empty, not the AllRooms wildcard, at
// most 128 bytes, valid UTF-8 with no U+FFFD (encoding/json turns invalid UTF-8 into it), and no
// whitespace or control characters ("Physics 101" is not a room id; "physics-101" is). Invisible
// and private characters are refused too: format characters (Unicode Cf: zero-width space and
// joiners, word joiner, BOM, soft hyphen, the bidi embeddings, overrides and isolates), private-use
// characters (Co) and noncharacters (U+FDD0–U+FDEF and every U+xxFFFE/U+xxFFFF). They would let
// two room ids look identical, or reorder the text of a log line that prints one. Room ids
// become store keys and channel names and are matched byte for byte. A token's rooms claim must
// follow it (a malformed entry refuses the token: it is an issuer bug), and so should anything that
// mints a token or picks a room id.
func ValidRoomID(id string) bool {
	if id == "" || id == AllRooms || len(id) > maxRoomIDBytes || !utf8.ValidString(id) {
		return false
	}
	for _, c := range id {
		if unicode.IsSpace(c) || Hidden(c) {
			return false
		}
	}
	return true
}

// Hidden reports whether c has no place in an id, because a person would not see it, or would see
// something else: a control, format, private-use or broken character, or a noncharacter.
func Hidden(c rune) bool {
	return c == utf8.RuneError || unicode.IsControl(c) ||
		unicode.Is(unicode.Cf, c) || unicode.Is(unicode.Co, c) || isNoncharacter(c)
}

// isNoncharacter reports the 66 Unicode noncharacters: U+FDD0–U+FDEF and the last two code points
// of every plane.
func isNoncharacter(c rune) bool {
	return (c >= 0xFDD0 && c <= 0xFDEF) || c&0xFFFE == 0xFFFE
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
	// A token-like pair url.ParseQuery skipped or does not match (`access_token=T;x`, `T%zz`,
	// ACCESS_TOKEN=T) is a parser differential: a proxy may read it as the token. Refuse.
	if rawAccessTokenPairs(r.URL.RawQuery) != len(params) {
		return "", fmt.Errorf("%w: malformed %s query parameter", ErrUnauthenticated, accessTokenParam)
	}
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

// redactAccessToken removes every access_token pair from r's raw query (and RequestURI), so
// anything that logs the request after authentication never sees the token. It works on the raw
// query rather than url.ParseQuery's result: ParseQuery silently skips a pair it cannot parse
// (`access_token=T;room=r1`, `access_token=T%zz`), which would leave T in the URL. A pair goes if any
// ;-separated part of it has a key that, best-effort unescaped, equals access_token in any case.
// Other pairs are kept byte-for-byte.
func redactAccessToken(r *http.Request) {
	if r.URL.RawQuery == "" {
		return
	}
	pairs := strings.Split(r.URL.RawQuery, "&")
	kept := pairs[:0]
	for _, pair := range pairs {
		if !isAccessTokenPair(pair) {
			kept = append(kept, pair)
		}
	}
	if len(kept) == len(pairs) {
		return
	}
	r.URL.RawQuery = strings.Join(kept, "&")
	r.RequestURI = r.URL.RequestURI()
}

// rawAccessTokenPairs counts the &-separated pairs of a raw query that redactAccessToken removes.
func rawAccessTokenPairs(rawQuery string) int {
	n := 0
	if rawQuery == "" {
		return 0
	}
	for pair := range strings.SplitSeq(rawQuery, "&") {
		if isAccessTokenPair(pair) {
			n++
		}
	}
	return n
}

func isAccessTokenPair(pair string) bool {
	for part := range strings.SplitSeq(pair, ";") {
		key, _, _ := strings.Cut(part, "=")
		if strings.EqualFold(lenientUnescape(key), accessTokenParam) {
			return true
		}
	}
	return false
}

// lenientUnescape decodes every well-formed %XX escape, leaving malformed ones as they are. ('+'
// is left alone: it decodes to a space, and no key with a space can match access_token.)
func lenientUnescape(s string) string {
	if !strings.Contains(s, "%") {
		return s
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		switch {
		case s[i] == '%' && i+2 < len(s) && isHex(s[i+1]) && isHex(s[i+2]):
			b.WriteByte(unhex(s[i+1])<<4 | unhex(s[i+2]))
			i += 2
		default:
			b.WriteByte(s[i])
		}
	}
	return b.String()
}

func isHex(c byte) bool {
	return ('0' <= c && c <= '9') || ('a' <= c && c <= 'f') || ('A' <= c && c <= 'F')
}

func unhex(c byte) byte {
	switch {
	case c <= '9':
		return c - '0'
	case c <= 'F':
		return c - 'A' + 10
	default:
		return c - 'a' + 10
	}
}

var (
	_ Authenticator = (*JWTAuthenticator)(nil)
	_ TokenVerifier = (*JWTAuthenticator)(nil)
)
