package gateway_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/coder/websocket"
	"github.com/golang-jwt/jwt/v5"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/gateway"
)

const (
	testIssuer   = "https://signin.example.com"
	testAudience = "aether"
)

// testNow is the verifier's fixed clock in the table tests.
var testNow = time.Unix(1_800_000_000, 0)

// testKeys are generated once: RSA-2048 generation is slow under -race.
type testKeys struct {
	edPriv, edOther ed25519.PrivateKey
	edPub           ed25519.PublicKey
	rsaPriv         *rsa.PrivateKey
	hsSecret        []byte
	edPubPEM        []byte
	rsaPubPEM       []byte
}

var (
	keysOnce sync.Once
	keys     testKeys
)

func mustKeys(t *testing.T) testKeys {
	t.Helper()
	keysOnce.Do(func() {
		var err error
		if keys.edPub, keys.edPriv, err = ed25519.GenerateKey(rand.Reader); err != nil {
			panic(err)
		}
		if _, keys.edOther, err = ed25519.GenerateKey(rand.Reader); err != nil {
			panic(err)
		}
		if keys.rsaPriv, err = rsa.GenerateKey(rand.Reader, 2048); err != nil {
			panic(err)
		}
		keys.hsSecret = []byte("0123456789abcdef0123456789abcdef") // 32 bytes
		keys.edPubPEM = pubPEM(keys.edPub)
		keys.rsaPubPEM = pubPEM(&keys.rsaPriv.PublicKey)
	})
	return keys
}

func pubPEM(pub any) []byte {
	der, err := x509.MarshalPKIXPublicKey(pub)
	if err != nil {
		panic(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der})
}

// baseClaims is a valid claim set at testNow; cases mutate a copy.
func baseClaims() jwt.MapClaims {
	return jwt.MapClaims{
		"iss":   testIssuer,
		"aud":   testAudience,
		"sub":   "user-42",
		"name":  "Ada",
		"role":  "tutor",
		"rooms": []string{"class-a", "class-b"},
		"iat":   testNow.Add(-time.Minute).Unix(),
		"nbf":   testNow.Add(-time.Minute).Unix(),
		"exp":   testNow.Add(time.Hour).Unix(),
	}
}

func sign(t *testing.T, method jwt.SigningMethod, key any, claims jwt.MapClaims) string {
	t.Helper()
	s, err := jwt.NewWithClaims(method, claims).SignedString(key)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func newAuth(t *testing.T, ks gateway.KeySource) *gateway.JWTAuthenticator {
	t.Helper()
	a, err := gateway.NewJWTAuthenticator(gateway.JWTConfig{
		Issuer: testIssuer, Audience: testAudience, Keys: ks, Now: func() time.Time { return testNow },
	})
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func edAuth(t *testing.T) *gateway.JWTAuthenticator {
	t.Helper()
	ks, err := gateway.ParsePublicKeyPEM(mustKeys(t).edPubPEM)
	if err != nil {
		t.Fatal(err)
	}
	return newAuth(t, ks)
}

func with(mut func(jwt.MapClaims)) jwt.MapClaims {
	c := baseClaims()
	mut(c)
	return c
}

// noneToken builds an unsigned `alg: none` token by hand (the library refuses to mint one without
// its unsafe sentinel key, which is exactly the token an attacker would send).
func noneToken(t *testing.T, claims jwt.MapClaims) string {
	t.Helper()
	s, err := jwt.NewWithClaims(jwt.SigningMethodNone, claims).SignedString(jwt.UnsafeAllowNoneSignatureType)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestJWTVerify(t *testing.T) {
	k := mustKeys(t)
	edPEMKey, err := gateway.ParsePublicKeyPEM(k.edPubPEM)
	if err != nil {
		t.Fatal(err)
	}
	rsaPEMKey, err := gateway.ParsePublicKeyPEM(k.rsaPubPEM)
	if err != nil {
		t.Fatal(err)
	}
	hsKey, err := gateway.NewHS256Key(k.hsSecret)
	if err != nil {
		t.Fatal(err)
	}
	ed, rs, hs := newAuth(t, edPEMKey), newAuth(t, rsaPEMKey), newAuth(t, hsKey)
	leeway := gateway.DefaultJWTLeeway

	cases := []struct {
		name    string
		auth    *gateway.JWTAuthenticator
		token   func() string
		wantErr error // nil → accepted; otherwise errors.Is target (beyond ErrUnauthenticated)
	}{
		{"valid EdDSA", ed, func() string { return sign(t, jwt.SigningMethodEdDSA, k.edPriv, baseClaims()) }, nil},
		{"valid RS256", rs, func() string { return sign(t, jwt.SigningMethodRS256, k.rsaPriv, baseClaims()) }, nil},
		{"valid HS256", hs, func() string { return sign(t, jwt.SigningMethodHS256, k.hsSecret, baseClaims()) }, nil},
		{"aud as array containing ours", ed, func() string {
			return sign(t, jwt.SigningMethodEdDSA, k.edPriv, with(func(c jwt.MapClaims) { c["aud"] = []string{"other", testAudience} }))
		}, nil},
		{"expired within leeway is accepted", ed, func() string {
			return sign(t, jwt.SigningMethodEdDSA, k.edPriv, with(func(c jwt.MapClaims) { c["exp"] = testNow.Add(-leeway / 2).Unix() }))
		}, nil},
		{"expired", ed, func() string {
			return sign(t, jwt.SigningMethodEdDSA, k.edPriv, with(func(c jwt.MapClaims) { c["exp"] = testNow.Add(-leeway - time.Second).Unix() }))
		}, jwt.ErrTokenExpired},
		{"missing exp", ed, func() string {
			return sign(t, jwt.SigningMethodEdDSA, k.edPriv, with(func(c jwt.MapClaims) { delete(c, "exp") }))
		}, jwt.ErrTokenRequiredClaimMissing},
		{"not yet valid (nbf)", ed, func() string {
			return sign(t, jwt.SigningMethodEdDSA, k.edPriv, with(func(c jwt.MapClaims) { c["nbf"] = testNow.Add(leeway + time.Minute).Unix() }))
		}, jwt.ErrTokenNotValidYet},
		{"issued in the future (iat)", ed, func() string {
			return sign(t, jwt.SigningMethodEdDSA, k.edPriv, with(func(c jwt.MapClaims) { c["iat"] = testNow.Add(leeway + time.Minute).Unix() }))
		}, jwt.ErrTokenUsedBeforeIssued},
		{"wrong audience", ed, func() string {
			return sign(t, jwt.SigningMethodEdDSA, k.edPriv, with(func(c jwt.MapClaims) { c["aud"] = "some-other-service" }))
		}, jwt.ErrTokenInvalidAudience},
		{"missing audience", ed, func() string {
			return sign(t, jwt.SigningMethodEdDSA, k.edPriv, with(func(c jwt.MapClaims) { delete(c, "aud") }))
		}, jwt.ErrTokenRequiredClaimMissing},
		{"wrong issuer", ed, func() string {
			return sign(t, jwt.SigningMethodEdDSA, k.edPriv, with(func(c jwt.MapClaims) { c["iss"] = "https://evil.example.com" }))
		}, jwt.ErrTokenInvalidIssuer},
		{"signed by another key (forged)", ed, func() string { return sign(t, jwt.SigningMethodEdDSA, k.edOther, baseClaims()) }, jwt.ErrTokenSignatureInvalid},
		{"payload tampered after signing", ed, func() string {
			tok := sign(t, jwt.SigningMethodEdDSA, k.edPriv, baseClaims())
			forged := sign(t, jwt.SigningMethodEdDSA, k.edOther, with(func(c jwt.MapClaims) { c["role"] = "admin" }))
			p := strings.Split(tok, ".")
			return p[0] + "." + strings.Split(forged, ".")[1] + "." + p[2] // admin payload, original signature
		}, jwt.ErrTokenSignatureInvalid},
		{"alg none", ed, func() string { return noneToken(t, baseClaims()) }, jwt.ErrTokenSignatureInvalid},
		{"alg none against HS256 key", hs, func() string { return noneToken(t, baseClaims()) }, jwt.ErrTokenSignatureInvalid},
		// Alg confusion: an attacker who knows the PUBLIC key signs HS256 using its bytes as the secret.
		{"HS256 signed with the RSA public key PEM", rs, func() string { return sign(t, jwt.SigningMethodHS256, k.rsaPubPEM, baseClaims()) }, jwt.ErrTokenSignatureInvalid},
		{"HS256 signed with the Ed25519 public key", ed, func() string { return sign(t, jwt.SigningMethodHS256, []byte(k.edPub), baseClaims()) }, jwt.ErrTokenSignatureInvalid},
		{"HS256 signed with the Ed25519 public key PEM", ed, func() string { return sign(t, jwt.SigningMethodHS256, k.edPubPEM, baseClaims()) }, jwt.ErrTokenSignatureInvalid},
		{"RS256 token to an EdDSA key", ed, func() string { return sign(t, jwt.SigningMethodRS256, k.rsaPriv, baseClaims()) }, jwt.ErrTokenSignatureInvalid},
		{"EdDSA token to an HS256 key", hs, func() string { return sign(t, jwt.SigningMethodEdDSA, k.edPriv, baseClaims()) }, jwt.ErrTokenSignatureInvalid},
		{"RS512 (not allowed even with the right RSA key)", rs, func() string { return sign(t, jwt.SigningMethodRS512, k.rsaPriv, baseClaims()) }, jwt.ErrTokenSignatureInvalid},
		{"missing sub", ed, func() string {
			return sign(t, jwt.SigningMethodEdDSA, k.edPriv, with(func(c jwt.MapClaims) { delete(c, "sub") }))
		}, gateway.ErrUnauthenticated},
		{"unknown role", ed, func() string {
			return sign(t, jwt.SigningMethodEdDSA, k.edPriv, with(func(c jwt.MapClaims) { c["role"] = "superuser" }))
		}, gateway.ErrUnauthenticated},
		{"non-string role", ed, func() string {
			return sign(t, jwt.SigningMethodEdDSA, k.edPriv, with(func(c jwt.MapClaims) { c["role"] = 7 }))
		}, gateway.ErrUnauthenticated},
		{"rooms not a string array", ed, func() string {
			return sign(t, jwt.SigningMethodEdDSA, k.edPriv, with(func(c jwt.MapClaims) { c["rooms"] = "class-a" }))
		}, gateway.ErrUnauthenticated},
		{"garbage", ed, func() string { return "not.a.jwt" }, jwt.ErrTokenMalformed},
		{"oversized (validly signed)", ed, func() string {
			return sign(t, jwt.SigningMethodEdDSA, k.edPriv, with(func(c jwt.MapClaims) { c["pad"] = strings.Repeat("a", 8<<10) }))
		}, gateway.ErrUnauthenticated},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p, err := tc.auth.Verify(context.Background(), tc.token())
			if tc.wantErr == nil {
				if err != nil {
					t.Fatalf("rejected a valid token: %v", err)
				}
				if p.ID != "user-42" || p.Name != "Ada" || p.Role != gateway.RoleTutor {
					t.Fatalf("principal = %+v", p)
				}
				return
			}
			if err == nil {
				t.Fatalf("accepted; principal = %+v", p)
			}
			if !errors.Is(err, gateway.ErrUnauthenticated) || !errors.Is(err, tc.wantErr) {
				t.Fatalf("err = %v, want ErrUnauthenticated and %v", err, tc.wantErr)
			}
			if p.ID != "" {
				t.Fatalf("a rejected token still produced principal %+v", p)
			}
		})
	}
}

// fixedSource is a KeySource returning one arbitrary (possibly wrong) key under an arbitrary
// allow-list — the shape of a buggy dynamic source (a naive JWKS).
type fixedSource struct {
	algs []string
	key  gateway.VerificationKey
}

func (s fixedSource) Algorithms() []string { return s.algs }

func (s fixedSource) VerificationKey(context.Context, string) (gateway.VerificationKey, error) {
	return s.key, nil
}

// A KeySource's allow-list must be non-empty, a subset of {HS256, EdDSA, RS256}, and never mix
// HS256 with public-key algorithms (WithValidMethods(nil) would otherwise disable the allow-list).
func TestJWTKeySourceAllowList(t *testing.T) {
	k := mustKeys(t)
	ed := gateway.VerificationKey{Alg: gateway.AlgEdDSA, Key: k.edPub}
	for name, algs := range map[string][]string{
		"nil":          nil,
		"empty":        {},
		"none":         {"none"},
		"HS1":          {"HS1"},
		"RS512":        {gateway.AlgRS256, "RS512"},
		"HS256+RS256":  {gateway.AlgHS256, gateway.AlgRS256},
		"EdDSA+HS256":  {gateway.AlgEdDSA, gateway.AlgHS256},
		"lowercase rs": {"rs256"},
	} {
		if _, err := gateway.NewJWTAuthenticator(gateway.JWTConfig{
			Issuer: testIssuer, Audience: testAudience, Keys: fixedSource{algs: algs, key: ed},
		}); err == nil {
			t.Fatalf("%s: allow-list %v accepted", name, algs)
		}
	}
	if _, err := gateway.NewJWTAuthenticator(gateway.JWTConfig{
		Issuer: testIssuer, Audience: testAudience, Keys: fixedSource{algs: []string{gateway.AlgEdDSA, gateway.AlgRS256}, key: ed},
	}); err != nil {
		t.Fatalf("EdDSA+RS256 (a JWKS with both key types) refused: %v", err)
	}
}

// The keyfunc checks the Go type and strength of every key a source hands out — the review's
// demonstrated attack was a source returning {Alg: HS256, Key: <RSA public key PEM>}, which then
// accepted an HS256 token "signed" with the public PEM (the classic naive-JWKS bug).
func TestJWTKeyTypeCheckedPerToken(t *testing.T) {
	k := mustKeys(t)
	rsaDER, err := x509.MarshalPKIXPublicKey(&k.rsaPriv.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	small, err := rsa.GenerateKey(rand.Reader, 1024)
	if err != nil {
		t.Fatal(err)
	}
	hs := func(key []byte) string { return sign(t, jwt.SigningMethodHS256, key, baseClaims()) }
	for _, tc := range []struct {
		name  string
		src   fixedSource
		token string
	}{
		{"HS256 key = RSA public PEM", fixedSource{[]string{gateway.AlgHS256}, gateway.VerificationKey{Alg: gateway.AlgHS256, Key: k.rsaPubPEM}}, hs(k.rsaPubPEM)},
		{"HS256 key = Ed25519 public PEM", fixedSource{[]string{gateway.AlgHS256}, gateway.VerificationKey{Alg: gateway.AlgHS256, Key: k.edPubPEM}}, hs(k.edPubPEM)},
		{"HS256 key = RSA public DER", fixedSource{[]string{gateway.AlgHS256}, gateway.VerificationKey{Alg: gateway.AlgHS256, Key: rsaDER}}, hs(rsaDER)},
		{"HS256 key too short", fixedSource{[]string{gateway.AlgHS256}, gateway.VerificationKey{Alg: gateway.AlgHS256, Key: []byte("short")}}, hs([]byte("short"))},
		{"HS256 key not []byte", fixedSource{[]string{gateway.AlgHS256}, gateway.VerificationKey{Alg: gateway.AlgHS256, Key: string(k.hsSecret)}}, hs(k.hsSecret)},
		{"RS256 key is PEM bytes", fixedSource{[]string{gateway.AlgRS256}, gateway.VerificationKey{Alg: gateway.AlgRS256, Key: k.rsaPubPEM}}, sign(t, jwt.SigningMethodRS256, k.rsaPriv, baseClaims())},
		{"RS256 key is 1024-bit", fixedSource{[]string{gateway.AlgRS256}, gateway.VerificationKey{Alg: gateway.AlgRS256, Key: &small.PublicKey}}, sign(t, jwt.SigningMethodRS256, small, baseClaims())},
		// Nil keys must be refused, not panic: a typed-nil *rsa.PublicKey passes the type assertion,
		// and a zero rsa.PublicKey has a nil modulus (BitLen would panic on it).
		{"RS256 key is a typed nil", fixedSource{[]string{gateway.AlgRS256}, gateway.VerificationKey{Alg: gateway.AlgRS256, Key: (*rsa.PublicKey)(nil)}}, sign(t, jwt.SigningMethodRS256, k.rsaPriv, baseClaims())},
		{"RS256 key is a zero rsa.PublicKey", fixedSource{[]string{gateway.AlgRS256}, gateway.VerificationKey{Alg: gateway.AlgRS256, Key: &rsa.PublicKey{}}}, sign(t, jwt.SigningMethodRS256, k.rsaPriv, baseClaims())},
		{"RS256 key is nil", fixedSource{[]string{gateway.AlgRS256}, gateway.VerificationKey{Alg: gateway.AlgRS256, Key: nil}}, sign(t, jwt.SigningMethodRS256, k.rsaPriv, baseClaims())},
		{"EdDSA key is a nil slice", fixedSource{[]string{gateway.AlgEdDSA}, gateway.VerificationKey{Alg: gateway.AlgEdDSA, Key: ed25519.PublicKey(nil)}}, sign(t, jwt.SigningMethodEdDSA, k.edPriv, baseClaims())},
		{"EdDSA key is nil", fixedSource{[]string{gateway.AlgEdDSA}, gateway.VerificationKey{Alg: gateway.AlgEdDSA, Key: nil}}, sign(t, jwt.SigningMethodEdDSA, k.edPriv, baseClaims())},
		{"HS256 key is a nil slice", fixedSource{[]string{gateway.AlgHS256}, gateway.VerificationKey{Alg: gateway.AlgHS256, Key: []byte(nil)}}, hs(k.hsSecret)},
		{"EdDSA key is RSA", fixedSource{[]string{gateway.AlgEdDSA}, gateway.VerificationKey{Alg: gateway.AlgEdDSA, Key: &k.rsaPriv.PublicKey}}, sign(t, jwt.SigningMethodEdDSA, k.edPriv, baseClaims())},
		{"key Alg outside allow-list", fixedSource{[]string{gateway.AlgEdDSA}, gateway.VerificationKey{Alg: gateway.AlgRS256, Key: &k.rsaPriv.PublicKey}}, sign(t, jwt.SigningMethodEdDSA, k.edPriv, baseClaims())},
		// An HS256-only source that hands out public PEM bytes labelled EdDSA or RS256. The parser's
		// allow-list passes the HS256 token and the library's HS256 method takes any []byte, so the
		// alg pin (token alg == key.Alg) and checkKey (key.Alg ⇒ Go type) are what refuse it; each
		// is enough alone, and dropping both lets the token verify.
		{"HS256-only source, PEM labelled EdDSA", fixedSource{[]string{gateway.AlgHS256}, gateway.VerificationKey{Alg: gateway.AlgEdDSA, Key: k.rsaPubPEM}}, hs(k.rsaPubPEM)},
		{"HS256-only source, PEM labelled RS256", fixedSource{[]string{gateway.AlgHS256}, gateway.VerificationKey{Alg: gateway.AlgRS256, Key: k.rsaPubPEM}}, hs(k.rsaPubPEM)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := newAuth(t, tc.src).Verify(context.Background(), tc.token)
			if !errors.Is(err, gateway.ErrUnauthenticated) {
				t.Fatalf("accepted (%+v) with err %v", p, err)
			}
		})
	}
	// The same checks guard the constructors.
	if _, err := gateway.NewHS256Key(k.rsaPubPEM); err == nil {
		t.Fatal("NewHS256Key accepted a public key PEM as the secret")
	}
	if _, err := gateway.NewHS256Key(rsaDER); err == nil {
		t.Fatal("NewHS256Key accepted a DER public key as the secret")
	}
	// A non-string kid is refused.
	withKid := jwt.NewWithClaims(jwt.SigningMethodEdDSA, baseClaims())
	withKid.Header["kid"] = 7
	tok, err := withKid.SignedString(k.edPriv)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := edAuth(t).Verify(context.Background(), tok); !errors.Is(err, gateway.ErrUnauthenticated) {
		t.Fatalf("non-string kid accepted: %v", err)
	}
}

// signRaw builds a compact JWS from raw header/payload JSON text (so a test can send exactly the
// bytes an attacker would: duplicate keys, escaped key names, odd types) and signs it with method.
func signRaw(t *testing.T, method jwt.SigningMethod, key any, header, payload string) string {
	t.Helper()
	enc := base64.RawURLEncoding
	signing := enc.EncodeToString([]byte(header)) + "." + enc.EncodeToString([]byte(payload))
	sig, err := method.Sign(signing, key)
	if err != nil {
		t.Fatal(err)
	}
	return signing + "." + enc.EncodeToString(sig)
}

// rawClaims is a valid payload prefix at testNow; tests append extra members (JSON text).
func rawClaims(extra string) string {
	return fmt.Sprintf(`{"iss":%q,"aud":%q,"iat":%d,"nbf":%d,"exp":%d%s}`,
		testIssuer, testAudience, testNow.Add(-time.Minute).Unix(), testNow.Add(-time.Minute).Unix(), testNow.Add(time.Hour).Unix(), extra)
}

const edHeader = `{"alg":"EdDSA","typ":"JWT"}`

// Claims bind by EXACT key. encoding/json struct tags match case-insensitively, so "ROLE", "Role",
// "R\u004fLE", "Rooms" or "SUB" would otherwise bind — a parser differential with JS/Python
// verifiers. Duplicate keys (in either segment, even spelled with escapes) are refused outright.
func TestJWTClaimsExactKeys(t *testing.T) {
	k := mustKeys(t)
	a := edAuth(t)
	type want struct {
		ok    bool
		role  string
		rooms int
	}
	for _, tc := range []struct {
		name, header, extra string
		want                want
	}{
		{"ROLE is not role", edHeader, `,"sub":"u","ROLE":"admin"`, want{true, gateway.RoleStudent, 0}},
		{"Role beside role", edHeader, `,"sub":"u","role":"student","Role":"admin"`, want{true, gateway.RoleStudent, 0}},
		{"escaped ROLE", edHeader, `,"sub":"u","R\u004fLE":"admin"`, want{true, gateway.RoleStudent, 0}},
		{"escaped role is role", edHeader, `,"sub":"u","r\u006fle":"admin"`, want{true, gateway.RoleAdmin, 0}},
		{"Rooms is not rooms", edHeader, `,"sub":"u","role":"admin","Rooms":["*"]`, want{true, gateway.RoleAdmin, 0}},
		{"SUB is not sub", edHeader, `,"SUB":"u"`, want{}},
		{"duplicate sub", edHeader, `,"sub":"a","sub":"b"`, want{}},
		{"duplicate role", edHeader, `,"sub":"u","role":"student","role":"admin"`, want{}},
		{"duplicate role via escape", edHeader, `,"sub":"u","role":"student","r\u006fle":"admin"`, want{}},
		{"duplicate header alg", `{"alg":"EdDSA","alg":"none"}`, `,"sub":"u"`, want{}},
		// Valid value LAST: encoding/json keeps the last duplicate, so the library alone would
		// verify these; only the duplicate-key scan of the HEADER segment refuses them.
		{"duplicate header alg, valid last", `{"alg":"none","alg":"EdDSA"}`, `,"sub":"u"`, want{}},
		{"duplicate header typ, valid last", `{"alg":"EdDSA","typ":"dpop+jwt","typ":"JWT"}`, `,"sub":"u"`, want{}},
		{"duplicate header alg via escape, valid last", `{"\u0061lg":"none","alg":"EdDSA"}`, `,"sub":"u"`, want{}},
		{"crit header", `{"alg":"EdDSA","crit":["exp"]}`, `,"sub":"u"`, want{}},
		{"typ at+jwt", `{"alg":"EdDSA","typ":"at+jwt"}`, `,"sub":"u"`, want{true, gateway.RoleStudent, 0}},
		{"typ application/jwt", `{"alg":"EdDSA","typ":"application/jwt"}`, `,"sub":"u"`, want{true, gateway.RoleStudent, 0}},
		{"typ application/at+jwt", `{"alg":"EdDSA","typ":"application/AT+JWT"}`, `,"sub":"u"`, want{true, gateway.RoleStudent, 0}},
		{"typ application/dpop+jwt", `{"alg":"EdDSA","typ":"application/dpop+jwt"}`, `,"sub":"u"`, want{}},
		{"typ jwt with a suffix", `{"alg":"EdDSA","typ":"JWTx"}`, `,"sub":"u"`, want{}},
		{"typ application/ twice", `{"alg":"EdDSA","typ":"application/application/jwt"}`, `,"sub":"u"`, want{}},
		{"typ absent", `{"alg":"EdDSA"}`, `,"sub":"u"`, want{true, gateway.RoleStudent, 0}},
		{"typ dpop+jwt", `{"alg":"EdDSA","typ":"dpop+jwt"}`, `,"sub":"u"`, want{}},
		{"typ not a string", `{"alg":"EdDSA","typ":1}`, `,"sub":"u"`, want{}},
		{"string exp", edHeader, `,"sub":"u","exp":"9999999999"`, want{}},
		{"huge exp", edHeader, `,"sub":"u","exp":1e300`, want{}},
		{"payload not an object", edHeader, `]`, want{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			payload := rawClaims(tc.extra)
			if tc.name == "string exp" || tc.name == "huge exp" {
				payload = fmt.Sprintf(`{"iss":%q,"aud":%q%s}`, testIssuer, testAudience, tc.extra)
			}
			if tc.name == "payload not an object" {
				payload = `["sub"]`
			}
			p, err := a.Verify(context.Background(), signRaw(t, jwt.SigningMethodEdDSA, k.edPriv, tc.header, payload))
			if !tc.want.ok {
				if !errors.Is(err, gateway.ErrUnauthenticated) {
					t.Fatalf("accepted: %+v (err %v)", p, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("rejected: %v", err)
			}
			if p.Role != tc.want.role || len(p.Rooms) != tc.want.rooms {
				t.Fatalf("principal = %+v, want role %s and %d rooms", p, tc.want.role, tc.want.rooms)
			}
		})
	}
}

// Strict base64: a token re-encoded with different trailing (unused) bits — same bytes, different
// string — is refused, so one signature can't be replayed under many token strings.
func TestJWTStrictBase64(t *testing.T) {
	k := mustKeys(t)
	a := edAuth(t)
	tok := sign(t, jwt.SigningMethodEdDSA, k.edPriv, baseClaims())
	if _, err := a.Verify(context.Background(), tok); err != nil {
		t.Fatal(err)
	}
	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
	// A 64-byte Ed25519 signature is 86 base64url chars: the last char carries 4 unused bits.
	last := tok[len(tok)-1]
	malleated := tok[:len(tok)-1] + string(alphabet[strings.IndexByte(alphabet, last)^1])
	sigs := strings.Split(malleated, ".")[2]
	if raw, err := base64.RawURLEncoding.DecodeString(sigs); err != nil || len(raw) != 64 {
		t.Fatalf("malleation changed the signature bytes: %v", err)
	}
	if _, err := a.Verify(context.Background(), malleated); !errors.Is(err, gateway.ErrUnauthenticated) {
		t.Fatalf("non-canonical base64 signature accepted: %v", err)
	}
}

// Token lifetime and leeway are bounded: exp−iat and exp−now ≤ MaxLifetime (default 24h), and the
// configured leeway may not exceed MaxJWTLeeway.
func TestJWTLifetimeBounds(t *testing.T) {
	k := mustKeys(t)
	a := edAuth(t)
	for name, claims := range map[string]jwt.MapClaims{
		"exp-iat 25h": with(func(c jwt.MapClaims) {
			c["iat"], c["nbf"], c["exp"] = testNow.Unix(), testNow.Unix(), testNow.Add(25*time.Hour).Unix()
		}),
		"no iat, exp in 25h": with(func(c jwt.MapClaims) {
			delete(c, "iat")
			c["exp"] = testNow.Add(25 * time.Hour).Unix()
		}),
		"exp in year 3000": with(func(c jwt.MapClaims) { c["exp"] = int64(32503680000) }),
		// exp−now is 23h (inside the bound) but exp−iat is 25h: only the lifetime check catches it.
		"issued 2h ago for 25h": with(func(c jwt.MapClaims) {
			c["iat"], c["nbf"], c["exp"] = testNow.Add(-2*time.Hour).Unix(), testNow.Add(-2*time.Hour).Unix(), testNow.Add(23*time.Hour).Unix()
		}),
	} {
		if _, err := a.Verify(context.Background(), sign(t, jwt.SigningMethodEdDSA, k.edPriv, claims)); !errors.Is(err, gateway.ErrUnauthenticated) {
			t.Fatalf("%s: accepted (%v)", name, err)
		}
	}
	ks, _ := gateway.ParsePublicKeyPEM(k.edPubPEM)
	lifetimeBoundaries(t, a, gateway.DefaultMaxTokenLifetime, gateway.DefaultJWTLeeway)
	for _, b := range []struct{ maxLifetime, leeway time.Duration }{
		{time.Hour, time.Minute},
		{gateway.MaxTokenLifetimeCap, gateway.MaxJWTLeeway},
	} {
		wide, err := gateway.NewJWTAuthenticator(gateway.JWTConfig{
			Issuer: testIssuer, Audience: testAudience, Keys: ks, MaxLifetime: b.maxLifetime, Leeway: b.leeway,
			Now: func() time.Time { return testNow },
		})
		if err != nil {
			t.Fatal(err)
		}
		lifetimeBoundaries(t, wide, b.maxLifetime, b.leeway)
	}
	short, err := gateway.NewJWTAuthenticator(gateway.JWTConfig{
		Issuer: testIssuer, Audience: testAudience, Keys: ks, MaxLifetime: 30 * time.Minute, Now: func() time.Time { return testNow },
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := short.Verify(context.Background(), sign(t, jwt.SigningMethodEdDSA, k.edPriv, baseClaims())); err == nil {
		t.Fatal("a 61-minute token passed a 30-minute MaxLifetime")
	}
	for _, cfg := range []gateway.JWTConfig{
		{Issuer: testIssuer, Audience: testAudience, Keys: ks, Leeway: gateway.MaxJWTLeeway + time.Second},
		{Issuer: testIssuer, Audience: testAudience, Keys: ks, MaxLifetime: -time.Hour},
		{Issuer: testIssuer, Audience: testAudience, Keys: ks, MaxLifetime: gateway.MaxTokenLifetimeCap + time.Second},
	} {
		if _, err := gateway.NewJWTAuthenticator(cfg); err == nil {
			t.Fatalf("config %+v accepted", cfg)
		}
	}
	if _, err := gateway.NewJWTAuthenticator(gateway.JWTConfig{Issuer: testIssuer, Audience: testAudience, Keys: ks, Leeway: gateway.MaxJWTLeeway}); err != nil {
		t.Fatalf("leeway at the cap refused: %v", err)
	}
}

// lifetimeBoundaries pins both lifetime bounds at their edges for an authenticator with the given
// MaxLifetime and leeway: exp−now may reach MaxLifetime+leeway (a token with no iat), exp−iat may
// reach MaxLifetime exactly, and one second past either is refused.
func lifetimeBoundaries(t *testing.T, a *gateway.JWTAuthenticator, maxLifetime, leeway time.Duration) {
	t.Helper()
	k := mustKeys(t)
	noIat := func(expIn time.Duration) jwt.MapClaims {
		return with(func(c jwt.MapClaims) {
			delete(c, "iat")
			c["exp"] = testNow.Add(expIn).Unix()
		})
	}
	issued := func(ago, lifetime time.Duration) jwt.MapClaims {
		return with(func(c jwt.MapClaims) {
			iat := testNow.Add(-ago)
			c["iat"], c["nbf"], c["exp"] = iat.Unix(), iat.Unix(), iat.Add(lifetime).Unix()
		})
	}
	for _, tc := range []struct {
		name   string
		claims jwt.MapClaims
		ok     bool
	}{
		{"no iat, exp−now = MaxLifetime", noIat(maxLifetime), true},
		{"no iat, exp−now = MaxLifetime+leeway", noIat(maxLifetime + leeway), true},
		{"no iat, exp−now = MaxLifetime+leeway+1s", noIat(maxLifetime + leeway + time.Second), false},
		{"iat now, exp−iat = MaxLifetime", issued(0, maxLifetime), true},
		// exp−now is MaxLifetime+1s, inside the leeway: only the exp−iat bound refuses it.
		{"iat now, exp−iat = MaxLifetime+1s", issued(0, maxLifetime+time.Second), false},
		{"iat 30m ago, exp−iat = MaxLifetime", issued(30*time.Minute, maxLifetime), true},
		{"iat 30m ago, exp−iat = MaxLifetime+1s", issued(30*time.Minute, maxLifetime+time.Second), false},
	} {
		_, err := a.Verify(context.Background(), sign(t, jwt.SigningMethodEdDSA, k.edPriv, tc.claims))
		if tc.ok != (err == nil) {
			t.Fatalf("MaxLifetime %v leeway %v, %s: ok = %v, err = %v", maxLifetime, leeway, tc.name, tc.ok, err)
		}
	}
}

// sub, name and rooms are validated: a blank or oversized sub is refused; name is cleaned and
// bounded; "*" requires role admin; null and "" room entries are dropped; non-string entries and
// entries not shaped like a room id (whitespace, control characters, U+FFFD, > 128 bytes) refuse.
func TestJWTClaimShapes(t *testing.T) {
	k := mustKeys(t)
	a := edAuth(t)
	verify := func(mut func(jwt.MapClaims)) (gateway.Principal, error) {
		return a.Verify(context.Background(), sign(t, jwt.SigningMethodEdDSA, k.edPriv, with(mut)))
	}
	for name, mut := range map[string]func(jwt.MapClaims){
		"blank sub":             func(c jwt.MapClaims) { c["sub"] = " \t " },
		"numeric sub":           func(c jwt.MapClaims) { c["sub"] = 42 },
		"257-byte sub":          func(c jwt.MapClaims) { c["sub"] = strings.Repeat("s", 257) },
		"tutor with *":          func(c jwt.MapClaims) { c["rooms"] = []any{"class-a", "*"} },
		"tutor junk then *":     func(c jwt.MapClaims) { c["rooms"] = []any{nil, "", "*"} },
		"student with *":        func(c jwt.MapClaims) { c["role"], c["rooms"] = "student", []any{"*"} },
		"no role (student) *":   func(c jwt.MapClaims) { delete(c, "role"); c["rooms"] = []any{"*"} },
		"numeric room":          func(c jwt.MapClaims) { c["rooms"] = []any{"class-a", 7} },
		"nested room":           func(c jwt.MapClaims) { c["rooms"] = []any{[]any{"class-a"}} },
		"numeric name":          func(c jwt.MapClaims) { c["name"] = 1 },
		"role Admin":            func(c jwt.MapClaims) { c["role"] = "Admin" },
		"role ADMIN":            func(c jwt.MapClaims) { c["role"] = "ADMIN" },
		"role admin+space":      func(c jwt.MapClaims) { c["role"] = "admin " },
		"role space+admin":      func(c jwt.MapClaims) { c["role"] = " admin" },
		"role Tutor":            func(c jwt.MapClaims) { c["role"] = "Tutor" },
		"role Admin, rooms all": func(c jwt.MapClaims) { c["role"], c["rooms"] = "Admin", []any{"*"} },
		"role ADMIN, rooms all": func(c jwt.MapClaims) { c["role"], c["rooms"] = "ADMIN", []any{"*"} },
		"role admin+space, all": func(c jwt.MapClaims) { c["role"], c["rooms"] = "admin ", []any{"*"} },
		"room with ZWSP":        func(c jwt.MapClaims) { c["rooms"] = []any{"class\u200ba"} },
		"room with RLO":         func(c jwt.MapClaims) { c["rooms"] = []any{"class\u202ea"} },
		"room private use":      func(c jwt.MapClaims) { c["rooms"] = []any{"class\ue000a"} },
		"room with a space":     func(c jwt.MapClaims) { c["rooms"] = []any{"class-a", "class b"} },
		"room with a tab":       func(c jwt.MapClaims) { c["rooms"] = []any{"class\tb"} },
		"room with a newline":   func(c jwt.MapClaims) { c["rooms"] = []any{"class-a\n"} },
		"room with NUL":         func(c jwt.MapClaims) { c["rooms"] = []any{"class-a\x00"} },
		"room with ESC":         func(c jwt.MapClaims) { c["rooms"] = []any{"class\x1ba"} },
		"room with DEL":         func(c jwt.MapClaims) { c["rooms"] = []any{"class\x7fa"} },
		"room with NBSP":        func(c jwt.MapClaims) { c["rooms"] = []any{"class\u00a0a"} },
		"room with U+2028":      func(c jwt.MapClaims) { c["rooms"] = []any{"class\u2028a"} },
		"room with U+FFFD":      func(c jwt.MapClaims) { c["rooms"] = []any{"class\ufffda"} },
		"room invalid UTF-8":    func(c jwt.MapClaims) { c["rooms"] = []any{"class\xffa"} }, // json writes U+FFFD
		"whitespace room":       func(c jwt.MapClaims) { c["rooms"] = []any{" "} },
		"129-byte room":         func(c jwt.MapClaims) { c["rooms"] = []any{strings.Repeat("r", 129)} },
	} {
		p, err := verify(mut)
		if !errors.Is(err, gateway.ErrUnauthenticated) {
			t.Fatalf("%s: accepted %+v (%v)", name, p, err)
		}
		// "*" for a non-admin has its own reason (a log line can tell a mis-minted token apart);
		// no other refusal carries it.
		if wild := strings.HasSuffix(name, "*"); errors.Is(err, gateway.ErrWildcardNotAdmin) != wild {
			t.Fatalf("%s: errors.Is(err, ErrWildcardNotAdmin) = %v, want %v (%v)", name, !wild, wild, err)
		}
	}

	p, err := verify(func(c jwt.MapClaims) { c["role"], c["rooms"] = "admin", []any{"*"} })
	if err != nil || len(p.Rooms) != 1 || p.Rooms[0] != gateway.AllRooms {
		t.Fatalf("admin *: %+v %v", p, err)
	}
	p, err = verify(func(c jwt.MapClaims) { c["rooms"] = []any{nil, "", "class-a", nil} })
	if err != nil || strings.Join(p.Rooms, ",") != "class-a" {
		t.Fatalf("null/empty entries: %+v %v", p, err)
	}
	long := strings.Repeat("r", 128)
	p, err = verify(func(c jwt.MapClaims) { c["rooms"] = []any{long, "कक्षा-७", "class_a.b:c"} })
	if err != nil || strings.Join(p.Rooms, ",") != long+",कक्षा-७,class_a.b:c" {
		t.Fatalf("well-formed rooms: %+v %v", p, err)
	}
	p, err = verify(func(c jwt.MapClaims) { c["rooms"] = nil })
	if err != nil || p.Rooms == nil || len(p.Rooms) != 0 {
		t.Fatalf("rooms null: %+v %v", p, err)
	}
	p, err = verify(func(c jwt.MapClaims) { c["name"] = "Ada\x00\x1b[31m Love\u0085lace\n" })
	if err != nil || p.Name != "Ada[31m Lovelace" {
		t.Fatalf("name = %q (%v), want control characters stripped", p.Name, err)
	}
	p, err = verify(func(c jwt.MapClaims) { c["name"] = strings.Repeat("é", 200) }) // 400 bytes
	if err != nil || len(p.Name) > 256 || !utf8.ValidString(p.Name) || len(p.Name) < 254 {
		t.Fatalf("long name: %d bytes valid=%v (%v)", len(p.Name), utf8.ValidString(p.Name), err)
	}
	p, err = verify(func(c jwt.MapClaims) { c["name"] = nil })
	if err != nil || p.Name != "" {
		t.Fatalf("null name: %+v %v", p, err)
	}
}

// A refused role claim is not echoed into the error: the claim is the issuer's (or an attacker's)
// free text, and an error can reach a log or a response. Both the token path (Verify) and
// ParseRole itself are checked, with a role carrying a bidi override and markup.
func TestRoleErrorsDoNotEchoTheClaim(t *testing.T) {
	const role = "Admin\u202e<x>"
	k := mustKeys(t)
	_, err := edAuth(t).Verify(context.Background(),
		sign(t, jwt.SigningMethodEdDSA, k.edPriv, with(func(c jwt.MapClaims) { c["role"] = role })))
	if err == nil {
		t.Fatalf("role %q accepted", role)
	}
	if msg := err.Error(); strings.Contains(msg, role) || strings.Contains(msg, "<x>") || strings.Contains(msg, "\u202e") {
		t.Errorf("Verify error echoes the role claim: %q", msg)
	}
	if _, err := gateway.ParseRole(role); err == nil {
		t.Fatalf("ParseRole(%q) accepted", role)
	} else if msg := err.Error(); strings.Contains(msg, role) || strings.Contains(msg, "<x>") || strings.Contains(msg, "\u202e") {
		t.Errorf("ParseRole error echoes its input: %q", msg)
	}
}

// ValidRoomID is the one room-id rule, shared by the rooms claim, the gateway's Join and the
// sign-in mint: printable, no whitespace, at most 128 bytes, valid UTF-8, never "*" (that is the
// AllRooms grant, not a room).
func TestValidRoomID(t *testing.T) {
	for _, id := range []string{"class-a", "a", strings.Repeat("r", 128), "कक्षा-७", "class_a.b:c", "Physics101", "x/y#z", "x\ufdcfy", "x\ufdf0y"} {
		if !gateway.ValidRoomID(id) {
			t.Errorf("ValidRoomID(%q) = false, want true", id)
		}
	}
	for _, id := range []string{
		"", gateway.AllRooms, strings.Repeat("r", 129), strings.Repeat("क", 43), // 129 bytes
		"Physics 101", " class-a", "class-a ", "class\tb", "class\nb", "class\rb", "class\x00b", "class\x1bb",
		"class\x7fb", "class\u0085b", "class\u00a0b", "class\u2028b", "class\u3000b", "class\ufffdb", "class\xffb", "\xc0\x80",
		// Format characters (Cf): zero-width space, ZWNJ, ZWJ, word joiner, BOM, soft hyphen, RLO,
		// LRI, PDI, Arabic letter mark, invisible plus.
		"class\u200bb", "class\u200cb", "class\u200db", "class\u2060b", "\ufeffclass", "class\u00adb",
		"class\u202eb", "class\u2066b", "class\u2069b", "class\u061cb", "class\u2064b",
		// Private use (Co) and noncharacters.
		"class\ue000b", "class\uf8ffb", "class\U000f0000b", "class\U0010fffdb",
		"class\ufdd0b", "class\ufdefb", "class\ufffeb", "class\uffffb", "class\U0001fffeb", "class\U0010ffffb",
	} {
		if gateway.ValidRoomID(id) {
			t.Errorf("ValidRoomID(%q) = true, want false", id)
		}
	}
}

// Authenticate strips access_token from the request URL (accepted or not), so a later access log
// never records it; other query parameters survive. That includes pairs url.ParseQuery skips (a
// ';' in the pair, a bad escape) and other spellings of the key — those are also refused.
func TestJWTRedactsAccessTokenRawPairs(t *testing.T) {
	k := mustKeys(t)
	a := edAuth(t)
	tok := sign(t, jwt.SigningMethodEdDSA, k.edPriv, baseClaims())
	for _, tc := range []struct {
		name, query string
		ok          bool
		keep        string // a pair that must survive, byte-for-byte
	}{
		{"semicolon after", "room=r1&access_token=" + tok + ";room=r2", false, "room=r1"},
		{"semicolon before", "room=r1&x=1;access_token=" + tok, false, "room=r1"},
		{"bad escape", "access_token=" + tok + "%zz&room=r1", false, "room=r1"},
		{"upper-case key", "ACCESS_TOKEN=" + tok + "&room=r1", false, "room=r1"},
		{"mixed-case key", "room=r1&Access_Token=" + tok, false, "room=r1"},
		{"escaped key", "access%5Ftoken=" + tok + "&room=r1", true, "room=r1"},
		{"escaped key, bad escape in value", "access%5ftoken=" + tok + "%z&room=%41", false, "room=%41"},
		{"key without value", "access_token&room=r1", false, "room=r1"},
		{"key escaped at its end", "room=r1&access_toke%6E=" + tok, true, "room=r1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, "/v1/ws?"+tc.query, nil)
			_, err := a.Authenticate(context.Background(), r)
			if tc.ok != (err == nil) {
				t.Fatalf("ok = %v, err = %v", tc.ok, err)
			}
			for _, part := range strings.Split(tok, ".") {
				if strings.Contains(r.URL.String(), part) || strings.Contains(r.RequestURI, part) {
					t.Fatalf("token still in URL %q / RequestURI %q", r.URL, r.RequestURI)
				}
			}
			if !slices.Contains(strings.Split(r.URL.RawQuery, "&"), tc.keep) || !strings.Contains(r.RequestURI, tc.keep) {
				t.Fatalf("pair %q lost: RawQuery %q, RequestURI %q", tc.keep, r.URL.RawQuery, r.RequestURI)
			}
		})
	}
}

func TestJWTRedactsAccessToken(t *testing.T) {
	k := mustKeys(t)
	a := edAuth(t)
	for name, tok := range map[string]string{
		"valid":  sign(t, jwt.SigningMethodEdDSA, k.edPriv, baseClaims()),
		"forged": sign(t, jwt.SigningMethodEdDSA, k.edOther, baseClaims()),
	} {
		r := httptest.NewRequest(http.MethodGet, "/v1/ws?room=r1&access_token="+url.QueryEscape(tok), nil)
		_, _ = a.Authenticate(context.Background(), r)
		for _, part := range strings.Split(tok, ".") {
			if strings.Contains(r.URL.String(), part) || strings.Contains(r.RequestURI, part) {
				t.Fatalf("%s: token still in URL %q / RequestURI %q", name, r.URL, r.RequestURI)
			}
		}
		if r.URL.Query().Get("room") != "r1" {
			t.Fatalf("%s: other parameters lost: %q", name, r.URL.RawQuery)
		}
	}
}

// The principal carries role (defaulting to student), rooms (never nil), and exp + leeway.
func TestJWTPrincipalClaims(t *testing.T) {
	k := mustKeys(t)
	a := edAuth(t)
	exp := testNow.Add(time.Hour)

	for _, tc := range []struct {
		role, want string
	}{{"", gateway.RoleStudent}, {"student", gateway.RoleStudent}, {"tutor", gateway.RoleTutor}, {"admin", gateway.RoleAdmin}} {
		claims := with(func(c jwt.MapClaims) {
			if tc.role == "" {
				delete(c, "role")
			} else {
				c["role"] = tc.role
			}
		})
		p, err := a.Verify(context.Background(), sign(t, jwt.SigningMethodEdDSA, k.edPriv, claims))
		if err != nil {
			t.Fatalf("role %q: %v", tc.role, err)
		}
		if p.Role != tc.want {
			t.Fatalf("role %q → %q, want %q", tc.role, p.Role, tc.want)
		}
		if got := strings.Join(p.Rooms, ","); got != "class-a,class-b" {
			t.Fatalf("rooms = %q", got)
		}
		if want := exp.Add(gateway.DefaultJWTLeeway); !p.ExpiresAt.Equal(want) {
			t.Fatalf("ExpiresAt = %v, want exp+leeway %v", p.ExpiresAt, want)
		}
	}

	// A token naming no rooms is authenticated but scoped to NO rooms: Rooms is non-nil (nil would
	// mean unrestricted).
	p, err := a.Verify(context.Background(), sign(t, jwt.SigningMethodEdDSA, k.edPriv, with(func(c jwt.MapClaims) { delete(c, "rooms") })))
	if err != nil {
		t.Fatal(err)
	}
	if p.Rooms == nil || len(p.Rooms) != 0 {
		t.Fatalf("rooms = %#v, want a non-nil empty slice", p.Rooms)
	}
}

// Leeway < 0 disables the skew allowance: a token 1s past exp is rejected and ExpiresAt == exp.
func TestJWTNoLeeway(t *testing.T) {
	k := mustKeys(t)
	ks, _ := gateway.ParsePublicKeyPEM(k.edPubPEM)
	a, err := gateway.NewJWTAuthenticator(gateway.JWTConfig{
		Issuer: testIssuer, Audience: testAudience, Keys: ks, Leeway: -1, Now: func() time.Time { return testNow },
	})
	if err != nil {
		t.Fatal(err)
	}
	expired := sign(t, jwt.SigningMethodEdDSA, k.edPriv, with(func(c jwt.MapClaims) { c["exp"] = testNow.Add(-time.Second).Unix() }))
	if _, err := a.Verify(context.Background(), expired); !errors.Is(err, jwt.ErrTokenExpired) {
		t.Fatalf("err = %v, want expired", err)
	}
	p, err := a.Verify(context.Background(), sign(t, jwt.SigningMethodEdDSA, k.edPriv, baseClaims()))
	if err != nil {
		t.Fatal(err)
	}
	if !p.ExpiresAt.Equal(testNow.Add(time.Hour)) {
		t.Fatalf("ExpiresAt = %v, want exactly exp", p.ExpiresAt)
	}
}

// The token is read from `Authorization: Bearer` or `access_token`; ambiguity is rejected.
func TestJWTTokenSources(t *testing.T) {
	k := mustKeys(t)
	a := edAuth(t)
	tok := sign(t, jwt.SigningMethodEdDSA, k.edPriv, baseClaims())

	req := func(query string, auth ...string) *http.Request {
		r := httptest.NewRequest(http.MethodGet, "/v1/ws"+query, nil)
		for _, h := range auth {
			r.Header.Add("Authorization", h)
		}
		return r
	}
	q := "?access_token=" + url.QueryEscape(tok)
	for _, tc := range []struct {
		name string
		r    *http.Request
		ok   bool
	}{
		{"Bearer header", req("", "Bearer "+tok), true},
		{"lower-case scheme", req("", "bearer "+tok), true},
		{"query parameter", req(q), true},
		{"no token", req(""), false},
		{"Basic scheme", req("", "Basic dXNlcjpwYXNz"), false},
		{"valid JWT under Basic", req("", "Basic "+tok), false},
		{"valid JWT under DPoP", req("", "DPoP "+tok), false},
		{"valid JWT under Token", req("", "Token "+tok), false},
		{"valid JWT, no scheme", req("", tok), false},
		{"Bearer without a token", req("", "Bearer "), false},
		{"header and query both", req(q, "Bearer "+tok), false},
		{"two Authorization headers", req("", "Bearer "+tok, "Bearer "+tok), false},
		{"query parameter twice", req(q + "&access_token=" + url.QueryEscape(tok)), false},
		{"empty query parameter", req("?access_token="), false},
		// A second token-like pair that url.ParseQuery skips or doesn't match is a second credential
		// as far as a proxy is concerned: refused rather than resolved one way.
		{"header and ACCESS_TOKEN", req("?ACCESS_TOKEN="+url.QueryEscape(tok), "Bearer "+tok), false},
		{"query and a skipped access_token", req(q + "&access_token=" + tok + "%zz"), false},
		{"query and a ;-joined access_token", req(q + "&x=1;access_token=" + tok), false},
		{"header and a ;-joined access_token", req("?x=1;access_token="+tok, "Bearer "+tok), false},
		{"header and an unrelated query", req("?room=r1&access=1&token=2", "Bearer "+tok), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := a.Authenticate(context.Background(), tc.r)
			if tc.ok != (err == nil) {
				t.Fatalf("ok = %v, err = %v", tc.ok, err)
			}
			if !tc.ok && !errors.Is(err, gateway.ErrUnauthenticated) {
				t.Fatalf("err = %v, want ErrUnauthenticated", err)
			}
			if tc.ok && p.ID != "user-42" {
				t.Fatalf("principal = %+v", p)
			}
		})
	}
}

// A rejected token's error never echoes the token.
func TestJWTErrorsDoNotLeakToken(t *testing.T) {
	k := mustKeys(t)
	a := edAuth(t)
	forged := sign(t, jwt.SigningMethodEdDSA, k.edOther, baseClaims())
	r := httptest.NewRequest(http.MethodGet, "/v1/ws?access_token="+forged, nil)
	_, err := a.Authenticate(context.Background(), r)
	if err == nil {
		t.Fatal("forged token accepted")
	}
	for _, part := range strings.Split(forged, ".") {
		if strings.Contains(err.Error(), part) {
			t.Fatalf("error %q contains a token segment", err)
		}
	}
}

func TestJWTConfigValidation(t *testing.T) {
	k := mustKeys(t)
	ks, _ := gateway.ParsePublicKeyPEM(k.edPubPEM)
	for _, cfg := range []gateway.JWTConfig{
		{Audience: testAudience, Keys: ks},
		{Issuer: testIssuer, Keys: ks},
		{Issuer: testIssuer, Audience: testAudience},
	} {
		if _, err := gateway.NewJWTAuthenticator(cfg); err == nil {
			t.Fatalf("config %+v accepted", cfg)
		}
	}
	if _, err := gateway.NewHS256Key([]byte("too-short")); err == nil {
		t.Fatal("short HS256 secret accepted")
	}
	small, err := rsa.GenerateKey(rand.Reader, 1024)
	if err != nil {
		t.Fatal(err)
	}
	privDER, err := x509.MarshalPKCS8PrivateKey(k.edPriv)
	if err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string][]byte{
		"garbage":        []byte("not pem"),
		"private key":    pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: privDER}),
		"RSA-1024":       pubPEM(&small.PublicKey),
		"corrupt public": pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: []byte{1, 2, 3}}),
	} {
		if _, err := gateway.ParsePublicKeyPEM(data); err == nil {
			t.Fatalf("%s: accepted", name)
		}
	}
}

// DevAuthenticator keeps its zero-config behaviour and, with RoleHeader, validates the role.
func TestDevAuthenticatorRoleHeader(t *testing.T) {
	d := gateway.DevAuthenticator{Header: authHeader, RoleHeader: "X-Aether-Role"}
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	r.Header.Set(authHeader, "u1")
	if p, err := d.Authenticate(context.Background(), r); err != nil || p.Role != gateway.RoleStudent ||
		len(p.Rooms) != 1 || p.Rooms[0] != gateway.AllRooms {
		t.Fatalf("no role header: %+v %v", p, err)
	}
	r.Header.Set("X-Aether-Role", "admin")
	if p, err := d.Authenticate(context.Background(), r); err != nil || p.Role != gateway.RoleAdmin {
		t.Fatalf("admin: %+v %v", p, err)
	}
	r.Header.Set("X-Aether-Role", "root")
	if _, err := d.Authenticate(context.Background(), r); !errors.Is(err, gateway.ErrUnauthenticated) {
		t.Fatalf("unknown role: %v", err)
	}
}

// End to end through gateway.NewServer: a real WebSocket handshake with a valid token (query
// parameter — the browser path — and header) is accepted and served; a missing, expired, not yet
// valid, forged, alg-none, wrong-issuer or wrong-audience token is refused 401 before the upgrade,
// and so is a student or tutor token whose rooms claim holds "*" (an admin's is accepted). The
// derived client_id is the same one a DevAuthenticator principal with ID == sub gets: identity
// comes from `sub` alone.
//
// Real sockets on a loaded machine: every socket gets its own 10s budget (one shared deadline let a
// slow early step starve the later ones; the slowest step measured 0.45s). The refusals need no
// socket: they are served to an httptest.ResponseRecorder, which also shows that nothing is
// upgraded.
func TestJWTWebSocketHandshake(t *testing.T) {
	const budget = 10 * time.Second
	fresh := func() context.Context {
		ctx, cancel := context.WithTimeout(context.Background(), budget)
		t.Cleanup(cancel)
		return ctx
	}
	k := mustKeys(t)
	ks, _ := gateway.ParsePublicKeyPEM(k.edPubPEM)
	auth, err := gateway.NewJWTAuthenticator(gateway.JWTConfig{Issuer: testIssuer, Audience: testAudience, Keys: ks})
	if err != nil {
		t.Fatal(err)
	}

	co := coord.NewMemory()
	owner, _ := startOwner(t, co, "owner")
	if _, applied, err := owner.Commit(fresh(), "class-a", "seed", 1, kvBody("slide", "1")); err != nil || !applied {
		t.Fatalf("seed: applied=%v err=%v", applied, err)
	}
	secret := gateway.WithClientIDSecret([]byte("test-cluster-secret"))
	jwtSrv := gateway.NewServer(auth, gateway.NewOwnerLocator(co), secret)
	jwtGW := httptest.NewServer(jwtSrv)
	defer jwtGW.Close()
	devGW := httptest.NewServer(gateway.NewServer(gateway.DevAuthenticator{Header: authHeader}, gateway.NewOwnerLocator(co), secret))
	defer devGW.Close()

	now := time.Now()
	liveClaims := func() jwt.MapClaims {
		return with(func(c jwt.MapClaims) {
			c["iat"], c["nbf"], c["exp"] = now.Unix(), now.Unix(), now.Add(time.Hour).Unix()
		})
	}
	live := func(mut func(jwt.MapClaims)) string {
		c := liveClaims()
		if mut != nil {
			mut(c)
		}
		return sign(t, jwt.SigningMethodEdDSA, k.edPriv, c)
	}
	// dialToken returns the handshake's HTTP status (0 when there was no response).
	dialToken := func(ctx context.Context, tok string) (*websocket.Conn, int, error) {
		u := wsURL(jwtGW)
		if tok != "" {
			u += "?access_token=" + url.QueryEscape(tok)
		}
		ws, resp, err := websocket.Dial(ctx, u, nil)
		status := 0
		if resp != nil {
			status = resp.StatusCode
			if resp.Body != nil {
				_ = resp.Body.Close()
			}
		}
		return ws, status, err
	}
	join := func(ctx context.Context, ws *websocket.Conn) string {
		writeFrame(ctx, t, ws, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Join{Join: &aetherv1.Join{
			RoomId: "class-a", SessionNonce: "nonce-1",
		}}})
		j := readFrame(ctx, t, ws).GetJoined()
		if j == nil {
			t.Fatal("expected Joined")
		}
		return j.GetClientId()
	}

	// Accepted via ?access_token= (what the browser SDK sends).
	ctx := fresh()
	ws, _, err := dialToken(ctx, live(nil))
	if err != nil {
		t.Fatalf("valid token refused: %v", err)
	}
	writeFrame(ctx, t, ws, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Ping{Ping: &aetherv1.Ping{Id: "p"}}})
	if readFrame(ctx, t, ws).GetPong().GetId() != "p" {
		t.Fatal("no pong over the JWT-authenticated socket")
	}
	jwtClientID := join(ctx, ws)
	_ = ws.Close(websocket.StatusNormalClosure, "")

	// Accepted via Authorization: Bearer.
	ctx = fresh()
	opts := &websocket.DialOptions{HTTPHeader: http.Header{"Authorization": {"Bearer " + live(nil)}}}
	ws, resp, err := websocket.Dial(ctx, wsURL(jwtGW), opts)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		t.Fatalf("valid bearer header refused: %v", err)
	}
	if got := join(ctx, ws); got != jwtClientID {
		t.Fatalf("same sub+nonce derived %q then %q — client_id must be stable across reconnects", jwtClientID, got)
	}
	_ = ws.Close(websocket.StatusNormalClosure, "")

	ctx = fresh()
	devWS := dial(ctx, t, devGW, "user-42") // the JWT's sub
	if got := join(ctx, devWS); got != jwtClientID {
		t.Fatalf("client_id %q != dev-principal client_id %q: derivation must depend only on sub+nonce", jwtClientID, got)
	}
	_ = devWS.Close(websocket.StatusNormalClosure, "")
	ctx = fresh()
	other := dial(ctx, t, devGW, "user-43")
	if join(ctx, other) == jwtClientID {
		t.Fatal("a different principal derived the same client_id")
	}
	_ = other.Close(websocket.StatusNormalClosure, "")

	// An admin token may hold every room: the handshake is accepted and the socket joins.
	ctx = fresh()
	ws, _, err = dialToken(ctx, live(func(c jwt.MapClaims) { c["role"], c["rooms"] = "admin", []any{"*"} }))
	if err != nil {
		t.Fatalf("admin * refused: %v", err)
	}
	join(ctx, ws)
	_ = ws.Close(websocket.StatusNormalClosure, "")

	// Refused before the upgrade. Only the wildcard refusals are logged, by their fixed reason.
	logs := &lockedBuffer{}
	log.SetOutput(logs)
	defer log.SetOutput(os.Stderr)
	refused := map[string]string{
		"expired":        live(func(c jwt.MapClaims) { c["exp"] = now.Add(-time.Hour).Unix() }),
		"forged":         sign(t, jwt.SigningMethodEdDSA, k.edOther, liveClaims()),
		"wrong issuer":   live(func(c jwt.MapClaims) { c["iss"] = "https://evil.example.com" }),
		"wrong audience": live(func(c jwt.MapClaims) { c["aud"] = "another-service" }),
		"not yet valid":  live(func(c jwt.MapClaims) { c["nbf"] = now.Add(time.Hour).Unix() }),
		"alg none":       noneToken(t, liveClaims()),
		"HS256 with PEM": sign(t, jwt.SigningMethodHS256, k.edPubPEM, liveClaims()),
		"student *":      live(func(c jwt.MapClaims) { c["role"], c["rooms"] = "student", []any{"*"} }),
		"tutor *":        live(func(c jwt.MapClaims) { c["role"], c["rooms"] = "tutor", []any{"class-a", "*"} }),
		"none":           "",
	}
	for name, tok := range refused {
		u := "/"
		if tok != "" {
			u += "?access_token=" + url.QueryEscape(tok)
		}
		r := httptest.NewRequest(http.MethodGet, u, nil)
		r.Header.Set("Connection", "Upgrade")
		r.Header.Set("Upgrade", "websocket")
		r.Header.Set("Sec-WebSocket-Version", "13")
		r.Header.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==") // RFC 6455 §1.3 sample nonce, not a secret. gitleaks:allow
		rec := httptest.NewRecorder()
		jwtSrv.ServeHTTP(rec, r)
		if rec.Code != http.StatusUnauthorized || rec.Header().Get("Upgrade") != "" {
			t.Fatalf("%s: status = %d (Upgrade %q), want 401 and no upgrade", name, rec.Code, rec.Header().Get("Upgrade"))
		}
	}
	// Two wildcard refusals within a minute: one line (the log is sampled per server, so a replayed
	// token cannot flood it), with the fixed text.
	got := logs.String()
	if n := strings.Count(got, "gateway: handshake refused: "+gateway.ErrWildcardNotAdmin.Error()+"\n"); n != 1 {
		t.Fatalf("wildcard refusals logged %d times, want 1 (student * and tutor *, sampled):\n%s", n, got)
	}
	if n := strings.Count(got, "handshake refused"); n != 1 {
		t.Fatalf("%d handshake refusal lines logged, want only the 1 wildcard one:\n%s", n, got)
	}
	for name, tok := range refused {
		if tok != "" && strings.Contains(got, tok) {
			t.Fatalf("%s: the token reached the log", name)
		}
	}
	if strings.Contains(got, "user-42") {
		t.Fatal("the sub reached the log")
	}
}

// lockedBuffer collects log output written from server goroutines.
type lockedBuffer struct {
	mu sync.Mutex
	b  strings.Builder
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}
