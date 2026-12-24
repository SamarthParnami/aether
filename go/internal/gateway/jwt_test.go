package gateway_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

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
		}, jwt.ErrTokenMalformed},
		{"rooms not a string array", ed, func() string {
			return sign(t, jwt.SigningMethodEdDSA, k.edPriv, with(func(c jwt.MapClaims) { c["rooms"] = "class-a" }))
		}, jwt.ErrTokenMalformed},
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

// twoAlgSource advertises two RSA algorithms but binds its one key to RS256 — the shape of a
// multi-key source (JWKS). The library would happily verify an RS512 signature with the RSA key;
// only the per-key pin (token alg must equal the key's Alg) refuses it.
type twoAlgSource struct{ key gateway.VerificationKey }

func (s twoAlgSource) Algorithms() []string { return []string{gateway.AlgRS256, "RS512"} }

func (s twoAlgSource) VerificationKey(context.Context, string) (gateway.VerificationKey, error) {
	return s.key, nil
}

func TestJWTAlgorithmPinnedPerKey(t *testing.T) {
	k := mustKeys(t)
	a := newAuth(t, twoAlgSource{key: gateway.VerificationKey{Alg: gateway.AlgRS256, Key: &k.rsaPriv.PublicKey}})
	if _, err := a.Verify(context.Background(), sign(t, jwt.SigningMethodRS256, k.rsaPriv, baseClaims())); err != nil {
		t.Fatalf("RS256 for an RS256 key refused: %v", err)
	}
	if _, err := a.Verify(context.Background(), sign(t, jwt.SigningMethodRS512, k.rsaPriv, baseClaims())); !errors.Is(err, gateway.ErrUnauthenticated) {
		t.Fatalf("RS512 token accepted by an RS256-bound key: %v", err)
	}
	withKid := jwt.NewWithClaims(jwt.SigningMethodRS256, baseClaims())
	withKid.Header["kid"] = 7
	tok, err := withKid.SignedString(k.rsaPriv)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Verify(context.Background(), tok); !errors.Is(err, gateway.ErrUnauthenticated) {
		t.Fatalf("non-string kid accepted: %v", err)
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
		{"Bearer without a token", req("", "Bearer "), false},
		{"header and query both", req(q, "Bearer "+tok), false},
		{"two Authorization headers", req("", "Bearer "+tok, "Bearer "+tok), false},
		{"query parameter twice", req(q + "&access_token=" + url.QueryEscape(tok)), false},
		{"empty query parameter", req("?access_token="), false},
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
	if p, err := d.Authenticate(context.Background(), r); err != nil || p.Role != gateway.RoleStudent || p.Rooms != nil {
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
// valid, forged, alg-none, wrong-issuer or wrong-audience token is refused 401 before the upgrade. The derived client_id is the same
// one a DevAuthenticator principal with ID == sub gets: identity comes from `sub` alone.
func TestJWTWebSocketHandshake(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	k := mustKeys(t)
	ks, _ := gateway.ParsePublicKeyPEM(k.edPubPEM)
	auth, err := gateway.NewJWTAuthenticator(gateway.JWTConfig{Issuer: testIssuer, Audience: testAudience, Keys: ks})
	if err != nil {
		t.Fatal(err)
	}

	co := coord.NewMemory()
	owner, _ := startOwner(t, co, "owner")
	if _, applied, err := owner.Commit(context.Background(), "class-a", "seed", 1, kvBody("slide", "1")); err != nil || !applied {
		t.Fatalf("seed: applied=%v err=%v", applied, err)
	}
	secret := gateway.WithClientIDSecret([]byte("test-cluster-secret"))
	jwtGW := httptest.NewServer(gateway.NewServer(auth, gateway.NewOwnerLocator(co), secret))
	defer jwtGW.Close()
	devGW := httptest.NewServer(gateway.NewServer(gateway.DevAuthenticator{Header: authHeader}, gateway.NewOwnerLocator(co), secret))
	defer devGW.Close()

	now := time.Now()
	live := func(mut func(jwt.MapClaims)) string {
		c := with(func(c jwt.MapClaims) {
			c["iat"], c["nbf"], c["exp"] = now.Unix(), now.Unix(), now.Add(time.Hour).Unix()
		})
		if mut != nil {
			mut(c)
		}
		return sign(t, jwt.SigningMethodEdDSA, k.edPriv, c)
	}

	join := func(ws *websocket.Conn) string {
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
	ws, resp, err := websocket.Dial(ctx, wsURL(jwtGW)+"?access_token="+url.QueryEscape(live(nil)), nil)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		t.Fatalf("valid token refused: %v", err)
	}
	writeFrame(ctx, t, ws, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Ping{Ping: &aetherv1.Ping{Id: "p"}}})
	if readFrame(ctx, t, ws).GetPong().GetId() != "p" {
		t.Fatal("no pong over the JWT-authenticated socket")
	}
	jwtClientID := join(ws)
	_ = ws.Close(websocket.StatusNormalClosure, "")

	// Accepted via Authorization: Bearer.
	opts := &websocket.DialOptions{HTTPHeader: http.Header{"Authorization": {"Bearer " + live(nil)}}}
	ws, resp, err = websocket.Dial(ctx, wsURL(jwtGW), opts)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		t.Fatalf("valid bearer header refused: %v", err)
	}
	if got := join(ws); got != jwtClientID {
		t.Fatalf("same sub+nonce derived %q then %q — client_id must be stable across reconnects", jwtClientID, got)
	}
	_ = ws.Close(websocket.StatusNormalClosure, "")

	devWS := dial(ctx, t, devGW, "user-42") // the JWT's sub
	if got := join(devWS); got != jwtClientID {
		t.Fatalf("client_id %q != dev-principal client_id %q: derivation must depend only on sub+nonce", jwtClientID, got)
	}
	_ = devWS.Close(websocket.StatusNormalClosure, "")
	other := dial(ctx, t, devGW, "user-43")
	if join(other) == jwtClientID {
		t.Fatal("a different principal derived the same client_id")
	}
	_ = other.Close(websocket.StatusNormalClosure, "")

	// Refused before the upgrade.
	for name, tok := range map[string]string{
		"expired":        live(func(c jwt.MapClaims) { c["exp"] = now.Add(-time.Hour).Unix() }),
		"forged":         sign(t, jwt.SigningMethodEdDSA, k.edOther, with(func(jwt.MapClaims) {})),
		"wrong issuer":   live(func(c jwt.MapClaims) { c["iss"] = "https://evil.example.com" }),
		"wrong audience": live(func(c jwt.MapClaims) { c["aud"] = "another-service" }),
		"not yet valid":  live(func(c jwt.MapClaims) { c["nbf"] = now.Add(time.Hour).Unix() }),
		"alg none":       noneToken(t, baseClaims()),
		"none":           "",
	} {
		u := wsURL(jwtGW)
		if tok != "" {
			u += "?access_token=" + url.QueryEscape(tok)
		}
		ws, resp, err := websocket.Dial(ctx, u, nil)
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
		if err == nil {
			_ = ws.Close(websocket.StatusNormalClosure, "")
			t.Fatalf("%s: handshake accepted", name)
		}
		if resp == nil || resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("%s: status = %v, want 401", name, resp)
		}
	}
}
