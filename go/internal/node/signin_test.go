package node

import (
	"bufio"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/golang-jwt/jwt/v5"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/gateway"
)

// Sign-in through the real process (the test binary re-executed as node.Main, the function
// cmd/aether-node calls), in production mode: no -dev, AETHER_AUTH_MODE=jwt by default. Worst
// cases W23 (expired sign-in, incl. 4401 mid-session), W24 (forged sign-in) and W25 (wrong-class
// sign-in) at the node.

const (
	testIssuer   = "https://issuer.example.com"
	testAudience = "aether"
)

// jwtNode is the environment of a production-mode node verifying HS256 tokens signed with secret.
func jwtNode(t *testing.T, secret []byte, extra map[string]string) map[string]string {
	t.Helper()
	env := map[string]string{
		"AETHER_JWT_ISSUER":            testIssuer,
		"AETHER_JWT_AUDIENCE":          testAudience,
		"AETHER_JWT_HS256_SECRET_FILE": writeFile(t, "jwt-secret", append(append([]byte(nil), secret...), '\n')),
		"AETHER_CLIENT_ID_SECRET_FILE": writeFile(t, "client-id-secret", textSecret(t)),
	}
	for k, v := range extra {
		if v == "<unset>" {
			delete(env, k)
			continue
		}
		env[k] = v
	}
	return env
}

func writeFile(t *testing.T, name string, data []byte) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(p, data, 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

// textSecret is a random HS256 secret written as text, the way issuers are configured.
func textSecret(t *testing.T) []byte {
	t.Helper()
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return []byte(hex.EncodeToString(b))
}

// claims is a valid tutor token's payload for sub, scoped to rooms, minted now. (A tutor may commit
// the kv_set events these tests write; the classroom policy keeps them from students.)
func claims(sub string, rooms ...string) jwt.MapClaims {
	now := time.Now()
	return jwt.MapClaims{
		"iss": testIssuer, "aud": testAudience, "sub": sub, "role": "tutor",
		"iat": now.Unix(), "exp": now.Add(10 * time.Minute).Unix(), "rooms": rooms,
	}
}

func sign(t *testing.T, m jwt.SigningMethod, key any, c jwt.MapClaims) string {
	t.Helper()
	s, err := jwt.NewWithClaims(m, c).SignedString(key)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// handshake opens the client WebSocket with the given query and headers and returns the socket
// (nil if refused) and the handshake's HTTP status.
func handshake(ctx context.Context, t *testing.T, hostport string, query url.Values, h http.Header) (*websocket.Conn, int) {
	t.Helper()
	u := url.URL{Scheme: "ws", Host: hostport, Path: PathWS, RawQuery: query.Encode()}
	ws, resp, err := websocket.Dial(ctx, u.String(), &websocket.DialOptions{HTTPHeader: h})
	status := 0
	if resp != nil {
		status = resp.StatusCode
		if resp.Body != nil {
			_ = resp.Body.Close()
		}
	}
	if err != nil {
		if status == 0 {
			t.Fatalf("dial %s: %v (no HTTP answer)", hostport, err)
		}
		return nil, status
	}
	t.Cleanup(func() { _ = ws.CloseNow() })
	return ws, status
}

func bearer(token string) http.Header { return http.Header{"Authorization": {"Bearer " + token}} }

// The binary in jwt mode admits exactly the tokens its key, issuer and audience vouch for: a valid
// token joins and commits; a forged, expired, wrong-issuer, wrong-audience, unsigned or absent one
// is refused 401 at the handshake, and the dev ?principal= bypass is off.
func TestProcessJWTSignIn(t *testing.T) {
	secret := textSecret(t)
	c := spawn(t, jwtNode(t, secret, nil)) // no -dev: production defaults
	addr := c.addrs["http"]
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	valid := sign(t, jwt.SigningMethodHS256, secret, claims("alice", "room-a"))

	t.Run("valid bearer token joins and commits", func(t *testing.T) {
		ws, status := handshake(ctx, t, addr, nil, bearer(valid))
		if ws == nil {
			t.Fatalf("handshake = %d, want 101", status)
		}
		cl := &wsClient{t: t, ws: ws}
		cl.join(ctx, "room-a", "nonce-1", 0)
		if m := cl.mustRecv(ctx); m.GetJoined() == nil {
			t.Fatalf("after Join: %v, want Joined", m)
		}
		cl.commit(ctx, "room-a", 1, "k", "v")
		if ev := cl.mustRecv(ctx).GetEvent(); ev.GetRoomSeq() != 1 {
			t.Fatalf("echo = %v, want room_seq 1", ev)
		}
	})

	t.Run("the classroom policy decides what a student may write", func(t *testing.T) {
		student := claims("sam", "room-a")
		student["role"] = "student"
		ws, status := handshake(ctx, t, addr, nil, bearer(sign(t, jwt.SigningMethodHS256, secret, student)))
		if ws == nil {
			t.Fatalf("handshake = %d, want 101", status)
		}
		cl := &wsClient{t: t, ws: ws}
		cl.join(ctx, "room-a", "nonce-s", 0)
		if m := cl.mustRecv(ctx); m.GetJoined() == nil {
			t.Fatalf("student Join: %v, want Joined", m)
		}
		cl.commit(ctx, "room-a", 1, "slide", "9") // kv_set is staff-only
		if n := cl.mustRecv(ctx).GetNack(); n.GetReason() != aetherv1.NackReason_NACK_REASON_PERMISSION_DENIED || n.GetClientSeq() != 1 {
			t.Fatalf("student kv_set: %v, want Nack PERMISSION_DENIED seq 1", n)
		}
		hand := func(pid string, seq uint64) {
			cl.send(ctx, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Commit{Commit: &aetherv1.Commit{
				RoomId: "room-a", ClientSeq: seq,
				Body: &aetherv1.EventBody{Kind: &aetherv1.EventBody_HandRaise{HandRaise: &aetherv1.HandRaise{ParticipantId: pid, Raised: true}}},
			}}})
		}
		hand("someone-else", 2) // raising another participant's hand is admin-only
		if n := cl.mustRecv(ctx).GetNack(); n.GetReason() != aetherv1.NackReason_NACK_REASON_PERMISSION_DENIED || n.GetClientSeq() != 2 {
			t.Fatalf("student raises another's hand: %v, want Nack PERMISSION_DENIED seq 2", n)
		}
		hand("sam", 3) // their own hand: allowed, appended, echoed
		for {
			m := cl.mustRecv(ctx)
			if ev := m.GetEvent(); ev != nil && ev.GetOriginClientSeq() == 3 {
				break
			}
			if m.GetNack() != nil {
				t.Fatalf("student raises own hand: %v, want it committed", m)
			}
		}
	})

	t.Run("valid token in access_token (browsers)", func(t *testing.T) {
		if ws, status := handshake(ctx, t, addr, url.Values{"access_token": {valid}}, nil); ws == nil {
			t.Fatalf("handshake = %d, want 101", status)
		}
	})

	t.Run("a valid token cannot join a room it does not name", func(t *testing.T) {
		ws, status := handshake(ctx, t, addr, nil, bearer(valid))
		if ws == nil {
			t.Fatalf("handshake = %d, want 101", status)
		}
		cl := &wsClient{t: t, ws: ws}
		cl.join(ctx, "room-b", "nonce-2", 0)
		if code := cl.mustRecv(ctx).GetError().GetCode(); code != "PERMISSION_DENIED" {
			t.Fatalf("Join room-b: error code %q, want PERMISSION_DENIED", code)
		}
	})

	other := textSecret(t)
	expired := claims("alice", "room-a")
	expired["iat"], expired["exp"] = time.Now().Add(-2*time.Hour).Unix(), time.Now().Add(-time.Hour).Unix()
	wrongIss := claims("alice", "room-a")
	wrongIss["iss"] = "https://other-issuer.example.com"
	wrongAud := claims("alice", "room-a")
	wrongAud["aud"] = "someone-else"
	unsigned := sign(t, jwt.SigningMethodNone, jwt.UnsafeAllowNoneSignatureType, claims("alice", "room-a"))

	for name, tc := range map[string]struct {
		query  url.Values
		header http.Header
	}{
		"forged (signed with another secret)": {header: bearer(sign(t, jwt.SigningMethodHS256, other, claims("alice", "room-a")))},
		"expired":                             {header: bearer(sign(t, jwt.SigningMethodHS256, secret, expired))},
		"wrong issuer":                        {header: bearer(sign(t, jwt.SigningMethodHS256, secret, wrongIss))},
		"wrong audience":                      {header: bearer(sign(t, jwt.SigningMethodHS256, secret, wrongAud))},
		"alg none":                            {header: bearer(unsigned)},
		"tampered payload":                    {header: bearer(tamper(t, valid))},
		"no token":                            {},
		"dev principal bypass":                {query: url.Values{DevPrincipalQuery: {"alice"}}},
		"dev principal header":                {header: http.Header{DevPrincipalHeader: {"alice"}}},
	} {
		t.Run("refused: "+name, func(t *testing.T) {
			if ws, status := handshake(ctx, t, addr, tc.query, tc.header); ws != nil || status != http.StatusUnauthorized {
				t.Fatalf("handshake = %d (socket open: %v), want 401", status, ws != nil)
			}
		})
	}
}

// tamper swaps a signed token's payload for one naming another subject and every room, keeping the
// original signature.
func tamper(t *testing.T, token string) string {
	t.Helper()
	parts := strings.Split(token, ".")
	forged := sign(t, jwt.SigningMethodHS256, textSecret(t), jwt.MapClaims{
		"iss": testIssuer, "aud": testAudience, "sub": "mallory", "role": "admin",
		"iat": time.Now().Unix(), "exp": time.Now().Add(time.Minute).Unix(), "rooms": []string{"*"},
	})
	return parts[0] + "." + strings.Split(forged, ".")[1] + "." + parts[2]
}

// A session outlives nothing its token does not: the binary closes it with 4401 when the token
// expires (exp + the 10s verifier leeway), mid-session.
func TestProcessJWTExpiryClosesWith4401(t *testing.T) {
	secret := textSecret(t)
	c := spawn(t, jwtNode(t, secret, nil))
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()

	soon := claims("alice", "room-a")
	soon["iat"], soon["exp"] = time.Now().Add(-time.Minute).Unix(), time.Now().Add(-5*time.Second).Unix() // valid for ~5s more
	ws, status := handshake(ctx, t, c.addrs["http"], nil, bearer(sign(t, jwt.SigningMethodHS256, secret, soon)))
	if ws == nil {
		t.Fatalf("handshake = %d, want 101", status)
	}
	cl := &wsClient{t: t, ws: ws}
	cl.join(ctx, "room-a", "nonce", 0)
	for {
		if _, err := cl.recv(ctx); err != nil {
			if ctx.Err() != nil {
				t.Fatal("the session outlived its token by 30s")
			}
			if got := websocket.CloseStatus(err); got != gateway.CloseTokenExpired {
				t.Fatalf("socket ended with %v (status %d), want %d %q", err, got, gateway.CloseTokenExpired, gateway.CloseTokenExpiredReason)
			}
			return
		}
	}
}

// AETHER_JWT_PUBLIC_KEY_FILE: an Ed25519 key verifies EdDSA tokens, and only those — an HS256 token
// "signed" with the public key's own PEM bytes (the alg-confusion attack) is refused.
func TestProcessJWTPublicKey(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKIXPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der})
	c := spawn(t, jwtNode(t, nil, map[string]string{
		"AETHER_JWT_HS256_SECRET_FILE": "<unset>",
		"AETHER_JWT_PUBLIC_KEY_FILE":   writeFile(t, "jwt.pem", pemBytes),
	}))
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if ws, status := handshake(ctx, t, c.addrs["http"], nil,
		bearer(sign(t, jwt.SigningMethodEdDSA, priv, claims("alice", "room-a")))); ws == nil {
		t.Fatalf("EdDSA token: handshake = %d, want 101", status)
	}
	if ws, status := handshake(ctx, t, c.addrs["http"], nil,
		bearer(sign(t, jwt.SigningMethodHS256, pemBytes, claims("alice", "room-a")))); ws != nil || status != http.StatusUnauthorized {
		t.Fatalf("HS256 token keyed with the public PEM: handshake = %d, want 401", status)
	}
}

// AETHER_ALLOWED_ORIGINS admits the listed browser origins and no others; same-origin always works,
// and with the variable unset a cross-origin page is refused.
func TestProcessAllowedOrigins(t *testing.T) {
	secret := textSecret(t)
	listed := spawn(t, jwtNode(t, secret, map[string]string{
		"AETHER_ALLOWED_ORIGINS": "https://class.example.com, localhost:*",
	}))
	unset := spawn(t, jwtNode(t, secret, nil))
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	token := sign(t, jwt.SigningMethodHS256, secret, claims("alice", "room-a"))

	for _, tc := range []struct {
		node   *child
		origin string
		want   int
	}{
		{listed, "https://class.example.com", http.StatusSwitchingProtocols},
		{listed, "http://localhost:5173", http.StatusSwitchingProtocols},
		{listed, "http://" + listed.addrs["http"], http.StatusSwitchingProtocols}, // same origin
		{listed, "https://evil.example.com", http.StatusForbidden},
		{listed, "http://class.example.com", http.StatusForbidden}, // the pattern names https
		{listed, "https://class.example.com.evil.example", http.StatusForbidden},
		{unset, "https://class.example.com", http.StatusForbidden},
		{unset, "http://" + unset.addrs["http"], http.StatusSwitchingProtocols},
	} {
		h := bearer(token)
		h.Set("Origin", tc.origin)
		ws, status := handshake(ctx, t, tc.node.addrs["http"], nil, h)
		if status != tc.want || (ws != nil) != (tc.want == http.StatusSwitchingProtocols) {
			t.Errorf("Origin %s (allowed origins %q): handshake = %d, want %d", tc.origin,
				map[*child]string{listed: "listed", unset: "unset"}[tc.node], status, tc.want)
		}
	}
}

// Every sign-in misconfiguration stops the binary with exit 2 before it serves, naming the variable
// and never printing a secret.
func TestProcessRefusesBadSignInConfig(t *testing.T) {
	secret := textSecret(t)
	pub, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKIXPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	pubPEM := pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der})

	for name, tc := range map[string]struct {
		extra map[string]string
		args  []string
		names string // the variable the output must name
	}{
		"no key source":                  {extra: map[string]string{"AETHER_JWT_HS256_SECRET_FILE": "<unset>"}, names: "AETHER_JWT_"},
		"two key sources":                {extra: map[string]string{"AETHER_JWT_PUBLIC_KEY_FILE": writeFile(t, "k.pem", pubPEM)}, names: "AETHER_JWT_"},
		"no issuer":                      {extra: map[string]string{"AETHER_JWT_ISSUER": "<unset>"}, names: "AETHER_JWT_ISSUER"},
		"no audience":                    {extra: map[string]string{"AETHER_JWT_AUDIENCE": "<unset>"}, names: "AETHER_JWT_AUDIENCE"},
		"no client-id secret":            {extra: map[string]string{"AETHER_CLIENT_ID_SECRET_FILE": "<unset>"}, names: "AETHER_CLIENT_ID_SECRET_FILE"},
		"secret file missing":            {extra: map[string]string{"AETHER_JWT_HS256_SECRET_FILE": filepath.Join(t.TempDir(), "absent")}, names: "AETHER_JWT_HS256_SECRET_FILE"},
		"secret too short":               {extra: map[string]string{"AETHER_JWT_HS256_SECRET_FILE": writeFile(t, "short", []byte("short-"+string(textSecret(t)[:16])+"\n"))}, names: "AETHER_JWT_HS256_SECRET_FILE"},
		"secret is a public key":         {extra: map[string]string{"AETHER_JWT_HS256_SECRET_FILE": writeFile(t, "pub-as-secret", pubPEM)}, names: "AETHER_JWT_HS256_SECRET_FILE"},
		"public key file not PEM":        {extra: map[string]string{"AETHER_JWT_HS256_SECRET_FILE": "<unset>", "AETHER_JWT_PUBLIC_KEY_FILE": writeFile(t, "k.pem", secret)}, names: "AETHER_JWT_PUBLIC_KEY_FILE"},
		"public key file missing":        {extra: map[string]string{"AETHER_JWT_HS256_SECRET_FILE": "<unset>", "AETHER_JWT_PUBLIC_KEY_FILE": filepath.Join(t.TempDir(), "absent.pem")}, names: "AETHER_JWT_PUBLIC_KEY_FILE"},
		"JWKS not built yet":             {extra: map[string]string{"AETHER_JWT_HS256_SECRET_FILE": "<unset>", "AETHER_JWT_JWKS_URL": "https://issuer.example.com/jwks"}, names: "AETHER_JWT_JWKS_URL"},
		"dev auth not allowed":           {extra: map[string]string{"AETHER_AUTH_MODE": "dev"}, names: "AETHER_ALLOW_DEV_AUTH"},
		"origin matches all":             {extra: map[string]string{"AETHER_ALLOWED_ORIGINS": "https://class.example.com,*"}, names: "AETHER_ALLOWED_ORIGINS"},
		"origin any scheme+host":         {extra: map[string]string{"AETHER_ALLOWED_ORIGINS": "*://*"}, names: "AETHER_ALLOWED_ORIGINS"},
		"origin bad pattern":             {extra: map[string]string{"AETHER_ALLOWED_ORIGINS": "class[.example.com"}, names: "AETHER_ALLOWED_ORIGINS"},
		"origin a whole TLD":             {extra: map[string]string{"AETHER_ALLOWED_ORIGINS": "*.com"}, names: "AETHER_ALLOWED_ORIGINS"},
		"origin a whole TLD, any scheme": {extra: map[string]string{"AETHER_ALLOWED_ORIGINS": "*://*.com"}, names: "AETHER_ALLOWED_ORIGINS"},
		"origin a TLD suffix":            {extra: map[string]string{"AETHER_ALLOWED_ORIGINS": "*com"}, names: "AETHER_ALLOWED_ORIGINS"},
		"origin a public suffix":         {extra: map[string]string{"AETHER_ALLOWED_ORIGINS": "https://*.co.uk"}, names: "AETHER_ALLOWED_ORIGINS"},
		"origin an open site":            {extra: map[string]string{"AETHER_ALLOWED_ORIGINS": "class.*.net"}, names: "AETHER_ALLOWED_ORIGINS"},
		"origin with a path":             {extra: map[string]string{"AETHER_ALLOWED_ORIGINS": "https://class.example.com/app"}, names: "AETHER_ALLOWED_ORIGINS"},
		"origin with a path, -dev":       {extra: map[string]string{"AETHER_ALLOWED_ORIGINS": "localhost:5173/"}, args: []string{"-dev"}, names: "AETHER_ALLOWED_ORIGINS"},
	} {
		t.Run(name, func(t *testing.T) {
			env := jwtNode(t, secret, tc.extra)
			code, out := runToExit(t, testEnv("bad-signin", env), tc.args...)
			if code != 2 {
				t.Fatalf("exit %d, want 2; output:\n%s", code, out)
			}
			if !strings.Contains(out, tc.names) {
				t.Errorf("output does not name %s:\n%s", tc.names, out)
			}
			noFileSecrets(t, out, env)
		})
	}
}

// noFileSecrets fails if any line of any file the env names (the HS256 secret, the client-id
// secret, a key that was refused) appears in out. It searches for the file's own bytes, so it holds
// for every case, whatever the case wrote there — not just for one known secret.
func noFileSecrets(t *testing.T, out string, env map[string]string) {
	t.Helper()
	for k, v := range env {
		raw, err := os.ReadFile(v)
		if err != nil {
			continue // not a file, or one that is missing on purpose
		}
		for line := range strings.SplitSeq(string(raw), "\n") {
			line = strings.TrimSpace(line)
			if len(line) < 8 || strings.HasPrefix(line, "-----") { // PEM armour is not secret
				continue
			}
			if strings.Contains(out, line) {
				t.Fatalf("the contents of %s (%s) reached the output:\n%s", k, v, out)
			}
		}
	}
}

// A good start prints neither secret: everything the process writes, up to and including the
// "aether-node serving" line, is searched for the secret files' bytes.
func TestProcessJWTStartPrintsNoSecret(t *testing.T) {
	env := testEnv("good-signin", jwtNode(t, textSecret(t), nil))
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0])
	cmd.Env = append(os.Environ(), execEnv+"=1", "AETHER_LOG_FORMAT=json", "AETHER_LOG_LEVEL=debug")
	for k, v := range env {
		cmd.Env = append(cmd.Env, k+"="+v)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }()
	var out strings.Builder
	sc := bufio.NewScanner(stderr)
	sc.Buffer(make([]byte, 0, 64<<10), 1<<20)
	for sc.Scan() {
		out.WriteString(sc.Text() + "\n")
		if strings.Contains(sc.Text(), "aether-node serving") {
			noFileSecrets(t, out.String(), env)
			return
		}
	}
	t.Fatalf("the node never reported serving (%v):\n%s", sc.Err(), out.String())
}

// A match-all origin is a dev convenience: -dev accepts it.
func TestDevAllowsAnyOrigin(t *testing.T) {
	if _, err := Load(Flags{Dev: true}, MapEnv(testEnv("n", map[string]string{"AETHER_ALLOWED_ORIGINS": "*"}))); err != nil {
		t.Fatalf("-dev with AETHER_ALLOWED_ORIGINS=*: %v", err)
	}
	cfg, err := Load(Flags{}, MapEnv(prodEnv(map[string]string{"AETHER_ALLOWED_ORIGINS": " https://a.example.com ,, b.example.com:* "})))
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(cfg.AllowedOrigins, "|"); got != "https://a.example.com|b.example.com:*" {
		t.Fatalf("AllowedOrigins = %q", got)
	}
}

// Outside -dev an origin pattern must name a site: patterns for the web app's own hosts pass, and
// ones that leave the registrable domain open (a whole TLD or public suffix, a wildcard label in
// the site) are refused.
func TestOriginPatternsMustNameASite(t *testing.T) {
	for _, good := range []string{
		"*.example.com", "https://class.example.com", "localhost:*", "class.example.com:8443",
		"https://*.example.co.uk", "[::1]:*", "http://localhost:5173",
	} {
		if _, err := Load(Flags{}, MapEnv(prodEnv(map[string]string{"AETHER_ALLOWED_ORIGINS": good}))); err != nil {
			t.Errorf("%q refused: %v", good, err)
		}
	}
	for _, bad := range []string{"*", "*.*", "*.com", "*com", "*://*.com", "https://*.co.uk", "class.*.net", "10.0.0.*", "*.example.*"} {
		if _, err := Load(Flags{}, MapEnv(prodEnv(map[string]string{"AETHER_ALLOWED_ORIGINS": bad}))); err == nil ||
			!strings.Contains(err.Error(), "AETHER_ALLOWED_ORIGINS") {
			t.Errorf("%q accepted outside -dev (err %v)", bad, err)
		}
		if _, err := Load(Flags{Dev: true}, MapEnv(testEnv("n", map[string]string{"AETHER_ALLOWED_ORIGINS": bad}))); err != nil {
			t.Errorf("-dev refused %q: %v", bad, err)
		}
	}
}

// runToExit runs the binary with exactly env (plus what spawn adds) and returns its exit code and
// output. A node that starts serving instead of exiting fails the test.
func runToExit(t *testing.T, env map[string]string, args ...string) (int, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], args...)
	cmd.Env = append(os.Environ(), execEnv+"=1", "AETHER_LOG_FORMAT=json")
	for k, v := range env {
		cmd.Env = append(cmd.Env, k+"="+v)
	}
	out, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		t.Fatalf("the node did not exit (it served?); output:\n%s", out)
	}
	var ee *exec.ExitError
	if errors.As(err, &ee) {
		return ee.ExitCode(), string(out)
	}
	if err != nil {
		t.Fatal(err)
	}
	return 0, string(out)
}

// The verifier and the 4401 timer read the node's clock, not the host's: a node whose clock runs an
// hour ahead refuses a token that is valid by real time, and one 65s ahead closes a session when
// the token expires by ITS clock. With the chaos build's AETHER_CHAOS_CLOCK_SKEW this is what moves
// sign-in with the lease clock (W15 at the node).
func TestSignInRunsOnTheNodeClock(t *testing.T) {
	secret := textSecret(t)
	env := jwtNode(t, secret, map[string]string{"AETHER_AUTH_MODE": "jwt"})
	start := func(skew time.Duration) *Node {
		return startNode(t, testConfig(t, "skewed", env), WithClock(func() time.Time { return time.Now().Add(skew) }))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	token := sign(t, jwt.SigningMethodHS256, secret, claims("alice", "room-a"))

	if ws, status := handshake(ctx, t, start(0).HTTPAddr().String(), nil, bearer(token)); ws == nil {
		t.Fatalf("unskewed node: handshake = %d, want 101", status)
	}
	if ws, status := handshake(ctx, t, start(time.Hour).HTTPAddr().String(), nil, bearer(token)); ws != nil || status != http.StatusUnauthorized {
		t.Fatalf("node an hour ahead: handshake = %d, want 401 (the token expired by its clock)", status)
	}

	// exp is 60s away by real time and 5s past by the node's (inside the 10s leeway): it expires
	// for the node 5s from now, an hour-long 70s from now by the host's clock.
	short := claims("alice", "room-a")
	short["exp"] = time.Now().Add(60 * time.Second).Unix()
	ws, status := handshake(ctx, t, start(65*time.Second).HTTPAddr().String(), nil, bearer(sign(t, jwt.SigningMethodHS256, secret, short)))
	if ws == nil {
		t.Fatalf("node 65s ahead: handshake = %d, want 101", status)
	}
	cl := &wsClient{t: t, ws: ws}
	cl.join(ctx, "room-a", "nonce", 0)
	for {
		if _, err := cl.recv(ctx); err != nil {
			if ctx.Err() != nil {
				t.Fatal("no 4401 within 40s: the expiry timer is not on the node's clock")
			}
			if got := websocket.CloseStatus(err); got != gateway.CloseTokenExpired {
				t.Fatalf("socket ended with %v (status %d), want %d", err, got, gateway.CloseTokenExpired)
			}
			return
		}
	}
}
