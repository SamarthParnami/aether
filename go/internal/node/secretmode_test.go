package node

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/gateway"
	"github.com/SamarthParnami/aether/go/internal/signin"
)

// Sign-in with secrets (AETHER_AUTH_MODE=secret) on a running node. What the token address answers to
// what is in internal/signin.

// signInFiles is an operator with the two files of a cluster.
type signInFiles struct {
	t             *testing.T
	secrets, keys string // paths
}

func newSignInFiles(t *testing.T) signInFiles {
	t.Helper()
	dir := t.TempDir()
	return signInFiles{t: t, secrets: filepath.Join(dir, "secrets.json"), keys: filepath.Join(dir, "keys.json")}
}

// write replaces a file in one step, as a mounted secret changes.
func (f signInFiles) write(path string, data []byte) {
	f.t.Helper()
	if err := os.WriteFile(path+".new", data, 0o600); err != nil {
		f.t.Fatal(err)
	}
	if err := os.Rename(path+".new", path); err != nil {
		f.t.Fatal(err)
	}
}

func (f signInFiles) setSecrets(entries ...signin.Entry) {
	f.t.Helper()
	data, err := json.Marshal(map[string]any{"secrets": append([]signin.Entry{}, entries...)})
	if err != nil {
		f.t.Fatal(err)
	}
	f.write(f.secrets, data)
}

func (f signInFiles) setKeys(keys ...signin.Key) {
	f.t.Helper()
	data, err := json.Marshal(map[string]any{"keys": keys})
	if err != nil {
		f.t.Fatal(err)
	}
	f.write(f.keys, data)
}

func (f signInFiles) env(extra map[string]string) map[string]string {
	env := map[string]string{
		"AETHER_AUTH_MODE":             "secret",
		"AETHER_SECRETS_FILE":          f.secrets,
		"AETHER_SIGNING_KEYS_FILE":     f.keys,
		"AETHER_SIGN_IN_REFRESH":       "20ms",
		"AETHER_TOKEN_ADDR":            "127.0.0.1:0",
		"AETHER_CLIENT_ID_SECRET_FILE": writeFile(f.t, "client-id-secret", textSecret(f.t)),
	}
	maps.Copy(env, extra)
	return env
}

func newTestSecret(t *testing.T, backend string) (string, signin.Entry) {
	t.Helper()
	secret, e, err := signin.NewEntry(signin.Entry{
		Backend: backend, Roles: []string{"student", "tutor"}, Rooms: []string{"*"}, MaxTTLSeconds: 3600,
	})
	if err != nil {
		t.Fatal(err)
	}
	return secret, e
}

// askToken asks for a tutor's token and returns the status and the token.
func askToken(t *testing.T, hostport, secret, user string) (int, string) {
	t.Helper()
	return askTokenFor(t, hostport, secret, user, "tutor")
}

func askTokenFor(t *testing.T, hostport, secret, user, role string) (int, string) {
	t.Helper()
	body := fmt.Sprintf(`{"participantId":%q,"role":%q,"rooms":["room-a"],"ttlSeconds":600}`, user, role)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://"+hostport+"/v1/token", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+secret)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	var a struct{ Token string }
	_ = json.NewDecoder(resp.Body).Decode(&a)
	return resp.StatusCode, a.Token
}

// signInToClass opens a connection with the token and joins room-a.
func signInToClass(ctx context.Context, t *testing.T, hostport, token, user string) *wsClient {
	t.Helper()
	ws, status := handshake(ctx, t, hostport, nil, bearer(token))
	if ws == nil {
		t.Fatalf("handshake of %s = %d, want 101", user, status)
	}
	c := &wsClient{t: t, ws: ws}
	c.join(ctx, "room-a", "nonce-"+user, 0)
	if m := c.mustRecv(ctx); m.GetJoined() == nil {
		t.Fatalf("after Join: %v", m)
	}
	return c
}

// refresh hands over a new token on the open connection.
func (c *wsClient) refresh(ctx context.Context, token string) *aetherv1.Refreshed {
	c.t.Helper()
	c.send(ctx, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Refresh{Refresh: &aetherv1.Refresh{Token: token}}})
	for {
		if r := c.mustRecv(ctx).GetRefreshed(); r != nil {
			return r
		}
	}
}

// The real process: a backend asks for a token, the user joins with it, and the token address is
// nowhere but on its own listener.
func TestProcessSecretSignIn(t *testing.T) {
	f := newSignInFiles(t)
	secret, e := newTestSecret(t, "lesson-service")
	f.setSecrets(e)
	f.setKeys(signin.NewKey(time.Now()))
	c := spawn(t, f.env(nil)) // no -dev
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	status, token := askToken(t, c.addrs["tokens"], secret, "alice")
	if status != http.StatusOK {
		t.Fatalf("POST /v1/token = %d", status)
	}
	alice := signInToClass(ctx, t, c.addrs["http"], token, "alice")
	alice.commit(ctx, "room-a", 1, "k", "v")
	if ev := alice.mustRecv(ctx).GetEvent(); ev.GetRoomSeq() != 1 {
		t.Fatalf("echo = %v, want room_seq 1", ev)
	}

	// The role in the token counts for every message, and its rooms for every join.
	_, token = askTokenFor(t, c.addrs["tokens"], secret, "sam", "student")
	sam := signInToClass(ctx, t, c.addrs["http"], token, "sam")
	sam.commit(ctx, "room-a", 1, "k", "mine") // kv_set is for staff
	if n := sam.mustRecv(ctx).GetNack(); n.GetReason() != aetherv1.NackReason_NACK_REASON_PERMISSION_DENIED {
		t.Errorf("a student writes what only staff may: %v", n)
	}
	sam.join(ctx, "room-b", "nonce-sam", 0)
	if code := sam.mustRecv(ctx).GetError().GetCode(); code != "PERMISSION_DENIED" {
		t.Errorf("a student joins another room: %q", code)
	}

	for _, other := range []string{"http", "metrics", "admin", "rpc"} {
		if status, _ := askToken(t, c.addrs[other], secret, "alice"); status != http.StatusNotFound {
			t.Errorf("POST /v1/token on the %s listener = %d, want 404", other, status)
		}
	}
	if got := httpStatus(t, "http://"+c.addrs["tokens"]+"/v1/token"); got != http.StatusMethodNotAllowed {
		t.Errorf("GET /v1/token = %d, want 405", got)
	}
	for _, path := range []string{PathWS, PathMetrics, "/"} {
		if got := httpStatus(t, "http://"+c.addrs["tokens"]+path); got != http.StatusNotFound {
			t.Errorf("GET %s on the token listener = %d, want 404", path, got)
		}
	}
	if ws, status := handshake(ctx, t, c.addrs["http"], nil, bearer(secret)); ws != nil || status != http.StatusUnauthorized {
		t.Errorf("the secret itself opens a connection: %d", status)
	}
}

// Secrets and the signing key change under a class that goes on.
func TestSecretsAndKeysChangeWhileTheNodeRuns(t *testing.T) {
	f := newSignInFiles(t)
	oldSecret, oldEntry := newTestSecret(t, "lesson-service")
	nextSecret, nextEntry := newTestSecret(t, "lesson-service")
	oldKey, nextKey := signin.NewKey(time.Now()), signin.NewKey(time.Now())
	nextKey.SignFrom = time.Now().Add(-time.Second).UTC()
	oldKey.SignFrom = nextKey.SignFrom.Add(-time.Hour)
	f.setSecrets(oldEntry)
	f.setKeys(oldKey)
	n := startNode(t, testConfig(t, "secret-mode", f.env(nil)), func(o *options) { o.revokeSpread = 50 * time.Millisecond })
	tokens, ws := n.TokenAddr().String(), n.HTTPAddr().String()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	fileOK := func(file string) float64 { return scrape(t, n)[`aether_sign_in_file_ok{file="`+file+`"}`] }

	_, token := askToken(t, tokens, oldSecret, "alice")
	alice := signInToClass(ctx, t, ws, token, "alice")
	seq := uint64(0)
	// The class goes on: alice writes, and hears it back on the connection she has had all along.
	goesOn := func(when string) {
		t.Helper()
		seq++
		alice.commit(ctx, "room-a", seq, "k", when)
		for {
			m, err := alice.recv(ctx)
			if err != nil {
				t.Fatalf("%s: alice was dropped: %v", when, err)
			}
			if m.GetEvent().GetOriginClientSeq() == seq {
				return
			}
		}
	}

	f.setSecrets(oldEntry, nextEntry)
	eventually(t, 5*time.Second, "the next secret", func() bool { s, _ := askToken(t, tokens, nextSecret, "bob"); return s == 200 })
	if s, _ := askToken(t, tokens, oldSecret, "carol"); s != 200 {
		t.Fatalf("the old secret, beside the next one: %d", s)
	}
	goesOn("with two secrets")
	f.setSecrets(nextEntry)
	eventually(t, 5*time.Second, "the old secret to go", func() bool { s, _ := askToken(t, tokens, oldSecret, "carol"); return s == 401 })
	goesOn("after the old secret was removed")
	signInToClass(ctx, t, ws, token, "alice-again") // the old secret's token is still good

	changed := time.Now()
	f.setKeys(oldKey, nextKey)
	var signedByNext string
	eventually(t, 5*time.Second, "the next key to sign", func() bool {
		_, signedByNext = askToken(t, tokens, nextSecret, "bob")
		return tokenKid(t, signedByNext) == nextKey.ID
	})
	// The key is due already, but other nodes may not have read the file yet.
	const least = 100 * time.Millisecond // five refreshes
	if after := time.Since(changed); after < least {
		t.Errorf("the next key signed after %v, want it to wait for %v", after, least)
	}
	goesOn("after the key changed")
	signInToClass(ctx, t, ws, token, "alice-once-more")
	f.setKeys(nextKey)
	eventually(t, 5*time.Second, "the old key to go", func() bool {
		ws, status := handshake(ctx, t, ws, nil, bearer(token))
		return ws == nil && status == http.StatusUnauthorized
	})
	goesOn("after the old key was dropped")
	bob := signInToClass(ctx, t, ws, signedByNext, "bob")

	// A broken list is not used, and somebody can see it.
	if fileOK("secrets") != 1 || fileOK("signing_keys") != 1 {
		t.Fatal("the files count as bad before they are")
	}
	f.write(f.secrets, []byte(`{"secrets": [`))
	eventually(t, 5*time.Second, "the metric for a broken list", func() bool { return fileOK("secrets") == 0 })
	if err := os.Remove(f.keys); err != nil {
		t.Fatal(err)
	}
	eventually(t, 5*time.Second, "the metric for missing keys", func() bool { return fileOK("signing_keys") == 0 })
	if s, _ := askToken(t, tokens, nextSecret, "bob"); s != 200 {
		t.Fatalf("with both files broken: %d, want the last good ones in use", s)
	}
	goesOn("with both files broken")
	f.setKeys(nextKey)

	// The next secret leaks. bob signed in with it, alice did not.
	nextEntry.Leaked = true
	lastSecret, lastEntry := newTestSecret(t, "lesson-service")
	f.setSecrets(nextEntry, lastEntry)
	for {
		if _, err := bob.recv(ctx); err != nil {
			if got := websocket.CloseStatus(err); got != gateway.CloseTokenExpired {
				t.Fatalf("bob's connection ended with %v, want 4401", err)
			}
			break
		}
	}
	if ws, status := handshake(ctx, t, ws, nil, bearer(signedByNext)); ws != nil || status != http.StatusUnauthorized {
		t.Errorf("a token of the leaked secret: %d, want 401", status)
	}
	if s, _ := askToken(t, tokens, nextSecret, "bob"); s != 401 {
		t.Errorf("the leaked secret: %d, want 401", s)
	}
	goesOn("after the leak")
	_, token = askToken(t, tokens, lastSecret, "bob")
	bob = signInToClass(ctx, t, ws, token, "bob") // back, with the backend's new secret

	// alice's own first token is of a secret and a key that are both gone. She gets a new one on the
	// connection she has, and the leak of the last secret then closes that.
	_, token = askToken(t, tokens, lastSecret, "alice")
	for what, bad := range map[string]string{"a token of the leaked secret": signedByNext, "no token": ""} {
		if r := alice.refresh(ctx, bad); r.GetRefusal() != aetherv1.RefreshRefusal_REFRESH_REFUSAL_INVALID_TOKEN {
			t.Errorf("%s on alice's connection: %v", what, r)
		}
	}
	if r := alice.refresh(ctx, token); r.GetRefusal() != 0 || r.GetTokenExpiresInSeconds() < 500 {
		t.Fatalf("a good token on alice's connection: %v", r)
	}
	goesOn("with her new token")

	m := scrape(t, n)
	if got := m[`aether_tokens_total{backend="lesson-service",secret="`+lastEntry.ID+`",code="OK"}`]; got != 2 {
		t.Errorf("tokens counted for the last secret: %v, want 2", got)
	}
	if m[`aether_tokens_total{backend="",secret="",code="SECRET_REFUSED"}`] < 2 {
		t.Errorf("refusals are not counted: %v", m)
	}
	for result, want := range map[string]float64{"OK": 1, "INVALID_TOKEN": 2, "OTHER_PERSON": 0, "NO_ACCESS": 0, "UNAVAILABLE": 0} {
		if got, there := m[`aether_token_refreshes_total{result="`+result+`"}`]; !there || got != want {
			t.Errorf("refreshes counted as %s: %v, want %v", result, got, want)
		}
	}

	lastEntry.Leaked = true
	f.setSecrets(nextEntry, lastEntry)
	for name, c := range map[string]*wsClient{"alice": alice, "bob": bob} {
		for {
			if _, err := c.recv(ctx); err != nil {
				if got := websocket.CloseStatus(err); got != gateway.CloseTokenExpired {
					t.Errorf("%s's connection ended with %v, want 4401", name, err)
				}
				break
			}
		}
	}
}

func tokenKid(t *testing.T, token string) string {
	t.Helper()
	head, _, _ := strings.Cut(token, ".")
	raw, err := base64.RawURLEncoding.DecodeString(head)
	if err != nil {
		t.Fatal(err)
	}
	var h struct{ Kid string }
	if err := json.Unmarshal(raw, &h); err != nil {
		t.Fatal(err)
	}
	return h.Kid
}

// At start there is nothing to fall back on: a file that is bad or missing stops the node.
func TestSecretModeNeedsGoodFilesToStart(t *testing.T) {
	_, e := newTestSecret(t, "lesson-service")
	for name, tc := range map[string]struct {
		spoil func(signInFiles)
		want  string
	}{
		"a bad list":     {func(f signInFiles) { f.write(f.secrets, []byte(`{"secrets": [{}]}`)) }, "AETHER_SECRETS_FILE"},
		"no list":        {func(f signInFiles) { _ = os.Remove(f.secrets) }, "AETHER_SECRETS_FILE"},
		"bad keys":       {func(f signInFiles) { f.write(f.keys, []byte(`{"keys": []}`)) }, "AETHER_SIGNING_KEYS_FILE"},
		"no keys":        {func(f signInFiles) { _ = os.Remove(f.keys) }, "AETHER_SIGNING_KEYS_FILE"},
		"the wrong file": {func(f signInFiles) { _ = os.Rename(f.keys, f.secrets) }, "AETHER_SECRETS_FILE"},
	} {
		f := newSignInFiles(t)
		f.setSecrets(e)
		f.setKeys(signin.NewKey(time.Now()))
		tc.spoil(f)
		var errs bytes.Buffer
		if code := Main(nil, MapEnv(testEnv("n", f.env(nil))), io.Discard, &errs); code != 2 || !strings.Contains(errs.String(), tc.want) {
			t.Errorf("%s: exit %d, %q; want 2 naming %s", name, code, errs.String(), tc.want)
		}
	}
}

func TestSecretModeConfig(t *testing.T) {
	env := func(extra map[string]string) Getenv {
		m := prodEnv(map[string]string{
			"AETHER_JWT_ISSUER": "<unset>", "AETHER_JWT_AUDIENCE": "<unset>", "AETHER_JWT_HS256_SECRET_FILE": "<unset>",
			"AETHER_AUTH_MODE": "secret", "AETHER_SECRETS_FILE": "/etc/aether/secrets.json", "AETHER_SIGNING_KEYS_FILE": "/etc/aether/keys.json",
		})
		for k, v := range extra {
			m[k] = v
		}
		return MapEnv(m)
	}
	cfg, err := Load(Flags{}, env(nil))
	if err != nil {
		t.Fatal(err)
	}
	want := SignInConfig{SecretsFile: "/etc/aether/secrets.json", SigningKeysFile: "/etc/aether/keys.json", Refresh: time.Minute}
	if cfg.SignIn != want || cfg.TokenAddr != ":9092" {
		t.Errorf("defaults: %+v on %q", cfg.SignIn, cfg.TokenAddr)
	}
	if cfg, err := Load(Flags{Dev: true}, env(nil)); err != nil || cfg.TokenAddr != "127.0.0.1:9092" {
		t.Errorf("under -dev: %q, %v; want loopback", cfg.TokenAddr, err)
	}
	if cfg, err := Load(Flags{}, env(map[string]string{"AETHER_TOKEN_ADDR": "OFF"})); err != nil || cfg.TokenAddr != "" {
		t.Errorf("off: %q, %v", cfg.TokenAddr, err)
	}
	if _, err := Load(Flags{}, env(map[string]string{"AETHER_SIGN_IN_REFRESH": "4m"})); err != nil {
		t.Errorf("4 minutes and a minute to close are 5: %v", err)
	}

	for name, tc := range map[string]struct {
		extra map[string]string
		want  string
	}{
		"no list":                 {map[string]string{"AETHER_SECRETS_FILE": ""}, "AETHER_SECRETS_FILE"},
		"no keys":                 {map[string]string{"AETHER_SIGNING_KEYS_FILE": ""}, "AETHER_SIGNING_KEYS_FILE"},
		"no client id secret":     {map[string]string{"AETHER_CLIENT_ID_SECRET_FILE": ""}, "AETHER_CLIENT_ID_SECRET_FILE"},
		"a leak for over 5 min":   {map[string]string{"AETHER_SIGN_IN_REFRESH": "4m1s"}, "AETHER_SIGN_IN_REFRESH"},
		"never read again":        {map[string]string{"AETHER_SIGN_IN_REFRESH": "0s"}, "AETHER_SIGN_IN_REFRESH"},
		"a bad address":           {map[string]string{"AETHER_TOKEN_ADDR": "9092"}, "AETHER_TOKEN_ADDR"},
		"both kinds of token":     {map[string]string{"AETHER_JWT_ISSUER": "https://issuer.example.com"}, "AETHER_JWT_*"},
		"a list in jwt mode":      {map[string]string{"AETHER_AUTH_MODE": "jwt"}, "set without AETHER_AUTH_MODE=secret"},
		"an address in dev mode":  {map[string]string{"AETHER_AUTH_MODE": "dev", "AETHER_ALLOW_DEV_AUTH": "1", "AETHER_TOKEN_ADDR": ":1"}, "set without AETHER_AUTH_MODE=secret"},
		"a mode that there isn't": {map[string]string{"AETHER_AUTH_MODE": "secrets"}, `"secrets" is not one of`},
	} {
		if _, err := Load(Flags{}, env(tc.extra)); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: %v; want %q in it", name, err, tc.want)
		}
	}
}

// The token address answers until the drain is over: what it gives out is good on every node.
func TestTokenAddressOutlivesTheSockets(t *testing.T) {
	f := newSignInFiles(t)
	secret, e := newTestSecret(t, "lesson-service")
	f.setSecrets(e)
	f.setKeys(signin.NewKey(time.Now()))
	var status int
	var tokens string
	n := startNode(t, testConfig(t, "drains", f.env(nil)), withDrainCloseObserver(func(bool) {
		status, _ = askToken(t, tokens, secret, "late")
	}))
	tokens = n.TokenAddr().String()
	_, token := askToken(t, tokens, secret, "alice")
	signInToClass(t.Context(), t, n.HTTPAddr().String(), token, "alice")
	if err := n.Drain(t.Context()); err != nil {
		t.Fatal(err)
	}
	if status != http.StatusOK {
		t.Errorf("while the sockets close: %d, want 200", status)
	}
	if got := httpStatus(t, "http://"+tokens); got != 0 { // 0: nobody answers
		t.Errorf("the token address still answers after the drain: %d", got)
	}
}

// Whatever a start opened is closed again when it fails, and when the node stops.
func TestTheTokenListenerAndTheWatchersStopWithTheNode(t *testing.T) {
	f := newSignInFiles(t)
	_, e := newTestSecret(t, "lesson-service")
	f.setSecrets(e)
	f.setKeys(signin.NewKey(time.Now()))

	taken, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = taken.Close() }()
	free, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := free.Addr().String()
	_ = free.Close()
	// The admin listener opens after the token listener.
	cfg := testConfig(t, "no-start", f.env(map[string]string{"AETHER_TOKEN_ADDR": addr, "AETHER_ADMIN_ADDR": taken.Addr().String()}))
	if n, err := Start(t.Context(), cfg, WithLogger(testLogger(t))); err == nil {
		n.Close()
		t.Fatal("it started on a port that is taken")
	}

	for name, stop := range map[string]func(*Node){
		"Close": (*Node).Close,
		"Drain": func(n *Node) { _ = n.Drain(t.Context()) },
	} {
		f.setSecrets(e)
		// On the very port of the start that failed: it must be free again.
		n := startNode(t, testConfig(t, "stops", f.env(map[string]string{"AETHER_TOKEN_ADDR": addr})))
		stop(n)
		if got := httpStatus(t, "http://"+addr); got != 0 {
			t.Errorf("after %s the token address still answers: %d", name, got)
		}
		time.Sleep(40 * time.Millisecond) // two refreshes: one may have been under way
		if err := os.Remove(f.secrets); err != nil {
			t.Fatal(err)
		}
		time.Sleep(100 * time.Millisecond) // five refreshes
		if err := n.m.signInFiles["secrets"].Err(); err != nil {
			t.Errorf("after %s the list is still read: %v", name, err)
		}
	}
}

// Tokens are made and checked by the node's clock, like every other deadline of it.
func TestTokensGoByTheNodesClock(t *testing.T) {
	f := newSignInFiles(t)
	secret, e := newTestSecret(t, "lesson-service")
	f.setSecrets(e)
	f.setKeys(signin.NewKey(time.Now()))
	n := startNode(t, testConfig(t, "ahead", f.env(nil)), WithClock(func() time.Time { return time.Now().Add(time.Hour) }))
	_, token := askToken(t, n.TokenAddr().String(), secret, "alice") // for 10 minutes
	signInToClass(t.Context(), t, n.HTTPAddr().String(), token, "alice")

	raw, err := base64.RawURLEncoding.DecodeString(strings.Split(token, ".")[1])
	if err != nil {
		t.Fatal(err)
	}
	var claims struct{ Exp int64 }
	if err := json.Unmarshal(raw, &claims); err != nil {
		t.Fatal(err)
	}
	if left := time.Until(time.Unix(claims.Exp, 0)); left < time.Hour || left > time.Hour+10*time.Minute {
		t.Errorf("the token ends in %v by the real clock, want an hour more than it lasts", left)
	}
}
