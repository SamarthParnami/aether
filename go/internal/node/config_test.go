package node

import (
	"crypto/tls"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// prodEnv is the smallest valid production environment: JWT auth with one key source and a
// client-id secret, an advertised RPC address.
func prodEnv(extra map[string]string) map[string]string {
	env := map[string]string{
		"AETHER_NODE_ID":               "node-a",
		"AETHER_ADVERTISE_RPC_URL":     "http://10.0.0.7:9090",
		"AETHER_JWT_ISSUER":            "https://issuer.example.com",
		"AETHER_JWT_AUDIENCE":          "aether",
		"AETHER_JWT_HS256_SECRET_FILE": "/var/run/secrets/jwt",
		"AETHER_CLIENT_ID_SECRET_FILE": "/var/run/secrets/client-id",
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

func TestLoadProductionDefaults(t *testing.T) {
	cfg, err := Load(Flags{}, MapEnv(prodEnv(nil)))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	want := Config{
		NodeID: "node-a", HTTPAddr: ":8080", RPCAddr: ":9090", MetricsAddr: ":9091", AdminAddr: "127.0.0.1:6060",
		AdvertiseRPC: "10.0.0.7:9090", Store: StoreMemory, AWS: AWSConfig{Region: "ap-south-1"},
		DynamoDB: DynamoDBConfig{
			LogTable: "aether-log", SnapshotTable: "aether-snapshots",
			LeaseTable: "aether-leases", MembershipTable: "aether-members",
		},
		AuthMode: AuthJWT,
		JWT: JWTConfig{
			Issuer: "https://issuer.example.com", Audience: "aether", HS256SecretFile: "/var/run/secrets/jwt",
		},
		ClientIDSecretFile: "/var/run/secrets/client-id",
		LeaseTTL:           6 * time.Second, DrainTimeout: 25 * time.Second,
		HeartbeatInterval: 2 * time.Second, MembershipTTL: 6 * time.Second, ViewRefresh: 2 * time.Second,
		DrainCloseSpread: 5 * time.Second, RPCTimeout: 5 * time.Second, RPCMaxStreams: defaultRPCMaxStreams,
		LogRetention: 360 * time.Hour,
		LogLevel:     "info", LogFormat: "json",
		PresenceInterval: 30 * time.Second, PresenceIntervalMin: 20 * time.Second, PresenceIntervalMax: 120 * time.Second,
	}
	if !reflect.DeepEqual(cfg, want) { // Config holds a slice (AllowedOrigins): not comparable with !=
		t.Fatalf("defaults:\n got %+v\nwant %+v", cfg, want)
	}
}

// -dev alone allows dev auth only with the memory store (#74 S5): against a shared durable store it
// needs AETHER_ALLOW_DEV_AUTH=1 too, so a stray AETHER_DEV=1 cannot open every real room.
func TestDevAuthOnADurableStoreNeedsItsOwnOptIn(t *testing.T) {
	for _, f := range []Flags{{Dev: true}, {}} {
		env := map[string]string{"AETHER_NODE_ID": "dev-1", "AETHER_STORE": "dynamodb", "AETHER_DYNAMODB_ENDPOINT": "http://127.0.0.1:8000"}
		if !f.Dev {
			env["AETHER_DEV"] = "1"
		}
		if _, err := Load(f, MapEnv(env)); err == nil || !strings.Contains(err.Error(), "AETHER_ALLOW_DEV_AUTH") {
			t.Fatalf("dev (%+v) + dynamodb without AETHER_ALLOW_DEV_AUTH: err = %v, want refused naming it", f, err)
		}
		env["AETHER_ALLOW_DEV_AUTH"] = "1"
		if cfg, err := Load(f, MapEnv(env)); err != nil || cfg.AuthMode != AuthDev || !cfg.AllowDevAuth {
			t.Fatalf("dev (%+v) + dynamodb + AETHER_ALLOW_DEV_AUTH=1: %+v, %v", f, cfg, err)
		}
	}
	// JWT under -dev on a durable store needs no opt-in.
	if _, err := Load(Flags{Dev: true}, MapEnv(prodEnv(map[string]string{
		"AETHER_STORE": "dynamodb", "AETHER_DYNAMODB_ENDPOINT": "http://127.0.0.1:8000", "AETHER_AUTH_MODE": "jwt",
	}))); err != nil {
		t.Fatalf("-dev + dynamodb + jwt: %v", err)
	}
}

func TestLoadDevDefaults(t *testing.T) {
	for name, f := range map[string]struct {
		flags Flags
		env   map[string]string
	}{
		"flag": {Flags{Dev: true}, map[string]string{}},
		"env":  {Flags{}, map[string]string{"AETHER_DEV": "1"}},
	} {
		t.Run(name, func(t *testing.T) {
			f.env["AETHER_NODE_ID"] = "dev-1"
			cfg, err := Load(f.flags, MapEnv(f.env))
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			if !cfg.Dev || cfg.Store != StoreMemory || cfg.AuthMode != AuthDev || !cfg.AllowDevAuth {
				t.Fatalf("dev mode must default to memory store + allowed dev auth: %+v", cfg)
			}
			// Dev auth trusts a header, so dev listeners must not be reachable off the machine.
			if cfg.HTTPAddr != "127.0.0.1:8080" || cfg.RPCAddr != "127.0.0.1:9090" || cfg.MetricsAddr != "127.0.0.1:9091" {
				t.Fatalf("dev listeners = %s / %s / %s, want loopback", cfg.HTTPAddr, cfg.RPCAddr, cfg.MetricsAddr)
			}
			if cfg.AdvertiseRPC != "" {
				t.Fatalf("dev must derive the advertised address from the bound listener, got %q", cfg.AdvertiseRPC)
			}
		})
	}
}

// Dev mode changes defaults only: an explicit variable still wins (how a local multi-node cluster
// runs dev auth against a real store).
func TestDevExplicitEnvWins(t *testing.T) {
	cfg, err := Load(Flags{Dev: true}, MapEnv(map[string]string{
		"AETHER_NODE_ID": "n", "AETHER_HTTP_ADDR": "127.0.0.1:18080", "AETHER_LOG_FORMAT": "json",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.HTTPAddr != "127.0.0.1:18080" || cfg.LogFormat != "json" {
		t.Fatalf("explicit env lost to dev defaults: %+v", cfg)
	}
}

func TestNodeIDFallsBackToPodNameThenHostname(t *testing.T) {
	cfg, err := Load(Flags{}, MapEnv(prodEnv(map[string]string{"AETHER_NODE_ID": "<unset>", "POD_NAME": "aether-node-7"})))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.NodeID != "aether-node-7" {
		t.Fatalf("NodeID = %q, want POD_NAME", cfg.NodeID)
	}
	host, _ := os.Hostname()
	cfg, err = Load(Flags{}, MapEnv(prodEnv(map[string]string{"AETHER_NODE_ID": "<unset>"})))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.NodeID != host {
		t.Fatalf("NodeID = %q, want hostname %q", cfg.NodeID, host)
	}
}

func TestAdvertiseRPC(t *testing.T) {
	ok := map[string]string{
		"http://10.0.0.7:9090":  "10.0.0.7:9090",
		"http://10.0.0.7:9090/": "10.0.0.7:9090",
		"10.0.0.7:9090":         "10.0.0.7:9090",
		"http://[fd00::7]:9090": "[fd00::7]:9090",
		"http://node-a.svc:80":  "node-a.svc:80",
	}
	for raw, want := range ok {
		cfg, err := Load(Flags{}, MapEnv(prodEnv(map[string]string{"AETHER_ADVERTISE_RPC_URL": raw})))
		if err != nil {
			t.Errorf("%q: %v", raw, err)
			continue
		}
		if cfg.AdvertiseRPC != want {
			t.Errorf("%q → %q, want %q", raw, cfg.AdvertiseRPC, want)
		}
	}
	bad := []string{
		"https://10.0.0.7:9090", // the locator dials plaintext h2c only
		"http://10.0.0.7",       // no port
		"http://0.0.0.0:9090",   // not dialable
		"http://[::]:9090",
		"http://10.0.0.7:9090/rpc", // a path the locator would drop
		"http://u:p@10.0.0.7:9090",
		"10.0.0.7:0",
		"10.0.0.7:http",
	}
	for _, raw := range bad {
		if _, err := Load(Flags{}, MapEnv(prodEnv(map[string]string{"AETHER_ADVERTISE_RPC_URL": raw}))); err == nil {
			t.Errorf("%q accepted, want an error", raw)
		} else if !strings.Contains(err.Error(), "AETHER_ADVERTISE_RPC_URL") {
			t.Errorf("%q: error %q does not name the variable", raw, err)
		}
	}

	// A URL with credentials is refused without echoing its password into the startup error.
	for _, withSecret := range []string{
		"http://ops:s3cr3t-pw@10.0.0.7:9090", "https://ops:s3cr3t-pw@10.0.0.7:9090", "ops:s3cr3t-pw@10.0.0.7:9090",
		"http://ops:s3cr3t-pw@10.0.0.7:port", "http://ops:s3cr3t-pw@10.0.0.7", "http://ops:s3cr3t-pw/@10.0.0.7:9090",
	} {
		if _, err := Load(Flags{}, MapEnv(prodEnv(map[string]string{"AETHER_ADVERTISE_RPC_URL": withSecret}))); err == nil {
			t.Errorf("%q accepted, want an error", withSecret)
		} else if strings.Contains(err.Error(), "s3cr3t-pw") {
			t.Errorf("the error echoes the URL's password: %v", err)
		}
	}
}

func TestAdvertiseFromPodIP(t *testing.T) {
	cfg, err := Load(Flags{}, MapEnv(prodEnv(map[string]string{
		"AETHER_ADVERTISE_RPC_URL": "<unset>", "POD_IP": "10.1.2.3", "AETHER_RPC_ADDR": ":9191",
	})))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.AdvertiseRPC != "10.1.2.3:9191" {
		t.Fatalf("AdvertiseRPC = %q, want POD_IP:rpc-port", cfg.AdvertiseRPC)
	}
}

// A wildcard RPC bind with nothing to advertise must not start: guessing an interface is how a node
// publishes a lease nobody can dial.
func TestWildcardRPCWithoutAdvertiseRefused(t *testing.T) {
	_, err := Load(Flags{}, MapEnv(prodEnv(map[string]string{"AETHER_ADVERTISE_RPC_URL": "<unset>"})))
	if err == nil || !strings.Contains(err.Error(), "AETHER_ADVERTISE_RPC_URL") {
		t.Fatalf("err = %v, want AETHER_ADVERTISE_RPC_URL required", err)
	}
	// A concrete bind host is itself dialable.
	if _, err := Load(Flags{}, MapEnv(prodEnv(map[string]string{
		"AETHER_ADVERTISE_RPC_URL": "<unset>", "AETHER_RPC_ADDR": "10.0.0.7:9090",
	}))); err != nil {
		t.Fatalf("concrete RPC bind: %v", err)
	}
}

func TestDevAuthRefusedWithoutOptIn(t *testing.T) {
	_, err := Load(Flags{}, MapEnv(prodEnv(map[string]string{"AETHER_AUTH_MODE": "dev"})))
	if err == nil || !strings.Contains(err.Error(), "AETHER_ALLOW_DEV_AUTH") {
		t.Fatalf("err = %v, want dev auth refused without AETHER_ALLOW_DEV_AUTH=1", err)
	}
	if _, err := Load(Flags{}, MapEnv(prodEnv(map[string]string{
		"AETHER_AUTH_MODE": "dev", "AETHER_ALLOW_DEV_AUTH": "1",
		"AETHER_CLIENT_ID_SECRET_FILE": "<unset>",
	}))); err != nil {
		t.Fatalf("dev auth with opt-in (and no client-id secret): %v", err)
	}
}

func TestJWTKeySources(t *testing.T) {
	cases := map[string]map[string]string{
		"none": {"AETHER_JWT_HS256_SECRET_FILE": "<unset>"},
		"two":  {"AETHER_JWT_PUBLIC_KEY_FILE": "/k.pem"},
		"three": {
			"AETHER_JWT_PUBLIC_KEY_FILE": "/k.pem", "AETHER_JWT_JWKS_URL": "https://issuer.example.com/jwks",
		},
	}
	for name, extra := range cases {
		if _, err := Load(Flags{}, MapEnv(prodEnv(extra))); err == nil || !strings.Contains(err.Error(), "exactly one") {
			t.Errorf("%s: err = %v, want exactly-one-key-source", name, err)
		}
	}
	for _, key := range []string{"AETHER_JWT_ISSUER", "AETHER_JWT_AUDIENCE", "AETHER_CLIENT_ID_SECRET_FILE"} {
		if _, err := Load(Flags{}, MapEnv(prodEnv(map[string]string{key: "<unset>"}))); err == nil ||
			!strings.Contains(err.Error(), key) {
			t.Errorf("%s unset: err = %v, want it named as required", key, err)
		}
	}
}

// Every problem is reported at once, each naming its variable — a misconfigured Deployment is fixed
// in one round trip, not one restart per typo.
func TestLoadReportsEveryError(t *testing.T) {
	_, err := Load(Flags{}, MapEnv(prodEnv(map[string]string{
		"AETHER_LEASE_TTL":          "six seconds",
		"AETHER_DRAIN_TIMEOUT":      "0s",
		"AETHER_STORE":              "postgres",
		"AETHER_MAX_ROOMS":          "-1",
		"AETHER_LOG_LEVEL":          "loud",
		"AETHER_HEARTBEAT_INTERVAL": "5s",
		"AETHER_MEMBERSHIP_TTL":     "5s",
		"AETHER_RPC_MAX_STREAMS":    "0",
		"AETHER_DEV":                "maybe",
	})))
	if err == nil {
		t.Fatal("Load accepted a broken environment")
	}
	for _, key := range []string{
		"AETHER_LEASE_TTL", "AETHER_DRAIN_TIMEOUT", "AETHER_STORE", "AETHER_MAX_ROOMS", "AETHER_LOG_LEVEL",
		"AETHER_MEMBERSHIP_TTL", "AETHER_RPC_MAX_STREAMS", "AETHER_DEV",
	} {
		if !strings.Contains(err.Error(), key) {
			t.Errorf("error does not mention %s:\n%v", key, err)
		}
	}
}

func TestDynamoDBConfig(t *testing.T) {
	cfg, err := Load(Flags{}, MapEnv(prodEnv(map[string]string{
		"AETHER_STORE": "dynamodb", "AETHER_DYNAMODB_ENDPOINT": "http://127.0.0.1:8000",
		"AETHER_DYNAMODB_LOG_TABLE": "t-log",
	})))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Store != StoreDynamoDB || cfg.DynamoDB.Endpoint != "http://127.0.0.1:8000" || cfg.DynamoDB.LogTable != "t-log" {
		t.Fatalf("dynamodb config = %+v", cfg.DynamoDB)
	}
	if _, err := Load(Flags{}, MapEnv(prodEnv(map[string]string{
		"AETHER_STORE": "dynamodb", "AETHER_DYNAMODB_ENDPOINT": "127.0.0.1:8000",
	}))); err == nil || !strings.Contains(err.Error(), "AETHER_DYNAMODB_ENDPOINT") {
		t.Fatalf("schemeless endpoint: err = %v", err)
	}
}

func TestAdminOff(t *testing.T) {
	cfg, err := Load(Flags{}, MapEnv(prodEnv(map[string]string{"AETHER_ADMIN_ADDR": "off"})))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.AdminAddr != "" {
		t.Fatalf("AdminAddr = %q, want disabled", cfg.AdminAddr)
	}
}

func TestParseFlags(t *testing.T) {
	f, err := ParseFlags([]string{"-dev"}, io.Discard)
	if err != nil || !f.Dev {
		t.Fatalf("-dev: %+v %v", f, err)
	}
	if _, err := ParseFlags([]string{"-h"}, io.Discard); !errors.Is(err, ErrHelp) {
		t.Fatalf("-h: err = %v, want ErrHelp", err)
	}
	if _, err := ParseFlags([]string{"serve"}, io.Discard); err == nil {
		t.Fatal("a stray positional argument must be refused")
	}
}

// Seams that are configured but not built yet fail at startup, never silently fall back: a node
// told to use DynamoDB that quietly ran in memory would lose every event on restart.
func TestUnwiredBackendsFailStartup(t *testing.T) {
	for name, extra := range map[string]map[string]string{
		// JWT is wired (signin_test.go); its JWKS key source is not yet.
		"jwt jwks": {
			"AETHER_AUTH_MODE": "jwt", "AETHER_JWT_ISSUER": "https://issuer.example.com", "AETHER_JWT_AUDIENCE": "aether",
			"AETHER_JWT_JWKS_URL": "https://issuer.example.com/jwks", "AETHER_CLIENT_ID_SECRET_FILE": writeSecret(t, 32),
		},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := testConfig(t, "n", extra)
			_, err := Start(t.Context(), cfg, WithLogger(testLogger(t)))
			if !errors.Is(err, errNotWired) {
				t.Fatalf("Start err = %v, want errNotWired", err)
			}
		})
	}
}

func TestClientIDSecretFile(t *testing.T) {
	short := writeSecret(t, 16)
	cfg := testConfig(t, "n", map[string]string{"AETHER_CLIENT_ID_SECRET_FILE": short})
	if _, err := Start(t.Context(), cfg, WithLogger(testLogger(t))); err == nil ||
		!strings.Contains(err.Error(), "AETHER_CLIENT_ID_SECRET_FILE") {
		t.Fatalf("a 16-byte secret: err = %v, want refused", err)
	}

	// A trailing newline (echo, editors) is not part of the key.
	p := filepath.Join(t.TempDir(), "secret")
	if err := os.WriteFile(p, []byte(strings.Repeat("k", 32)+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := readSecretFile(p)
	if err != nil || string(got) != strings.Repeat("k", 32) {
		t.Fatalf("readSecretFile = %q, %v", got, err)
	}
}

func writeSecret(t *testing.T, n int) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "secret")
	if err := os.WriteFile(p, []byte(strings.Repeat("s", n)), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

// -dev must not mask a garbage AETHER_DEV or AETHER_ALLOW_DEV_AUTH: the value is parsed either way.
func TestDevFlagStillParsesDevVariables(t *testing.T) {
	for _, key := range []string{"AETHER_DEV", "AETHER_ALLOW_DEV_AUTH"} {
		_, err := Load(Flags{Dev: true}, MapEnv(map[string]string{"AETHER_NODE_ID": "n", key: "yes please"}))
		if err == nil || !strings.Contains(err.Error(), key) {
			t.Errorf("%s=garbage under -dev: err = %v, want it reported", key, err)
		}
	}
}

func TestPodIPMustBeADialableIP(t *testing.T) {
	for _, ip := range []string{"not-an-ip", "0.0.0.0", "127.0.0.1", "::"} {
		_, err := Load(Flags{}, MapEnv(prodEnv(map[string]string{"AETHER_ADVERTISE_RPC_URL": "<unset>", "POD_IP": ip})))
		if err == nil || !strings.Contains(err.Error(), "POD_IP") {
			t.Errorf("POD_IP=%q: err = %v, want it refused", ip, err)
		}
	}
}

// The same bad environment always prints the same report, whatever the map iteration order.
func TestLoadErrorsAreSorted(t *testing.T) {
	env := prodEnv(map[string]string{
		"AETHER_LEASE_TTL": "-1s", "AETHER_DRAIN_TIMEOUT": "0s", "AETHER_RPC_TIMEOUT": "0s",
		"AETHER_VIEW_REFRESH": "0s", "AETHER_HTTP_ADDR": "nope", "AETHER_METRICS_ADDR": "x",
		"AETHER_LOG_LEVEL": "loud", "AETHER_MAX_ROOMS": "many",
	})
	_, first := Load(Flags{}, MapEnv(env))
	if first == nil {
		t.Fatal("Load accepted a bad environment")
	}
	lines := strings.Split(first.Error(), "\n")
	if !slices.IsSorted(lines) {
		t.Fatalf("errors not sorted:\n%s", first)
	}
	for range 20 {
		if _, err := Load(Flags{}, MapEnv(env)); err.Error() != first.Error() {
			t.Fatalf("report changed between runs:\n%s\n---\n%s", first, err)
		}
	}
}

// A lease renewed every TTL/3 must leave that tick room for one slow store write.
func TestLeaseTTLFloor(t *testing.T) {
	if _, err := Load(Flags{}, MapEnv(prodEnv(map[string]string{"AETHER_LEASE_TTL": "2s"}))); err == nil ||
		!strings.Contains(err.Error(), "AETHER_LEASE_TTL") {
		t.Fatalf("AETHER_LEASE_TTL=2s in production: err = %v, want refused (floor 3s)", err)
	}
	if _, err := Load(Flags{}, MapEnv(prodEnv(map[string]string{"AETHER_LEASE_TTL": "3s"}))); err != nil {
		t.Fatalf("AETHER_LEASE_TTL=3s: %v", err)
	}
	if _, err := Load(Flags{Dev: true}, MapEnv(map[string]string{"AETHER_NODE_ID": "n", "AETHER_LEASE_TTL": "300ms"})); err != nil {
		t.Fatalf("AETHER_LEASE_TTL=300ms under -dev: %v", err)
	}
	if _, err := Load(Flags{Dev: true}, MapEnv(map[string]string{"AETHER_NODE_ID": "n", "AETHER_LEASE_TTL": "200ms"})); err == nil {
		t.Fatal("AETHER_LEASE_TTL=200ms under -dev was accepted (floor 300ms)")
	}
}

func TestMetricsAddr(t *testing.T) {
	cfg, err := Load(Flags{}, MapEnv(prodEnv(map[string]string{"AETHER_METRICS_ADDR": "off"})))
	if err != nil || cfg.MetricsAddr != "" {
		t.Fatalf("AETHER_METRICS_ADDR=off: %q, %v", cfg.MetricsAddr, err)
	}
	for _, bad := range []string{"9091", "host:port", "127.0.0.1:70000"} {
		if _, err := Load(Flags{}, MapEnv(prodEnv(map[string]string{"AETHER_METRICS_ADDR": bad}))); err == nil {
			t.Errorf("AETHER_METRICS_ADDR=%q accepted", bad)
		}
	}
}

// A configuration problem found only at Start (a short secret, a seam this build lacks) exits 2,
// like one Load finds — not 1, which means the machine failed.
func TestMainExitsTwoForConfigProblemsFoundAtStart(t *testing.T) {
	for name, extra := range map[string]map[string]string{
		"short secret":   {"AETHER_CLIENT_ID_SECRET_FILE": writeSecret(t, 16)},
		"missing secret": {"AETHER_CLIENT_ID_SECRET_FILE": filepath.Join(t.TempDir(), "absent")},
		"unwired jwks": {
			"AETHER_AUTH_MODE": "jwt", "AETHER_JWT_ISSUER": "https://issuer.example.com", "AETHER_JWT_AUDIENCE": "aether",
			"AETHER_JWT_JWKS_URL": "https://issuer.example.com/jwks", "AETHER_CLIENT_ID_SECRET_FILE": writeSecret(t, 32),
		},
		"bad port": {"AETHER_HTTP_ADDR": "127.0.0.1:99999"},
	} {
		t.Run(name, func(t *testing.T) {
			var out strings.Builder
			if code := Main([]string{"-dev"}, MapEnv(testEnv("n", extra)), io.Discard, &out); code != 2 {
				t.Fatalf("exit %d, want 2; output:\n%s", code, out.String())
			}
			if !strings.Contains(out.String(), "invalid configuration") {
				t.Fatalf("output does not say why:\n%s", out.String())
			}
		})
	}
}

func TestRedisSettingsNeedAnAddress(t *testing.T) {
	for _, key := range []string{"AETHER_REDIS_TLS", "AETHER_REDIS_PASSWORD_FILE"} {
		val := "1"
		if key == "AETHER_REDIS_PASSWORD_FILE" {
			val = "/var/run/secrets/redis"
		}
		// A Load error, so Main exits 2 (TestProcessRejectsBadConfig covers that path).
		if _, err := Load(Flags{Dev: true}, MapEnv(testEnv("n", map[string]string{key: val}))); err == nil ||
			!strings.Contains(err.Error(), key) {
			t.Errorf("%s without AETHER_REDIS_ADDR: err = %v; want it refused, naming it", key, err)
		}
	}
}

// S4 (#74 review): the Redis password reaches the client as redis.Options.Password, read from the
// file once, and never as part of a URL or any string the node prints.
func TestRedisOptions(t *testing.T) {
	pw := filepath.Join(t.TempDir(), "redis")
	if err := os.WriteFile(pw, []byte("s3cr:et/@\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		cfg     Config
		pw      string
		tlsHost string // "" = no TLS
	}{
		{Config{RedisAddr: "redis.internal:6379"}, "", ""},
		{Config{RedisAddr: "redis.internal:6379", RedisTLS: true}, "", "redis.internal"},
		{Config{RedisAddr: "10.0.0.9:6380", RedisTLS: true, RedisAuthFile: pw}, "s3cr:et/@", "10.0.0.9"},
	} {
		apply, err := redisOptions(tc.cfg)
		if err != nil {
			t.Fatalf("redisOptions(%+v): %v", tc.cfg, err)
		}
		o := redis.Options{Addr: tc.cfg.RedisAddr}
		apply(&o)
		if o.Password != tc.pw || o.Username != "" {
			t.Errorf("%+v: user %q password %q; want password %q", tc.cfg, o.Username, o.Password, tc.pw)
		}
		switch {
		case tc.tlsHost == "" && o.TLSConfig != nil:
			t.Errorf("%+v: TLS on", tc.cfg)
		case tc.tlsHost != "" && (o.TLSConfig == nil || o.TLSConfig.ServerName != tc.tlsHost || o.TLSConfig.MinVersion < tls.VersionTLS12):
			t.Errorf("%+v: TLS %+v, want ServerName %q and at least TLS 1.2", tc.cfg, o.TLSConfig, tc.tlsHost)
		}
		if o.Addr != tc.cfg.RedisAddr {
			t.Errorf("%+v: the address became %q", tc.cfg, o.Addr)
		}
	}
	empty := filepath.Join(t.TempDir(), "empty")
	if err := os.WriteFile(empty, []byte("\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{empty, filepath.Join(t.TempDir(), "absent")} {
		var out strings.Builder
		env := testEnv("n", map[string]string{"AETHER_REDIS_ADDR": "127.0.0.1:6379", "AETHER_REDIS_PASSWORD_FILE": path})
		if code := Main([]string{"-dev"}, MapEnv(env), io.Discard, &out); code != 2 || !strings.Contains(out.String(), "AETHER_REDIS_PASSWORD_FILE") {
			t.Errorf("password file %s: exit %d, output %q; want 2 naming it", path, code, out.String())
		}
		if strings.Contains(out.String(), "s3cr") {
			t.Fatal("the password reached the output")
		}
	}
}
