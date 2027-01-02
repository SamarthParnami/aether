// Package node wires one aether-node process: the client WebSocket gateway and the room-runtime
// owner, co-located in one binary (05-design-gateway.md §2), plus the health, metrics and admin
// listeners, the membership heartbeat, and the SIGTERM drain.
//
// cmd/aether-node is a thin main over this package so every piece of the wiring — config parsing,
// the drain order, the listeners — is exercised by in-process tests rather than only by running the
// binary. The runtime contract (env names, defaults, the drain order) is NODE-CONTRACT.md.
package node

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/SamarthParnami/aether/go/internal/gateway"
	"github.com/SamarthParnami/aether/go/internal/presence"
)

// Log retention bounds (AETHER_LOG_RETENTION).
const (
	defaultLogRetention = 15 * 24 * time.Hour
	minLogRetention     = 24 * time.Hour
)

// Store backends.
const (
	StoreMemory   = "memory"
	StoreDynamoDB = "dynamodb"
)

// Auth modes.
const (
	AuthJWT    = "jwt"    // backends sign the tokens themselves; the node checks them
	AuthSecret = "secret" // backends ask the node for a token, with a secret (package signin)
	AuthDev    = "dev"
)

// A leaked secret must be out of use everywhere within 5 minutes: after the next read of the list
// (AETHER_SIGN_IN_REFRESH), and the minute over which its connections are closed
// (gateway.DefaultRevokeSpread).
const (
	defaultSignInRefresh = time.Minute
	maxSignInRefresh     = 5*time.Minute - gateway.DefaultRevokeSpread
	// keyHoldRefreshes: a node signs with a new key once it has known it for this many refreshes, so that
	// every other node has read it too, also where the file itself does not change everywhere at once.
	keyHoldRefreshes = 5
)

// HTTP/2 concurrent-stream limits for the owner RPC listener. Every relayed room on a gateway holds
// two long-lived streams (events + ephemerals) to its owner, so the stdlib default of 250 would push a
// busy gateway onto a new TCP connection per ~125 rooms instead of multiplexing them over one.
const (
	defaultRPCMaxStreams = 10000
	maxRPCMaxStreams     = 1 << 20
)

// Config is the fully-resolved configuration of one node. Load builds it from the environment (and
// the -dev flag); tests construct it directly and call Validate.
type Config struct {
	Dev bool // -dev / AETHER_DEV=1: single node, in-memory store, dev auth, loopback listeners

	// NodeID is the configured name: AETHER_NODE_ID, else POD_NAME, else the hostname. Start
	// appends a per-start suffix to it (processNodeID); that full id is the lease owner and the
	// membership id.
	NodeID string
	Zone   string // availability-zone label (topology only)

	HTTPAddr    string // client WebSocket + /healthz /readyz (the only listener the client LB targets)
	RPCAddr     string // owner RoomService over h2c
	MetricsAddr string // Prometheus /metrics; "" disables. Not on HTTPAddr: it names the node and its load
	TokenAddr   string // POST /v1/token, with AuthSecret only; "" disables. Only backends call it, so it has no place on HTTPAddr
	AdminAddr   string // /debug/pprof, /metrics (and chaos hooks in chaos builds); "" disables

	// AdvertiseRPC is the host:port other nodes dial to reach this node's RPC listener; it is
	// published in every lease this node claims and in its membership row. Empty means "derive it
	// from the bound RPC listener" (dev, or a concrete bind host), resolved at Start.
	AdvertiseRPC string

	Store    string
	AWS      AWSConfig
	DynamoDB DynamoDBConfig

	RedisAddr     string // host:port; "" = no Redis (the default): local direct push + log poll only
	RedisTLS      bool   // rediss:// instead of redis://
	RedisAuthFile string // file holding the Redis AUTH token; read at Start, never logged

	AuthMode           string
	AllowDevAuth       bool
	JWT                JWTConfig
	SignIn             SignInConfig
	ClientIDSecretFile string // cluster HMAC key for client_id derivation

	// AllowedOrigins are the browser origins, besides the node's own, that may open the client
	// WebSocket (AETHER_ALLOWED_ORIGINS, comma-separated). Each is a coder/websocket OriginPatterns
	// pattern: path.Match, case-insensitive, on the Origin's host ("class.example.com",
	// "localhost:*"), or on scheme://host when it holds "://" ("https://class.example.com").
	// Empty: same-origin only. A handshake with no Origin header (a non-browser client) is not
	// origin-checked; the token is what authenticates it. Origin checks cost nothing to run.
	AllowedOrigins []string

	// Timing defaults and what they cost. Prices are DynamoDB on-demand list prices (us-east-1 after
	// the Nov-2024 cut: $0.625 per million write units, $0.125 per million read units; ap-south-1 is
	// within ~15%). "Class hours" assumes rooms are live ~8h/day, 30 days.
	//
	// LeaseTTL 6s / renew 2s (01-design-backbone §6.4). COST (docs/09-cost.md §4 #3, §6): ≈ $230/mo
	// in renewal writes at 1,000 classes once the runtime's per-room renewal loop lands; $138 at
	// 10s, $92 at 15s. Buys: a hard-crashed owner's rooms freeze 6s instead of 10–15s. TODAY the
	// runtime also claims once per Subscribe stream per idle 3s Tail tick and once per Commit and
	// Broadcast — measured 10 claims/s per room with 30 quiet watchers, 876 claims for 811 commits —
	// ≈ $5.4k/mo at 1,000 classes × 30 watchers (09 §5 risk 1). That is runtime behaviour, fixed by
	// the renewal loop plus a coalesced Claim, not by this knob.
	LeaseTTL time.Duration
	// DrainTimeout 25s: must be < terminationGracePeriodSeconds. No running cost.
	DrainTimeout time.Duration
	// HeartbeatInterval 2s, MembershipTTL 3× (6s). COST (09 §3.1, §6): heartbeat + view ≈ $1.1 per
	// node-month, 24×7. Buys: a crashed node leaves every fleet view within ~6s, so placement stops
	// sending rooms to it.
	HeartbeatInterval time.Duration
	MembershipTTL     time.Duration
	// ViewRefresh 2s: one strongly consistent membership Scan per gateway per refresh (counted in the
	// $1.1/node-month above). Buys: a joining or departing node is seen within 2s; the drain waits 4×
	// this (8s: viewWait) before refusing rooms.
	ViewRefresh time.Duration
	// LogRetention 360h (15 days): how long the DynamoDB log keeps a room's events (AETHER_LOG_RETENTION).
	// COST (docs/09-cost.md §3 "Storage, PITR, TTL", Mumbai): the log grows ≈ 51 GB/month at 1,000
	// classes, so 15 days hold ≈ 26 GB: ≈ $6/mo storage + PITR, against ≈ $19/mo at 30 days; TTL
	// deletes are free. Buys: two weeks to replay or audit a class, counted from the last write to it; a
	// room not written to for longer is gone and starts empty. 0 keeps every event forever (no expiry written): storage then grows without
	// bound, +$26/mo for every month kept at 1,000 classes (docs/09-cost.md §6).
	LogRetention time.Duration
	// DrainCloseSpread 5s: no running cost; turns a drained node's reconnects into a 5s trickle.
	DrainCloseSpread time.Duration
	RPCTimeout       time.Duration // bound on each unary gateway→owner RPC (Commit, GetSnapshot, Broadcast)
	MaxRooms         int           // per-node room cap; 0 = unlimited
	RPCMaxStreams    uint32        // HTTP/2 concurrent streams per gateway→owner connection

	// Presence beat intervals (D-PRES). PresenceInterval (30s) is the default every Joined
	// advertises; a beat may state any interval in [PresenceIntervalMin, PresenceIntervalMax]
	// (20s–120s), and one outside it is refused Nack INVALID. The owner declares a participant gone
	// after 3 × its interval + 10s without a beat. The floor is 20s because a browser runs a hidden
	// tab's timers about once a minute: 3 × 20 + 10 = 70s still covers it, 15s (55s) would not.
	// COST: no store traffic at all (the owner's table is memory only); 60s beats halve presence
	// fan-out messages against 30s (docs/09-cost.md).
	PresenceInterval    time.Duration
	PresenceIntervalMin time.Duration
	PresenceIntervalMax time.Duration

	LogLevel  string // debug | info | warn | error
	LogFormat string // json | text
}

// AWSConfig is the AWS SDK setting the DynamoDB adapters need.
type AWSConfig struct {
	Region string
}

// DynamoDBConfig names the tables (NODE-CONTRACT.md "DynamoDB tables") and an optional endpoint
// override for DynamoDB Local.
type DynamoDBConfig struct {
	Endpoint        string
	LogTable        string
	SnapshotTable   string
	LeaseTable      string
	MembershipTable string
}

// JWTConfig is the client sign-in verification setting. Exactly one key source must be set.
//
// Verification is local: a key file is read once at Start, and every handshake is one signature
// check in memory — no call to the issuer, so sign-in adds no running cost and keeps working when
// the issuer is down. (A JWKS URL would add one fetch per key rotation; it is refused until it is
// built.)
type JWTConfig struct {
	Issuer          string
	Audience        string
	HS256SecretFile string
	PublicKeyFile   string
	JWKSURL         string
}

// SignInConfig is the setting of AuthSecret: two files that are read again every Refresh, so that a
// secret or a key can change while the node runs. See docs/sign-in.md.
type SignInConfig struct {
	SecretsFile     string // the backends' secrets: a hash and the limits of each
	SigningKeysFile string // the keys that sign tokens; secret
	Refresh         time.Duration
}

// Getenv looks up one environment variable; os.LookupEnv in production, a map in tests.
type Getenv func(key string) (string, bool)

// MapEnv adapts a map to Getenv (tests, and tools that build a node's environment).
func MapEnv(m map[string]string) Getenv {
	return func(k string) (string, bool) { v, ok := m[k]; return v, ok }
}

// ErrHelp is returned by Load when -h/-help was requested; the usage has already been written.
var ErrHelp = flag.ErrHelp

// ErrInvalidConfig wraps every startup failure caused by the configuration rather than the
// machine — a Validate failure, a secret file that is too short, a bad chaos clock skew, a seam
// this build has not wired. Main exits 2 for it, as for an environment that does not parse.
var ErrInvalidConfig = errors.New("invalid configuration")

// Flags holds the command-line flags. The environment is the primary interface (NODE-CONTRACT.md);
// flags exist for the two things a human types at a terminal.
type Flags struct {
	Dev          bool
	Version      bool
	CreateTables bool
}

// ParseFlags parses the command line. Usage and errors are written to out.
func ParseFlags(args []string, out io.Writer) (Flags, error) {
	fs := flag.NewFlagSet("aether-node", flag.ContinueOnError)
	fs.SetOutput(out)
	var f Flags
	fs.BoolVar(&f.Dev, "dev", false,
		"single-node development mode: in-memory store, dev auth allowed, loopback listeners (same as AETHER_DEV=1)")
	fs.BoolVar(&f.Version, "version", false, "print the build version and exit")
	fs.BoolVar(&f.CreateTables, "create-tables", false,
		"create the DynamoDB tables in DynamoDB Local (needs AETHER_STORE=dynamodb and AETHER_DYNAMODB_ENDPOINT) and exit")
	fs.Usage = func() {
		_, _ = fmt.Fprintf(out, "usage: aether-node [-dev] [-version] [-create-tables]\n"+
			"       aether-node "+NewSecretCommand+" -backend <name> [-roles …] [-rooms …] [-max-ttl …]\n"+
			"       aether-node "+NewSigningKeyCommand+"\n\n"+
			"aether-node is configured from the environment; see NODE-CONTRACT.md for every AETHER_* variable.\n\n")
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		return Flags{}, err
	}
	if fs.NArg() > 0 {
		return Flags{}, fmt.Errorf("unexpected arguments: %q", fs.Args())
	}
	return f, nil
}

// Load resolves a Config from flags and the environment and validates it. Every problem is
// reported, not just the first, so a misconfigured deployment is fixed in one round trip.
func Load(f Flags, getenv Getenv) (Config, error) {
	p := envParser{get: getenv}

	// Parse AETHER_DEV even under -dev, so a garbage value is reported rather than masked.
	envDev := p.boolean("AETHER_DEV", false)
	dev := f.Dev || envDev
	c := Config{Dev: dev}

	// Dev mode changes DEFAULTS only; an explicitly set variable still wins. That is what lets a
	// three-node local cluster run dev auth against DynamoDB Local without a separate mode.
	devOr := func(devVal, prodVal string) string {
		if dev {
			return devVal
		}
		return prodVal
	}
	devDur := func(devVal, prodVal time.Duration) time.Duration {
		if dev {
			return devVal
		}
		return prodVal
	}

	c.NodeID = p.str("AETHER_NODE_ID", defaultNodeID(getenv))
	c.Zone = p.str("AETHER_ZONE", "")
	c.HTTPAddr = p.str("AETHER_HTTP_ADDR", devOr("127.0.0.1:8080", ":8080"))
	c.RPCAddr = p.str("AETHER_RPC_ADDR", devOr("127.0.0.1:9090", ":9090"))
	// Metrics bind every interface outside dev so Prometheus can scrape the pod IP; the client load
	// balancer targets AETHER_HTTP_ADDR only, and a NetworkPolicy should admit just the scraper.
	c.MetricsAddr = p.str("AETHER_METRICS_ADDR", devOr("127.0.0.1:9091", ":9091"))
	if strings.EqualFold(c.MetricsAddr, "off") {
		c.MetricsAddr = ""
	}
	c.AdminAddr = p.str("AETHER_ADMIN_ADDR", "127.0.0.1:6060")
	if strings.EqualFold(c.AdminAddr, "off") {
		c.AdminAddr = ""
	}

	if raw, ok := getenv("AETHER_ADVERTISE_RPC_URL"); ok && raw != "" {
		hp, err := normalizeAdvertise(raw)
		if err != nil {
			p.fail("AETHER_ADVERTISE_RPC_URL", err)
		}
		c.AdvertiseRPC = hp
	} else if podIP, ok := getenv("POD_IP"); ok && podIP != "" {
		// The k8s downward API gives the pod IP; the port is the RPC listener's.
		switch ip := net.ParseIP(podIP); {
		case ip == nil:
			p.fail("POD_IP", fmt.Errorf("%q is not an IP address", podIP))
		case ip.IsUnspecified() || ip.IsLoopback():
			p.fail("POD_IP", fmt.Errorf("%q is not an address peers can dial", podIP))
		default:
			if _, port, err := net.SplitHostPort(c.RPCAddr); err == nil && port != "" && port != "0" {
				c.AdvertiseRPC = net.JoinHostPort(podIP, port)
			}
		}
	}

	c.Store = strings.ToLower(p.str("AETHER_STORE", StoreMemory))
	c.AWS.Region = p.str("AWS_REGION", "ap-south-1")
	c.DynamoDB = DynamoDBConfig{
		Endpoint:        p.str("AETHER_DYNAMODB_ENDPOINT", ""),
		LogTable:        p.str("AETHER_DYNAMODB_LOG_TABLE", "aether-log"),
		SnapshotTable:   p.str("AETHER_DYNAMODB_SNAPSHOT_TABLE", "aether-snapshots"),
		LeaseTable:      p.str("AETHER_DYNAMODB_LEASE_TABLE", "aether-leases"),
		MembershipTable: p.str("AETHER_DYNAMODB_MEMBERSHIP_TABLE", "aether-members"),
	}
	c.RedisAddr = p.str("AETHER_REDIS_ADDR", "")
	c.RedisTLS = p.boolean("AETHER_REDIS_TLS", false)
	c.RedisAuthFile = p.str("AETHER_REDIS_PASSWORD_FILE", "")

	c.AuthMode = strings.ToLower(p.str("AETHER_AUTH_MODE", devOr(AuthDev, AuthJWT)))
	allowDevAuth := p.boolean("AETHER_ALLOW_DEV_AUTH", false) // parsed even under -dev
	// -dev allows dev auth on its own only with the memory store. Against a durable store (shared
	// with other nodes, holding real classes) a forgotten AETHER_DEV=1 would otherwise open every
	// room to whoever names an identity, so dev auth there needs its own explicit opt-in (#74 S5).
	c.AllowDevAuth = allowDevAuth || (dev && c.Store == StoreMemory)
	c.JWT = JWTConfig{
		Issuer:          p.str("AETHER_JWT_ISSUER", ""),
		Audience:        p.str("AETHER_JWT_AUDIENCE", ""),
		HS256SecretFile: p.str("AETHER_JWT_HS256_SECRET_FILE", ""),
		PublicKeyFile:   p.str("AETHER_JWT_PUBLIC_KEY_FILE", ""),
		JWKSURL:         p.str("AETHER_JWT_JWKS_URL", ""),
	}
	var defaultTokenAddr string
	var defaultRefresh time.Duration
	if c.AuthMode == AuthSecret {
		defaultRefresh = defaultSignInRefresh
		// Every interface outside dev, as the metrics: backends reach it inside the network, and the
		// internet does not as long as the client load balancer targets AETHER_HTTP_ADDR only.
		defaultTokenAddr = devOr("127.0.0.1:9092", ":9092")
	}
	c.SignIn = SignInConfig{
		SecretsFile:     p.str("AETHER_SECRETS_FILE", ""),
		SigningKeysFile: p.str("AETHER_SIGNING_KEYS_FILE", ""),
		Refresh:         p.duration("AETHER_SIGN_IN_REFRESH", defaultRefresh),
	}
	c.TokenAddr = p.str("AETHER_TOKEN_ADDR", defaultTokenAddr)
	if strings.EqualFold(c.TokenAddr, "off") {
		c.TokenAddr = ""
	}
	c.ClientIDSecretFile = p.str("AETHER_CLIENT_ID_SECRET_FILE", "")
	c.AllowedOrigins = splitList(p.str("AETHER_ALLOWED_ORIGINS", ""))

	c.LeaseTTL = p.duration("AETHER_LEASE_TTL", 6*time.Second)
	c.DrainTimeout = p.duration("AETHER_DRAIN_TIMEOUT", 25*time.Second)
	c.LogRetention = p.duration("AETHER_LOG_RETENTION", defaultLogRetention)
	c.HeartbeatInterval = p.duration("AETHER_HEARTBEAT_INTERVAL", 2*time.Second)
	c.MembershipTTL = p.duration("AETHER_MEMBERSHIP_TTL", 3*c.HeartbeatInterval)
	c.ViewRefresh = p.duration("AETHER_VIEW_REFRESH", devDur(500*time.Millisecond, 2*time.Second))
	c.DrainCloseSpread = p.duration("AETHER_DRAIN_CLOSE_SPREAD", devDur(time.Second, 5*time.Second))
	c.RPCTimeout = p.duration("AETHER_RPC_TIMEOUT", 5*time.Second)
	c.MaxRooms = p.integer("AETHER_MAX_ROOMS", 0)
	c.RPCMaxStreams = defaultRPCMaxStreams
	if n := p.integer("AETHER_RPC_MAX_STREAMS", defaultRPCMaxStreams); n <= 0 || n > maxRPCMaxStreams {
		p.fail("AETHER_RPC_MAX_STREAMS", fmt.Errorf("%d is out of range (1..%d)", n, maxRPCMaxStreams))
	} else {
		c.RPCMaxStreams = uint32(n)
	}

	c.LogLevel = strings.ToLower(p.str("AETHER_LOG_LEVEL", "info"))
	c.LogFormat = strings.ToLower(p.str("AETHER_LOG_FORMAT", devOr("text", "json")))

	c.PresenceInterval = p.duration("AETHER_PRESENCE_INTERVAL", presence.DefaultInterval)
	c.PresenceIntervalMin = p.duration("AETHER_PRESENCE_INTERVAL_MIN", presence.DefaultMinInterval)
	c.PresenceIntervalMax = p.duration("AETHER_PRESENCE_INTERVAL_MAX", presence.DefaultMaxInterval)

	if err := joinSorted(append(p.errs, c.validate()...)); err != nil {
		return Config{}, err
	}
	return c, nil
}

// joinSorted joins errs in a stable (sorted) order, so the same bad environment always prints the
// same report.
func joinSorted(errs []error) error {
	slices.SortStableFunc(errs, func(a, b error) int { return strings.Compare(a.Error(), b.Error()) })
	return errors.Join(errs...)
}

// Validate checks the cross-field rules. Load calls it; tests that build a Config by hand should
// too.
func (c *Config) Validate() error { return joinSorted(c.validate()) }

// PresenceIntervals is the presence beat setting the gateway and the owner are both given.
func (c *Config) PresenceIntervals() presence.Intervals {
	return presence.Intervals{Default: c.PresenceInterval, Min: c.PresenceIntervalMin, Max: c.PresenceIntervalMax}
}

func (c *Config) validate() []error {
	var errs []error
	bad := func(key string, format string, args ...any) {
		errs = append(errs, fmt.Errorf("%s: %s", key, fmt.Sprintf(format, args...)))
	}

	if c.NodeID == "" {
		bad("AETHER_NODE_ID", "empty, and neither POD_NAME nor the hostname is available")
	}
	for key, addr := range map[string]string{"AETHER_HTTP_ADDR": c.HTTPAddr, "AETHER_RPC_ADDR": c.RPCAddr} {
		if err := checkBindAddr(addr); err != nil {
			bad(key, "%v", err)
		}
	}
	for key, addr := range map[string]string{
		"AETHER_ADMIN_ADDR": c.AdminAddr, "AETHER_METRICS_ADDR": c.MetricsAddr, "AETHER_TOKEN_ADDR": c.TokenAddr,
	} {
		if addr == "" {
			continue // "off"
		}
		if err := checkBindAddr(addr); err != nil {
			bad(key, "%v (or \"off\")", err)
		}
	}
	if c.AdvertiseRPC == "" && !c.Dev && !concreteHost(c.RPCAddr) {
		// A wildcard bind (":9090") says nothing about which address peers can reach. Guessing (the
		// first non-loopback interface) is how a node publishes an unroutable lease that pins a room
		// for a full TTL — so refuse to start instead.
		bad("AETHER_ADVERTISE_RPC_URL",
			"required when AETHER_RPC_ADDR (%q) binds a wildcard host; set it (e.g. http://$(POD_IP):9090) or set POD_IP",
			c.RPCAddr)
	}

	switch c.Store {
	case StoreMemory, StoreDynamoDB:
	default:
		bad("AETHER_STORE", "%q is not one of %q, %q", c.Store, StoreMemory, StoreDynamoDB)
	}
	if c.Store == StoreDynamoDB {
		if c.AWS.Region == "" {
			bad("AWS_REGION", "required with AETHER_STORE=dynamodb")
		}
		if c.DynamoDB.Endpoint != "" {
			if u, err := url.Parse(c.DynamoDB.Endpoint); err != nil || u.Scheme == "" || u.Host == "" {
				bad("AETHER_DYNAMODB_ENDPOINT", "%q is not an absolute URL (e.g. http://127.0.0.1:8000)", c.DynamoDB.Endpoint)
			}
		}
		for key, v := range map[string]string{
			"AETHER_DYNAMODB_LOG_TABLE":        c.DynamoDB.LogTable,
			"AETHER_DYNAMODB_SNAPSHOT_TABLE":   c.DynamoDB.SnapshotTable,
			"AETHER_DYNAMODB_LEASE_TABLE":      c.DynamoDB.LeaseTable,
			"AETHER_DYNAMODB_MEMBERSHIP_TABLE": c.DynamoDB.MembershipTable,
		} {
			if v == "" {
				bad(key, "must not be empty")
			}
		}
	}
	if c.RedisAddr != "" {
		if _, _, err := net.SplitHostPort(c.RedisAddr); err != nil {
			bad("AETHER_REDIS_ADDR", "%q is not host:port: %v", c.RedisAddr, err)
		}
	} else {
		if c.RedisTLS {
			bad("AETHER_REDIS_TLS", "set without AETHER_REDIS_ADDR")
		}
		if c.RedisAuthFile != "" {
			bad("AETHER_REDIS_PASSWORD_FILE", "set without AETHER_REDIS_ADDR")
		}
	}

	switch c.AuthMode {
	case AuthDev:
		if !c.AllowDevAuth {
			if c.Dev {
				bad("AETHER_AUTH_MODE", "dev auth with AETHER_STORE=%s needs AETHER_ALLOW_DEV_AUTH=1 even under -dev: "+
					"the store is shared and durable, and dev auth lets any client name any identity in every room", c.Store)
			} else {
				bad("AETHER_AUTH_MODE", "dev auth trusts an unauthenticated header; it refuses to start unless AETHER_ALLOW_DEV_AUTH=1 (or -dev)")
			}
		}
	case AuthJWT:
		if c.JWT.Issuer == "" {
			bad("AETHER_JWT_ISSUER", "required with AETHER_AUTH_MODE=jwt")
		}
		if c.JWT.Audience == "" {
			bad("AETHER_JWT_AUDIENCE", "required with AETHER_AUTH_MODE=jwt")
		}
		n := 0
		for _, v := range []string{c.JWT.HS256SecretFile, c.JWT.PublicKeyFile, c.JWT.JWKSURL} {
			if v != "" {
				n++
			}
		}
		if n != 1 {
			bad("AETHER_JWT_*", "exactly one of AETHER_JWT_HS256_SECRET_FILE, AETHER_JWT_PUBLIC_KEY_FILE, AETHER_JWT_JWKS_URL must be set (got %d)", n)
		}
	case AuthSecret:
		if c.SignIn.SecretsFile == "" {
			bad("AETHER_SECRETS_FILE", "required with AETHER_AUTH_MODE=secret")
		}
		if c.SignIn.SigningKeysFile == "" {
			bad("AETHER_SIGNING_KEYS_FILE", "required with AETHER_AUTH_MODE=secret")
		}
		if c.SignIn.Refresh <= 0 || c.SignIn.Refresh > maxSignInRefresh {
			bad("AETHER_SIGN_IN_REFRESH", "must be more than 0 and at most %v (got %v), or a leaked secret is in use for over 5 minutes",
				maxSignInRefresh, c.SignIn.Refresh)
		}
	default:
		bad("AETHER_AUTH_MODE", "%q is not one of %q, %q, %q", c.AuthMode, AuthJWT, AuthSecret, AuthDev)
	}
	if c.AuthMode != AuthDev && c.ClientIDSecretFile == "" {
		bad("AETHER_CLIENT_ID_SECRET_FILE", "required unless AETHER_AUTH_MODE=dev: every gateway must derive client ids with the same cluster secret")
	}
	// One node takes one kind of token. A setting of the other kind would have no effect, and whoever set
	// it expects one.
	if c.AuthMode == AuthSecret && c.JWT != (JWTConfig{}) {
		bad("AETHER_JWT_*", "set with AETHER_AUTH_MODE=secret: a node checks its own tokens, or those that backends sign, not both")
	}
	if c.AuthMode != AuthSecret && (c.SignIn != (SignInConfig{}) || c.TokenAddr != "") {
		bad("AETHER_{SECRETS_FILE,SIGNING_KEYS_FILE,SIGN_IN_REFRESH,TOKEN_ADDR}", "set without AETHER_AUTH_MODE=secret")
	}
	for _, pat := range c.AllowedOrigins {
		if err := checkOriginPattern(pat, c.Dev); err != nil {
			bad("AETHER_ALLOWED_ORIGINS", "%v", err)
		}
	}

	positive := map[string]time.Duration{
		"AETHER_LEASE_TTL":          c.LeaseTTL,
		"AETHER_DRAIN_TIMEOUT":      c.DrainTimeout,
		"AETHER_HEARTBEAT_INTERVAL": c.HeartbeatInterval,
		"AETHER_MEMBERSHIP_TTL":     c.MembershipTTL,
		"AETHER_VIEW_REFRESH":       c.ViewRefresh,
		"AETHER_RPC_TIMEOUT":        c.RPCTimeout,
	}
	for key, d := range positive {
		if d <= 0 {
			bad(key, "must be > 0 (got %v)", d)
		}
	}
	if floor := c.minLeaseTTL(); c.LeaseTTL > 0 && c.LeaseTTL < floor {
		bad("AETHER_LEASE_TTL", "(%v) is below %v: it is renewed every TTL/3, and a renewal faster than %v "+
			"can be outrun by one slow store write, dropping the lease of a healthy owner", c.LeaseTTL, floor, floor/3)
	}
	if c.LogRetention < 0 {
		bad("AETHER_LOG_RETENTION", "must be >= 0 (got %v); 0 keeps the log forever", c.LogRetention)
	}
	if c.LogRetention > 0 && c.LogRetention < minLogRetention {
		bad("AETHER_LOG_RETENTION", "(%v) is below %v: a room's log must outlive a whole class day, or a client "+
			"resuming the next morning finds its cursor deleted", c.LogRetention, minLogRetention)
	}
	if err := c.PresenceIntervals().Validate(); err != nil {
		bad("AETHER_PRESENCE_INTERVAL{,_MIN,_MAX}", "%v", err)
	}
	if c.DrainCloseSpread < 0 {
		bad("AETHER_DRAIN_CLOSE_SPREAD", "must be >= 0 (got %v)", c.DrainCloseSpread)
	}
	if c.HeartbeatInterval > 0 && c.MembershipTTL > 0 && c.MembershipTTL <= c.HeartbeatInterval {
		bad("AETHER_MEMBERSHIP_TTL", "(%v) must exceed AETHER_HEARTBEAT_INTERVAL (%v), or one late heartbeat drops the node from every view",
			c.MembershipTTL, c.HeartbeatInterval)
	}
	if c.MaxRooms < 0 {
		bad("AETHER_MAX_ROOMS", "must be >= 0 (got %d)", c.MaxRooms)
	}

	// Placement (07-design-placement). Until P6 walks the ranking on a refusal, a node at its room cap
	// refuses every room placed on it and that room freezes instead of moving to the next node
	// (gateway.WithPlacement), so no cap may be set while placement is on.
	if c.MaxRooms > 0 {
		bad("AETHER_MAX_ROOMS", "(%d) must be 0: a node at its cap refuses every room placed on it, and the room "+
			"freezes instead of moving to the next node, until placement walks the ranking on a refusal (P6)", c.MaxRooms)
	}
	if c.RPCMaxStreams == 0 {
		bad("AETHER_RPC_MAX_STREAMS", "must be > 0")
	}

	switch c.LogLevel {
	case "debug", "info", "warn", "error":
	default:
		bad("AETHER_LOG_LEVEL", "%q is not one of debug, info, warn, error", c.LogLevel)
	}
	switch c.LogFormat {
	case "json", "text":
	default:
		bad("AETHER_LOG_FORMAT", "%q is not one of json, text", c.LogFormat)
	}
	return errs
}

// Lease renewal runs every TTL/3 (01-design-backbone §6.4: renew ~2s, expire ~6s; the runtime
// lane's per-room renewal loop), so one missed renewal still leaves a tick of margin. The floor
// keeps that tick at or above 1s in production — one DynamoDB write under throttling backoff can
// take that long, and a tick it can outrun drops the lease of a healthy owner. Dev allows a 100ms
// tick so tests can expire leases quickly.
//
// Interim, until the renewal loop lands: a room held only by readers is renewed by the runtime's
// Tail poll (3s, roomruntime.defaultTailPollInterval). The node leaves that poll alone — every
// stream reads the log on it, so a 2s poll would add ~50% to the largest read line (docs/09-cost.md
// §5 risk 2) — which means one slow tick can lapse a quiet room's 6s lease today. A lapse costs a
// re-claim, not data: the log's conditional Append is the hard guard.
const (
	minRenewTick     = time.Second
	minRenewTickDev  = 100 * time.Millisecond
	renewTicksPerTTL = 3
)

func (c *Config) minLeaseTTL() time.Duration {
	if c.Dev {
		return renewTicksPerTTL * minRenewTickDev
	}
	return renewTicksPerTTL * minRenewTick
}

// checkOriginPattern refuses an AETHER_ALLOWED_ORIGINS entry that would fail every handshake or
// admit every site. coder/websocket compiles a pattern only when a browser presents an Origin, so a
// malformed one ("[") would 403 every cross-origin page at run time instead of failing here; an
// origin never has a path, so a pattern with one ("https://class.example.com/app") never matches.
// A pattern that matches any origin ("*", "*://*") lets any web page a signed-in user visits open
// sockets with a token it holds, so outside -dev it is refused: list the web app's origins.
func checkOriginPattern(pat string, dev bool) error {
	lower := strings.ToLower(pat)
	if _, err := path.Match(lower, ""); err != nil {
		return fmt.Errorf("%q is not a valid pattern: %w", pat, err)
	}
	host := lower
	if _, rest, ok := strings.Cut(lower, "://"); ok {
		host = rest
	}
	if host == "" || strings.Contains(host, "/") {
		return fmt.Errorf("%q: an origin is [scheme://]host[:port], with no path", pat)
	}
	if !dev {
		for _, probe := range originProbes {
			if target := originTarget(lower, probe); target != "" {
				if ok, _ := path.Match(lower, target); ok {
					return fmt.Errorf("%q matches origins anyone can register (%s); list the web app's origins instead (allowed only with -dev)", pat, probe)
				}
			}
		}
		if !literalSite(host) {
			return fmt.Errorf("%q leaves the site open: its last two host labels must be literal (like *.example.com); allowed only with -dev", pat)
		}
	}
	return nil
}

// originProbes are origins an attacker can register. A pattern outside -dev that matches any of
// them lets that attacker's page open sockets with its visitors' tokens.
var originProbes = []string{
	"attacker.invalid", "https://attacker.invalid", "http://attacker.invalid:8080",
	"attacker.com", "https://attacker.com", "https://attacker.co.uk", "https://attacker.io",
}

// literalSite reports whether host's last two labels (its site, roughly: example.com) hold no
// wildcard, so a pattern like *.com or *com cannot match a domain someone else owns. A one-label
// host (localhost) and a bracketed IPv6 literal count as literal; the port is not a label.
func literalSite(host string) bool {
	if strings.HasPrefix(host, "[") { // [IPv6]:port: the address inside the brackets must be literal
		end := strings.Index(host, "]")
		return end > 1 && !strings.ContainsAny(host[1:end], "*?[\\")
	}
	h, _, _ := strings.Cut(host, ":")
	labels := strings.Split(h, ".")
	for _, l := range labels[max(0, len(labels)-2):] {
		if l == "" || strings.ContainsAny(l, "*?[\\") {
			return false
		}
	}
	return true
}

// originTarget is what coder/websocket matches pat against for the origin probe ("scheme://host"
// or "host"), or "" when the probe has no scheme and pat needs one.
func originTarget(pat, probe string) string {
	scheme, host, hasScheme := strings.Cut(probe, "://")
	if !hasScheme {
		host, scheme = probe, ""
	}
	if strings.Contains(pat, "://") {
		if scheme == "" {
			return ""
		}
		return scheme + "://" + host
	}
	return host
}

// splitList splits a comma-separated variable, trimming spaces and dropping empty entries.
func splitList(v string) []string {
	var out []string
	for item := range strings.SplitSeq(v, ",") {
		if item = strings.TrimSpace(item); item != "" {
			out = append(out, item)
		}
	}
	return out
}

// checkBindAddr checks a listen address: host:port with a numeric port in range. The host may be
// empty (every interface), an IP, or a name.
func checkBindAddr(addr string) error {
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("%q is not host:port: %w", addr, err)
	}
	if n, err := strconv.Atoi(port); err != nil || n < 0 || n > 65535 {
		return fmt.Errorf("%q: invalid port %q", addr, port)
	}
	return nil
}

// drainFloor is the shortest drain that can complete the documented sequence with no client
// sockets: the view-refresh wait plus the close spread. Load warns (it does not fail) when
// DrainTimeout is below it, because a short drain is still better than none.
func (c *Config) drainFloor() time.Duration { return c.viewWait() + c.DrainCloseSpread }

// normalizeAdvertise turns AETHER_ADVERTISE_RPC_URL into the host:port that leases carry.
//
// The lease Addr is a bare host:port — gateway.OwnerLocator dials "http://"+Addr — so a URL must be
// reduced to it, and an https URL is refused rather than silently downgraded: the locator speaks
// plaintext h2c only, and an operator who asked for TLS should learn that at startup.
func normalizeAdvertise(raw string) (string, error) {
	if i := strings.LastIndexByte(raw, '@'); i >= 0 {
		// Before anything else looks at it, because their errors quote it: this one goes to the log.
		return "", fmt.Errorf("%q: must be scheme://host:port with no credentials", "…"+raw[i:])
	}
	hostport := raw
	if strings.Contains(raw, "://") {
		u, err := url.Parse(raw)
		if err != nil {
			return "", fmt.Errorf("%q is not a URL: %w", raw, err)
		}
		if u.Scheme != "http" {
			return "", fmt.Errorf("%q: only http:// is supported (owner RPC is plaintext h2c)", raw)
		}
		if u.Path != "" && u.Path != "/" || u.RawQuery != "" {
			return "", fmt.Errorf("%q: must be scheme://host:port with no path, query or credentials", raw)
		}
		hostport = u.Host
	}
	host, port, err := net.SplitHostPort(hostport)
	if err != nil {
		return "", fmt.Errorf("%q: needs an explicit host and port: %w", raw, err)
	}
	if host == "" || isWildcard(host) {
		return "", fmt.Errorf("%q: the host must be an address peers can dial, not a wildcard", raw)
	}
	if n, err := strconv.Atoi(port); err != nil || n <= 0 || n > 65535 {
		return "", fmt.Errorf("%q: invalid port %q", raw, port)
	}
	return net.JoinHostPort(host, port), nil
}

// concreteHost reports whether a bind address names a specific host (so the bound address is
// itself dialable by peers on that network).
func concreteHost(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	return err == nil && host != "" && !isWildcard(host)
}

func isWildcard(host string) bool {
	ip := net.ParseIP(host)
	return ip != nil && ip.IsUnspecified()
}

func defaultNodeID(getenv Getenv) string {
	if v, ok := getenv("POD_NAME"); ok && v != "" {
		return v
	}
	h, err := os.Hostname()
	if err != nil {
		return ""
	}
	return h
}

// envParser reads typed environment values, collecting every parse error with its variable name.
type envParser struct {
	get  Getenv
	errs []error
}

func (p *envParser) fail(key string, err error) {
	p.errs = append(p.errs, fmt.Errorf("%s: %w", key, err))
}

func (p *envParser) str(key, def string) string {
	if v, ok := p.get(key); ok && v != "" {
		return v
	}
	return def
}

func (p *envParser) duration(key string, def time.Duration) time.Duration {
	v, ok := p.get(key)
	if !ok || v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		p.fail(key, fmt.Errorf("%q is not a duration (e.g. 6s, 500ms)", v))
		return def
	}
	return d
}

func (p *envParser) integer(key string, def int) int {
	v, ok := p.get(key)
	if !ok || v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		p.fail(key, fmt.Errorf("%q is not an integer", v))
		return def
	}
	return n
}

func (p *envParser) boolean(key string, def bool) bool {
	v, ok := p.get(key)
	if !ok || v == "" {
		return def
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		p.fail(key, fmt.Errorf("%q is not a boolean (1/0, true/false)", v))
		return def
	}
	return b
}
