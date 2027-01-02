package node

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect"

	"github.com/SamarthParnami/aether/go/internal/buildinfo"
	"github.com/SamarthParnami/aether/go/internal/gateway"
	"github.com/SamarthParnami/aether/go/internal/membership"
	"github.com/SamarthParnami/aether/go/internal/ownerrpc"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
	"github.com/SamarthParnami/aether/go/internal/signin"
)

// chaosClockSkewEnv names the chaos-build clock offset (see chaos_on.go). The name lives here so the
// default build can warn when it is set.
const chaosClockSkewEnv = "AETHER_CHAOS_CLOCK_SKEW"

// Paths on the client HTTP listener.
const (
	PathWS      = "/v1/ws"
	PathHealthz = "/healthz"
	PathReadyz  = "/readyz"
	PathMetrics = "/metrics"
	// PathNode, on the admin listener, reports this process's identity as JSON (see Identity).
	PathNode = "/node"
)

// Option customises Start (tests).
type Option func(*options)

type options struct {
	backends *Backends
	log      *slog.Logger
	clock    func() time.Time
	getenv   Getenv

	onDrainClose func(paced bool) // test seam: called as the drain closes each client socket
	reapEvery    time.Duration    // test seam: the in-memory registry's sweep interval (0 = default)
	setDefault   bool             // withProcessLogger: make the node's logger the process default
	viewBound    time.Duration    // test seam: how long Start waits to see itself (0 = Config.startViewBound)
	revokeSpread time.Duration    // test seam: over how long a leaked secret's connections close (0 = default)
}

// withProcessLogger makes Start install the node's logger, node_id attached, as the process-wide
// default (slog.SetDefault), so lines from code that logs through slog.Default or the std log
// package (the gateway's warnings) carry node_id too. Main uses it; tests do not, because the
// default is global and would outlive the test that set it.
func withProcessLogger() Option { return func(o *options) { o.setDefault = true } }

// WithBackends injects the store and buses instead of opening the configured ones. Several nodes
// given the same Backends form an in-process cluster.
func WithBackends(b Backends) Option { return func(o *options) { o.backends = &b } }

// WithLogger sets the logger (default: slog.Default()).
func WithLogger(l *slog.Logger) Option { return func(o *options) { o.log = l } }

// WithClock sets the base clock for lease and membership math (default time.Now). Chaos builds
// offset it further by AETHER_CHAOS_CLOCK_SKEW.
func WithClock(now func() time.Time) Option { return func(o *options) { o.clock = now } }

// WithGetenv sets where test-only hooks read the environment (default: none set).
func WithGetenv(g Getenv) Option { return func(o *options) { o.getenv = g } }

// Node is one running aether-node: gateway + owner + listeners. Build it with Start; end it with
// Drain (graceful) or Close (abrupt).
type Node struct {
	cfg          Config // cfg.NodeID is this process's id: the configured name plus a per-start suffix
	configuredID string
	log          *slog.Logger
	now          func() time.Time
	self         membership.Node
	m            *metrics
	b            Backends
	rt           *roomruntime.Runtime
	ws           *wsTracker
	hb           *heartbeater
	httpSrv      *http.Server
	rpcSrv       *http.Server
	metrics      *http.Server
	tokens       *http.Server // nil unless AuthSecret
	admin        *http.Server

	rpcStreamsCancel context.CancelFunc // ends every owner RPC request context (streams included)
	locator          *gateway.OwnerLocator
	stopPlacement    context.CancelFunc // ends the fleet-view refresh loop (finish, Close)
	rpcStopping      atomic.Bool        // set by stopRPC: refuse new RPCs, even on open connections
	stopWatching     context.CancelFunc // ends the re-reading of the sign-in files

	httpAddr, rpcAddr, metricsAddr, tokenAddr, adminAddr net.Addr

	serveErr  chan error // fatal errors: a listener failed, or another process holds this node id
	drainOnce sync.Once
	drainErr  error
	closeOnce sync.Once
}

// Start binds the listeners, wires the node and begins serving. It returns once the node is ready:
// it is registered and sees itself in its own placement view (awaitSelfInView). /readyz reports
// ready from then until Drain begins.
func Start(ctx context.Context, cfg Config, opts ...Option) (*Node, error) {
	o := options{log: slog.Default(), clock: time.Now, getenv: func(string) (string, bool) { return "", false }}
	for _, opt := range opts {
		opt(&o)
	}
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("%w:\n%w", ErrInvalidConfig, err)
	}
	// From here on cfg.NodeID is this process's own id, unique to this start (see processNodeID):
	// every lease claim, the membership row, the logs and the metrics carry it.
	configuredID := cfg.NodeID
	cfg.NodeID = processNodeID(configuredID)
	log := o.log.With("node_id", cfg.NodeID)
	if o.setDefault {
		slog.SetDefault(log) // before anything below logs (the gateway warns from NewServer)
	}

	now, err := chaosClock(o.clock, o.getenv, log)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidConfig, err)
	}

	m := newMetrics(cfg.NodeID, now)
	in, err := buildAuth(cfg, now, m)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidConfig, err)
	}

	var b Backends
	if o.backends != nil {
		b = *o.backends
	} else if b, err = openBackends(ctx, cfg, cmp.Or(o.reapEvery, memoryReapInterval), log); err != nil {
		if errors.Is(err, errNotWired) {
			err = fmt.Errorf("%w: %w", ErrInvalidConfig, err)
		}
		return nil, err
	}

	n := &Node{cfg: cfg, configuredID: configuredID, log: log, now: now, m: m, b: b, serveErr: make(chan error, 3)}
	n.m.redisEnabled = cfg.RedisAddr != ""
	n.m.redis = b.Redis
	n.m.signInFiles = in.files

	// Bind every listener before wiring anything that publishes an address: the advertised RPC
	// address goes into every lease this node claims, so it has to be known — and, with port 0,
	// resolved — first.
	var lnHTTP, lnRPC, lnMetrics, lnTokens, lnAdmin net.Listener
	closeAll := func() {
		for _, ln := range []net.Listener{lnHTTP, lnRPC, lnMetrics, lnTokens, lnAdmin} {
			if ln != nil {
				_ = ln.Close()
			}
		}
		if b.Close != nil {
			_ = b.Close(context.Background())
		}
	}
	listen := func(what, addr string) (net.Listener, error) {
		ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", addr)
		if err != nil {
			return nil, fmt.Errorf("%s listen on %s: %w", what, addr, err)
		}
		return ln, nil
	}
	if lnHTTP, err = listen("AETHER_HTTP_ADDR", cfg.HTTPAddr); err != nil {
		closeAll()
		return nil, err
	}
	if lnRPC, err = listen("AETHER_RPC_ADDR", cfg.RPCAddr); err != nil {
		closeAll()
		return nil, err
	}
	if cfg.MetricsAddr != "" {
		if lnMetrics, err = listen("AETHER_METRICS_ADDR", cfg.MetricsAddr); err != nil {
			closeAll()
			return nil, err
		}
		n.metricsAddr = lnMetrics.Addr()
	}
	if cfg.TokenAddr != "" {
		if lnTokens, err = listen("AETHER_TOKEN_ADDR", cfg.TokenAddr); err != nil {
			closeAll()
			return nil, err
		}
		n.tokenAddr = lnTokens.Addr()
	}
	if cfg.AdminAddr != "" {
		if lnAdmin, err = listen("AETHER_ADMIN_ADDR", cfg.AdminAddr); err != nil {
			closeAll()
			return nil, err
		}
		n.adminAddr = lnAdmin.Addr()
	}
	n.httpAddr, n.rpcAddr = lnHTTP.Addr(), lnRPC.Addr()

	advertise := cfg.AdvertiseRPC
	if advertise == "" {
		advertise = dialableAddr(lnRPC.Addr())
	}
	n.self = membership.Node{ID: cfg.NodeID, Addr: advertise}

	// The owner. Its coordinator is wrapped for the rooms-owned gauge and lease counters, its log for
	// commit counters; both decorators embed the interface, so adapters slot in underneath unchanged.
	leaseCoord := countingCoord{Coordinator: b.Coord, self: cfg.NodeID, m: n.m}
	rtOpts := []roomruntime.Option{
		roomruntime.WithNodeID(cfg.NodeID),
		roomruntime.WithAddr(advertise),
		roomruntime.WithCoordinator(leaseCoord),
		roomruntime.WithClock(now),
		roomruntime.WithLeaseTTL(cfg.LeaseTTL),
		roomruntime.WithMaxRooms(cfg.MaxRooms),
		roomruntime.WithLogger(log),
		roomruntime.WithPresenceIntervals(cfg.PresenceIntervals()),
		// Tail's log poll keeps roomruntime's default (3s) and is deliberately not tightened. It runs
		// per SUBSCRIBER stream, so against DynamoDB it is the largest read cost in the system: a
		// quiet room's subscriber issues one Query (≥0.5 RCU) per poll, so 1,000 rooms × 30 watchers
		// ≈ 5,000 RCU/s ≈ $540/mo in class hours ($1.6k/mo 24/7). Buys: ≤3s staleness when wakes are
		// lost (no Redis, a re-home). The fix is structural — one log reader per (node, room) shared
		// by its local subscribers — not a longer interval.
	}
	if b.Ephemeral != nil {
		rtOpts = append(rtOpts, roomruntime.WithEphemeralFanout(b.Ephemeral))
	}
	n.rt = roomruntime.New(countingLog{LogStore: b.Log, m: n.m}, b.Fanout, rtOpts...)
	// The per-room lease renewal loop: without it a room that only readers hold lapses one lease TTL
	// after its last write while this node keeps streaming it. The drain's rt.Shutdown stops it, and
	// Close (the crash shape) stops it without releasing anything. /readyz is false while it is not
	// running, and aether_lease_renewal_loop_running says so.
	n.rt.Start()
	n.m.renewal = func() (bool, roomruntime.RenewCounters) { return n.rt.RenewalRunning(), n.rt.RenewCounters() }
	n.m.snapshots = n.rt.SnapshotCounters
	n.m.storeUse = n.rt.StoreCounters

	// The gateway. It resolves owners through the lease directory and places a room nobody owns on
	// the room's rendezvous primary in the live fleet (07-design-placement; gateway.WithPlacement):
	// the same node from every gateway with the same view, whichever node its first client reached.
	// Placement only picks whom to ask; that node's own claim decides. The view is refreshed every
	// AETHER_VIEW_REFRESH for the node's whole life, drain included, because this node's gateway
	// keeps serving its clients (and placing their rooms elsewhere) until the drain closes them.
	locator := gateway.NewOwnerLocator(
		leaseCoord,
		gateway.WithPlacement(b.Members, cfg.ViewRefresh),
		gateway.WithLocatorClock(now),
		gateway.WithLocatorHTTPClient(newOwnerHTTPClient(cfg.LeaseTTL)),
		gateway.WithOwnerCallTimeout(cfg.RPCTimeout),
	)
	gwOpts := []gateway.ServerOption{
		gateway.WithObserver(gateway.Observer{
			RoomStatus:   n.m.observeRoomStatus,
			SlowClient:   func() { n.m.wsSlowDisconnects.Add(1) },
			TokenRefresh: n.m.countRefresh,
			Call:         n.m.countCall,
		}),
		gateway.WithExpiryClock(expiryClock{now: now}),
		gateway.WithPresenceIntervals(cfg.PresenceIntervals()),
	}
	if o.revokeSpread > 0 {
		gwOpts = append(gwOpts, gateway.WithRevokeSpread(o.revokeSpread))
	}
	if len(cfg.AllowedOrigins) > 0 {
		gwOpts = append(gwOpts, gateway.WithOriginPatterns(cfg.AllowedOrigins...))
	}
	if az := authorizerFor(cfg); az != nil {
		gwOpts = append(gwOpts, gateway.WithAuthorizer(az))
	}
	if in.clientIDSecret != nil {
		gwOpts = append(gwOpts, gateway.WithClientIDSecret(in.clientIDSecret))
	}
	gw := gateway.NewServer(in.auth, locator, gwOpts...)
	n.ws = newWSTracker(gw, n.m)
	n.locator = locator
	placeCtx, stopPlacement := context.WithCancel(context.Background())
	n.stopPlacement = stopPlacement
	go locator.RunPlacement(placeCtx)
	n.ws.onDrainClose = o.onDrainClose

	n.httpSrv = n.newHTTPServer()
	n.rpcSrv = n.newRPCServer()
	if lnMetrics != nil {
		mux := http.NewServeMux()
		mux.Handle(PathMetrics, n.m)
		n.metrics = &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	}
	if lnTokens != nil {
		mux := http.NewServeMux()
		mux.Handle("POST "+signin.PathToken, in.tokens)
		mux.HandleFunc("POST "+signin.PathServiceToken, in.tokens.ServeService)
		mux.HandleFunc("POST "+gateway.PathCommit, gw.ServeCommit)
		mux.Handle("GET "+PathWS, n.ws) // so that a backend that stays in rooms needs no second address
		// A backend sends a small body at once: whoever is slower than this holds a connection for nothing.
		n.tokens = &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 2 * time.Minute, MaxHeaderBytes: 16 << 10}
	}
	if lnAdmin != nil {
		n.admin = n.newAdminServer()
	}

	n.serve("http", n.httpSrv, lnHTTP)
	n.serve("rpc", n.rpcSrv, lnRPC)
	if n.metrics != nil {
		n.serve("metrics", n.metrics, lnMetrics)
	}
	if n.tokens != nil {
		n.serve("tokens", n.tokens, lnTokens)
	}
	if n.admin != nil {
		n.serve("admin", n.admin, lnAdmin)
	}

	watching, stopWatching := context.WithCancel(context.Background())
	n.stopWatching = stopWatching
	for _, f := range in.files {
		go f.Run(watching, cfg.SignIn.Refresh, log)
	}

	n.hb = startHeartbeat(b.Members, n.self, cfg.HeartbeatInterval, cfg.MembershipTTL, now, log, n.m, n.fail)
	if err := n.awaitSelfInView(ctx, cmp.Or(o.viewBound, cfg.startViewBound())); err != nil {
		// Leave the fleet before failing: a registration left behind would be ranked for new rooms
		// until it lapsed (one membership TTL), with nothing serving them.
		lctx, lcancel := context.WithTimeout(context.Background(), 2*drainStoreBound)
		epoch, _ := n.hb.stop(lctx)
		_ = callBounded(lctx, drainStoreBound, func(ctx context.Context) error { return n.deregister(ctx, epoch) })
		lcancel()
		n.Close()
		return nil, err
	}
	n.m.ready.Store(true)

	log.Info("aether-node serving", "configured_id", configuredID,
		"version", buildinfo.Version, "dev", cfg.Dev, "zone", cfg.Zone, "store", cfg.Store, "auth", cfg.AuthMode,
		"jwt_issuer", cfg.JWT.Issuer, "allowed_origins", cfg.AllowedOrigins,
		"http", n.httpAddr.String(), "rpc", n.rpcAddr.String(), "advertise_rpc", advertise,
		"metrics", addrString(n.metricsAddr), "tokens", addrString(n.tokenAddr), "admin", addrString(n.adminAddr),
		"lease_ttl", cfg.LeaseTTL, "drain_timeout", cfg.DrainTimeout, "chaos_build", chaosBuild)
	if cfg.Store == StoreMemory && !cfg.Dev {
		log.Warn("AETHER_STORE=memory: state is lost on exit and not shared with other nodes; single-node use only")
	}
	if cfg.AuthMode == AuthDev {
		log.Warn("AETHER_AUTH_MODE=dev: every client names its own identity (?principal= or " +
			DevPrincipalHeader + "); never expose this node to untrusted clients")
	}
	if in.clientIDSecret == nil {
		log.Warn("AETHER_CLIENT_ID_SECRET_FILE unset: client ids are derived with the public dev key, " +
			"so anyone can forge another session's client_id; set a cluster secret outside development")
	}
	if cfg.DrainTimeout < cfg.drainFloor() {
		log.Warn("AETHER_DRAIN_TIMEOUT is shorter than 4×AETHER_VIEW_REFRESH + AETHER_DRAIN_CLOSE_SPREAD; the drain will be cut short",
			"drain_timeout", cfg.DrainTimeout, "floor", cfg.drainFloor())
	}
	return n, nil
}

func (n *Node) newHTTPServer() *http.Server {
	mux := http.NewServeMux()
	mux.Handle(PathWS, n.ws)
	mux.HandleFunc(PathHealthz, func(w http.ResponseWriter, _ *http.Request) {
		// Liveness: the process is serving HTTP. Deliberately NOT gated on the store or membership — a
		// store blip must not make the kubelet restart every pod at once.
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc(PathReadyz, func(w http.ResponseWriter, _ *http.Request) {
		if !n.m.ready.Load() {
			http.Error(w, "draining", http.StatusServiceUnavailable)
			return
		}
		if !n.m.renewalRunning() {
			// A node that serves readers without renewing their rooms loses each one a lease TTL
			// after its last write, to whichever node is asked next: keep clients off it.
			http.Error(w, "lease renewal loop not running", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ready\n"))
	})
	// /metrics is deliberately NOT here: this is the listener the client load balancer exposes, and
	// the exposition names the node and its load. It has its own listener (AETHER_METRICS_ADDR) and
	// is also on the admin one.
	return &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}
}

func (n *Node) newRPCServer() *http.Server {
	mux := http.NewServeMux()
	// NewHandler, not the raw RoomService handler: it carries the owner's request size limit.
	mux.Handle(ownerrpc.NewHandler(n.rt, connect.WithInterceptors(rpcInterceptor{m: n.m})))

	var protocols http.Protocols
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)
	ping := max(n.cfg.LeaseTTL/3, 500*time.Millisecond)

	// Every RPC request context descends from this one, so cancelling it ends the long-lived
	// Subscribe streams that http.Server.Shutdown would otherwise wait on forever.
	base, cancel := context.WithCancel(context.Background())
	n.rpcStreamsCancel = cancel
	return &http.Server{
		Handler:           n.refuseWhileStopping(mux),
		Protocols:         &protocols,
		ReadHeaderTimeout: 10 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return base },
		HTTP2: &http.HTTP2Config{
			MaxConcurrentStreams: int(n.cfg.RPCMaxStreams),
			SendPingTimeout:      ping, // a gateway that vanished stops pinning its streams' goroutines
			PingTimeout:          ping,
			WriteByteTimeout:     ping,
		},
	}
}

func (n *Node) newAdminServer() *http.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	mux.Handle(PathMetrics, n.m)
	mux.HandleFunc(PathNode, n.serveIdentity)
	registerChaosHandlers(mux, n.log)
	return &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}
}

func (n *Node) serve(name string, srv *http.Server, ln net.Listener) {
	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			n.log.Error("listener failed", "listener", name, "err", err)
			n.fail(fmt.Errorf("%s listener: %w", name, err))
		}
	}()
}

// HTTPAddr is the bound client listener (WebSocket and health; /metrics has its own listener).
func (n *Node) HTTPAddr() net.Addr { return n.httpAddr }

// RPCAddr is the bound owner RPC listener.
func (n *Node) RPCAddr() net.Addr { return n.rpcAddr }

// MetricsAddr is the bound metrics listener, or nil when disabled.
func (n *Node) MetricsAddr() net.Addr { return n.metricsAddr }

// TokenAddr is the bound listener for backends, or nil when the node makes no tokens.
func (n *Node) TokenAddr() net.Addr { return n.tokenAddr }

// AdminAddr is the bound admin listener, or nil when disabled.
func (n *Node) AdminAddr() net.Addr { return n.adminAddr }

// AdvertisedRPC is the host:port this node publishes in leases and membership.
func (n *Node) AdvertisedRPC() string { return n.self.Addr }

// ID is the node id.
func (n *Node) ID() string { return n.cfg.NodeID }

// Identity is what GET PathNode on the admin listener returns: the chaos harness reads NodeID
// there to match a process to the leases and membership rows it owns. It is not on the client
// listener, for the same reason /metrics is not: it names the node.
type Identity struct {
	NodeID       string `json:"node_id"`       // the id this process claims leases and registers under
	ConfiguredID string `json:"configured_id"` // AETHER_NODE_ID, else POD_NAME, else the hostname
	AdvertiseRPC string `json:"advertise_rpc"` // host:port published in leases and membership
	Zone         string `json:"zone"`
	Version      string `json:"version"`
}

func (n *Node) serveIdentity(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(Identity{
		NodeID: n.cfg.NodeID, ConfiguredID: n.configuredID, AdvertiseRPC: n.self.Addr,
		Zone: n.cfg.Zone, Version: buildinfo.Version,
	})
}

// Failed delivers the first fatal listener error.
func (n *Node) Failed() <-chan error { return n.serveErr }

// fail reports a fatal error on Failed without blocking; only the first few are kept, and Run
// acts on the first.
func (n *Node) fail(err error) {
	select {
	case n.serveErr <- err:
	default:
	}
}

// Close stops everything immediately without draining: no deregistration, no lease release — the
// shape of a crash, for tests that want one. Idempotent.
func (n *Node) Close() {
	n.closeOnce.Do(func() {
		n.m.ready.Store(false)
		n.stopPlacement()
		n.rt.Stop()                       // a crashed node renews nothing; its leases lapse on their TTL
		_, _ = n.hb.stop(closedContext()) // abrupt: do not wait for a call in flight
		n.rpcStopping.Store(true)
		n.rpcStreamsCancel()
		n.stopWatching()
		for _, srv := range []*http.Server{n.httpSrv, n.rpcSrv, n.metrics, n.tokens, n.admin} {
			if srv != nil {
				_ = srv.Close()
			}
		}
		_ = n.ws.drain(closedContext(), 0)
		if n.b.Close != nil {
			_ = n.b.Close(context.Background())
		}
	})
}

func closedContext() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}

// dialableAddr turns a bound listener address into one a peer can dial: a wildcard bind becomes
// loopback (only reached in dev, or with a concrete host — Validate refuses a wildcard otherwise).
func dialableAddr(a net.Addr) string {
	tcp, ok := a.(*net.TCPAddr)
	if !ok {
		return a.String()
	}
	if tcp.IP == nil || tcp.IP.IsUnspecified() {
		return net.JoinHostPort("127.0.0.1", fmt.Sprint(tcp.Port))
	}
	return tcp.String()
}

func addrString(a net.Addr) string {
	if a == nil {
		return ""
	}
	return a.String()
}
