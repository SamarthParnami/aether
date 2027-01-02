package node

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"runtime"
	rtmetrics "runtime/metrics"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	connect "connectrpc.com/connect"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/buildinfo"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/fanout/redisfanout"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
	"github.com/SamarthParnami/aether/go/internal/signin"
)

// metrics is the node's Prometheus surface, hand-rolled in the text exposition format (0.0.4). It
// carries what the soak, leak and chaos suites sample — goroutines, heap, fds, open sockets, owned
// rooms, commits, relay freezes — and nothing else; a client library would buy histograms this node
// does not need yet at the cost of a dependency tree.
//
// Counters are observed through decorators (countingLog, countingCoord, the RPC interceptor, the
// gateway observer) rather than by instrumenting the domain packages, which keeps roomruntime and
// coord free of a metrics dependency.
type metrics struct {
	nodeID string
	now    func() time.Time
	start  time.Time

	ready    atomic.Bool
	draining atomic.Bool

	wsOpen             atomic.Int64
	wsAccepted         atomic.Uint64
	wsRejectedDraining atomic.Uint64
	wsDrainClosed      atomic.Uint64
	wsDrainHurried     atomic.Uint64
	wsSlowDisconnects  atomic.Uint64

	relayFrozen atomic.Uint64
	relayLive   atomic.Uint64

	commits         atomic.Uint64
	appendConflicts atomic.Uint64
	appendErrors    atomic.Uint64
	appendNanos     atomic.Uint64

	claimsWon     atomic.Uint64
	claimsLost    atomic.Uint64
	claimErrors   atomic.Uint64
	releases      atomic.Uint64
	releaseErrors atomic.Uint64

	heartbeats      atomic.Uint64
	heartbeatErrors atomic.Uint64
	registrations   atomic.Uint64

	redisEnabled bool                // set once at Start
	redis        *redisfanout.Client // nil without Redis; set once at Start

	// renewal reads the runtime's renewal loop: running, and its counters. Set once at Start; nil in
	// tests that build metrics without a runtime.
	renewal   func() (running bool, c roomruntime.RenewCounters)
	snapshots func() roomruntime.SnapshotCounters // as well
	storeUse  func() roomruntime.StoreCounters    // as well

	rpcActiveStreams atomic.Int64

	ownedMu sync.Mutex
	owned   map[string]time.Time // room -> lease expiry, for rooms this node holds

	rpcMu sync.Mutex
	rpc   map[rpcKey]uint64 // completed RPCs by procedure and code

	signInFiles map[string]*signin.Watched // by name; set once at Start, nil unless AuthSecret

	tokensMu sync.Mutex
	tokens   map[tokenKey]uint64 // answers of the token address
	calls    map[callKey]uint64  // one-off calls; tokensMu guards this too

	refreshes [len(refreshResults)]atomic.Uint64 // new tokens on open connections, by refusal
}

// refreshResults are the names of what came of a Refresh, by aetherv1.RefreshRefusal.
var refreshResults = [...]string{"OK", "INVALID_TOKEN", "OTHER_PERSON", "NO_ACCESS", "UNAVAILABLE"}

type rpcKey struct{ procedure, code string }

type tokenKey struct{ backend, secret, code string }

type callKey struct{ backend, code string }

func newMetrics(nodeID string, now func() time.Time) *metrics {
	return &metrics{
		nodeID: nodeID,
		now:    now,
		start:  time.Now(),
		owned:  map[string]time.Time{},
		rpc:    map[rpcKey]uint64{},
		tokens: map[tokenKey]uint64{},
		calls:  map[callKey]uint64{},
	}
}

// countToken counts one answer of the token address. Backends and secrets are few, and a caller that
// was refused has neither, so the map stays small.
func (m *metrics) countToken(c signin.Caller, code string) {
	m.tokensMu.Lock()
	m.tokens[tokenKey{c.Name, c.Credential, code}]++
	m.tokensMu.Unlock()
}

// countCall counts one answer to a one-off call. The backend is "" unless its token was good.
func (m *metrics) countCall(backend, code string) {
	m.tokensMu.Lock()
	m.calls[callKey{backend, code}]++
	m.tokensMu.Unlock()
}

func (m *metrics) countRefresh(refusal aetherv1.RefreshRefusal) { m.refreshes[refusal].Add(1) }

func (m *metrics) setOwned(roomID string, expiry time.Time) {
	m.ownedMu.Lock()
	m.owned[roomID] = expiry
	m.ownedMu.Unlock()
}

func (m *metrics) dropOwned(roomID string) {
	m.ownedMu.Lock()
	delete(m.owned, roomID)
	m.ownedMu.Unlock()
}

// roomsOwned counts rooms whose lease this node holds and has not seen lapse — the same "live lease"
// meaning roomruntime's capacity cap uses. Lapsed entries are pruned here so the map stays bounded.
func (m *metrics) roomsOwned() int {
	now := m.now()
	m.ownedMu.Lock()
	defer m.ownedMu.Unlock()
	for room, exp := range m.owned {
		if !now.Before(exp) {
			delete(m.owned, room)
		}
	}
	return len(m.owned)
}

// renewalRunning reports whether the runtime's lease renewal loop runs (true when no runtime is
// attached, so a bare metrics in a test is not "unready" for it).
func (m *metrics) renewalRunning() bool {
	if m.renewal == nil {
		return true
	}
	running, _ := m.renewal()
	return running
}

func (m *metrics) countRPC(procedure string, err error) {
	code := "ok"
	if err != nil {
		code = connect.CodeOf(err).String()
	}
	m.rpcMu.Lock()
	m.rpc[rpcKey{procedure, code}]++
	m.rpcMu.Unlock()
}

// observeRoomStatus is the gateway observer hook: every RoomStatus frame actually sent to a client.
func (m *metrics) observeRoomStatus(_ string, status aetherv1.RoomStatus_Status) {
	switch status {
	case aetherv1.RoomStatus_STATUS_FROZEN:
		m.relayFrozen.Add(1)
	case aetherv1.RoomStatus_STATUS_LIVE:
		m.relayLive.Add(1)
	}
}

// ServeHTTP writes the exposition.
func (m *metrics) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	_, _ = m.writeTo(w)
}

func (m *metrics) writeTo(out io.Writer) (int64, error) {
	var b strings.Builder
	gauge := func(name, help string, v float64) {
		fmt.Fprintf(&b, "# HELP %s %s\n# TYPE %s gauge\n%s %s\n", name, help, name, name, fmtFloat(v))
	}
	counter := func(name, help string, v uint64) {
		fmt.Fprintf(&b, "# HELP %s %s\n# TYPE %s counter\n%s %d\n", name, help, name, name, v)
	}
	boolGauge := func(v bool) float64 {
		if v {
			return 1
		}
		return 0
	}

	// runtime/metrics, not runtime.ReadMemStats: ReadMemStats stops the world, and a scrape must not
	// pause every room this node owns.
	rs := readRuntimeMetrics()

	fmt.Fprintf(&b, "# HELP aether_build_info Build and identity of this node.\n# TYPE aether_build_info gauge\n"+
		"aether_build_info{version=%q,node_id=%q,go_version=%q} 1\n", buildinfo.Version, m.nodeID, runtime.Version())

	gauge("go_goroutines", "Number of goroutines that currently exist.", float64(runtime.NumGoroutine()))
	gauge("go_memstats_heap_alloc_bytes", "Bytes of allocated heap objects.", float64(rs[rmHeapObjectsBytes]))
	gauge("go_memstats_heap_objects", "Number of allocated heap objects.", float64(rs[rmHeapObjects]))
	gauge("go_memstats_sys_bytes", "Bytes of memory obtained from the OS.", float64(rs[rmTotalBytes]))
	counter("go_gc_cycles_total", "Completed GC cycles.", rs[rmGCCycles])
	if n, ok := openFDs(); ok {
		gauge("process_open_fds", "Number of open file descriptors.", float64(n))
	}
	gauge("process_start_time_seconds", "Start time of the process since the unix epoch in seconds.",
		float64(m.start.UnixNano())/1e9)

	gauge("aether_ready", "1 while /readyz reports ready (cleared at drain start, and while the lease renewal loop is not running).",
		boolGauge(m.ready.Load() && m.renewalRunning()))
	gauge("aether_draining", "1 once the SIGTERM drain has begun.", boolGauge(m.draining.Load()))

	gauge("aether_ws_connections", "Open client WebSocket connections.", float64(m.wsOpen.Load()))
	counter("aether_ws_connections_total", "Client WebSocket handshakes accepted for serving.", m.wsAccepted.Load())
	counter("aether_ws_rejected_draining_total", "Client WebSocket handshakes refused because the node is draining.",
		m.wsRejectedDraining.Load())
	counter("aether_ws_drain_closed_total", "Client connections closed by the drain.", m.wsDrainClosed.Load())
	counter("aether_ws_drain_hurried_total",
		"Client connections the drain closed without their full gap because its budget ran out (a reconnect burst).",
		m.wsDrainHurried.Load())
	counter("aether_ws_slow_disconnects_total", "Client connections dropped because their outbound queue was full.",
		m.wsSlowDisconnects.Load())
	b.WriteString("# HELP aether_token_refreshes_total New tokens that clients handed over on an open connection, by result (OK = it took the place of the old one).\n" +
		"# TYPE aether_token_refreshes_total counter\n")
	for i, name := range refreshResults {
		fmt.Fprintf(&b, "aether_token_refreshes_total{result=%q} %d\n", name, m.refreshes[i].Load())
	}
	counter("aether_relay_frozen_total", "RoomStatus FROZEN frames sent to clients (relay lost its owner feed).",
		m.relayFrozen.Load())
	counter("aether_relay_live_total", "RoomStatus LIVE frames sent to clients (relay recovered).", m.relayLive.Load())

	gauge("aether_rooms_owned", "Rooms whose ownership lease this node holds.", float64(m.roomsOwned()))
	counter("aether_commits_total", "Durable events appended to the log by this node (acknowledged commits).",
		m.commits.Load())
	counter("aether_log_append_conflicts_total", "Appends refused by the log's conditional write or its fencing epoch (lost ownership).",
		m.appendConflicts.Load())
	counter("aether_log_append_errors_total", "Appends that failed for any reason other than a conflict.",
		m.appendErrors.Load())
	fmt.Fprintf(&b, "# HELP aether_log_append_seconds_total Wall time spent in log appends, summed.\n"+
		"# TYPE aether_log_append_seconds_total counter\naether_log_append_seconds_total %s\n",
		fmtFloat(float64(m.appendNanos.Load())/1e9))
	counter("aether_lease_claims_won_total", "Lease claims (or claim-renewals) this node won.", m.claimsWon.Load())
	counter("aether_lease_claims_lost_total", "Lease claims refused because another node holds the room.",
		m.claimsLost.Load())
	counter("aether_lease_claim_errors_total", "Lease claims whose outcome is unknown (coordinator did not answer).",
		m.claimErrors.Load())
	counter("aether_lease_releases_total", "Leases released by this node.", m.releases.Load())
	if m.renewal != nil {
		// A loop that stopped, or passes whose answers are all unknown, show up here before the rooms
		// move: alert on passes not rising, or on unknown rising while renewed stays flat.
		running, rc := m.renewal()
		gauge("aether_lease_renewal_loop_running",
			"1 while the per-room lease renewal loop runs (/readyz is false while it does not).", boolGauge(running))
		counter("aether_lease_renew_passes_total", "Lease renewal passes run.", rc.Passes)
		fmt.Fprintf(&b, "# HELP aether_lease_renewals_total Per-room outcomes of lease renewal passes.\n"+
			"# TYPE aether_lease_renewals_total counter\n"+
			"aether_lease_renewals_total{outcome=\"renewed\"} %d\n"+
			"aether_lease_renewals_total{outcome=\"lost\"} %d\n"+
			"aether_lease_renewals_total{outcome=\"unknown\"} %d\n"+
			"aether_lease_renewals_total{outcome=\"expired\"} %d\n"+
			"aether_lease_renewals_total{outcome=\"ended\"} %d\n",
			rc.Renewed, rc.Lost, rc.Unknown, rc.Expired, rc.Ended)
	}
	if m.snapshots != nil {
		sc := m.snapshots()
		fmt.Fprintf(&b, "# HELP aether_room_snapshots_total Snapshots of rooms that were due. A failed one is tried again after more events; "+
			"a withheld one is of a room with something in it that this version does not know; "+
			"an untidied one is among the written, but the room's log did not get shorter.\n"+
			"# TYPE aether_room_snapshots_total counter\n"+
			"aether_room_snapshots_total{outcome=\"written\"} %d\n"+
			"aether_room_snapshots_total{outcome=\"failed\"} %d\n"+
			"aether_room_snapshots_total{outcome=\"withheld\"} %d\n"+
			"aether_room_snapshots_total{outcome=\"untidied\"} %d\n",
			sc.Written, sc.Failed, sc.Withheld, sc.Untidied)
	}
	if m.storeUse != nil {
		sc := m.storeUse()
		fmt.Fprintf(&b, "# HELP aether_room_store_pauses_total Times a room waited before it asked a store again that had not answered it "+
			"three times in a row; one a second or more for each room that waits for the store.\n"+
			"# TYPE aether_room_store_pauses_total counter\n"+
			"aether_room_store_pauses_total{call=\"lease_claim\"} %d\n"+
			"aether_room_store_pauses_total{call=\"log_read\"} %d\n"+
			"aether_room_store_pauses_total{call=\"log_write\"} %d\n",
			sc.ClaimPauses, sc.LogReadPauses, sc.LogWritePauses)
		counter("aether_room_requests_spared_total",
			"Calls to a store that were not made because of such a pause.", sc.Spared)
		counter("aether_room_rebuilds_total", "Rooms read from the log, from the newest snapshot on.", sc.Rebuilds)
		counter("aether_room_catch_ups_total",
			"Rooms that kept their state after a write that was not answered, and read only what came after it.", sc.CaughtUp)
	}
	counter("aether_lease_release_errors_total", "Lease releases that failed (the lease lapses on its TTL instead).",
		m.releaseErrors.Load())
	counter("aether_membership_heartbeats_total", "Membership heartbeats written.", m.heartbeats.Load())
	counter("aether_membership_heartbeat_errors_total", "Membership heartbeats that failed.", m.heartbeatErrors.Load())
	counter("aether_membership_registrations_total",
		"Membership registrations (one at start, one more each time a lapsed registration rejoins).",
		m.registrations.Load())
	gauge("aether_redis_enabled", "1 when the Redis fan-out is configured (AETHER_REDIS_ADDR); 0 = direct push only.",
		boolGauge(m.redisEnabled))
	if m.redis != nil {
		st := m.redis.Stats()
		gauge("aether_redis_up", "1 while the Redis subscription connection is up (cross-node wake-ups flowing). Alert on it, never gate on it.",
			boolGauge(m.redis.Healthy()))
		counter("aether_redis_published_total", "Fan-out messages Redis accepted.", st.Published)
		counter("aether_redis_publish_dropped_total", "Fan-out messages never sent to Redis (queue full, too big, Redis error).", st.PublishDropped)
		counter("aether_redis_event_publish_dropped_total", "Durable wake-ups among aether_redis_publish_dropped_total.", st.EventPublishDropped)
		counter("aether_redis_received_total", "Fan-out messages from other nodes delivered here.", st.Received)
		counter("aether_redis_sessions_total", "Redis subscription connections that came up (1 + reconnects).", st.Sessions)
	}

	gauge("aether_rpc_streams_active", "Owner RPC server streams (Subscribe, SubscribeEphemeral) in flight.",
		float64(m.rpcActiveStreams.Load()))
	m.rpcMu.Lock()
	keys := make([]rpcKey, 0, len(m.rpc))
	for k := range m.rpc {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].procedure != keys[j].procedure {
			return keys[i].procedure < keys[j].procedure
		}
		return keys[i].code < keys[j].code
	})
	b.WriteString("# HELP aether_rpc_handled_total Owner RPCs completed, by procedure and Connect code.\n" +
		"# TYPE aether_rpc_handled_total counter\n")
	for _, k := range keys {
		fmt.Fprintf(&b, "aether_rpc_handled_total{procedure=%q,code=%q} %d\n", k.procedure, k.code, m.rpc[k])
	}
	m.rpcMu.Unlock()
	m.writeSignIn(&b)

	n, err := io.WriteString(out, b.String())
	return int64(n), err
}

func (m *metrics) writeSignIn(b *strings.Builder) {
	if m.signInFiles == nil {
		return
	}
	b.WriteString("# HELP aether_sign_in_file_ok 1 while the file is in use as it is now; 0 = it cannot be read or has a mistake, and the last good one is in use. Alert on 0.\n" +
		"# TYPE aether_sign_in_file_ok gauge\n")
	for _, name := range slices.Sorted(maps.Keys(m.signInFiles)) {
		ok := 1
		if m.signInFiles[name].Err() != nil {
			ok = 0
		}
		fmt.Fprintf(b, "aether_sign_in_file_ok{file=%q} %d\n", name, ok)
	}

	b.WriteString("# HELP aether_tokens_total Answers of the token address, by backend, secret id and code (OK = a token). Remove an old secret once its OK count stands still.\n" +
		"# TYPE aether_tokens_total counter\n")
	m.tokensMu.Lock()
	defer m.tokensMu.Unlock()
	keys := slices.SortedFunc(maps.Keys(m.tokens), func(x, y tokenKey) int {
		return cmp.Or(cmp.Compare(x.backend, y.backend), cmp.Compare(x.secret, y.secret), cmp.Compare(x.code, y.code))
	})
	for _, k := range keys {
		fmt.Fprintf(b, "aether_tokens_total{backend=%q,secret=%q,code=%q} %d\n", k.backend, k.secret, k.code, m.tokens[k])
	}
	b.WriteString("# HELP aether_calls_total One-off writes of backends, by backend and answer (OK = the room has it). backend is empty for a token that was refused.\n" +
		"# TYPE aether_calls_total counter\n")
	calls := slices.SortedFunc(maps.Keys(m.calls), func(x, y callKey) int {
		return cmp.Or(cmp.Compare(x.backend, y.backend), cmp.Compare(x.code, y.code))
	})
	for _, k := range calls {
		fmt.Fprintf(b, "aether_calls_total{backend=%q,code=%q} %d\n", k.backend, k.code, m.calls[k])
	}
}

// fmtFloat renders without an exponent so scrapers and humans read the same number.
func fmtFloat(v float64) string { return strconv.FormatFloat(v, 'f', -1, 64) }

// openFDs counts this process's open descriptors on Linux — the leak signal for sockets that a
// goroutine count alone can miss.
func openFDs() (int, bool) {
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		return 0, false
	}
	return len(entries), true
}

// rpcInterceptor counts every owner RPC by outcome and tracks in-flight server streams.
type rpcInterceptor struct{ m *metrics }

func (i rpcInterceptor) WrapUnary(next connect.UnaryFunc) connect.UnaryFunc {
	return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
		resp, err := next(ctx, req)
		i.m.countRPC(req.Spec().Procedure, err)
		return resp, err
	}
}

func (rpcInterceptor) WrapStreamingClient(next connect.StreamingClientFunc) connect.StreamingClientFunc {
	return next
}

func (i rpcInterceptor) WrapStreamingHandler(next connect.StreamingHandlerFunc) connect.StreamingHandlerFunc {
	return func(ctx context.Context, conn connect.StreamingHandlerConn) error {
		i.m.rpcActiveStreams.Add(1)
		defer i.m.rpcActiveStreams.Add(-1)
		err := next(ctx, conn)
		i.m.countRPC(conn.Spec().Procedure, err)
		return err
	}
}

var _ connect.Interceptor = rpcInterceptor{}

// countingLog decorates the LogStore to count appends. It embeds the interface so methods the
// snapshot work adds to LogStore pass straight through without touching this file.
type countingLog struct {
	logstore.LogStore
	m *metrics
}

func (l countingLog) Append(ctx context.Context, roomID string, expectedSeq, epoch uint64, ev *aetherv1.Event) error {
	start := time.Now()
	err := l.LogStore.Append(ctx, roomID, expectedSeq, epoch, ev)
	l.m.appendNanos.Add(uint64(time.Since(start).Nanoseconds())) //nolint:gosec // a duration is never negative
	switch {
	case err == nil:
		l.m.commits.Add(1)
	case errors.Is(err, logstore.ErrConflict), errors.Is(err, logstore.ErrFenced):
		l.m.appendConflicts.Add(1)
	default:
		l.m.appendErrors.Add(1)
	}
	return err
}

// countingCoord decorates the Coordinator to count lease outcomes and to track which rooms this node
// holds (aether_rooms_owned). It mirrors roomruntime's own bookkeeping: a granted claim or renew
// records the expiry, a definite refusal or a release forgets the room, and an unanswered call
// changes nothing — ambiguity is not loss.
type countingCoord struct {
	coord.Coordinator
	self string
	m    *metrics
}

func (c countingCoord) Claim(
	ctx context.Context, roomID, owner, addr string, now time.Time, ttl time.Duration,
) (coord.Lease, bool, error) {
	l, ok, err := c.Coordinator.Claim(ctx, roomID, owner, addr, now, ttl)
	c.observe(roomID, owner, l, ok, err)
	return l, ok, err
}

func (c countingCoord) Renew(
	ctx context.Context, roomID, owner string, now time.Time, ttl time.Duration,
) (coord.Lease, bool, error) {
	l, ok, err := c.Coordinator.Renew(ctx, roomID, owner, now, ttl)
	c.observe(roomID, owner, l, ok, err)
	return l, ok, err
}

func (c countingCoord) Release(ctx context.Context, roomID, owner string) error {
	err := c.Coordinator.Release(ctx, roomID, owner)
	if owner == c.self {
		c.m.dropOwned(roomID) // roomruntime stops serving the room either way
		if err != nil {
			c.m.releaseErrors.Add(1)
		} else {
			c.m.releases.Add(1)
		}
	}
	return err
}

func (c countingCoord) observe(roomID, owner string, l coord.Lease, ok bool, err error) {
	if owner != c.self {
		return
	}
	switch {
	case err != nil:
		c.m.claimErrors.Add(1)
	case ok:
		c.m.claimsWon.Add(1)
		c.m.setOwned(roomID, l.Expiry)
	default:
		c.m.claimsLost.Add(1)
		c.m.dropOwned(roomID)
	}
}

// The runtime/metrics samples the exposition reads. Reading them does not stop the world.
const (
	rmHeapObjectsBytes = "/memory/classes/heap/objects:bytes"
	rmHeapObjects      = "/gc/heap/objects:objects"
	rmTotalBytes       = "/memory/classes/total:bytes"
	rmGCCycles         = "/gc/cycles/total:gc-cycles"
)

func readRuntimeMetrics() map[string]uint64 {
	samples := []rtmetrics.Sample{
		{Name: rmHeapObjectsBytes}, {Name: rmHeapObjects}, {Name: rmTotalBytes}, {Name: rmGCCycles},
	}
	rtmetrics.Read(samples)
	out := make(map[string]uint64, len(samples))
	for _, s := range samples {
		if s.Value.Kind() == rtmetrics.KindUint64 {
			out[s.Name] = s.Value.Uint64()
		}
	}
	return out
}
