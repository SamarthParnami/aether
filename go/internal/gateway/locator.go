package gateway

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"connectrpc.com/connect"

	"github.com/SamarthParnami/aether/go/gen/aether/v1/aetherv1connect"
	"github.com/SamarthParnami/aether/go/internal/coord"
)

// ErrNoOwner is returned by OwnerLocator.Owner when a room has no reachable owner: either no live
// lease, or a lease whose Addr is empty (a deliberately non-routable owner — see
// roomruntime.WithAddr). The gateway treats it as "re-resolve / back off and retry", not a hard
// failure — turning a momentary gap or a node that forgot WithAddr into a fast re-resolve rather
// than a silent black hole.
var ErrNoOwner = errors.New("gateway: no reachable owner for room")

// ErrDirectoryUnavailable is returned by Owner when the coord directory could not be READ at all —
// the store timed out, throttled, or otherwise failed to answer. It is deliberately distinct from
// ErrNoOwner: ErrNoOwner is a definite answer ("no live lease"), this one is the absence of an
// answer ("we do not know").
//
// The difference is load-bearing for placement (OwnerOrPlace): a resolve that cannot read the
// directory must NOT fall through to choosing a node by hash, or a coord brownout becomes a
// fleet-wide claim storm aimed at the store that is already failing. Ambiguity freezes; only a
// definite "no live lease" may ever authorize placement.
var ErrDirectoryUnavailable = errors.New("gateway: room directory unavailable")

// DefaultOwnerCallTimeout bounds every unary gateway→owner RPC (Commit, GetSnapshot, Broadcast)
// unless WithOwnerCallTimeout says otherwise. A healthy owner answers in milliseconds (one
// conditional append, or one log read on a cold join), so 5s only ever fires on an owner that has
// stopped answering: SIGSTOPped, GC-wedged, or behind a network split. The gateway then Nacks
// UNAVAILABLE (Commit) or sends Error UNAVAILABLE (Join) and its ops worker moves on, instead of
// queueing the connection's every later op behind a call that will never return.
const DefaultOwnerCallTimeout = 5 * time.Second

// OwnerLocator resolves a room to its current owner's RoomService client via the coord directory,
// pooling one Connect client per owner address. Owner addresses are dialed as host:port over HTTP.
type OwnerLocator struct {
	coord      coord.Coordinator
	now        func() time.Time
	httpClient connect.HTTPClient
	placement  *placement // nil unless WithPlacement: unowned rooms then resolve to ErrNoOwner

	// callTimeout is the deadline every pooled client puts on a unary owner RPC (see
	// WithOwnerCallTimeout); 0 means unbounded.
	callTimeout time.Duration

	mu      sync.Mutex
	clients map[string]aetherv1connect.RoomServiceClient // owner addr -> pooled client

	readMu  sync.Mutex
	reads   map[readKey]*dirRead // the directory read in flight per room (and kind), shared by every caller
	readSeq uint64               // reads started so far; each takes the next number (see readMark)
}

// readKey is what a directory read is shared by: the room, and whether the read is lookup-only (a
// Broadcast's, which a directory that places on a miss must not place on; see current).
type readKey struct {
	room       string
	lookupOnly bool
}

// dirRead is one directory read shared by every concurrent resolve of the same room. Its fields are
// written once, before done is closed.
type dirRead struct {
	seq   uint64 // its place in the locator's read order (readMark)
	done  chan struct{}
	lease coord.Lease
	ok    bool
	err   error
}

// LocatorOption configures an OwnerLocator.
type LocatorOption func(*OwnerLocator)

// WithLocatorHTTPClient injects the HTTP client used to dial owners (shared transport for pooling).
// Defaults to a zero-timeout *http.Client — a per-request timeout would kill long-lived Subscribe
// streams. Unary calls are bounded one level up instead, by the locator's Connect interceptor (see
// WithOwnerCallTimeout), so the bound holds whatever client is injected here.
//
// The default transport speaks HTTP/1.1, so each concurrent Subscribe stream holds its own TCP
// connection gateway→owner, and http.DefaultTransport's MaxIdleConnsPerHost=2 then starves unary
// Commit/GetSnapshot reuse to the same owner. That does NOT scale to the watcher counts this design
// targets — h2c multiplexing (thousands of streams over a handful of connections) is load-bearing
// for the streaming tier, not cosmetic. G6/G11 inject an h2c client through this seam once real
// stream load lands: a golang.org/x/net/http2.Transport{AllowHTTP: true, DialTLSContext: <plaintext
// dial>}.
func WithLocatorHTTPClient(h connect.HTTPClient) LocatorOption {
	return func(l *OwnerLocator) { l.httpClient = h }
}

// WithLocatorClock injects the clock used to evaluate lease expiry. Defaults to time.Now.
func WithLocatorClock(now func() time.Time) LocatorOption {
	return func(l *OwnerLocator) { l.now = now }
}

// WithOwnerCallTimeout sets the deadline on each UNARY owner RPC — Commit, GetSnapshot, Broadcast.
// It applies when the caller's context has no deadline or a later one; a caller with a tighter
// deadline keeps it. Streams (Subscribe, SubscribeEphemeral) are never bounded: a relay's stream
// lives for the whole class. Defaults to DefaultOwnerCallTimeout. Zero (or negative) disables the
// bound, leaving the caller's context as the only limit — which, for the gateway's connection
// context, means none: a frozen owner then stalls the connection's ops worker indefinitely.
// Directory reads stay bounded either way (at DefaultOwnerCallTimeout when this is disabled): they
// are shared and detached from every caller, so no caller's context could end them.
//
// The bound is a Connect interceptor, not an HTTP-client timeout, so it composes with any client
// injected through WithLocatorHTTPClient; when that client carries its own unary deadline, the
// earlier of the two wins.
func WithOwnerCallTimeout(d time.Duration) LocatorOption {
	return func(l *OwnerLocator) { l.callTimeout = max(d, 0) }
}

// NewOwnerLocator returns a locator over the given coordinator.
func NewOwnerLocator(co coord.Coordinator, opts ...LocatorOption) *OwnerLocator {
	l := &OwnerLocator{
		coord:       co,
		now:         time.Now,
		httpClient:  &http.Client{},
		callTimeout: DefaultOwnerCallTimeout,
		clients:     map[string]aetherv1connect.RoomServiceClient{},
		reads:       map[readKey]*dirRead{},
	}
	for _, opt := range opts {
		opt(l)
	}
	return l
}

// Owner returns the RoomService client for roomID's current owner and the owner's address, or
// ErrNoOwner when there is no reachable owner — no live lease, or a non-routable (empty Addr) one.
// The caller passes the returned address back to Invalidate after a dial/transport failure so the
// dead client is dropped and the next Owner re-creates against the live (possibly re-homed) owner.
//
// If the directory itself cannot be read it returns ErrDirectoryUnavailable wrapping the store's
// error — never ErrNoOwner, which would claim a room is unowned on no evidence.
func (l *OwnerLocator) Owner(
	ctx context.Context, roomID string,
) (aetherv1connect.RoomServiceClient, string, error) {
	addr, owned, err := l.lookup(ctx, roomID, l.now())
	if err != nil {
		return nil, "", err
	}
	if !owned || addr == "" {
		return nil, "", ErrNoOwner
	}
	return l.clientFor(addr), addr, nil
}

// lookup reads roomID's live lease from the directory: the owner's Addr (possibly empty — a
// non-routable owner) and whether a live lease exists at all. An unreadable directory is
// ErrDirectoryUnavailable wrapping the store's error, and then owned is meaningless — the one fact
// OwnerOrPlace must never mistake for "unowned".
func (l *OwnerLocator) lookup(ctx context.Context, roomID string, now time.Time) (string, bool, error) {
	lease, ok, err := l.current(ctx, roomID, now)
	if err != nil {
		return "", false, fmt.Errorf("%w: %w", ErrDirectoryUnavailable, err)
	}
	return lease.Addr, ok, nil
}

// current reads roomID's lease, sharing one directory read among every concurrent resolve of that
// room on this gateway (a per-room singleflight).
//
// When an owner dies, every connection in its rooms resolves the room again in the same window: each
// connection's relay, each in-flight commit, and every client that reconnects and re-Joins. A
// 200-student class is then ~200 reads of ONE directory item per gateway in about 100 ms, aimed at
// the store at the worst moment — close to a single partition's read ceiling, so a throttle (W12)
// would turn a failover into a freeze. Coalesced, a gateway sends at most one read per room at a
// time, however many connections are asking (W17).
//
// The shared read runs detached from the caller that started it: a client that leaves mid-read must
// not fail everyone else waiting on the same answer. It is bounded by readBound instead, so a hung
// store cannot pin the read, and the room's next resolve starts a fresh one. Each caller still stops
// waiting when its own ctx ends. A finished read is never reused: the next resolve reads again.
//
// STALENESS. A caller that joins a read already in flight gets an answer that can PREDATE its own
// call, by up to that read's age: one read latency (5–10 ms), up to the coord adapter's own bound
// on Current (1 s) in a brownout. A plain resolve accepts that — the lease is only a hint of whom
// to ask, and the owner's claim and the log's conditional append decide. A resolve that follows a
// refusal or a dropped stream must not: an answer from before the refusal names the node that just
// refused, and spends the caller's next attempt on it. Such a resolve carries a read mark
// (withReadsAfter, taken when the refusal arrived) and takes an answer only from a read that
// started after the mark: if the read in flight is older, it waits that read out and starts or joins
// the next one. Reads stay one at a time per room, so a failover herd still costs about two reads
// per read latency, not one per caller.
//
// A lookup-only read (LookupOnly: a Broadcast's) is never shared with a placing one (a Join's, the
// relay's, a Commit's): the key holds both. The shared read runs on its first caller's ctx values, and
// a directory that places on a miss (aether-node's localPlacement) reads LookupOnly from them, so a
// shared read would either let a Broadcast place a room by riding a Join's read, or hand a Join a
// lookup-only "unowned" and freeze it for nothing.
//
// COST: at most one GetItem per room per gateway per read latency (~5–10 ms) instead of one per
// asking connection; on a failover of a 200-student class on 4 gateways that is ~4–8 reads instead
// of ~800. In steady state it saves nothing and costs nothing (a map lookup under a mutex).
func (l *OwnerLocator) current(ctx context.Context, roomID string, now time.Time) (coord.Lease, bool, error) {
	key := readKey{room: roomID, lookupOnly: LookupOnly(ctx)}
	after, fresh := readsAfter(ctx)
	l.readMu.Lock()
	r, shared := l.reads[key]
	for shared && fresh && r.seq <= after {
		// In flight since before the mark: its answer may predate the refusal that sent us here.
		l.readMu.Unlock()
		select {
		case <-r.done:
		case <-ctx.Done():
			return coord.Lease{}, false, ctx.Err()
		}
		l.readMu.Lock()
		r, shared = l.reads[key] // anything here now started after r ended, so after the mark
	}
	if !shared {
		l.readSeq++
		r = &dirRead{seq: l.readSeq, done: make(chan struct{})}
		l.reads[key] = r
	}
	l.readMu.Unlock()
	if !shared {
		go l.read(context.WithoutCancel(ctx), key, now, r)
	}
	select {
	case <-r.done:
		return r.lease, r.ok, r.err
	case <-ctx.Done():
		return coord.Lease{}, false, ctx.Err()
	}
}

func (l *OwnerLocator) read(ctx context.Context, key readKey, now time.Time, r *dirRead) {
	ctx, cancel := context.WithTimeout(ctx, l.readBound())
	defer cancel()
	r.lease, r.ok, r.err = l.coord.Current(ctx, key.room, now)
	l.readMu.Lock()
	delete(l.reads, key) // before done closes: a later caller starts a fresh read, never a stale one
	l.readMu.Unlock()
	close(r.done)
}

// readMark is the locator's read order now: a resolve given it (withReadsAfter) takes its answer only
// from a directory read that starts after this call.
func (l *OwnerLocator) readMark() uint64 {
	l.readMu.Lock()
	defer l.readMu.Unlock()
	return l.readSeq
}

type readsAfterKey struct{}

// withReadsAfter marks a resolve as following an event (a refusal, a dropped stream) the directory
// answer must postdate: see current, STALENESS.
func withReadsAfter(ctx context.Context, mark uint64) context.Context {
	return context.WithValue(ctx, readsAfterKey{}, mark)
}

func readsAfter(ctx context.Context) (uint64, bool) {
	mark, ok := ctx.Value(readsAfterKey{}).(uint64)
	return mark, ok
}

// readBound bounds one shared directory read: the owner-call timeout, or DefaultOwnerCallTimeout
// when that bound is disabled. The read is detached from every caller, so nothing else would ever
// end it. (Every durable coord adapter bounds Current itself, at 1 s; this is the backstop.)
func (l *OwnerLocator) readBound() time.Duration {
	if l.callTimeout > 0 {
		return l.callTimeout
	}
	return DefaultOwnerCallTimeout
}

type lookupOnlyKey struct{}

func withLookupOnly(ctx context.Context) context.Context {
	return context.WithValue(ctx, lookupOnlyKey{}, true)
}

// LookupOnly reports whether an owner lookup's ctx forbids placing an unowned room. The gateway
// sets it for the ephemeral Broadcast path (07-design-placement §2, §3.3: Join, the relay and Commit
// may place; Broadcast may not). A directory that claims a room on a miss must check it and answer
// "no owner" instead. aether-node's was the only one (localPlacement), and it now places through
// WithPlacement, so no production directory reads the flag today; it stays so that a directory that
// places on a miss can never be wired in with Broadcast placing through it. The gateway's own
// placement needs no such flag: Broadcast resolves with Owner, never OwnerOrPlace.
func LookupOnly(ctx context.Context) bool {
	v, _ := ctx.Value(lookupOnlyKey{}).(bool)
	return v
}

// Invalidate drops the pooled client for an owner address — the invalidation half of the pool the
// design specifies (§2: "invalidated on failover / dial errors"). The gateway calls it after a
// dial/RPC transport failure to that owner (the pod is gone, or the room re-homed), so the next
// Owner re-creates against the live address rather than reusing a dead client and leaking its idle
// connections. A no-op if the address isn't pooled.
func (l *OwnerLocator) Invalidate(addr string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.clients, addr)
}

// clientFor returns a pooled RoomService client for an owner address, creating one on first use.
func (l *OwnerLocator) clientFor(addr string) aetherv1connect.RoomServiceClient {
	l.mu.Lock()
	defer l.mu.Unlock()
	if c, ok := l.clients[addr]; ok {
		return c
	}
	// addr is a host:port; the internal gateway↔owner RPC is plain HTTP (h2c/https configurable
	// later). Connect appends the service path to this base URL.
	var opts []connect.ClientOption
	if l.callTimeout > 0 {
		opts = append(opts, connect.WithInterceptors(boundUnary(l.callTimeout)))
	}
	c := aetherv1connect.NewRoomServiceClient(l.httpClient, "http://"+addr, opts...)
	l.clients[addr] = c
	return c
}

// boundUnary is the interceptor behind WithOwnerCallTimeout: every unary call runs under a deadline
// at most d away. context.WithTimeout keeps the parent's deadline when that one is earlier, which is
// exactly "no deadline, or a later one, gets d". It is a UnaryInterceptorFunc, so streaming calls
// pass through untouched. Cancelling on return is safe: a Connect unary call has read and closed the
// whole response before it returns.
func boundUnary(d time.Duration) connect.UnaryInterceptorFunc {
	return func(next connect.UnaryFunc) connect.UnaryFunc {
		return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
			ctx, cancel := context.WithTimeout(ctx, d)
			defer cancel()
			return next(ctx, req)
		}
	}
}
