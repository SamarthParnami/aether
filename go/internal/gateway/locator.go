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
	lease, ok, err := l.coord.Current(ctx, roomID, now)
	if err != nil {
		return "", false, fmt.Errorf("%w: %w", ErrDirectoryUnavailable, err)
	}
	return lease.Addr, ok, nil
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
