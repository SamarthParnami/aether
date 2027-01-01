// Package gateway terminates client WebSockets and (in later PRs) routes room traffic to owners.
//
// This is the transport skeleton: accept + authenticate a WebSocket, frame protobuf
// ClientMessage/ServerMessage envelopes, answer the app-level Ping with Pong, keep the connection
// alive with periodic WS pings (dropping a silently-dead/half-open client), disconnect a client
// too slow to drain its outbound queue, and tear down cleanly without leaking goroutines. Room
// handling (Join/Commit/Broadcast/Leave → owner RPC) lands in later PRs; those frames get an
// UNIMPLEMENTED error for now.
package gateway

import (
	"context"
	"errors"
	"log"
	"math"
	"math/rand/v2"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect"
	"github.com/coder/websocket"
	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/gen/aether/v1/aetherv1connect"
	"github.com/SamarthParnami/aether/go/internal/presence"
	"github.com/SamarthParnami/aether/go/internal/protocol"
)

const (
	maxFrameBytes = protocol.MaxClientFrameBytes // per-frame read cap; a bigger frame is closed 1009
	writeTimeout  = 10 * time.Second
	outQueue      = 64 // buffered outbound frames per connection
	opsQueue      = 64 // buffered inbound room frames awaiting the ops worker
	// ephemeralOpsLimit: a Broadcast is admitted to the ops queue only while fewer frames than this
	// wait in it. A healthy worker keeps the queue near empty, so this drops nothing in normal use;
	// on a frozen owner it caps the Broadcasts a later Commit can be stuck behind, and keeps the
	// rest of the queue for durable frames, which disconnect the client when they find it full.
	ephemeralOpsLimit = opsQueue / 8
	// broadcastCallTimeout bounds one Broadcast (resolve + RPC) on the ops worker. An ephemeral a
	// second late is worthless, and with ephemeralOpsLimit it caps how long Broadcasts can hold up a
	// Commit queued behind them: (1 in flight + ephemeralOpsLimit queued) × 1s = 9s.
	broadcastCallTimeout = time.Second
	ephemeralOutLimit    = outQueue * 3 / 4       // ephemerals may fill up to here; the top reserves room for events
	relayRetryBase       = 200 * time.Millisecond // first owner re-resolve delay during failover (re-homes are usually quick)
	relayRetryCap        = 5 * time.Second        // backoff ceiling — bounds the sustained re-resolve rate per watcher
	pingInterval         = 30 * time.Second
	pingTimeout          = 10 * time.Second
)

// The outbound queue's split (see sendEvent): relayed Events and Ephemerals together hold at most
// streamOutLimit slots, so controlReserve slots always stay free for Joined, Nack, RoomStatus, Pong
// and Error frames. Ephemerals drop at ephemeralOutLimit, below streamOutLimit, so they drop first.
const (
	controlReserve = 8
	streamOutLimit = outQueue - controlReserve
)

// defaultClientIDSecret is a DEV-ONLY HMAC key for client_id derivation, used only when no secret
// is injected. Production must set a real cluster-wide secret via WithClientIDSecret — every
// gateway must share it so a reconnect to any gateway derives the same id. Its use is warned about
// once at startup so a forgotten injection is caught, not silently shipped.
var (
	defaultClientIDSecret = []byte("aether-dev-client-id-secret")
	devSecretWarnOnce     sync.Once
)

// Server is an http.Handler that upgrades requests to the Aether client WebSocket and serves the
// room protocol against owners resolved through the locator.
type Server struct {
	auth    Authenticator
	tokens  TokenVerifier // auth, if it can check the token of a Refresh; else nil
	authz   Authorizer    // per-room Join/Commit/Broadcast permission (default RoomScopeAuthorizer)
	clock   ExpiryClock
	origins []string // extra browser Origin patterns allowed to open a socket (same-origin always is)
	locator *OwnerLocator
	secret  []byte     // HMAC key for client_id derivation (cluster-wide)
	rng     jitterRand // source for the relay backoff jitter; injectable so DST can seed it
	obs     Observer   // optional metrics hooks
	// presence is the beat interval policy: the default advertised in Joined, and the range a
	// Presence broadcast may state (see presence.Intervals).
	presence presence.Intervals
	// revokeSpread is the time over which the connections of a revoked credential are closed.
	revokeSpread time.Duration
	// drainBoundReached, if set, runs in finishOps when the drain bound fires, before the ops
	// worker's calls are cancelled. Tests only, to make the cancel land last at that instant.
	drainBoundReached func()

	wildcardLog sampledLog // the "*"-without-admin refusal line, at most once per refusalLogEvery
}

// Observer receives gateway events for metrics. Every field is optional. Hooks run on the
// connection's own goroutines, so they must be cheap and must not block (a counter increment).
type Observer struct {
	// RoomStatus is called for every RoomStatus frame queued to a client: FROZEN when a relay loses
	// its owner feed, LIVE when it recovers.
	RoomStatus func(roomID string, status aetherv1.RoomStatus_Status)
	// SlowClient is called once per connection dropped because its outbound queue filled up.
	SlowClient func()
	// TokenRefresh is called for every Refresh: with why the new token was refused, or UNSPECIFIED if it
	// was accepted.
	TokenRefresh func(refusal aetherv1.RefreshRefusal)
	// Call is called for every one-off call: which backend asked ("" if it is not known to be one) and the
	// code of the answer, "OK" for a write that the room has.
	Call func(backend, code string)
}

// jitterRand is the randomness the relay backoff jitter draws from. Production uses the global
// math/rand/v2 pool (concurrent-safe); the DST harness injects a seeded, locked source so a chaos
// seed reproduces the relay's retry cadence (synctest fakes the clock but not rand — see
// 06-design-dst.md). Only Int64N is needed.
type jitterRand interface {
	Int64N(n int64) int64
}

// globalRand is the production jitterRand: the top-level math/rand/v2 functions, which are
// concurrent-safe (unlike a bare *rand.Rand shared across per-connection relays).
type globalRand struct{}

func (globalRand) Int64N(n int64) int64 { return rand.Int64N(n) }

// ServerOption configures a Server.
type ServerOption func(*Server)

// WithClientIDSecret sets the cluster-wide HMAC key used to derive client_ids. All gateways MUST
// share it so a client's id (and thus its dedup identity) is stable across reconnects to any
// gateway. Defaults to a dev-only key.
func WithClientIDSecret(secret []byte) ServerOption { return func(s *Server) { s.secret = secret } }

// WithAuthorizer replaces the default RoomScopeAuthorizer (rooms named by the credentials).
func WithAuthorizer(a Authorizer) ServerOption { return func(s *Server) { s.authz = a } }

// WithExpiryClock sets the time source that closes connections at credential expiry (default: the
// real clock). Tests inject a fake one.
func WithExpiryClock(c ExpiryClock) ServerOption { return func(s *Server) { s.clock = c } }

// WithRevokeSpread sets the time over which the connections of a revoked credential are closed
// (default DefaultRevokeSpread; 0 closes them at once).
func WithRevokeSpread(d time.Duration) ServerOption {
	return func(s *Server) { s.revokeSpread = max(0, d) }
}

// WithOriginPatterns allows browser pages served from other origins (e.g. "localhost:5173",
// "https://class.example.com") to open the WebSocket. Same-origin is always allowed; the patterns
// use coder/websocket's AcceptOptions.OriginPatterns syntax.
func WithOriginPatterns(patterns ...string) ServerOption {
	return func(s *Server) { s.origins = append(s.origins, patterns...) }
}

// WithRand injects the source for the relay backoff jitter. Defaults to the global math/rand/v2
// pool; DST passes a seeded source so relay retry timing is reproducible under a chaos seed.
func WithRand(r jitterRand) ServerOption { return func(s *Server) { s.rng = r } }

// WithObserver installs metrics hooks (see Observer).
func WithObserver(o Observer) ServerOption { return func(s *Server) { s.obs = o } }

// WithPresenceIntervals sets the Presence beat intervals: the default every Joined advertises
// (presence_interval_seconds) and the inclusive range a Presence broadcast may state. Default:
// presence.DefaultIntervals() (30 s, accepting 20–120 s). NewServer panics on intervals that fail
// presence.Intervals.Validate, so a binary should validate its settings first and fail with an error.
func WithPresenceIntervals(iv presence.Intervals) ServerOption {
	return func(s *Server) { s.presence = iv }
}

// NewServer returns a gateway WebSocket server: it authenticates handshakes with auth and routes
// room traffic to owners via locator.
func NewServer(auth Authenticator, locator *OwnerLocator, opts ...ServerOption) *Server {
	s := &Server{auth: auth, locator: locator, revokeSpread: DefaultRevokeSpread}
	for _, opt := range opts {
		opt(s)
	}
	if s.rng == nil {
		s.rng = globalRand{}
	}
	if s.authz == nil {
		s.authz = RoomScopeAuthorizer{}
	}
	if s.clock == nil {
		s.clock = realClock{}
	}
	if s.presence == (presence.Intervals{}) {
		s.presence = presence.DefaultIntervals()
	}
	if err := s.presence.Validate(); err != nil {
		panic("gateway: " + err.Error())
	}
	s.tokens, _ = auth.(TokenVerifier)
	if s.secret == nil {
		// Fail loud, not silent: a prod gateway that forgot WithClientIDSecret would otherwise
		// derive ids under a publicly-known key. (Once per process so tests don't spam.)
		devSecretWarnOnce.Do(func() {
			log.Println("gateway: WARNING using the DEV client_id secret; set WithClientIDSecret(<cluster secret>) in production")
		})
		s.secret = defaultClientIDSecret
	}
	return s
}

// ServeHTTP authenticates the handshake, upgrades to a WebSocket, and serves the connection.
//
// THE BINARY'S JOB: the connection runs until its client leaves or r.Context() is cancelled, and
// http.Server.Shutdown does NOT cancel that context, because the server stops tracking a connection
// once it is hijacked for the WebSocket. A drain (SIGTERM) must cancel it: give the http.Server a
// BaseContext that is cancelled on drain, or cancel each request's context itself, as aether-node's
// wsTracker does. Otherwise shutdown neither closes open sockets nor cuts short the bounded drain
// of frames a departed client had queued (see finishOps).
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	principal, err := s.auth.Authenticate(r.Context(), r)
	if err != nil {
		s.logWildcard("handshake", err)
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	ws, err := websocket.Accept(w, r, &websocket.AcceptOptions{OriginPatterns: s.origins})
	if err != nil {
		return // Accept already wrote the failure response
	}
	newConn(s, principal, newWSFrameConn(ws)).run(r.Context())
}

// logWildcard logs the one refusal of a token that is worth an operator's look: a correctly signed token
// that its issuer should never have minted. The others are attacker-driven and unbounded, so they are not
// logged. The sentinel's text is fixed: no token, sub or room reaches the log. A replayed token must not
// flood the log either, so this is at most one line per refusalLogEvery.
func (s *Server) logWildcard(what string, err error) {
	if errors.Is(err, ErrWildcardNotAdmin) {
		s.wildcardLog.event(s.clock.Now(), "gateway: "+what+" refused: "+ErrWildcardNotAdmin.Error())
	}
}

// newConn builds a connection over a frame transport. Production passes a wsFrameConn (from
// ServeHTTP); the DST harness passes an in-memory pipe.
func newConn(s *Server, principal Principal, ft frameConn) *conn {
	c := &conn{
		srv:     s,
		renewed: make(chan struct{}, 1),
		ft:      ft,
		out:     make(chan *aetherv1.ServerMessage, outQueue),
		slots:   make(chan struct{}, streamOutLimit),
		ops:     make(chan *aetherv1.ClientMessage, opsQueue),
		rooms:   map[string]context.CancelFunc{},
	}
	c.principal.Store(&principal)
	return c
}

// conn is one client WebSocket: a read loop decoding ClientMessage frames, an ops worker that
// serves room frames off the read loop, a single writer goroutine encoding ServerMessage frames (a
// WS permits only one concurrent writer), and a ping keepalive. The read loop, writer, ping
// keepalive and relays share a context that any one cancels on exit, so the whole connection tears
// down together instead of leaking a goroutine, the socket, or the TCP conn. The ops worker alone
// runs under its own context, so that it can finish what the client asked for before it left.
//
// The read loop only decodes and ENQUEUES room frames (answering Ping inline); the ops worker
// drains that queue and runs the handlers. This keeps the read loop draining the socket — so WS
// keepalive and the app Ping stay responsive — even while a handler blocks on a slow owner RPC.
// One worker preserves per-connection arrival order (a client's commits stay client_seq ordered).
type conn struct {
	srv       *Server
	away      atomic.Bool               // removed from a room, and about to be closed (sendAway)
	principal atomic.Pointer[Principal] // who(); the ops worker replaces it on a Refresh, for the same ID
	renewed   chan struct{}             // tells closeWithCredential that principal was replaced
	clientID  string                    // derived at Join (HMAC of principal+nonce); the dedup identity for commits
	ft        frameConn
	out       chan *aetherv1.ServerMessage
	slots     chan struct{}                // one token per relayed Event/Ephemeral in out (see sendEvent)
	ops       chan *aetherv1.ClientMessage // decoded room frames awaiting the worker (Ping excluded)
	cancel    context.CancelFunc

	wg    sync.WaitGroup                // writeLoop + pingLoop + opsLoop + per-room relays
	rooms map[string]context.CancelFunc // joined room -> its relay's cancel (ops-worker goroutine only)

	slowOnce   sync.Once // reports a slow-client disconnect to the observer once, not per dropped frame
	expireOnce sync.Once // the close for a credential that ended runs once (authz.go: endCredential)

	// drainUntil is when the drain after a hang-up ends (see finishOps). run writes it before it
	// closes readDone, and the ops worker reads it only after it has seen readDone closed.
	drainUntil time.Time
}

// who is behind this connection, by the token that counts now. What it points to never changes.
func (c *conn) who() *Principal { return c.principal.Load() }

func (c *conn) run(parent context.Context) {
	ctx, cancel := context.WithCancel(parent)
	c.cancel = cancel
	defer cancel()
	// The ops worker's owner calls run under opsCtx: a child of parent (the server's lifetime —
	// request context, node drain, shutdown), NOT of ctx. A failed write to the departed client, a
	// missed pong or its closed socket cancels ctx, and must not cancel a call the client already made.
	opsCtx, cancelOps := context.WithCancel(parent)
	defer cancelOps()
	readDone, opsDone := make(chan struct{}), make(chan struct{})

	// The writer and the ping keepalive cancel the shared context on exit: a wedged writer or a
	// missed pong then unblocks the read loop (and any send) rather than deadlocking it.
	c.wg.Add(3)
	go func() { defer c.wg.Done(); defer cancel(); c.writeLoop(ctx) }()
	go func() { defer c.wg.Done(); defer cancel(); c.pingLoop(ctx) }()
	go func() { defer c.wg.Done(); defer close(opsDone); c.opsLoop(opsCtx, ctx, readDone) }()
	if who := c.who(); c.srv.tokens != nil || !who.ExpiresAt.IsZero() || who.Revoked != nil {
		c.wg.Add(1)
		go func() { defer c.wg.Done(); c.closeWithCredential(ctx) }()
	}

	c.readLoop(ctx) // blocks until the client disconnects, errors, or the context is cancelled
	cancel()        // stop the writer, the pinger and every relay: nothing more can reach the client
	c.drainUntil = time.Now().Add(drainTimeout)
	close(readDone) // no frame will be queued again; the worker serves those that are, then exits
	c.finishOps(opsDone, cancelOps)
	c.wg.Wait() // every loop and relay has exited before we close the socket
	_ = c.ft.Close()
}

// drainTimeout bounds how long a connection whose client has gone keeps serving the room frames it
// had already queued (see finishOps). A healthy owner answers in milliseconds, so it only fires on a
// hung one. Cost: nothing in steady state; at most two goroutines per closed connection (run and
// the ops worker) for ≤1s, running owner calls the client had asked for anyway.
const drainTimeout = time.Second

// finishOps gives the ops worker at most drainTimeout to serve the frames the client queued before
// it left, then cancels whatever owner call is still running. A client's last actions are usually
// still queued, or in flight, when its socket closes: "Leave" sends a presence goodbye Broadcast and
// then closes; a tab closes right after a Commit. Cancelling at once lost them, so the person stayed
// in everyone's presence list until their entry expired. Each owner call keeps its own unary bound
// (WithOwnerCallTimeout) as well. Server shutdown cancels run's parent context, and with it opsCtx,
// so it ends the drain at once.
//
// The bound is a deadline, c.drainUntil, which the worker checks before it starts each frame
// (drainOver). The cancel below only ends the call in flight. On its own it bounded nothing:
// when an owner call's own deadline fell due at the same instant as this timer, and its goroutine
// ran first, the worker returned, found opsCtx still live, and started the next queued frame at the
// bound.
func (c *conn) finishOps(opsDone <-chan struct{}, cancelOps context.CancelFunc) {
	t := time.NewTimer(time.Until(c.drainUntil))
	defer t.Stop()
	select {
	case <-opsDone:
	case <-t.C:
		if c.srv.drainBoundReached != nil {
			c.srv.drainBoundReached()
		}
	}
	cancelOps()
}

// readLoop decodes inbound frames until the connection closes or the context is cancelled.
func (c *conn) readLoop(ctx context.Context) {
	for {
		data, err := c.ft.ReadFrame(ctx)
		if err != nil {
			if errors.Is(err, errNonBinaryFrame) {
				c.send(errorFrame("INVALID", "expected a binary protobuf frame"))
				continue
			}
			return // normal close, transport error, or ctx cancelled — tear down
		}
		if c.expiredAt(c.srv.clock.Now()) {
			c.expire() // read under an expired credential: never served (authz.go: expire)
			continue
		}
		var m aetherv1.ClientMessage
		if err := proto.Unmarshal(data, &m); err != nil {
			c.send(errorFrame("INVALID", "malformed ClientMessage"))
			continue
		}
		// Answer Ping INLINE so app-level keepalive stays responsive even while the worker is busy
		// on a slow owner RPC; hand every other frame to the worker so the read loop keeps draining
		// the socket (WS keepalive, slow-owner isolation).
		if ping := m.GetPing(); ping != nil {
			c.send(&aetherv1.ServerMessage{Body: &aetherv1.ServerMessage_Pong{Pong: &aetherv1.Pong{Id: ping.GetId()}}})
			continue
		}
		c.enqueue(&m)
	}
}

// enqueue hands a decoded room frame to the ops worker without blocking the read loop. The outcome
// under pressure depends on the tier:
//
//   - An ephemeral Broadcast is droppable (design §9: ephemerals are dropped first under load). It is
//     dropped once ephemeralOpsLimit frames are waiting, well before the queue is full: otherwise a
//     cursor stream against a frozen owner fills the whole queue, one 1s Broadcast at a time, and
//     the client's next Commit finds it full and is disconnected. So a cursor flood is dropped,
//     never fatal, and a Broadcast never reaches a full queue.
//   - A durable frame is not droppable. One that finds the queue full disconnects the client (it
//     resumes from lastSeq on reconnect), rather than blocking the read loop and starving WS
//     keepalive.
func (c *conn) enqueue(m *aetherv1.ClientMessage) {
	if _, ok := m.GetBody().(*aetherv1.ClientMessage_Broadcast); ok {
		if len(c.ops) >= ephemeralOpsLimit { // only this read loop sends, so the check holds
			return // drop the ephemeral broadcast
		}
	}
	select {
	case c.ops <- m:
	default:
		c.cancel() // a durable frame and a full queue (a Broadcast cannot get here: see above)
	}
}

// opsLoop serves room frames in arrival order, OFF the read loop, so a slow owner RPC (a Join
// snapshot, a Commit) can't stall frame reading. A single worker preserves per-connection order.
// Owner calls run under ctx (run's opsCtx); relays started by a Join run under live, the
// connection's context, which ends the moment the client is gone. Once readDone is closed it serves
// the frames already queued — the read loop is the only producer, so no new one can arrive — and
// returns.
func (c *conn) opsLoop(ctx, live context.Context, readDone <-chan struct{}) {
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case m := <-c.ops:
			// Checked here too: once readDone is closed, select may still pick this case.
			if c.drainOver(readDone) {
				return
			}
			c.dispatch(ctx, live, m)
		case <-readDone:
			select {
			case m := <-c.ops:
				if c.drainOver(readDone) {
					return // the drain bound has passed: what is still queued is abandoned
				}
				c.dispatch(ctx, live, m)
			default:
				return // queue empty: everything the client sent has been served
			}
		}
	}
}

// drainOver reports whether the client has gone and the drain bound (c.drainUntil) has passed, so
// the worker must start no more frames. Reading drainUntil is safe once readDone is closed: run
// writes it before the close.
func (c *conn) drainOver(readDone <-chan struct{}) bool {
	select {
	case <-readDone:
		return !time.Now().Before(c.drainUntil)
	default:
		return false
	}
}

// dispatch serves one room frame on the ops worker. Ping is handled inline on the read loop, so it
// does not appear here. The expiry check comes first, so the drain after a hang-up (opsLoop) can't
// serve a frame past the credential's grace either.
func (c *conn) dispatch(ctx, live context.Context, m *aetherv1.ClientMessage) {
	if c.pastExpiryGrace(c.srv.clock.Now()) {
		c.expire() // read before expiry, but queued past the grace: not served (authz.go: expire)
		return
	}
	if c.away.Load() {
		return // see sendAway
	}
	switch b := m.GetBody().(type) {
	case *aetherv1.ClientMessage_Join:
		c.handleJoin(ctx, live, b.Join)
	case *aetherv1.ClientMessage_Leave:
		c.handleLeave(b.Leave)
	case *aetherv1.ClientMessage_Commit:
		c.handleCommit(ctx, b.Commit)
	case *aetherv1.ClientMessage_Broadcast:
		c.handleBroadcast(ctx, b.Broadcast)
	case *aetherv1.ClientMessage_Refresh:
		c.handleRefresh(ctx, b.Refresh)
	default:
		c.send(errorFrame("INVALID", "empty or unknown frame"))
	}
}

// resumeCheckTimeout bounds how long a resuming Join waits to hear whether the room's log reaches the
// client's cursor.
const resumeCheckTimeout = time.Second

// handleJoin serves a Join: derive the client's stable id, resolve the room's owner, and start the
// paired event + ephemeral relays. from_seq selects the catch-up strategy:
//   - from_seq == 0 (fresh): fetch the snapshot and reply Joined carrying it; relay events after it.
//   - from_seq  > 0 (resume): the client already holds state up to its cursor, so SKIP the snapshot
//     and relay only the gap (events > from_seq) then live — the cheap reconnect path. The owner's
//     Subscribe replays the gap from the log, so it's correct even across a gateway change or
//     re-home. The owner is asked first whether the client can go on from its cursor and may be here (one
//     RPC, and one small read if the owner has the room open): if not, the room started over, and the client gets a snapshot like a fresh join.
//     (Once compaction exists, also for a from_seq below the log floor.)
//
// FROZEN/retry on no-owner lands with routing (G10). The relay runs under live, so it ends as soon
// as the client is gone; a Join served while the queue drains starts none.
func (c *conn) handleJoin(ctx, live context.Context, join *aetherv1.Join) {
	// Authorize first: a denied Join must not pin the connection's client_id, register the room (the
	// drained-Join path below) or reach the owner.
	if code := c.authorize(ctx, join.GetRoomId(), ActionJoin, nil); code != "" {
		c.send(errorFrame(code, "join not permitted"))
		return
	}
	if join.GetSessionNonce() == "" {
		// Without a nonce, all of a principal's sessions collapse onto one client_id and their
		// client_seq counters collide in the owner's dedup space — silently dropping commits. Make
		// the session-separation contract a server-enforced requirement, not a client courtesy.
		c.send(errorFrame("INVALID", "session_nonce required"))
		return
	}
	clientID := deriveClientID(c.srv.secret, c.who().ID, join.GetSessionNonce())
	// Pin the dedup identity on the FIRST Join. A later Join with a different nonce would shift
	// c.clientID mid-session, so a subsequent commit (even to an earlier room) would go out under a
	// different identity and a replay wouldn't dedup — breaking exactly-once. Reject the mismatch
	// rather than letting last-Join-win.
	if c.clientID == "" {
		c.clientID = clientID
	} else if clientID != c.clientID {
		c.send(errorFrame("INVALID", "session_nonce must match the connection's first Join"))
		return
	}

	room := join.GetRoomId()
	if live.Err() != nil {
		// The client is gone and this Join is being drained: nobody will read the Joined or the
		// relay's events, so do no owner work (no snapshot read, no stream, no placement). Register
		// the room all the same, so a Commit or Broadcast queued behind this Join is still served.
		if _, ok := c.rooms[room]; !ok {
			c.rooms[room] = func() {}
		}
		return
	}

	// fromSeq is the cursor the relay streams events after. A fresh join sets it from the snapshot; a
	// resume takes the client's own cursor and gets no snapshot, unless the owner says that the room
	// started over: then what the client holds is of a log that is gone.
	//
	// client_id is the HMAC-derived id above, never one from the frame: the mark GetSnapshot returns
	// tells the client which of its commits are durable, so it may only ever be the caller's own.
	fromSeq := join.GetFromSeq()
	checked := true  // that the client can go on from fromSeq
	var mark *uint64 // of the log that fromSeq is in
	ask := &aetherv1.GetSnapshotRequest{RoomId: room, ClientId: clientID, FromSeq: fromSeq, ParticipantId: c.who().ID}
	var snap *aetherv1.GetSnapshotResponse // nil: resume
	if fromSeq == 0 {
		// The snapshot fetch is what claims an unowned room: it goes to the placed node, whose
		// acquire takes the lease (withOwner re-resolves onto the winner if another gateway's
		// placement got there first).
		if err := c.srv.withOwner(ctx, room, rideOutGap, func(owner aetherv1connect.RoomServiceClient) error {
			resp, err := owner.GetSnapshot(ctx, connect.NewRequest(ask))
			if err == nil {
				snap, mark = resp.Msg, resp.Msg.LogMark
			}
			return err
		}); err != nil {
			if isRemoved(err) {
				c.send(removedFrame())
				return
			}
			msg := "could not fetch room snapshot"
			if isResolveError(err) {
				msg = "room has no reachable owner"
			}
			c.send(errorFrame("UNAVAILABLE", msg))
			return
		}
	} else {
		// An owner that does not answer in time must not hold up the Joined, nor the connection's other
		// rooms: the client keeps what it has for now, and the relay asks again before it streams anything.
		// Only a Join that has nowhere to go is refused, so that the client tries again instead of sitting on
		// a relay that cannot start. The answer needs the room's state, so an owner that does not have
		// it yet takes the room here and reads its log. If that takes too long the relay asks again.
		err := c.srv.withOwner(ctx, room, rideOutGap, func(owner aetherv1connect.RoomServiceClient) error {
			cctx, cancel := context.WithTimeout(ctx, resumeCheckTimeout)
			defer cancel()
			resp, err := owner.GetSnapshot(cctx, connect.NewRequest(ask))
			if err == nil {
				mark = resp.Msg.LogMark
				if hasStartedOver(resp.Msg, fromSeq) {
					snap = resp.Msg
				}
			}
			return err
		})
		if isRemoved(err) {
			c.send(removedFrame())
			return
		}
		if isResolveError(err) {
			c.send(errorFrame("UNAVAILABLE", "room has no reachable owner"))
			return
		}
		checked = err == nil
	}
	joined := &aetherv1.Joined{
		RoomId:                  room,
		ClientId:                clientID,
		PresenceIntervalSeconds: c.srv.presence.DefaultSeconds(),
		TokenExpiresInSeconds:   c.secondsLeft(),
	}
	if snap != nil {
		fromSeq = snap.GetRoomSeq()
		joined.Snapshot = &aetherv1.Snapshot{RoomSeq: fromSeq, State: snap.GetState()}
		// The relay streams only events after the snapshot, so a commit the snapshot already holds is
		// never acked by an Event; this mark is how the client learns it is durable.
		joined.LastClientSeq = snap.GetLastClientSeq()
	}
	joined.CurrentSeq = fromSeq
	c.send(&aetherv1.ServerMessage{Body: &aetherv1.ServerMessage_Joined{Joined: joined}})

	// Relay events strictly after fromSeq — no gap (Subscribe replays from the cursor), no dup
	// (fresh: snapshot is state ≤ fromSeq; resume: client already holds ≤ fromSeq). A re-Join
	// replaces the prior relay.
	if cancel, ok := c.rooms[room]; ok {
		cancel()
	}
	relayCtx, cancel := context.WithCancel(live)
	c.rooms[room] = cancel
	// One supervisor goroutine owns the room's live feed: it (re)subscribes the event stream and the
	// PAIRED ephemeral stream, and on an owner-side failure re-resolves the owner and re-subscribes
	// both from the cursor — signalling FROZEN→LIVE. A single Leave/re-Join cancels it.
	c.wg.Add(1)
	go func() { defer c.wg.Done(); c.relay(relayCtx, room, fromSeq, checked, mark) }()
}

// relay supervises a room's live feed with auto-recovery, until ctx is cancelled (client Leave or
// disconnect). Each iteration resolves the room's current owner and streams its events (and the
// paired ephemeral feed); when an owner-side failure ends the stream — owner death, a re-home to a
// node we can't yet see — it signals RoomStatus{FROZEN}, re-resolves the owner, and re-subscribes
// from the cursor (the last room_seq delivered), emitting RoomStatus{LIVE} once delivery resumes.
//
// Recovery is gap-free because the cursor drives the re-subscribe and the owner replays from the
// durable log; it works across an owner change because the room's events are the shared log, not
// gateway- or owner-local state. An old owner that is still alive after a re-home ends the stream
// itself (FAILED_PRECONDITION) as soon as it learns of it, within one renewal pass; until then its Tail
// keeps up through its log poll, and there is nothing to recover from. The ephemeral feed is re-subscribed as a unit with the event feed each attempt (it
// has no independent re-home signal — see roomruntime.TailEphemeral).
//
// If the room started over, the client has to join again, for a snapshot (sendBackToJoin). checked says
// that the Join could rule that out for fromSeq; if not, the owner is asked here before anything is
// streamed. Once the relay knows, it does not subscribe again: the new log may have reached the cursor by
// then, and an owner that has not seen the room start over would take it. mark is the owner's for the log
// that fromSeq is in, and goes with every Subscribe.
func (c *conn) relay(ctx context.Context, roomID string, fromSeq uint64, checked bool, mark *uint64) {
	cursor := fromSeq
	startedOver := false
	frozen := false
	// Exponential backoff with jitter on the re-resolve loop. A presenter re-home freezes ALL their
	// watchers at once; a fixed interval would make them hammer coord in lockstep (a DynamoDB read
	// each, later) at the worst moment. Backoff + jitter spreads the herd. A CONFIRMED subscribe
	// resets it, so a quick owner-death→recovery still retries fast — only a SUSTAINED no-owner, or
	// a node that keeps refusing the room, backs off.
	backoff := relayRetryBase
	rctx := ctx // after a stream ends, resolves carry a read mark (see current, STALENESS)
	for {
		if ctx.Err() != nil {
			return
		}
		owner, addr, err := c.srv.locator.OwnerOrPlace(rctx, roomID)
		if err != nil {
			// Nowhere to go right now — the directory is unreadable, or the room is unowned with no
			// node to place it on (an unowned room WITH a usable fleet view resolves to the placed
			// node, whose Subscribe claims it). Freeze and retry.
			c.freeze(ctx, roomID, &frozen)
			if !c.waitRetry(ctx, backoff) {
				return
			}
			backoff = nextBackoff(backoff)
			continue
		}

		confirmed, removed := false, false
		if !checked {
			resp, err := owner.GetSnapshot(ctx, connect.NewRequest(&aetherv1.GetSnapshotRequest{
				RoomId: roomID, FromSeq: cursor, ParticipantId: c.who().ID,
			}))
			checked, removed = err == nil, isRemoved(err)
			if checked {
				startedOver, mark = hasStartedOver(resp.Msg, cursor), resp.Msg.LogMark
			}
		}
		if checked && !startedOver {
			var why error
			cursor, confirmed, why = c.streamRoom(ctx, roomID, owner, cursor, mark, &frozen)
			startedOver, removed = outOfRange(why), isRemoved(why)
		}
		if ctx.Err() != nil {
			return // clean shutdown — client left
		}
		if removed {
			c.sendAway()
			return
		}
		if startedOver {
			c.freeze(ctx, roomID, &frozen) // what the client shows is no longer live
			if c.snapshotReady(ctx, roomID, owner, cursor) {
				c.sendBackToJoin()
				return
			}
		}
		// The stream ended for an owner-side reason: drop the stale owner so the next resolve re-dials,
		// and take its answer only from a directory read that started after the stream ended.
		c.srv.locator.Invalidate(addr)
		rctx = withReadsAfter(ctx, c.srv.locator.readMark())
		c.freeze(ctx, roomID, &frozen)
		if confirmed {
			backoff = relayRetryBase // the owner did serve us — a fresh death retries fast (re-homes are quick)
		}
		if !c.waitRetry(ctx, backoff) {
			return
		}
		backoff = nextBackoff(backoff)
	}
}

// streamRoom subscribes to one owner's event stream and the paired ephemeral stream, forwarding both
// to the client until the event stream ends or ctx is cancelled. It returns the highest room_seq
// delivered, so the supervisor can re-subscribe without a gap, and whether the owner CONFIRMED the
// subscription, so the supervisor resets its backoff only after a node actually served the room. why is
// what the owner ended the stream with: see outOfRange and isRemoved for the two that end the relay.
//
// LIVE waits for that confirmation — the owner's ready marker (requested with want_ready) or, from
// an owner too old to send one, the first Event — and never for Subscribe merely returning. A Connect
// server stream reports a refusal (FAILED_PRECONDITION not-owner, RESOURCE_EXHAUSTED draining) or a
// failed dial on the first Receive, so signalling LIVE on return made every refused attempt of a
// re-home flap FROZEN→LIVE→FROZEN, and the SDK re-sends its pending commits on each LIVE.
//
// The ephemeral relay is started FIRST, before owner.Subscribe: against an owner that sends no ready
// marker the Subscribe call blocks until the owner's first send, which for a quiet room never
// comes, so spawning the ephemeral relay after it would stall cursors/presence until the first
// commit. Starting it first lets ephemerals flow immediately on join.
func (c *conn) streamRoom(
	ctx context.Context, roomID string, owner aetherv1connect.RoomServiceClient, cursor uint64, mark *uint64, frozen *bool,
) (reached uint64, confirmed bool, why error) {
	// Pair the ephemeral relay to this attempt: re-subscribed with the event stream, torn down with it.
	attemptCtx, attemptCancel := context.WithCancel(ctx)
	defer attemptCancel()
	// The ephemeral relay retries on its own goroutine, so it jitters from its own source, seeded
	// here on the relay goroutine: its draws then never interleave with this relay's, and a seeded
	// DST run replays the same retry cadence (invariant 7). If the owner refuses its stream, it ends
	// this whole attempt (attemptCancel) so the supervisor re-resolves both streams.
	jitter := newAttemptJitter(c.srv.rng)
	c.wg.Add(1)
	go func() { defer c.wg.Done(); c.ephemeralRelay(attemptCtx, roomID, owner, jitter, attemptCancel) }()

	stream, err := owner.Subscribe(attemptCtx, connect.NewRequest(&aetherv1.SubscribeRequest{
		RoomId: roomID, FromSeq: cursor, WantReady: true, ParticipantId: c.who().ID, LogMark: mark,
	}))
	if err != nil {
		return cursor, false, err
	}
	defer func() { _ = stream.Close() }()

	for stream.Receive() {
		msg := stream.Msg()
		ev := msg.GetEvent()
		if !confirmed && (msg.GetReady() || ev != nil) {
			confirmed = true
			if *frozen {
				c.signalRoomStatus(ctx, roomID, aetherv1.RoomStatus_STATUS_LIVE)
				*frozen = false
			}
		}
		if ev == nil {
			continue // the ready marker: a confirmation, not an event — forward nothing, keep the cursor
		}
		if c.removes(ev) {
			// Not passed on before the owner has answered. If it cannot, the cursor stays before the event.
			if _, err := owner.GetSnapshot(ctx, c.admission(roomID, ev)); err != nil {
				return cursor, confirmed, err
			}
		}
		if !c.sendEvent(ctx, &aetherv1.ServerMessage{Body: &aetherv1.ServerMessage_Event{Event: ev}}) {
			break // not queued: the relay is ending or the connection was cut; the cursor stays before it
		}
		cursor = ev.GetRoomSeq()
	}
	return cursor, confirmed, stream.Err()
}

// hasStartedOver reads the owner's answer to a client that wants to go on from cursor: the room started
// over, and the client needs the snapshot that came with it. An older owner only has its room_seq to say so.
func hasStartedOver(resp *aetherv1.GetSnapshotResponse, cursor uint64) bool {
	return resp.GetStartedOver() || resp.GetRoomSeq() < cursor
}

// outOfRange reports whether the owner itself said that a cursor means nothing in the room's log.
func outOfRange(err error) bool {
	return connect.IsWireError(err) && connect.CodeOf(err) == connect.CodeOutOfRange
}

// snapshotReady has the owner make the snapshot that the client is about to be sent back for, with the
// ordinary time limit of an owner call. The client's next Join waits only resumeCheckTimeout for it. An
// owner that needs longer would have it come back without one, be refused, and be sent back again, about
// once a second, each time throwing away what the owner had read so far. If the owner cannot make it now,
// the room freezes and is tried again like after any other failure.
func (c *conn) snapshotReady(
	ctx context.Context, roomID string, owner aetherv1connect.RoomServiceClient, cursor uint64,
) bool {
	_, err := owner.GetSnapshot(ctx, connect.NewRequest(&aetherv1.GetSnapshotRequest{
		RoomId: roomID, FromSeq: cursor, ParticipantId: c.who().ID,
	}))
	return err == nil || isRemoved(err) // the Join says so
}

// sendBackToJoin drops the connection because a room on it started over: what the client holds of that
// room is of a log that is gone. A client takes a snapshot only as the answer to a Join of its own, so
// there is no way to hand it one here. It reconnects, joins with its cursor, and handleJoin answers
// with the snapshot. The other rooms on the connection resume. (Close first, then cancel: see expire.)
func (c *conn) sendBackToJoin() {
	if sc, ok := c.ft.(statusCloser); ok {
		_ = sc.closeWithStatus(websocket.StatusServiceRestart, "a room started over: join again")
	}
	c.cancel()
}

// ephemeralRelay streams a room's live ephemerals from its owner to the client WS until the relay
// ctx is cancelled. Paired with the event relay (started together at Join, torn down with that
// attempt). It does NOT signal FROZEN: the ephemeral tier gives no independent re-home signal (on
// re-home it just goes silent), so the event relay is what detects a re-home and re-subscribes both
// (G10). Frames go via sendEphemeral, which drops under outbound-queue pressure rather than
// disconnecting — so a cursor flood can't starve committed events on the shared socket (design §9).
//
// Its stream is its own connection, though, and can drop while the event stream stays up (a FIN or
// RST between messages, an idle-timeout on a middlebox). So after a TRANSPORT drop it re-subscribes
// on its own, on the relay's backoff schedule (jittered from the attempt's own source), for as long
// as its attempt lives: ending for good would leave cursors and presence dark until the EVENT
// stream next failed, which in a healthy class is never. Whatever was broadcast in the gap is lost,
// as ephemerals are by design; nothing durable rides this stream.
//
// A REFUSAL is different: the owner itself answering FAILED_PRECONDITION (not the owner) or
// RESOURCE_EXHAUSTED (draining, at capacity) means re-dialing it can never succeed. The event stream
// need not end with it: a draining node refuses without asking the store who owns the room, and goes
// on serving the event stream from the shared log. The attempt would then never end, and the cursors
// would stay dark for the rest of the class. So a refusal calls endAttempt and returns; the
// supervisor then re-resolves the owner and re-subscribes both streams.
//
// The backoff resets only after a message is RECEIVED, never when SubscribeEphemeral returns: a
// Connect server stream returns before the owner has answered at all. So a quiet room, whose
// ephemeral stream carries nothing (there is no ready marker on this stream), keeps its grown
// backoff across drops, up to the 5 s cap.
func (c *conn) ephemeralRelay(
	ctx context.Context, roomID string, owner aetherv1connect.RoomServiceClient, jitter jitterRand,
	endAttempt context.CancelFunc,
) {
	backoff := relayRetryBase
	for {
		stream, err := owner.SubscribeEphemeral(ctx, connect.NewRequest(&aetherv1.SubscribeEphemeralRequest{
			RoomId: roomID,
		}))
		if err == nil {
			for stream.Receive() {
				backoff = relayRetryBase // it served: a later drop retries fast
				c.sendEphemeral(&aetherv1.ServerMessage{Body: &aetherv1.ServerMessage_Ephemeral{Ephemeral: stream.Msg().GetEphemeral()}})
			}
			err = stream.Err()
			_ = stream.Close()
		}
		if refusedByOwner(err) {
			endAttempt() // this node no longer serves the room: re-resolve both streams
			return
		}
		if !sleepJittered(ctx, backoff, jitter) {
			return // attempt over (event stream ended, Leave, disconnect)
		}
		backoff = nextBackoff(backoff)
	}
}

// refusedByOwner reports whether err is the owner itself declining the room — not the owner
// (FAILED_PRECONDITION) or draining / at capacity (RESOURCE_EXHAUSTED) — as opposed to a transport
// drop, which connect-go reports with whatever code the cut produced and never as a wire error.
func refusedByOwner(err error) bool {
	if !connect.IsWireError(err) {
		return false
	}
	code := connect.CodeOf(err)
	return code == connect.CodeFailedPrecondition || code == connect.CodeResourceExhausted
}

// newAttemptJitter returns a relay attempt's own jitter source, seeded with one draw from r. The
// draw yields 63 bits (Int64N's range), plenty for spreading retries.
func newAttemptJitter(r jitterRand) *rand.Rand {
	return rand.New(rand.NewPCG(uint64(r.Int64N(math.MaxInt64)), 0))
}

// signalRoomStatus reports a room's live-feed status (LIVE | FROZEN) to the client, unless the relay
// ctx is already cancelled — a clean client Leave/disconnect, which needs no signal.
func (c *conn) signalRoomStatus(ctx context.Context, roomID string, status aetherv1.RoomStatus_Status) {
	if ctx.Err() != nil {
		return
	}
	c.send(&aetherv1.ServerMessage{Body: &aetherv1.ServerMessage_RoomStatus{RoomStatus: &aetherv1.RoomStatus{
		RoomId: roomID,
		Status: status,
	}}})
	if h := c.srv.obs.RoomStatus; h != nil {
		h(roomID, status)
	}
}

// freeze emits RoomStatus{FROZEN} once on the live→frozen transition (idempotent while frozen, so a
// flapping owner doesn't spam the client).
func (c *conn) freeze(ctx context.Context, roomID string, frozen *bool) {
	if *frozen {
		return
	}
	c.signalRoomStatus(ctx, roomID, aetherv1.RoomStatus_STATUS_FROZEN)
	*frozen = true
}

// waitRetry sleeps one relay retry interval, returning false if ctx is cancelled meanwhile (so the
// relay stops promptly on disconnect instead of waiting out the backoff).
//
// The first retry after a failure (d at relayRetryBase) is fully jittered, within [0, d]. A failover
// frees every watcher of the room in the same instant, and each of their re-resolves and
// re-Subscribes (whose Tail starts with a log read on the new owner) then lands anywhere in the
// window rather than all in its second half: the peak rate halves at no cost in mean delay (100 ms
// either way at the 200 ms base). Later retries keep half jitter, within [d/2, d], so a sustained
// outage still backs off at the doubling pace.
func (c *conn) waitRetry(ctx context.Context, d time.Duration) bool {
	lo := d / 2
	if d <= relayRetryBase {
		lo = 0
	}
	return sleepFor(ctx, lo+time.Duration(c.srv.rng.Int64N(int64(d-lo)+1)))
}

// sleepJittered sleeps within [d/2, d] (half jitter), the jitter drawn from r, returning false if
// ctx is cancelled first. The ephemeral relay's re-dial and the Join ride-out use it; the event
// relay's first retry is fully jittered instead (waitRetry).
func sleepJittered(ctx context.Context, d time.Duration, r jitterRand) bool {
	return sleepFor(ctx, d/2+time.Duration(r.Int64N(int64(d/2)+1)))
}

// sleepFor waits d, returning false if ctx is cancelled first.
func sleepFor(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// nextBackoff doubles d up to the cap — the growth of the re-resolve interval under a sustained
// no-owner condition.
func nextBackoff(d time.Duration) time.Duration {
	if d >= relayRetryCap {
		return relayRetryCap
	}
	if next := d * 2; next < relayRetryCap {
		return next
	}
	return relayRetryCap
}

// handleLeave stops the live relay for a room — the client no longer wants its events.
func (c *conn) handleLeave(leave *aetherv1.Leave) {
	if cancel, ok := c.rooms[leave.GetRoomId()]; ok {
		cancel()
		delete(c.rooms, leave.GetRoomId())
	}
}

// handleCommit forwards a durable commit to the room's owner. The committed Event returns to the
// client via its relay (fan-out is the ack), so success is silent here — only a rejection or a
// failure produces a frame. A commit to a room the client hasn't joined is refused NOT_JOINED.
func (c *conn) handleCommit(ctx context.Context, commit *aetherv1.Commit) {
	room := commit.GetRoomId()
	if code := c.authorize(ctx, room, ActionCommit, commit.GetBody()); code != "" {
		c.send(nackFrame(room, commit.GetClientSeq(), nackReasonFor(code)))
		return
	}
	if _, joined := c.rooms[room]; !joined {
		c.send(nackFrame(room, commit.GetClientSeq(), aetherv1.NackReason_NACK_REASON_NOT_JOINED))
		return
	}

	// On no-owner / transport failure, Nack the SPECIFIC commit (by client_seq) with a transient
	// UNAVAILABLE reason — not an uncorrelated Error — so the SDK can tell a re-home blip apart from a
	// permanent rejection and buffer + resubmit this commit when the room's relay signals LIVE again.
	// The write-side mirror of the relay's read-side FROZEN/LIVE recovery.
	var resp *connect.Response[aetherv1.CommitResponse]
	if err := c.srv.withOwner(ctx, room, failFast, func(owner aetherv1connect.RoomServiceClient) (err error) {
		resp, err = owner.Commit(ctx, connect.NewRequest(&aetherv1.CommitRequest{
			RoomId:        room,
			ClientId:      c.clientID,
			ClientSeq:     commit.GetClientSeq(),
			Body:          commit.GetBody(),
			ParticipantId: c.who().ID,
		}))
		return err
	}); err != nil {
		c.send(nackFrame(room, commit.GetClientSeq(), aetherv1.NackReason_NACK_REASON_UNAVAILABLE))
		return
	}
	if nack := resp.Msg.GetNack(); nack != nil {
		c.send(&aetherv1.ServerMessage{Body: &aetherv1.ServerMessage_Nack{Nack: nack}})
	}
	// committed / duplicate: the Event reaches the client via its relay; nothing to send here.
}

// handleBroadcast forwards an ephemeral broadcast to the room's owner. Best-effort: there is no ack
// and no Nack tier, so a transient failure just drops the ephemeral (no disconnect over lossy data).
// A broadcast to a room the client hasn't joined is a usage error and gets an Error frame. The
// committed Event is fanned to subscribers by the owner; this connection sees it via its own
// ephemeral relay (set up at Join), like any other subscriber.
func (c *conn) handleBroadcast(ctx context.Context, b *aetherv1.Broadcast) {
	room := b.GetRoomId()
	// A Presence beat stating an interval outside the configured range is refused INVALID (client_seq
	// 0: a broadcast has none). The check is here, not in the Authorizer, because an Authorizer can
	// only allow or deny, and a deny is answered PERMISSION_DENIED: a client must be able to tell
	// "you may not" from "this frame is malformed". It runs before the Authorizer, so a malformed frame
	// costs no authorization work (which may do I/O). 0 means not stated and is always accepted, and
	// a leave is never refused for its interval: losing it would keep the person listed until expiry.
	if p := b.GetBody().GetPresence(); p != nil && !p.GetLeaving() && !c.srv.presence.Accepts(p.GetIntervalSeconds()) {
		c.send(nackFrame(room, 0, aetherv1.NackReason_NACK_REASON_INVALID))
		return
	}
	if code := c.authorize(ctx, room, ActionBroadcast, b.GetBody()); code != "" {
		if code == codePermissionDenied { // client_seq 0: a broadcast has none
			c.send(nackFrame(room, 0, aetherv1.NackReason_NACK_REASON_PERMISSION_DENIED))
		} // a transient authorization failure just drops the ephemeral (best-effort tier)
		return
	}
	if _, joined := c.rooms[room]; !joined {
		c.send(errorFrame("INVALID", "broadcast to a room the client has not joined"))
		return
	}

	// Shorter than the owner-call bound, and applied even when that bound is disabled: see
	// broadcastCallTimeout. The earlier of the two deadlines wins. It covers the resolve below too.
	ctx, cancel := context.WithTimeout(ctx, broadcastCallTimeout)
	defer cancel()
	// Owner, never OwnerOrPlace: the lossy tier must not drive durable-tier work (invariant 6), and
	// the cheapest frame in the protocol to send must not be the one that creates rooms and writes to
	// coord (07-design-placement §3.2). A broadcast to an unowned room is dropped, as before; the
	// sender's relay is what places the room. Lookup only, too: a directory that itself places on a
	// miss must not either (aether-node had one, localPlacement, until it adopted WithPlacement).
	owner, addr, err := c.srv.locator.Owner(withLookupOnly(ctx), room)
	if err != nil {
		return // no reachable owner — drop the ephemeral (best-effort)
	}
	if _, err := owner.Broadcast(ctx, connect.NewRequest(&aetherv1.BroadcastRequest{
		RoomId:         room,
		OriginClientId: c.clientID,
		Body:           b.GetBody(),
		ParticipantId:  c.who().ID,
	})); isRemoved(err) {
		c.send(nackFrame(room, 0, aetherv1.NackReason_NACK_REASON_PERMISSION_DENIED)) // the relay closes the connection
	} else if err != nil {
		c.srv.locator.Invalidate(addr) // stale owner — drop the ephemeral, re-resolve next time
	}
}

// writeLoop is the sole writer: it drains the outbound queue to the socket.
func (c *conn) writeLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case m := <-c.out:
			if m.GetEvent() != nil || m.GetEphemeral() != nil {
				c.releaseSlot()
			}
			data, err := proto.Marshal(m)
			if err != nil {
				continue // a ServerMessage we built ourselves shouldn't fail to marshal
			}
			wctx, cancel := context.WithTimeout(ctx, writeTimeout)
			err = c.ft.WriteFrame(wctx, data)
			cancel()
			if err != nil {
				return // socket wedged/closed — run()'s deferred cancel tears the conn down
			}
		}
	}
}

// pingLoop sends periodic WS pings and tears the connection down if a pong doesn't return in time
// — detecting a silently-dead (half-open) client that Read alone would never notice.
func (c *conn) pingLoop(ctx context.Context) {
	t := time.NewTicker(pingInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			pctx, cancel := context.WithTimeout(ctx, pingTimeout)
			err := c.ft.Ping(pctx)
			cancel()
			if err != nil {
				return // no pong in time (or shutting down) — exit; run()'s cancel tears down
			}
		}
	}
}

// send enqueues a frame for the writer. A full queue means the client isn't draining, so we
// disconnect it (per design §9) — it recovers by reconnecting and resuming from lastSeq — rather
// than blocking the read loop forever.
func (c *conn) send(m *aetherv1.ServerMessage) {
	select {
	case c.out <- m:
	default:
		if c.srv != nil && c.srv.obs.SlowClient != nil {
			c.slowOnce.Do(c.srv.obs.SlowClient)
		}
		c.cancel()
	}
}

// sendEvent enqueues a relayed durable Event, WAITING for one of the streamOutLimit stream slots
// instead of disconnecting on a full queue. It is the relay's only enqueue path, and it is what
// paces a resumed client's catch-up to the client's own socket. It reports whether the event was
// queued; false means the relay is ending (ctx done) or the connection was just cut, and the caller
// must not advance its cursor past this event.
//
// Disconnecting here (send's policy) made a slow client's catch-up a loop: a resume makes the relay
// stream the backlog at memory speed, the queue fills long before the socket drains it, the client
// is cut, and it resumes from the same cursor, so the owner re-reads the whole remaining backlog
// from the log. Each round got only as far as the socket buffer, which for a slow link is short of
// the backlog; with no buffer it never progressed at all (TestSlowClientResumeCatchesUp).
//
// Waiting parks only this subscriber. While the relay waits it stops reading the owner stream, so
// the backpressure goes back over that stream's own connection (HTTP/1.1 today: TCP flow control on
// a connection the stream has to itself) and parks only THIS subscriber's Tail send. Tail sends
// outside the runtime lock and its fan-out wake is a coalescing one-slot channel, so neither
// commits nor other subscribers stall.
//
// LEASE COUPLING: where Tail renews the room's lease from the goroutine that sends (tail.go before
// #101), a parked send also parks the renewal, and a room with no writers loses its lease one TTL
// into a slow catch-up: late joiners get UNAVAILABLE and the paced client's own commits are Nacked.
// #101 moves renewal into a per-room loop that no subscriber can stall; this pacing needs it
// (TestLeaseHeldDuringPacedCatchUp).
//
// FORWARD CAVEATS. (1) Once a SHARED Tail reader serves every subscriber of a room on a node (cost
// model: one log read per room instead of per subscriber), a slow subscriber must never stall that
// shared reader. It has to be detached from the shared feed and fall back to its own catch-up read
// from the log, or this backpressure would freeze the whole room's delivery on that node. (2) Over
// h2c, streams share one owner connection: each paced stream buffers up to its 4 MiB stream window,
// and about 256 paced streams fill the 1 GiB connection window and stall every stream on that
// connection. Moving the owner transport to h2c needs a bound on paced streams per connection.
//
// A client that stops draining altogether is still cut: the writer gives up after writeTimeout on a
// single frame and the ping loop after pingTimeout, and either tears the connection down, which
// cancels ctx and releases this wait. The controlReserve slots above streamOutLimit keep room for a
// connection's control frames (Joined, Nack, RoomStatus, Pong, Error) beside waiting relays. The
// reserve is per connection, not per room: a client that resumes more rooms at once than the
// reserve holds can be cut by its own Joined frames while the relays wait. The SDK opens one
// transport per Room, so it never does.
func (c *conn) sendEvent(ctx context.Context, m *aetherv1.ServerMessage) bool {
	if ctx.Err() != nil {
		return false // checked first: with a slot also free, the select below would pick at random
	}
	select {
	case c.slots <- struct{}{}:
	case <-ctx.Done():
		return false // the relay is ending (Leave, disconnect); it re-subscribes from its cursor if it lives on
	}
	select {
	case c.out <- m:
		return true
	default:
		// Only control frames past the reserve can fill the queue under a held slot: a client that
		// is not reading at all. Same verdict as send.
		c.releaseSlot()
		c.cancel()
		return false
	}
}

// releaseSlot returns a stream slot when the writer takes a relayed frame off the queue. It never
// blocks, so a frame that skipped acquiring one cannot wedge the writer.
func (c *conn) releaseSlot() {
	select {
	case <-c.slots:
	default:
	}
}

// sendEphemeral enqueues an ephemeral frame but DROPS it under outbound-queue pressure instead of
// disconnecting (unlike send). Per design §9 ephemerals are dropped first under load, so a cursor
// flood can neither starve committed events on the shared queue nor trip the slow-client disconnect.
// An ephemeral takes a stream slot like an Event (never waiting for one), so the two together can
// never eat into the controlReserve; it drops at ephemeralOutLimit, before Events start to wait.
func (c *conn) sendEphemeral(m *aetherv1.ServerMessage) {
	if len(c.out) >= ephemeralOutLimit {
		return // reserve the top of the queue for events; drop the ephemeral (lossy by design)
	}
	select {
	case c.slots <- struct{}{}:
	default:
		return // every stream slot is taken — drop
	}
	select {
	case c.out <- m:
	default: // racing fill — drop, never disconnect on an ephemeral
		c.releaseSlot()
	}
}

func errorFrame(code, msg string) *aetherv1.ServerMessage {
	return &aetherv1.ServerMessage{
		Body: &aetherv1.ServerMessage_Error{Error: &aetherv1.Error{Code: code, Message: msg}},
	}
}

func nackFrame(roomID string, clientSeq uint64, reason aetherv1.NackReason) *aetherv1.ServerMessage {
	return &aetherv1.ServerMessage{Body: &aetherv1.ServerMessage_Nack{Nack: &aetherv1.Nack{
		RoomId: roomID, ClientSeq: clientSeq, Reason: reason,
	}}}
}
