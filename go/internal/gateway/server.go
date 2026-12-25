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
	"math/rand/v2"
	"net/http"
	"sync"
	"time"

	"connectrpc.com/connect"
	"github.com/coder/websocket"
	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/gen/aether/v1/aetherv1connect"
)

const (
	maxFrameBytes     = 1 << 20 // per-frame read cap (1 MiB)
	writeTimeout      = 10 * time.Second
	outQueue          = 64                     // buffered outbound frames per connection
	opsQueue          = 64                     // buffered inbound room frames awaiting the ops worker
	ephemeralOutLimit = outQueue * 3 / 4       // ephemerals may fill up to here; the top reserves room for events
	relayRetryBase    = 200 * time.Millisecond // first owner re-resolve delay during failover (re-homes are usually quick)
	relayRetryCap     = 5 * time.Second        // backoff ceiling — bounds the sustained re-resolve rate per watcher
	pingInterval      = 30 * time.Second
	pingTimeout       = 10 * time.Second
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
	locator *OwnerLocator
	secret  []byte     // HMAC key for client_id derivation (cluster-wide)
	rng     jitterRand // source for the relay backoff jitter; injectable so DST can seed it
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

// WithRand injects the source for the relay backoff jitter. Defaults to the global math/rand/v2
// pool; DST passes a seeded source so relay retry timing is reproducible under a chaos seed.
func WithRand(r jitterRand) ServerOption { return func(s *Server) { s.rng = r } }

// NewServer returns a gateway WebSocket server: it authenticates handshakes with auth and routes
// room traffic to owners via locator.
func NewServer(auth Authenticator, locator *OwnerLocator, opts ...ServerOption) *Server {
	s := &Server{auth: auth, locator: locator}
	for _, opt := range opts {
		opt(s)
	}
	if s.rng == nil {
		s.rng = globalRand{}
	}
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
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	principal, err := s.auth.Authenticate(r.Context(), r)
	if err != nil {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	ws, err := websocket.Accept(w, r, nil)
	if err != nil {
		return // Accept already wrote the failure response
	}
	newConn(s, principal, newWSFrameConn(ws)).run(r.Context())
}

// newConn builds a connection over a frame transport. Production passes a wsFrameConn (from
// ServeHTTP); the DST harness passes an in-memory pipe.
func newConn(s *Server, principal Principal, ft frameConn) *conn {
	return &conn{
		srv:       s,
		principal: principal,
		ft:        ft,
		out:       make(chan *aetherv1.ServerMessage, outQueue),
		slots:     make(chan struct{}, streamOutLimit),
		ops:       make(chan *aetherv1.ClientMessage, opsQueue),
		rooms:     map[string]context.CancelFunc{},
	}
}

// conn is one client WebSocket: a read loop decoding ClientMessage frames, an ops worker that
// serves room frames off the read loop, a single writer goroutine encoding ServerMessage frames (a
// WS permits only one concurrent writer), and a ping keepalive. All share a context that any one
// cancels on exit, so the whole connection tears down together instead of leaking a goroutine, the
// socket, or the TCP conn.
//
// The read loop only decodes and ENQUEUES room frames (answering Ping inline); the ops worker
// drains that queue and runs the handlers. This keeps the read loop draining the socket — so WS
// keepalive and the app Ping stay responsive — even while a handler blocks on a slow owner RPC.
// One worker preserves per-connection arrival order (a client's commits stay client_seq ordered).
type conn struct {
	srv       *Server
	principal Principal
	clientID  string // derived at Join (HMAC of principal+nonce); the dedup identity for commits
	ft        frameConn
	out       chan *aetherv1.ServerMessage
	slots     chan struct{}                // one token per relayed Event/Ephemeral in out (see sendEvent)
	ops       chan *aetherv1.ClientMessage // decoded room frames awaiting the worker (Ping excluded)
	cancel    context.CancelFunc

	wg    sync.WaitGroup                // writeLoop + pingLoop + opsLoop + per-room relays
	rooms map[string]context.CancelFunc // joined room -> its relay's cancel (ops-worker goroutine only)
}

func (c *conn) run(ctx context.Context) {
	ctx, cancel := context.WithCancel(ctx)
	c.cancel = cancel
	defer cancel()

	// The background loops cancel the shared context on exit: a wedged writer or a missed pong then
	// unblocks the read loop (and any send) rather than deadlocking it. The ops worker only exits on
	// cancellation, so its cancel is a no-op — included for symmetry.
	c.wg.Add(3)
	go func() { defer c.wg.Done(); defer cancel(); c.writeLoop(ctx) }()
	go func() { defer c.wg.Done(); defer cancel(); c.pingLoop(ctx) }()
	go func() { defer c.wg.Done(); defer cancel(); c.opsLoop(ctx) }()

	c.readLoop(ctx) // blocks until the client disconnects, errors, or the context is cancelled
	cancel()        // stop the loops and every per-room relay (their ctxs descend from this one)
	c.wg.Wait()     // writeLoop + pingLoop + relays all drained before we close the socket
	_ = c.ft.Close()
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

// enqueue hands a decoded room frame to the ops worker without blocking the read loop. On a full
// queue the outcome depends on the tier: an ephemeral Broadcast is droppable (design §9 — ephemerals
// are dropped first under load), so a cursor flood is dropped, not fatal; a durable frame is not
// droppable, so an over-producing client is disconnected (it resumes from lastSeq on reconnect)
// rather than blocking the read loop and starving WS keepalive.
func (c *conn) enqueue(m *aetherv1.ClientMessage) {
	select {
	case c.ops <- m:
		return
	default:
	}
	if _, ok := m.GetBody().(*aetherv1.ClientMessage_Broadcast); ok {
		return // drop the ephemeral broadcast
	}
	c.cancel()
}

// opsLoop serves room frames in arrival order, OFF the read loop, so a slow owner RPC (a Join
// snapshot, a Commit) can't stall frame reading. A single worker preserves per-connection order.
func (c *conn) opsLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case m := <-c.ops:
			c.dispatch(ctx, m)
		}
	}
}

// dispatch serves one room frame on the ops worker. Ping is handled inline on the read loop, so it
// does not appear here. The ephemeral Broadcast tier is UNIMPLEMENTED until its gateway PR (G8c).
func (c *conn) dispatch(ctx context.Context, m *aetherv1.ClientMessage) {
	switch b := m.GetBody().(type) {
	case *aetherv1.ClientMessage_Join:
		c.handleJoin(ctx, b.Join)
	case *aetherv1.ClientMessage_Leave:
		c.handleLeave(b.Leave)
	case *aetherv1.ClientMessage_Commit:
		c.handleCommit(ctx, b.Commit)
	case *aetherv1.ClientMessage_Broadcast:
		c.handleBroadcast(ctx, b.Broadcast)
	default:
		c.send(errorFrame("INVALID", "empty or unknown frame"))
	}
}

// handleJoin serves a Join: derive the client's stable id, resolve the room's owner, and start the
// paired event + ephemeral relays. from_seq selects the catch-up strategy:
//   - from_seq == 0 (fresh): fetch the snapshot and reply Joined carrying it; relay events after it.
//   - from_seq  > 0 (resume): the client already holds state up to its cursor, so SKIP the snapshot
//     and relay only the gap (events > from_seq) then live — the cheap reconnect path. The owner's
//     Subscribe replays the gap from the log, so it's correct even across a gateway change or
//     re-home. (A from_seq below the log floor will deep-resume via snapshot once compaction exists;
//     no floor today, so every cursor is replayable — see ownerrpc Subscribe's OUT_OF_RANGE TODO.
//     That snapshot reply must carry Joined.last_client_seq exactly as the fresh path does.)
//
// FROZEN/retry on no-owner lands with routing (G10).
func (c *conn) handleJoin(ctx context.Context, join *aetherv1.Join) {
	if join.GetSessionNonce() == "" {
		// Without a nonce, all of a principal's sessions collapse onto one client_id and their
		// client_seq counters collide in the owner's dedup space — silently dropping commits. Make
		// the session-separation contract a server-enforced requirement, not a client courtesy.
		c.send(errorFrame("INVALID", "session_nonce required"))
		return
	}
	clientID := deriveClientID(c.srv.secret, c.principal.ID, join.GetSessionNonce())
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
	owner, _, err := c.srv.locator.Owner(ctx, room)
	if err != nil {
		c.send(errorFrame("UNAVAILABLE", "room has no reachable owner"))
		return
	}

	// fromSeq is the cursor the relay streams events after. Fresh join sets it from the snapshot;
	// resume takes the client's supplied cursor and skips the snapshot entirely.
	fromSeq := join.GetFromSeq()
	if fromSeq == 0 {
		// client_id is the HMAC-derived id above, never one from the frame: the mark it returns
		// tells the client which of its commits are durable, so it may only ever be the caller's own.
		resp, err := owner.GetSnapshot(ctx, connect.NewRequest(&aetherv1.GetSnapshotRequest{
			RoomId: room, ClientId: clientID,
		}))
		if err != nil {
			c.send(errorFrame("UNAVAILABLE", "could not fetch room snapshot"))
			return
		}
		fromSeq = resp.Msg.GetRoomSeq()
		c.send(&aetherv1.ServerMessage{Body: &aetherv1.ServerMessage_Joined{Joined: &aetherv1.Joined{
			RoomId:     room,
			ClientId:   clientID,
			CurrentSeq: fromSeq,
			Snapshot:   &aetherv1.Snapshot{RoomSeq: fromSeq, State: resp.Msg.GetState()},
			// The relay streams only events after the snapshot, so a commit the snapshot already
			// holds is never acked by an Event; this mark is how the client learns it is durable.
			LastClientSeq: resp.Msg.GetLastClientSeq(),
		}}})
	} else {
		// Resume: no snapshot — the client keeps its state and the relay fills the gap from its cursor.
		c.send(&aetherv1.ServerMessage{Body: &aetherv1.ServerMessage_Joined{Joined: &aetherv1.Joined{
			RoomId:     room,
			ClientId:   clientID,
			CurrentSeq: fromSeq,
		}}})
	}

	// Relay events strictly after fromSeq — no gap (Subscribe replays from the cursor), no dup
	// (fresh: snapshot is state ≤ fromSeq; resume: client already holds ≤ fromSeq). A re-Join
	// replaces the prior relay.
	if cancel, ok := c.rooms[room]; ok {
		cancel()
	}
	relayCtx, cancel := context.WithCancel(ctx)
	c.rooms[room] = cancel
	// One supervisor goroutine owns the room's live feed: it (re)subscribes the event stream and the
	// PAIRED ephemeral stream, and on an owner-side failure re-resolves the owner and re-subscribes
	// both from the cursor — signalling FROZEN→LIVE. A single Leave/re-Join cancels it.
	c.wg.Add(1)
	go func() { defer c.wg.Done(); c.relay(relayCtx, room, fromSeq) }()
}

// relay supervises a room's live feed with auto-recovery, until ctx is cancelled (client Leave or
// disconnect). Each iteration resolves the room's current owner and streams its events (and the
// paired ephemeral feed); when an owner-side failure ends the stream — owner death, a re-home to a
// node we can't yet see — it signals RoomStatus{FROZEN}, re-resolves the owner, and re-subscribes
// from the cursor (the last room_seq delivered), emitting RoomStatus{LIVE} once delivery resumes.
//
// Recovery is gap-free because the cursor drives the re-subscribe and the owner replays from the
// durable log; it works across an owner change because the room's events are the shared log, not
// gateway- or owner-local state. (An owner re-home with the owner still alive needs no recovery here
// — the owner's Tail self-heals via its poll-ticker; this loop covers the cases that actually break
// the stream.) The ephemeral feed is re-subscribed as a unit with the event feed each attempt (it
// has no independent re-home signal — see roomruntime.TailEphemeral).
func (c *conn) relay(ctx context.Context, roomID string, fromSeq uint64) {
	cursor := fromSeq
	frozen := false
	// Exponential backoff with jitter on the re-resolve loop. A presenter re-home freezes ALL their
	// watchers at once; a fixed interval would make them hammer coord in lockstep (a DynamoDB read
	// each, later) at the worst moment. Backoff + jitter spreads the herd. A CONFIRMED subscribe
	// resets it, so a quick owner-death→recovery still retries fast — only a SUSTAINED no-owner, or
	// a node that keeps refusing the room, backs off.
	backoff := relayRetryBase
	for {
		if ctx.Err() != nil {
			return
		}
		owner, addr, err := c.srv.locator.Owner(ctx, roomID)
		if err != nil {
			// No reachable owner right now (lease lapsed / mid re-home) — freeze and retry.
			c.freeze(ctx, roomID, &frozen)
			if !c.waitRetry(ctx, backoff) {
				return
			}
			backoff = nextBackoff(backoff)
			continue
		}

		var confirmed bool
		cursor, confirmed = c.streamRoom(ctx, roomID, owner, cursor, &frozen)
		if ctx.Err() != nil {
			return // clean shutdown — client left
		}
		// The stream ended for an owner-side reason: drop the stale owner so the next resolve re-dials.
		c.srv.locator.Invalidate(addr)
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
// subscription, so the supervisor resets its backoff only after a node actually served the room.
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
	ctx context.Context, roomID string, owner aetherv1connect.RoomServiceClient, cursor uint64, frozen *bool,
) (uint64, bool) {
	// Pair the ephemeral relay to this attempt: re-subscribed with the event stream, torn down with it.
	attemptCtx, attemptCancel := context.WithCancel(ctx)
	defer attemptCancel()
	c.wg.Add(1)
	go func() { defer c.wg.Done(); c.ephemeralRelay(attemptCtx, roomID, owner) }()

	stream, err := owner.Subscribe(ctx, connect.NewRequest(&aetherv1.SubscribeRequest{
		RoomId: roomID, FromSeq: cursor, WantReady: true,
	}))
	if err != nil {
		return cursor, false
	}
	defer func() { _ = stream.Close() }()

	confirmed := false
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
		if !c.sendEvent(ctx, &aetherv1.ServerMessage{Body: &aetherv1.ServerMessage_Event{Event: ev}}) {
			break // not queued: the relay is ending or the connection was cut; the cursor stays before it
		}
		cursor = ev.GetRoomSeq()
	}
	return cursor, confirmed
}

// ephemeralRelay streams a room's live ephemerals from its owner to the client WS until the relay
// ctx is cancelled or the stream ends. Paired with the event relay (started together at Join). It
// does NOT signal FROZEN: the ephemeral tier gives no independent re-home signal (on re-home it just
// goes silent), so the event relay is what detects a dropped feed and drives re-subscribing both
// (G10). Frames go via sendEphemeral, which drops under outbound-queue pressure rather than
// disconnecting — so a cursor flood can't starve committed events on the shared socket (design §9).
func (c *conn) ephemeralRelay(ctx context.Context, roomID string, owner aetherv1connect.RoomServiceClient) {
	stream, err := owner.SubscribeEphemeral(ctx, connect.NewRequest(&aetherv1.SubscribeEphemeralRequest{
		RoomId: roomID,
	}))
	if err != nil {
		return // best-effort; the paired event relay surfaces a dropped feed
	}
	defer func() { _ = stream.Close() }()
	for stream.Receive() {
		c.sendEphemeral(&aetherv1.ServerMessage{Body: &aetherv1.ServerMessage_Ephemeral{Ephemeral: stream.Msg().GetEphemeral()}})
	}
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

// waitRetry sleeps one retry interval, returning false if ctx is cancelled meanwhile (so the relay
// stops promptly on disconnect instead of waiting out the backoff).
func (c *conn) waitRetry(ctx context.Context, d time.Duration) bool {
	// Half jitter: sleep within [d/2, d] so a freed herd of watchers doesn't re-resolve in lockstep.
	jittered := d/2 + time.Duration(c.srv.rng.Int64N(int64(d/2)+1))
	t := time.NewTimer(jittered)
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
	if _, joined := c.rooms[room]; !joined {
		c.send(nackFrame(room, commit.GetClientSeq(), aetherv1.NackReason_NACK_REASON_NOT_JOINED))
		return
	}

	// On no-owner / transport failure, Nack the SPECIFIC commit (by client_seq) with a transient
	// UNAVAILABLE reason — not an uncorrelated Error — so the SDK can tell a re-home blip apart from a
	// permanent rejection and buffer + resubmit this commit when the room's relay signals LIVE again.
	// The write-side mirror of the relay's read-side FROZEN/LIVE recovery.
	owner, addr, err := c.srv.locator.Owner(ctx, room)
	if err != nil {
		c.send(nackFrame(room, commit.GetClientSeq(), aetherv1.NackReason_NACK_REASON_UNAVAILABLE))
		return
	}

	resp, err := owner.Commit(ctx, connect.NewRequest(&aetherv1.CommitRequest{
		RoomId:    room,
		ClientId:  c.clientID,
		ClientSeq: commit.GetClientSeq(),
		Body:      commit.GetBody(),
	}))
	if err != nil {
		c.srv.locator.Invalidate(addr) // stale/dead owner — re-resolve on the next attempt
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
	if _, joined := c.rooms[room]; !joined {
		c.send(errorFrame("INVALID", "broadcast to a room the client has not joined"))
		return
	}

	owner, addr, err := c.srv.locator.Owner(ctx, room)
	if err != nil {
		return // no reachable owner — drop the ephemeral (best-effort)
	}
	if _, err := owner.Broadcast(ctx, connect.NewRequest(&aetherv1.BroadcastRequest{
		RoomId:         room,
		OriginClientId: c.clientID,
		Body:           b.GetBody(),
	})); err != nil {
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
