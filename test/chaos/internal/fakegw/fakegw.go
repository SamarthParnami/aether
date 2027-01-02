// Package fakegw is an in-memory stand-in for an Aether gateway+owner, speaking the real client
// WebSocket envelope (proto/aether/v1/aether.proto). It exists so the chaos harness's client
// drivers and checker can be exercised before — and independently of — the real aether-node
// binary, and so a deliberately broken server (the Mutations) can prove the checker catches each
// broken guarantee.
//
// It implements the client-visible contract faithfully enough to drive recovery paths:
//   - Join: from_seq 0 → Joined with a snapshot at the head and last_client_seq (the joining
//     client_id's dedup high-water mark, #86) unless Options.NoLastClientSeq; from_seq > 0 →
//     Joined without a snapshot, then a replay of every event after from_seq, then live events —
//     in one ordered stream with no gap between replay and live;
//   - Commit: per-client high-water dedup on (client_id, client_seq), room_seq assignment, append to
//     the in-memory log, fan-out to every joined connection including the originator ("fan-out is
//     the ack"); a duplicate is a silent no-op, as with the real owner's DuplicateAck. The room
//     state (and so every snapshot) is the log folded with the harness reducer — the classroom
//     fields included — the same fold the checker judges against;
//   - client_id = HMAC(secret, principal, session_nonce), principal from a request header, or —
//     with Options.TokenAuth — from an "Authorization: Bearer" token minted by IssueToken (unknown,
//     revoked or expired tokens get HTTP 401, like the real gateway's JWT check);
//   - a per-principal room allow-list (the JWT "rooms" claim): Join of another room gets Error
//     PERMISSION_DENIED and is not joined, a Commit to one gets Nack PERMISSION_DENIED;
//   - ExpireSession: close code 4401 "token expired" on the principal's live connections;
//   - Ping → Pong, Broadcast → Ephemeral to the other members;
//   - Freeze/Unfreeze: RoomStatus FROZEN/LIVE, and Nack UNAVAILABLE for commits while frozen;
//   - a bounded per-connection outbound queue: a client too slow to drain it is disconnected.
//
// It is NOT a model of the real system's internals (no leases, no owners, no persistence).
package fakegw

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/test/chaos/reducer"
)

// DefaultPrincipalHeader carries the (unverified) principal id, like the gateway's DevAuthenticator.
const DefaultPrincipalHeader = "X-Aether-Principal"

// MaxFrameBytes is the largest client frame the fake gateway reads, the same per-frame cap as the
// real gateway today: a bigger one closes the connection with 1009 (message too big).
const MaxFrameBytes = 1 << 20

const (
	defaultOutQueue = 1024
	writeTimeout    = 10 * time.Second
)

// Mutations deliberately break a guarantee, so a test can show the checker (or a driver test)
// notices. All off by default.
type Mutations struct {
	// ForgetDedup applies every commit, including resends of an already-applied client_seq —
	// breaks exactly-once.
	ForgetDedup bool
	// SkipFanoutEvery, when n > 0, does not live-fan-out every n-th room_seq (it is still in the
	// log and still replayed on resume) — a lossy fan-out that clients must repair by resuming.
	SkipFanoutEvery uint64
	// LoseWrites fans a commit out as if committed but never appends it to the log — ack before
	// persist followed by the write vanishing.
	LoseWrites bool
	// DropOriginBeforeAck, while > 0, persists the next commit and fans it out to everyone except
	// its originator, whose connection is killed instead (then the count drops by one): the
	// "persisted, ack lost" case a resend must survive. Not a bug — a fault. It fires even on a
	// room_seq that SkipFanoutEvery keeps off the live stream.
	DropOriginBeforeAck int
	// SkipFanoutSeqs keeps exactly these room_seqs (in every room) off the live stream, like
	// SkipFanoutEvery but aimed: a test can pin one lost fan-out in an exact sequence. Not a bug.
	SkipFanoutSeqs []uint64
	// DuplicateFanout delivers every live event twice to every member: a duplicating fan-out (a
	// redelivery, two relays) that consumers must absorb as idempotent replays. Not a bug.
	DuplicateFanout bool
	// DropCommits, while > 0, silently discards the next commit frame that would otherwise be
	// applied — not persisted, not answered — and drops by one: a commit lost on its way to the
	// owner, which only the client's resend recovers. Not a bug — a fault.
	DropCommits int
}

// Faults counts the injected faults that actually fired, so a test can assert its fault happened
// rather than assume it.
type Faults struct {
	DroppedOrigins    int // DropOriginBeforeAck: originator connections killed before their ack
	SkippedFanouts    int // SkipFanoutEvery: events kept off the live stream
	DuplicatedFanouts int // DuplicateFanout: events delivered twice
	DroppedCommits    int // DropCommits: commit frames discarded
}

// CloseTokenExpired is the WebSocket close code for a session whose token expired mid-connection.
const CloseTokenExpired websocket.StatusCode = 4401

// Options configures a Server.
type Options struct {
	Secret          []byte // HMAC key for client_id derivation; a fixed dev key if nil
	PrincipalHeader string // defaults to DefaultPrincipalHeader (ignored with TokenAuth)
	OutQueue        int    // per-connection outbound frames before a slow client is dropped
	// TokenAuth requires "Authorization: Bearer <token>" with a token from IssueToken; anything
	// else (missing, unknown, revoked, expired) is refused with HTTP 401.
	TokenAuth bool
	// NoLastClientSeq leaves Joined.last_client_seq at 0, like a gateway from before #86: a
	// client then cannot settle a commit its rejoin snapshot already holds (worst case W28).
	NoLastClientSeq bool
}

type token struct {
	principal string
	rooms     map[string]bool // nil = every room
}

// Server is the fake gateway. It is an http.Handler serving the client WebSocket on any path.
type Server struct {
	secret []byte
	header string
	outQ   int

	tokenAuth bool
	noLastSeq bool

	mu      sync.Mutex
	muts    Mutations
	faults  Faults
	appends chan struct{} // closed and replaced on every append to any room's log (see WaitHead)
	rooms   map[string]*room
	conns   map[*conn]struct{}
	tokens  map[string]token
	allow   map[string]map[string]bool // principal → permitted rooms (header mode); absent = all
	nextTok int

	listeners []*httptest.Server
}

type room struct {
	log    []*aetherv1.Event
	state  *aetherv1.RoomState // the log folded with the harness reducer
	hw     map[string]uint64   // client_id → highest applied client_seq
	frozen bool
	subs   map[*conn]bool
}

// New returns a Server. Serve it with Start, or mount it as an http.Handler.
func New(opts Options) *Server {
	s := &Server{
		secret:    opts.Secret,
		header:    opts.PrincipalHeader,
		outQ:      opts.OutQueue,
		rooms:     map[string]*room{},
		appends:   make(chan struct{}),
		conns:     map[*conn]struct{}{},
		tokens:    map[string]token{},
		allow:     map[string]map[string]bool{},
		tokenAuth: opts.TokenAuth,
		noLastSeq: opts.NoLastClientSeq,
	}
	if s.secret == nil {
		s.secret = []byte("fakegw-dev-secret")
	}
	if s.header == "" {
		s.header = DefaultPrincipalHeader
	}
	if s.outQ <= 0 {
		s.outQ = defaultOutQueue
	}
	return s
}

// Start serves s on a new loopback port and returns its ws:// URL (path /v1/ws). Each call adds a
// listener, so one Server can stand in for several gateways sharing the same rooms.
func (s *Server) Start() string {
	l := httptest.NewServer(s)
	s.mu.Lock()
	s.listeners = append(s.listeners, l)
	s.mu.Unlock()
	return "ws" + l.URL[len("http"):] + "/v1/ws"
}

// Close drops every connection and stops every listener started by Start.
func (s *Server) Close() {
	s.DropAll()
	s.mu.Lock()
	ls := s.listeners
	s.listeners = nil
	s.mu.Unlock()
	for _, l := range ls {
		l.Close()
	}
}

// SetMutations replaces the active mutations.
func (s *Server) SetMutations(m Mutations) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.muts = m
}

// Faults returns how many injected faults have fired so far.
func (s *Server) Faults() Faults {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.faults
}

// WaitHead blocks until the room's log holds at least atLeast events or ctx is done. It wakes on
// appends, never on a timer, so a chaos loop can inject a fault after real progress.
func (s *Server) WaitHead(ctx context.Context, roomID string, atLeast uint64) error {
	for {
		s.mu.Lock()
		var head uint64
		if r := s.rooms[roomID]; r != nil {
			head = uint64(len(r.log))
		}
		ch := s.appends
		s.mu.Unlock()
		if head >= atLeast {
			return nil
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return fmt.Errorf("fakegw: room %s head %d < %d: %w", roomID, head, atLeast, ctx.Err())
		}
	}
}

// DropAll abruptly closes every client connection (no close handshake), like a gateway crash.
func (s *Server) DropAll() {
	s.mu.Lock()
	cs := make([]*conn, 0, len(s.conns))
	for c := range s.conns {
		cs = append(cs, c)
	}
	s.mu.Unlock()
	for _, c := range cs {
		c.kill()
	}
}

// IssueToken mints a bearer token for principal, valid for rooms (none = every room), for use
// with Options.TokenAuth.
func (s *Server) IssueToken(principal string, rooms ...string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nextTok++
	tok := fmt.Sprintf("fakegw-token-%d", s.nextTok)
	s.tokens[tok] = token{principal: principal, rooms: roomSet(rooms)}
	return tok
}

// RevokeToken makes tok invalid for future handshakes (an expired token). Live connections that
// used it are untouched; see ExpireSession.
func (s *Server) RevokeToken(tok string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.tokens, tok)
}

// AllowRooms restricts principal (header mode) to rooms; no rooms = every room again.
func (s *Server) AllowRooms(principal string, rooms ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(rooms) == 0 {
		delete(s.allow, principal)
		return
	}
	s.allow[principal] = roomSet(rooms)
}

// ExpireSession models token expiry mid-session: every token of principal is revoked and each of
// its live connections is closed with 4401 "token expired". The client must reconnect with a
// fresh token and resume.
func (s *Server) ExpireSession(principal string) {
	s.mu.Lock()
	for tok, t := range s.tokens {
		if t.principal == principal {
			delete(s.tokens, tok)
		}
	}
	var cs []*conn
	for c := range s.conns {
		if c.principal == principal {
			c.dead = true
			cs = append(cs, c)
		}
	}
	s.mu.Unlock()
	for _, c := range cs {
		go func() {
			_ = c.ws.Close(CloseTokenExpired, "token expired")
			c.cancel()
		}()
	}
}

func roomSet(rooms []string) map[string]bool {
	if len(rooms) == 0 {
		return nil
	}
	m := make(map[string]bool, len(rooms))
	for _, r := range rooms {
		m[r] = true
	}
	return m
}

// Conns is the number of live client connections.
func (s *Server) Conns() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.conns)
}

// Freeze marks a room FROZEN: members get RoomStatus FROZEN and commits are Nacked UNAVAILABLE.
func (s *Server) Freeze(roomID string) { s.setFrozen(roomID, true) }

// Unfreeze marks a room LIVE again and tells its members.
func (s *Server) Unfreeze(roomID string) { s.setFrozen(roomID, false) }

func (s *Server) setFrozen(roomID string, frozen bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.room(roomID)
	r.frozen = frozen
	st := aetherv1.RoomStatus_STATUS_LIVE
	if frozen {
		st = aetherv1.RoomStatus_STATUS_FROZEN
	}
	msg := &aetherv1.ServerMessage{Body: &aetherv1.ServerMessage_RoomStatus{RoomStatus: &aetherv1.RoomStatus{RoomId: roomID, Status: st}}}
	for c := range r.subs {
		c.enqueue(msg)
	}
}

// Log returns a copy of the room's durable log (index i holds room_seq i+1).
func (s *Server) Log(roomID string) []*aetherv1.Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.rooms[roomID]
	if r == nil {
		return nil
	}
	out := make([]*aetherv1.Event, len(r.log))
	for i, e := range r.log {
		out[i] = proto.Clone(e).(*aetherv1.Event)
	}
	return out
}

// Head is the room's highest durable room_seq.
func (s *Server) Head(roomID string) uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r := s.rooms[roomID]; r != nil {
		return uint64(len(r.log))
	}
	return 0
}

// State returns a copy of the room's materialized entries (the fold of its log).
func (s *Server) State(roomID string) map[string][]byte {
	return s.RoomState(roomID).GetEntries()
}

// RoomState returns a copy of the room's whole materialized state, classroom fields included.
func (s *Server) RoomState(roomID string) *aetherv1.RoomState {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r := s.rooms[roomID]; r != nil {
		return reducer.Clone(r.state)
	}
	return reducer.Empty()
}

// ClientID derives the client_id the server assigns to (principal, nonce).
func (s *Server) ClientID(principal, nonce string) string {
	m := hmac.New(sha256.New, s.secret)
	m.Write([]byte(principal))
	m.Write([]byte{0})
	m.Write([]byte(nonce))
	return hex.EncodeToString(m.Sum(nil)[:16])
}

func (s *Server) room(id string) *room {
	r := s.rooms[id]
	if r == nil {
		r = &room{state: reducer.Empty(), hw: map[string]uint64{}, subs: map[*conn]bool{}}
		s.rooms[id] = r
	}
	return r
}

// authenticate resolves the handshake's principal and permitted rooms (nil = all).
func (s *Server) authenticate(r *http.Request) (principal string, rooms map[string]bool, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.tokenAuth {
		tok, found := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		t, valid := s.tokens[tok]
		if !found || !valid {
			return "", nil, false
		}
		return t.principal, t.rooms, true
	}
	principal = r.Header.Get(s.header)
	return principal, s.allow[principal], principal != ""
}

// ServeHTTP authenticates the handshake and serves one client WebSocket.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	principal, allowed, ok := s.authenticate(r)
	if !ok {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	ws, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	ws.SetReadLimit(MaxFrameBytes)
	ctx, cancel := context.WithCancel(r.Context())
	c := &conn{srv: s, ws: ws, principal: principal, allowed: allowed, out: make(chan []byte, s.outQ), cancel: cancel, rooms: map[string]string{}}
	s.mu.Lock()
	s.conns[c] = struct{}{}
	s.mu.Unlock()

	done := make(chan struct{})
	go func() { defer close(done); c.writeLoop(ctx) }()
	c.readLoop(ctx)
	cancel()
	<-done
	s.mu.Lock()
	delete(s.conns, c)
	for id := range c.rooms {
		if rm := s.rooms[id]; rm != nil {
			delete(rm.subs, c)
		}
	}
	s.mu.Unlock()
	_ = ws.CloseNow()
}

type conn struct {
	srv       *Server
	ws        *websocket.Conn
	principal string
	allowed   map[string]bool // permitted rooms; nil = every room
	out       chan []byte
	cancel    context.CancelFunc
	rooms     map[string]string // joined room → client_id (guarded by srv.mu)
	dead      bool              // guarded by srv.mu: out is no longer drained
}

func (c *conn) kill() {
	c.cancel()
	_ = c.ws.CloseNow()
}

// enqueue queues a frame for the writer; srv.mu must be held. A full queue means the client is too
// slow to drain it: it is disconnected rather than allowed to stall the room.
func (c *conn) enqueue(m *aetherv1.ServerMessage) {
	if c.dead {
		return
	}
	data, err := proto.Marshal(m)
	if err != nil {
		return
	}
	select {
	case c.out <- data:
	default:
		c.dead = true
		go c.kill()
	}
}

func (c *conn) writeLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case data := <-c.out:
			wctx, cancel := context.WithTimeout(ctx, writeTimeout)
			err := c.ws.Write(wctx, websocket.MessageBinary, data)
			cancel()
			if err != nil {
				c.kill()
				return
			}
		}
	}
}

func (c *conn) readLoop(ctx context.Context) {
	for {
		typ, data, err := c.ws.Read(ctx)
		if err != nil {
			return
		}
		c.srv.mu.Lock()
		if typ != websocket.MessageBinary {
			c.enqueue(errorFrame("INVALID", "expected a binary protobuf frame"))
			c.srv.mu.Unlock()
			continue
		}
		var m aetherv1.ClientMessage
		if err := proto.Unmarshal(data, &m); err != nil {
			c.enqueue(errorFrame("INVALID", "malformed ClientMessage"))
			c.srv.mu.Unlock()
			continue
		}
		c.handle(&m)
		c.srv.mu.Unlock()
	}
}

// handle serves one client frame; srv.mu is held, so every room mutation and the frames it queues
// are totally ordered across connections.
func (c *conn) handle(m *aetherv1.ClientMessage) {
	s := c.srv
	switch b := m.GetBody().(type) {
	case *aetherv1.ClientMessage_Ping:
		c.enqueue(&aetherv1.ServerMessage{Body: &aetherv1.ServerMessage_Pong{Pong: &aetherv1.Pong{Id: b.Ping.GetId()}}})
	case *aetherv1.ClientMessage_Join:
		c.join(b.Join)
	case *aetherv1.ClientMessage_Leave:
		if rm := s.rooms[b.Leave.GetRoomId()]; rm != nil {
			delete(rm.subs, c)
		}
		delete(c.rooms, b.Leave.GetRoomId())
	case *aetherv1.ClientMessage_Commit:
		c.commit(b.Commit)
	case *aetherv1.ClientMessage_Broadcast:
		cid, ok := c.rooms[b.Broadcast.GetRoomId()]
		if !ok {
			return
		}
		eph := &aetherv1.ServerMessage{Body: &aetherv1.ServerMessage_Ephemeral{Ephemeral: &aetherv1.Ephemeral{
			RoomId: b.Broadcast.GetRoomId(), OriginClientId: cid, Body: b.Broadcast.GetBody(),
		}}}
		for o := range s.room(b.Broadcast.GetRoomId()).subs {
			if o != c {
				o.enqueue(eph)
			}
		}
	default:
		c.enqueue(errorFrame("INVALID", "empty ClientMessage"))
	}
}

func (c *conn) join(j *aetherv1.Join) {
	if j.GetRoomId() == "" || j.GetSessionNonce() == "" {
		c.enqueue(errorFrame("INVALID", "join needs room_id and session_nonce"))
		return
	}
	if !c.permitted(j.GetRoomId()) {
		c.enqueue(errorFrame("PERMISSION_DENIED", "room not permitted by the session's token"))
		return
	}
	r := c.srv.room(j.GetRoomId())
	head := uint64(len(r.log))
	if j.GetFromSeq() > head {
		c.enqueue(errorFrame("INVALID", "from_seq is ahead of the room head"))
		return
	}
	cid := c.srv.ClientID(c.principal, j.GetSessionNonce())
	c.rooms[j.GetRoomId()] = cid
	joined := &aetherv1.Joined{RoomId: j.GetRoomId(), ClientId: cid, CurrentSeq: head}
	if j.GetFromSeq() == 0 {
		joined.Snapshot = &aetherv1.Snapshot{RoomSeq: head, State: reducer.Clone(r.state)}
		if !c.srv.noLastSeq {
			// The snapshot is at the head, so the client's whole high-water mark is folded into it.
			joined.LastClientSeq = r.hw[cid]
		}
	}
	c.enqueue(&aetherv1.ServerMessage{Body: &aetherv1.ServerMessage_Joined{Joined: joined}})
	if j.GetFromSeq() > 0 {
		for _, e := range r.log[j.GetFromSeq():] {
			c.enqueue(eventFrame(e))
		}
	}
	if r.frozen {
		c.enqueue(&aetherv1.ServerMessage{Body: &aetherv1.ServerMessage_RoomStatus{RoomStatus: &aetherv1.RoomStatus{
			RoomId: j.GetRoomId(), Status: aetherv1.RoomStatus_STATUS_FROZEN,
		}}})
	}
	r.subs[c] = true
}

func (c *conn) commit(cm *aetherv1.Commit) {
	s := c.srv
	if !c.permitted(cm.GetRoomId()) {
		c.enqueue(nackFrame(cm, aetherv1.NackReason_NACK_REASON_PERMISSION_DENIED))
		return
	}
	cid, ok := c.rooms[cm.GetRoomId()]
	if !ok {
		c.enqueue(nackFrame(cm, aetherv1.NackReason_NACK_REASON_NOT_JOINED))
		return
	}
	r := s.room(cm.GetRoomId())
	if r.frozen {
		c.enqueue(nackFrame(cm, aetherv1.NackReason_NACK_REASON_UNAVAILABLE))
		return
	}
	if cm.GetBody() == nil {
		c.enqueue(nackFrame(cm, aetherv1.NackReason_NACK_REASON_INVALID))
		return
	}
	if s.muts.DropCommits > 0 && (cm.GetClientSeq() > r.hw[cid] || s.muts.ForgetDedup) {
		s.muts.DropCommits--
		s.faults.DroppedCommits++
		return // lost on the way to the owner: no append, no answer
	}
	if cm.GetClientSeq() <= r.hw[cid] && !s.muts.ForgetDedup {
		return // exactly-once: an already-applied (client_id, client_seq) is a no-op, never re-fanned
	}
	ev := &aetherv1.Event{
		RoomId:          cm.GetRoomId(),
		RoomSeq:         uint64(len(r.log)) + 1,
		OriginClientId:  cid,
		OriginClientSeq: cm.GetClientSeq(),
		Body:            cm.GetBody(),
		ServerTime:      timestamppb.Now(),
	}
	if !s.muts.LoseWrites {
		r.log = append(r.log, ev)
		// A body the reducer cannot fold changes nothing here, exactly as in the checker's fold,
		// which reports it.
		_ = reducer.Fold(r.state, ev.GetBody())
		close(s.appends)
		s.appends = make(chan struct{})
	}
	if cm.GetClientSeq() > r.hw[cid] {
		r.hw[cid] = cm.GetClientSeq()
	}
	// The originator's fault comes first: a seq kept off the live stream still loses its ack.
	if s.muts.DropOriginBeforeAck > 0 {
		s.muts.DropOriginBeforeAck--
		s.faults.DroppedOrigins++
		c.dead = true
		go c.kill()
	}
	if n := s.muts.SkipFanoutEvery; (n > 0 && ev.GetRoomSeq()%n == 0) || slices.Contains(s.muts.SkipFanoutSeqs, ev.GetRoomSeq()) {
		s.faults.SkippedFanouts++
		return
	}
	frame := eventFrame(ev)
	copies := 1
	if s.muts.DuplicateFanout {
		copies = 2
		s.faults.DuplicatedFanouts++
	}
	for o := range r.subs {
		for range copies {
			o.enqueue(frame)
		}
	}
}

func (c *conn) permitted(roomID string) bool { return c.allowed == nil || c.allowed[roomID] }

func eventFrame(e *aetherv1.Event) *aetherv1.ServerMessage {
	return &aetherv1.ServerMessage{Body: &aetherv1.ServerMessage_Event{Event: e}}
}

func nackFrame(cm *aetherv1.Commit, reason aetherv1.NackReason) *aetherv1.ServerMessage {
	return &aetherv1.ServerMessage{Body: &aetherv1.ServerMessage_Nack{Nack: &aetherv1.Nack{
		RoomId: cm.GetRoomId(), ClientSeq: cm.GetClientSeq(), Reason: reason,
	}}}
}

func errorFrame(code, msg string) *aetherv1.ServerMessage {
	return &aetherv1.ServerMessage{Body: &aetherv1.ServerMessage_Error{Error: &aetherv1.Error{Code: code, Message: msg}}}
}
