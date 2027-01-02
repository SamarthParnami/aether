// Package goclient is the chaos harness's Go client driver: a black-box Aether client that speaks
// the WebSocket envelope (proto/aether/v1/aether.proto) directly and records everything it does and
// observes as a [history.Client] for the checker.
//
// Its recovery behaviour mirrors the TypeScript SDK (packages/client/src/room.ts):
//   - Join with from_seq = cursor and a stable session_nonce; adopt a snapshot when Joined has one.
//   - Apply an Event iff room_seq == cursor+1, folding it with the harness reducer (the classroom
//     fields included); ignore (record Applied=false) one at or below the cursor — an idempotent
//     replay.
//   - Commits go out strictly one at a time with a monotonic client_seq; a commit is confirmed when
//     its own Event fans back (origin_client_id/origin_client_seq). The head commit is re-sent on a
//     retry timer, on RoomStatus LIVE and after every (re)Join. Nack UNAVAILABLE / NOT_JOINED keep
//     it buffered; any other Nack (e.g. PERMISSION_DENIED) is terminal for that commit. A commit
//     sent CommitMaxAttempts times without a confirmation is given up as Unconfirmed, like the
//     SDK's CommitUnconfirmedError.
//   - Joined.last_client_seq (#86), in the SDK's two steps (room.ts countOnFrom and settleUpTo):
//     on the FIRST Joined the client_seq counter is raised past the mark and every queued commit
//     (none has been sent yet) is renumbered above it, so a reused session_nonce does not have its
//     new commits deduped away; on every snapshot Joined each commit already SENT with client_seq
//     <= the mark is settled as confirmed (room_seq unknown, recorded as Confirm seq 0) — the
//     snapshot holds it, so its Event will never come and a resend is a silent dedup no-op. A
//     commit never sent is never settled against the mark.
//
// Sends are accounted when a frame is handed to the socket, never when it is queued: the Commit
// record (first copy) or Resend record (later copies), CommitMaxAttempts and "sent" all count
// copies the connection's writer actually wrote, so a copy stranded in a dead connection's queue
// counts for nothing.
//   - A dropped transport re-dials (rotating through the configured gateway URLs, with seeded,
//     jittered backoff), fetching fresh handshake headers (e.g. a new token after a 4401 "token
//     expired" close) on every dial, and resumes from the cursor.
//   - A Join refused with Error INVALID or PERMISSION_DENIED is terminal: the driver stops
//     reconnecting and gives up its outstanding commits. Any other Join error is transient.
//
// On a room_seq GAP the driver records it and resumes at once (closes the socket and re-Joins from
// its cursor), as the design requires of a consumer; since #60 the SDK re-Joins from its cursor too.
// The SDK's own behaviour is exercised by the TypeScript driver. One deliberate difference: commits
// are sent only once the current connection's Joined has arrived (the SDK pipelines them behind the
// Join on the same socket); either is correct against an in-order gateway.
package goclient

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/coder/websocket"
	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/test/chaos/history"
	"github.com/SamarthParnami/aether/test/chaos/reducer"
)

// Config configures a Client.
type Config struct {
	// URLs are the gateway WebSocket URLs (e.g. ws://127.0.0.1:8080/v1/ws). The first connection
	// uses URLs[0]; every reconnect picks one at random (seeded by Rand).
	URLs []string
	// Header is sent on every WebSocket handshake (e.g. Authorization) unless HeaderFunc is set.
	Header http.Header
	// HeaderFunc, if set, is called before every dial for the handshake headers — the token source
	// (a fresh token after expiry, or a deliberately expired/forged one in an auth scenario).
	HeaderFunc func() http.Header
	// Subprotocols are offered on the handshake, if any.
	Subprotocols []string
	// Room is the room to join.
	Room string
	// Name identifies the driver in its history (e.g. "go-3").
	Name string
	// SessionNonce is the stable per-session nonce sent in every Join. Generated from Rand if empty.
	SessionNonce string
	// Rand seeds every random choice (nonce, URL rotation, backoff jitter). Defaults to a fixed seed.
	// The driver serializes its own use of it.
	Rand *rand.Rand
	// CommitRetry is how often the head commit is re-sent while unconfirmed. Default 2s.
	CommitRetry time.Duration
	// CommitMaxAttempts, if > 0, gives a commit up (recorded Unconfirmed, WaitConfirmed returns
	// ErrUnconfirmed) once it has been sent this many times without a confirmation. 0 = never.
	CommitMaxAttempts int
	// Backoff is the delay before reconnect attempt n (0-based). It is called with the driver's lock
	// held. Default: exponential from 50ms, capped at 2s, with ±50% seeded jitter.
	Backoff func(attempt int) time.Duration
	// SlowRead, if > 0, sleeps this long after reading each frame before handling it: a slow reader.
	SlowRead time.Duration
	// ReadLimit caps a received frame. Default 16 MiB (snapshots can be large).
	ReadLimit int64
	// DialTimeout bounds one handshake. Default (0) 5s; negative means unbounded.
	DialTimeout time.Duration
	// ResumeAfterResends, if > 0, resumes (reconnects and re-Joins from the cursor) when the head
	// commit has been re-sent this many times on one connection without a confirmation. A commit
	// whose live fan-out was lost is deduped on every resend and so never confirms in place; a
	// resume replays it. 0 (the default) mirrors the SDK, which never does this.
	ResumeAfterResends int
}

// Errors returned by the wait helpers.
var (
	ErrClosed       = errors.New("goclient: closed")
	ErrRejected     = errors.New("goclient: commit rejected")
	ErrUnconfirmed  = errors.New("goclient: commit given up unconfirmed (durability unknown)")
	ErrJoinRejected = errors.New("goclient: join rejected")
	ErrNoURLs       = errors.New("goclient: no gateway URLs configured")
)

// DialError is a failed WebSocket handshake.
type DialError struct {
	Status int // HTTP status of the refused upgrade (e.g. 401), 0 if none (network error)
	Err    error
}

func (e *DialError) Error() string {
	return fmt.Sprintf("goclient: dial failed (status %d): %v", e.Status, e.Err)
}

func (e *DialError) Unwrap() error { return e.Err }

// Client is one driver instance. All methods are safe for concurrent use.
type Client struct {
	cfg   Config
	start time.Time

	mu        sync.Mutex
	rng       *rand.Rand
	header    http.Header
	hist      history.Client
	cursor    uint64
	state     *aetherv1.RoomState // the materialized state, folded with the harness reducer
	clientID  string
	clientSeq uint64               // the last client_seq assigned
	lastID    uint64               // the last commit handle Commit returned
	queue     []*pending           // unconfirmed commits, client_seq order
	inFlight  uint64               // the client_seq currently on the wire (0 = none)
	outcome   map[uint64]error     // commit handle → terminal outcome (nil = confirmed)
	confirmAt map[uint64]uint64    // commit handle → room_seq it was confirmed at (0 = unknown)
	pings     map[string]chan bool // ping id → waiter
	sess      *session             // the live connection, nil while disconnected
	joined    bool                 // the current session has its Joined
	joinErr   *aetherv1.Error      // the terminal Join refusal, if any: stop reconnecting
	stopped   error                // why the driver stopped for good (join refused, no URLs)
	lastDial  *DialError
	changed   chan struct{} // closed and replaced on every state change
	dials     int           // handshake attempts
	dialFails int           // failed handshakes
	sessions  int           // successful handshakes

	cancel  context.CancelFunc
	wg      sync.WaitGroup
	started bool
	closed  bool
	final   *history.Client
}

type pending struct {
	id   uint64 // the handle Commit returned; outcome and confirmAt are keyed by it
	seq  uint64 // the client_seq on the wire: id, unless the first Joined renumbered it
	body *aetherv1.EventBody
	// sent is set once a copy has been handed to a socket: only then may Joined.last_client_seq
	// settle it.
	sent      bool
	sends     int  // copies handed to a socket, in total
	sessSend  int  // copies handed to the current connection's socket
	unwritten bool // a copy waits in the current connection's queue, not yet written
	done      bool // confirmed, settled, refused or given up: a leftover copy is not written
}

type frame struct {
	typ  websocket.MessageType
	data []byte
	// commit is the commit this frame carries a copy of: accounted when it is written.
	commit *pending
	// rec, if set, is recorded when the frame is written (raw sends).
	rec *history.Record
}

type session struct {
	ws     *websocket.Conn
	out    chan frame
	cancel context.CancelFunc
	// closedBy is set when the driver itself ends the session (resume, close), so the read error
	// that follows is not recorded as a network drop.
	closedBy string
}

// New returns an unstarted Client.
func New(cfg Config) *Client {
	if cfg.Rand == nil {
		cfg.Rand = rand.New(rand.NewPCG(1, 2))
	}
	if cfg.CommitRetry <= 0 {
		cfg.CommitRetry = 2 * time.Second
	}
	if cfg.ReadLimit <= 0 {
		cfg.ReadLimit = 16 << 20
	}
	if cfg.DialTimeout == 0 {
		cfg.DialTimeout = 5 * time.Second
	}
	c := &Client{
		cfg:       cfg,
		rng:       cfg.Rand,
		header:    cfg.Header.Clone(),
		state:     reducer.Empty(),
		outcome:   map[uint64]error{},
		confirmAt: map[uint64]uint64{},
		pings:     map[string]chan bool{},
		changed:   make(chan struct{}),
		hist:      history.Client{Name: cfg.Name},
	}
	if c.cfg.SessionNonce == "" {
		c.cfg.SessionNonce = fmt.Sprintf("%016x%016x", c.rng.Uint64(), c.rng.Uint64())
	}
	if c.cfg.Backoff == nil {
		c.cfg.Backoff = c.defaultBackoff
	}
	return c
}

// defaultBackoff is exponential from 50ms capped at 2s, jittered ±50% from the seeded rng. It is
// called with c.mu held.
func (c *Client) defaultBackoff(attempt int) time.Duration {
	d := 50 * time.Millisecond << min(attempt, 6)
	d = min(d, 2*time.Second)
	return d/2 + time.Duration(c.rng.Int64N(int64(d)))
}

// Start connects in the background and keeps the connection up (reconnecting and resuming) until
// Close or ctx is done.
func (c *Client) Start(ctx context.Context) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.started || c.closed {
		return
	}
	c.started = true
	c.start = time.Now()
	ctx, c.cancel = context.WithCancel(ctx)
	c.wg.Add(2)
	go func() { defer c.wg.Done(); c.runLoop(ctx) }()
	go func() { defer c.wg.Done(); c.retryLoop(ctx) }()
}

// SetHeader replaces the static handshake header used by future connections (ignored when
// HeaderFunc is set).
func (c *Client) SetHeader(h http.Header) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.header = h.Clone()
}

// Commit enqueues a durable commit and returns its handle for WaitConfirmed. It does not block.
// The handle is the commit's client_seq unless the first Joined renumbered the queue (a reused
// session_nonce whose client_id already has commits; see Joined.last_client_seq): the history
// always records the client_seq actually sent.
func (c *Client) Commit(body *aetherv1.EventBody) uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lastID++
	c.clientSeq++
	p := &pending{id: c.lastID, seq: c.clientSeq, body: body}
	if c.stopped != nil {
		c.giveUp(p, c.stopped)
		return p.id
	}
	c.queue = append(c.queue, p)
	c.sendHead()
	return p.id
}

// Broadcast sends an ephemeral (lossy, unacked) message if connected; it reports whether it was
// handed to a live connection.
func (c *Client) Broadcast(body *aetherv1.EphemeralBody) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sendMsg(&aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Broadcast{Broadcast: &aetherv1.Broadcast{RoomId: c.cfg.Room, Body: body}}})
}

// Ping sends an app-level Ping and waits for its Pong.
func (c *Client) Ping(ctx context.Context, id string) error {
	c.mu.Lock()
	ch := make(chan bool, 1)
	c.pings[id] = ch
	ok := c.sendMsg(&aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Ping{Ping: &aetherv1.Ping{Id: id}}})
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		if c.pings[id] == ch {
			delete(c.pings, id)
		}
		c.mu.Unlock()
	}()
	if !ok {
		return errors.New("goclient: ping: not connected")
	}
	select {
	case _, ok := <-ch:
		if !ok {
			return errors.New("goclient: ping: connection dropped")
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// SendRaw writes an arbitrary frame on the current connection (broken-frame scenarios). It is
// recorded as a Note when written.
func (c *Client) SendRaw(data []byte, binary bool) error {
	typ := websocket.MessageText
	if binary {
		typ = websocket.MessageBinary
	}
	return c.sendRaw(frame{typ: typ, data: data, rec: &history.Record{
		Kind: history.Note, Note: fmt.Sprintf("send raw %d bytes binary=%v", len(data), binary),
	}})
}

// SendMessage marshals and writes an arbitrary ClientMessage on the current connection (e.g. a
// Commit to a room the driver did not join). What it sends is recorded when written, as the
// driver's own frames are: a Commit as a Commit record (of the room it names), a Join as a Join
// record, anything else as a Note. The driver's own commit bookkeeping does not see it.
func (c *Client) SendMessage(m *aetherv1.ClientMessage) error {
	data, err := proto.Marshal(m)
	if err != nil {
		return err
	}
	rec := &history.Record{Kind: history.Note, Note: fmt.Sprintf("send message %T", m.GetBody())}
	switch b := m.GetBody().(type) {
	case *aetherv1.ClientMessage_Commit:
		body, _ := proto.Marshal(b.Commit.GetBody())
		// A Commit naming no room is recorded under the driver's own room, which is where the
		// gateway's answer (if any) is judged.
		rec = &history.Record{Kind: history.Commit, Room: b.Commit.GetRoomId(), ClientSeq: b.Commit.GetClientSeq(), Body: body}
	case *aetherv1.ClientMessage_Join:
		rec = &history.Record{Kind: history.Join, Room: b.Join.GetRoomId(), Seq: b.Join.GetFromSeq()}
	}
	return c.sendRaw(frame{typ: websocket.MessageBinary, data: data, rec: rec})
}

func (c *Client) sendRaw(f frame) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.sess == nil {
		return errors.New("goclient: not connected")
	}
	return c.push(f)
}

// SendOversized writes one binary frame of n bytes (oversized-frame scenarios).
func (c *Client) SendOversized(n int) error {
	data := make([]byte, n)
	for i := range data {
		data[i] = byte(i)
	}
	return c.SendRaw(data, true)
}

// Cursor is the highest applied room_seq.
func (c *Client) Cursor() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.cursor
}

// ClientID is the server-assigned client_id ("" before the first Joined).
func (c *Client) ClientID() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.clientID
}

// State is a copy of the materialized key/value entries.
func (c *Client) State() map[string][]byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	return maps.Clone(c.state.GetEntries())
}

// RoomState is a copy of the whole materialized state, classroom fields included.
func (c *Client) RoomState() *aetherv1.RoomState {
	c.mu.Lock()
	defer c.mu.Unlock()
	return reducer.Clone(c.state)
}

// Err is why the driver stopped for good — a terminal Join refusal (wrapping ErrJoinRejected) or
// no gateway URLs (ErrNoURLs) — or nil while it is still running or recovering.
func (c *Client) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stopped
}

// Wait blocks until cond reports true or ctx is done. cond runs without the driver's lock (it may
// call the Client's accessors) and is re-evaluated after every change the driver makes: a frame
// handled, a record appended, a connection up or down. It never polls.
func (c *Client) Wait(ctx context.Context, cond func() bool) error {
	for {
		c.mu.Lock()
		ch := c.changed
		c.mu.Unlock()
		if cond() {
			return nil
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return fmt.Errorf("goclient %s: %w", c.cfg.Name, ctx.Err())
		}
	}
}

// Outstanding is the number of unconfirmed commits.
func (c *Client) Outstanding() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.queue)
}

// Connected reports whether the current connection has its Joined.
func (c *Client) Connected() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sess != nil && c.joined
}

// LastDialError is the most recent failed handshake, or nil if the latest one succeeded (or none
// was tried). A 401 shows up here as Status 401.
func (c *Client) LastDialError() *DialError {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lastDial
}

// JoinRejected is the Error a Join was terminally refused with (INVALID, PERMISSION_DENIED), or
// nil. Once set the driver no longer reconnects.
func (c *Client) JoinRejected() *aetherv1.Error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.joinErr
}

// History returns a copy of the records so far (no Final; see Close).
func (c *Client) History() history.Client {
	c.mu.Lock()
	defer c.mu.Unlock()
	return history.Client{Name: c.hist.Name, Records: append([]history.Record(nil), c.hist.Records...)}
}

// Stats are counters for scenario "teeth" assertions.
type Stats struct {
	Dials       int // handshake attempts
	DialFailure int // failed handshakes
	Reconnects  int // successful handshakes after the first
}

// Stats returns the driver's counters.
func (c *Client) Stats() Stats {
	c.mu.Lock()
	defer c.mu.Unlock()
	return Stats{Dials: c.dials, DialFailure: c.dialFails, Reconnects: max(0, c.sessions-1)}
}

// WaitConfirmed blocks until the commit whose handle Commit returned is confirmed (returns its
// room_seq, or 0 when Joined.last_client_seq settled it and the room_seq is unknown), terminally
// failed (ErrRejected, ErrUnconfirmed, ErrJoinRejected, ErrNoURLs), the client closes (ErrClosed)
// or ctx is done.
func (c *Client) WaitConfirmed(ctx context.Context, seq uint64) (uint64, error) {
	for {
		c.mu.Lock()
		res, done := c.outcome[seq]
		ch, closed, at := c.changed, c.closed, c.confirmAt[seq]
		c.mu.Unlock()
		switch {
		case done:
			return at, res
		case closed:
			return 0, ErrClosed
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return 0, fmt.Errorf("goclient %s: commit %d unconfirmed: %w", c.cfg.Name, seq, ctx.Err())
		}
	}
}

// WaitCursor blocks until the cursor reaches at least seq.
func (c *Client) WaitCursor(ctx context.Context, seq uint64) error {
	for {
		c.mu.Lock()
		cur, ch, closed := c.cursor, c.changed, c.closed
		c.mu.Unlock()
		if cur >= seq {
			return nil
		}
		if closed {
			return ErrClosed
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return fmt.Errorf("goclient %s: cursor %d < %d: %w", c.cfg.Name, cur, seq, ctx.Err())
		}
	}
}

// Close stops the driver, appends the Final record (cursor + state) and returns the full history.
// It waits for every goroutine the driver started. Idempotent.
func (c *Client) Close() history.Client {
	c.mu.Lock()
	if c.final != nil {
		h := *c.final
		c.mu.Unlock()
		return h
	}
	c.closed = true
	if c.sess != nil {
		c.sess.closedBy = "close"
		c.sess.cancel()
	}
	cancel := c.cancel
	c.notify()
	c.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	c.wg.Wait()

	c.mu.Lock()
	defer c.mu.Unlock()
	rs, _ := proto.Marshal(c.state)
	c.record(history.Record{Kind: history.Final, Seq: c.cursor, State: maps.Clone(c.state.GetEntries()), RoomState: rs})
	h := history.Client{Name: c.hist.Name, Records: append([]history.Record(nil), c.hist.Records...)}
	c.final = &h
	return h
}

// ===== connection lifecycle =====

func (c *Client) runLoop(ctx context.Context) {
	c.mu.Lock()
	if len(c.cfg.URLs) == 0 {
		c.stop(ErrNoURLs)
		c.record(history.Record{Kind: history.Fatal, Msg: ErrNoURLs.Error()})
		c.mu.Unlock()
		return
	}
	c.mu.Unlock()
	for attempt := 0; ; {
		c.mu.Lock()
		if c.stopped != nil {
			c.mu.Unlock()
			return
		}
		url := c.cfg.URLs[0]
		if c.dials > 0 {
			url = c.cfg.URLs[c.rng.IntN(len(c.cfg.URLs))]
		}
		c.dials++
		header := c.header.Clone()
		hf := c.cfg.HeaderFunc
		c.record(history.Record{Kind: history.Dial, Note: url})
		c.mu.Unlock()
		if hf != nil {
			header = hf()
		}

		joined := c.connect(ctx, url, header)
		if ctx.Err() != nil {
			return
		}
		if joined {
			attempt = 0
		}
		c.mu.Lock()
		delay := c.cfg.Backoff(attempt)
		c.mu.Unlock()
		attempt++
		t := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C:
		}
	}
}

// connect runs one connection to completion and reports whether it got a Joined.
func (c *Client) connect(ctx context.Context, url string, header http.Header) bool {
	dctx, dcancel := context.WithCancel(ctx)
	if c.cfg.DialTimeout > 0 {
		dctx, dcancel = context.WithTimeout(ctx, c.cfg.DialTimeout)
	}
	ws, resp, err := websocket.Dial(dctx, url, &websocket.DialOptions{HTTPHeader: header, Subprotocols: c.cfg.Subprotocols})
	dcancel()
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		de := &DialError{Err: err}
		if resp != nil {
			de.Status = resp.StatusCode
		}
		c.mu.Lock()
		c.dialFails++
		c.lastDial = de
		if ctx.Err() == nil {
			code := ""
			if de.Status != 0 {
				code = strconv.Itoa(de.Status)
			}
			c.record(history.Record{Kind: history.Drop, Code: code, Note: "dial: " + err.Error()})
		}
		c.notify()
		c.mu.Unlock()
		return false
	}
	ws.SetReadLimit(c.cfg.ReadLimit)

	sctx, scancel := context.WithCancel(ctx)
	s := &session{ws: ws, out: make(chan frame, 1024), cancel: scancel}
	c.mu.Lock()
	c.lastDial = nil
	if c.closed {
		c.mu.Unlock()
		scancel()
		_ = ws.CloseNow()
		return false
	}
	c.sessions++
	c.sess, c.joined = s, false
	c.record(history.Record{Kind: history.Join, Seq: c.cursor})
	c.sendMsg(&aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Join{Join: &aetherv1.Join{
		RoomId: c.cfg.Room, FromSeq: c.cursor, SessionNonce: c.cfg.SessionNonce,
	}}})
	c.mu.Unlock()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); c.writeLoop(sctx, s) }()
	gotJoined, readErr := c.readLoop(sctx, s)
	scancel()
	wg.Wait()

	c.mu.Lock()
	c.detach(s)
	if s.closedBy == "" && ctx.Err() == nil {
		rec := history.Record{Kind: history.Drop, Note: "closed"}
		if readErr != nil {
			rec.Note = readErr.Error()
		}
		var ce websocket.CloseError
		if errors.As(readErr, &ce) {
			rec.Code, rec.Msg = strconv.Itoa(int(ce.Code)), ce.Reason
		}
		c.record(rec)
	}
	c.failPings()
	c.notify()
	c.mu.Unlock()
	_ = ws.CloseNow()
	return gotJoined
}

// detach forgets s as the current connection (c.mu held). A copy of a commit still in its queue
// died with it, unwritten.
func (c *Client) detach(s *session) {
	if c.sess != s {
		return
	}
	c.sess, c.joined, c.inFlight = nil, false, 0
	for _, p := range c.queue {
		p.unwritten = false
	}
}

func (c *Client) writeLoop(ctx context.Context, s *session) {
	for {
		select {
		case <-ctx.Done():
			return
		case f := <-s.out:
			if !c.beginWrite(ctx, s, f) {
				continue
			}
			wctx, cancel := context.WithTimeout(ctx, 10*time.Second)
			err := s.ws.Write(wctx, f.typ, f.data)
			cancel()
			if err != nil {
				s.cancel()
				return
			}
		}
	}
}

// beginWrite accounts for a frame the writer is about to hand to the socket, and reports whether
// to write it at all: not once the session is over, nor a leftover copy of a resolved commit.
func (c *Client) beginWrite(ctx context.Context, s *session, f frame) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.sess != s || ctx.Err() != nil {
		return false
	}
	if p := f.commit; p != nil {
		p.unwritten = false
		if p.done {
			return false
		}
		if p.sends == 0 {
			body, _ := proto.Marshal(p.body)
			c.record(history.Record{Kind: history.Commit, ClientSeq: p.seq, Body: body})
		} else {
			c.record(history.Record{Kind: history.Resend, ClientSeq: p.seq})
		}
		p.sent = true
		p.sends++
		p.sessSend++
	}
	if f.rec != nil {
		c.record(*f.rec)
	}
	return true
}

func (c *Client) readLoop(ctx context.Context, s *session) (gotJoined bool, err error) {
	for {
		_, data, rerr := s.ws.Read(ctx)
		if rerr != nil {
			return gotJoined, rerr
		}
		if c.cfg.SlowRead > 0 {
			t := time.NewTimer(c.cfg.SlowRead)
			select {
			case <-ctx.Done():
				t.Stop()
				return gotJoined, ctx.Err()
			case <-t.C:
			}
		}
		var m aetherv1.ServerMessage
		if uerr := proto.Unmarshal(data, &m); uerr != nil {
			c.mu.Lock()
			c.record(history.Record{Kind: history.Note, Note: "undecodable server frame: " + uerr.Error()})
			c.mu.Unlock()
			continue
		}
		c.mu.Lock()
		if c.handle(s, &m) {
			gotJoined = true
		}
		c.mu.Unlock()
	}
}

// retryLoop re-drives the head commit every CommitRetry while any commit is unconfirmed — the
// in-place recovery path that does not wait for FROZEN→LIVE.
func (c *Client) retryLoop(ctx context.Context) {
	t := time.NewTicker(c.cfg.CommitRetry)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			c.mu.Lock()
			if len(c.queue) > 0 {
				c.inFlight = 0
				c.sendHead()
			}
			c.mu.Unlock()
		}
	}
}

// ===== message handling (c.mu held) =====

// handle applies one server frame and reports whether it was this room's Joined.
func (c *Client) handle(s *session, m *aetherv1.ServerMessage) bool {
	switch b := m.GetBody().(type) {
	case *aetherv1.ServerMessage_Joined:
		if b.Joined.GetRoomId() != c.cfg.Room {
			c.record(history.Record{Kind: history.Note, Room: b.Joined.GetRoomId(), Note: "Joined for another room"})
			return false
		}
		c.onJoined(b.Joined)
		return true
	case *aetherv1.ServerMessage_Event:
		if b.Event.GetRoomId() == c.cfg.Room {
			c.onEvent(s, b.Event)
		} else {
			c.record(history.Record{Kind: history.Note, Room: b.Event.GetRoomId(), Seq: b.Event.GetRoomSeq(), Note: "Event for another room"})
		}
	case *aetherv1.ServerMessage_Nack:
		c.onNack(b.Nack)
	case *aetherv1.ServerMessage_RoomStatus:
		if b.RoomStatus.GetRoomId() != c.cfg.Room {
			return false
		}
		live := b.RoomStatus.GetStatus() == aetherv1.RoomStatus_STATUS_LIVE
		c.record(history.Record{Kind: history.Status, Live: live, Note: b.RoomStatus.GetStatus().String()})
		if live {
			c.inFlight = 0
			c.sendHead()
		}
	case *aetherv1.ServerMessage_Ephemeral:
		if b.Ephemeral.GetRoomId() == c.cfg.Room {
			c.record(history.Record{Kind: history.Ephemeral, ClientID: b.Ephemeral.GetOriginClientId()})
		}
	case *aetherv1.ServerMessage_Error:
		c.onError(s, b.Error)
	case *aetherv1.ServerMessage_Pong:
		if ch := c.pings[b.Pong.GetId()]; ch != nil {
			select {
			case ch <- true:
			default:
			}
		}
	}
	return false
}

func (c *Client) onJoined(j *aetherv1.Joined) {
	// Only the Joined that answers this connection's Join counts, as in the SDK (room.ts onJoined).
	// A second one is a duplicated or delayed frame: adopting its snapshot would rewind state this
	// client already applied, so it changes nothing.
	if c.joined {
		c.record(history.Record{Kind: history.Note, Seq: j.GetSnapshot().GetRoomSeq(), Note: "ignored a second Joined on this connection"})
		return
	}
	mark := j.GetLastClientSeq()
	rec := history.Record{Kind: history.Joined, ClientID: j.GetClientId(), Head: j.GetCurrentSeq()}
	if mark > 0 {
		rec.Note = fmt.Sprintf("last_client_seq=%d", mark)
	}
	if c.clientID == "" {
		c.countOnFrom(mark) // the first Joined: nothing has been sent yet
	} else if j.GetClientId() != c.clientID {
		c.record(history.Record{Kind: history.Note, Note: fmt.Sprintf("client_id changed %s -> %s", c.clientID, j.GetClientId())})
	}
	c.clientID = j.GetClientId()
	snap := j.GetSnapshot()
	if snap != nil && snap.GetRoomSeq() < c.cursor {
		// The answer to our own Join, but behind what we already applied: the room's log was lost or
		// restored. Like the SDK, start over from it, and say so; the checker judges the rewind (I5).
		c.record(history.Record{Kind: history.Note, Seq: snap.GetRoomSeq(), Note: fmt.Sprintf(
			"snapshot_rewind: joined at snapshot room_seq %d, behind the applied cursor %d", snap.GetRoomSeq(), c.cursor)})
	}
	if snap != nil {
		c.state = reducer.Clone(snap.GetState())
		c.cursor = snap.GetRoomSeq()
		rec.Snapshot, rec.Seq = true, snap.GetRoomSeq()
		rec.State = maps.Clone(c.state.GetEntries())
		rec.RoomState, _ = proto.Marshal(c.state)
	}
	c.record(rec)
	if snap != nil {
		c.settleUpTo(mark)
	}
	c.joined = true
	c.inFlight = 0
	for _, p := range c.queue {
		p.sessSend = 0
	}
	c.sendHead()
	c.notify()
}

func (c *Client) onEvent(s *session, e *aetherv1.Event) {
	body, _ := proto.Marshal(e.GetBody())
	rec := history.Record{
		Kind: history.Event, Seq: e.GetRoomSeq(),
		ClientID: e.GetOriginClientId(), ClientSeq: e.GetOriginClientSeq(), Body: body,
	}
	expected := c.cursor + 1
	gap := false
	switch {
	case e.GetRoomSeq() == expected:
		if err := reducer.Fold(c.state, e.GetBody()); err != nil {
			// Applied all the same (the cursor must move), but the state cannot follow: a harness
			// reducer gap the checker reports on its own fold of the log.
			c.record(history.Record{Kind: history.Note, Seq: e.GetRoomSeq(), Note: "cannot fold: " + err.Error()})
		}
		c.cursor = e.GetRoomSeq()
		rec.Applied = true
	case e.GetRoomSeq() > expected:
		gap = true
	}
	c.record(rec)
	// Fan-out is the ack: our own event proves durability whether or not we applied it here.
	if c.clientID != "" && e.GetOriginClientId() == c.clientID {
		c.confirm(e.GetOriginClientSeq(), e.GetRoomSeq())
	}
	if gap {
		c.record(history.Record{Kind: history.Gap, Seq: e.GetRoomSeq(), Head: expected})
		// Resume: end this connection; the run loop re-Joins from the cursor.
		s.closedBy = "gap"
		s.cancel()
	}
	c.notify()
}

func (c *Client) confirm(cseq, roomSeq uint64) {
	for i, p := range c.queue {
		if p.seq != cseq {
			continue
		}
		c.queue = append(c.queue[:i], c.queue[i+1:]...)
		if c.inFlight == cseq {
			c.inFlight = 0
		}
		p.done = true
		c.outcome[p.id] = nil
		c.confirmAt[p.id] = roomSeq
		c.record(history.Record{Kind: history.Confirm, ClientSeq: cseq, Seq: roomSeq})
		c.sendHead()
		return
	}
}

// countOnFrom is step 1 of Joined.last_client_seq, on the first Joined only: raise the client_seq
// counter past mark and renumber every queued commit above it. Nothing has been sent before the
// first Joined, so no client_seq on the wire changes; a reused session_nonce whose client_id
// already committed up to mark would otherwise have these commits deduped away.
func (c *Client) countOnFrom(mark uint64) {
	if mark == 0 {
		return
	}
	for _, p := range c.queue {
		p.seq += mark
	}
	c.clientSeq += mark
	c.record(history.Record{Kind: history.Note, Note: fmt.Sprintf(
		"first Joined has last_client_seq=%d: client_seq counter raised to %d, %d queued commits renumbered", mark, c.clientSeq, len(c.queue))})
}

// settleUpTo is step 2 of Joined.last_client_seq, on every snapshot Joined: the snapshot holds
// this client's commits up to mark, so their Events (the acks) will never come and a resend is a
// silent dedup no-op. Settle, in commit order, each SENT commit with client_seq <= mark as
// confirmed at an unknown room_seq; stop at the first one above mark or never sent (that one is
// not ours in there).
func (c *Client) settleUpTo(mark uint64) {
	for len(c.queue) > 0 {
		p := c.queue[0]
		if p.seq > mark || !p.sent {
			return
		}
		c.queue = c.queue[1:]
		if c.inFlight == p.seq {
			c.inFlight = 0
		}
		p.done = true
		c.outcome[p.id] = nil
		c.confirmAt[p.id] = 0
		c.record(history.Record{Kind: history.Confirm, ClientSeq: p.seq, Note: fmt.Sprintf("settled by Joined.last_client_seq=%d", mark)})
	}
}

func (c *Client) onNack(n *aetherv1.Nack) {
	c.record(history.Record{Kind: history.Nack, Room: n.GetRoomId(), ClientSeq: n.GetClientSeq(), Reason: n.GetReason().String()})
	if n.GetRoomId() != c.cfg.Room {
		return
	}
	if c.inFlight == n.GetClientSeq() {
		c.inFlight = 0
	}
	switch n.GetReason() {
	case aetherv1.NackReason_NACK_REASON_UNAVAILABLE, aetherv1.NackReason_NACK_REASON_NOT_JOINED:
		return // transient: the retry timer / LIVE / re-Join re-drives it
	}
	for i, p := range c.queue {
		if p.seq == n.GetClientSeq() {
			c.queue = append(c.queue[:i], c.queue[i+1:]...)
			p.done = true
			c.outcome[p.id] = fmt.Errorf("%w: %s", ErrRejected, n.GetReason())
			break
		}
	}
	c.sendHead()
	c.notify()
}

func (c *Client) onError(s *session, e *aetherv1.Error) {
	r := history.Record{Kind: history.Error, Code: e.GetCode(), Msg: e.GetMessage()}
	if e.GetReason() != aetherv1.ErrorReason_ERROR_REASON_UNSPECIFIED {
		r.Reason = e.GetReason().String()
	}
	c.record(r)
	if c.joined {
		return // a reply to a bad frame on a joined connection: nothing to recover
	}
	// The Join failed on an open socket. INVALID and PERMISSION_DENIED are terminal (retrying
	// cannot help); anything else is transient: drop the connection and let the backoff retry.
	s.closedBy = "join-error"
	s.cancel()
	switch e.GetCode() {
	case "INVALID", "PERMISSION_DENIED":
	default:
		return
	}
	c.joinErr = e
	c.record(history.Record{Kind: history.Fatal, Code: e.GetCode(), Msg: "join rejected: " + e.GetMessage()})
	c.stop(fmt.Errorf("%w: %s", ErrJoinRejected, e.GetCode()))
}

// stop ends the driver for good: every outstanding commit is given up with why, and so is every
// later Commit.
func (c *Client) stop(why error) {
	c.stopped = why
	for _, p := range c.queue {
		c.giveUp(p, why)
	}
	c.queue, c.inFlight = nil, 0
	c.notify()
}

// giveUp ends a commit without a confirmation: its durability is unknown to the driver (or, for
// one never sent, it is known not to be durable — recorded all the same, the app saw it fail).
func (c *Client) giveUp(p *pending, why error) {
	p.done = true
	c.outcome[p.id] = why
	note := why.Error()
	if !p.sent {
		note += " (never sent)"
	}
	c.record(history.Record{Kind: history.Unconfirmed, ClientSeq: p.seq, Note: note})
}

// sendHead sends the lowest unconfirmed commit — and only that one — once the current connection
// is joined. One commit on the wire at a time is load-bearing for the owner's high-water dedup.
func (c *Client) sendHead() {
	for c.inFlight == 0 && len(c.queue) > 0 && c.sess != nil && c.joined {
		p := c.queue[0]
		if n := c.cfg.CommitMaxAttempts; n > 0 && p.sends >= n {
			c.queue = c.queue[1:]
			c.giveUp(p, ErrUnconfirmed)
			c.notify()
			continue
		}
		if n := c.cfg.ResumeAfterResends; n > 0 && p.sessSend > n {
			c.record(history.Record{Kind: history.Note, Note: fmt.Sprintf("commit %d unconfirmed after %d resends; resuming", p.seq, n)})
			c.sess.closedBy = "stalled commit"
			c.sess.cancel()
			return
		}
		c.inFlight = p.seq
		if p.unwritten {
			return // a copy still waits for the writer: one is enough
		}
		data, err := proto.Marshal(&aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Commit{Commit: &aetherv1.Commit{
			RoomId: c.cfg.Room, ClientSeq: p.seq, Body: p.body,
		}}})
		if err == nil && c.push(frame{typ: websocket.MessageBinary, data: data, commit: p}) == nil {
			p.unwritten = true
		}
		return
	}
}

func (c *Client) sendMsg(m *aetherv1.ClientMessage) bool {
	if c.sess == nil {
		return false
	}
	data, err := proto.Marshal(m)
	if err != nil {
		return false
	}
	return c.push(frame{typ: websocket.MessageBinary, data: data}) == nil
}

// push queues a frame for the current session's writer. A full queue means the socket is wedged:
// the session is torn down and the run loop reconnects.
func (c *Client) push(f frame) error {
	select {
	case c.sess.out <- f:
		return nil
	default:
		c.sess.closedBy = "outbound queue full"
		c.record(history.Record{Kind: history.Note, Note: "outbound queue full; reconnecting"})
		c.sess.cancel()
		return errors.New("goclient: outbound queue full")
	}
}

func (c *Client) failPings() {
	for id, ch := range c.pings {
		close(ch)
		delete(c.pings, id)
	}
}

func (c *Client) record(r history.Record) {
	if r.Room == "" {
		r.Room = c.cfg.Room
	}
	if !c.start.IsZero() {
		r.At = int64(time.Since(c.start))
	}
	c.hist.Append(r)
	c.notify()
}

func (c *Client) notify() {
	close(c.changed)
	c.changed = make(chan struct{})
}
