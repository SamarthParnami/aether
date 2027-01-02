package gateway

import (
	"context"
	"time"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
)

// A connection can carry many rooms: a backend sits in hundreds on one. So each room has a line of its own.
// Its frames are served in the order they came, off the read loop, and wait for nothing in another room: not
// for its owner that hangs, nor for a snapshot that takes long. (A client's writes to one room must stay in
// order. Between two rooms there is no order to keep, in the log or anywhere else.)
//
// Frames without a room, such as a Refresh, have a line too, under "".
const (
	// maxRooms is how many rooms one connection may have joined at a time. Each is a stream from its owner
	// and a goroutine or two.
	maxRooms = 1000
	// maxQueued bounds the frames that wait in all lines of a connection, and maxQueuedBytes their size. A
	// client that comes back sends a Join for every room at once.
	maxQueued      = 2 * maxRooms
	maxQueuedBytes = opsQueue * maxFrameBytes
)

// line is one room of a connection. conn.mu guards all of it.
type line struct {
	frames  []queued
	serving bool  // a goroutine works through frames
	seat    *seat // nil: not joined
	joining bool  // a Join was let in, and is not answered yet (admit)
}

type queued struct {
	m    *aetherv1.ClientMessage
	size int
	// A frame is decided by the token that counted when it came, in whatever room it is. One that came after a
	// Refresh waits for its answer.
	token *reign
	next  *reign // for a Refresh: what its answer begins
}

// reign is the time in which one token counts. who may be read once begun is closed.
type reign struct {
	begun chan struct{}
	who   *Principal
}

// seat is a joined room: its relay, and what the Join asked for (see aetherv1.Join). It never changes.
type seat struct {
	leave   context.CancelFunc
	shared  bool
	signals bool
}

// roomOf returns the room a frame is for.
func roomOf(m *aetherv1.ClientMessage) string {
	switch b := m.GetBody().(type) {
	case *aetherv1.ClientMessage_Join:
		return b.Join.GetRoomId()
	case *aetherv1.ClientMessage_Leave:
		return b.Leave.GetRoomId()
	case *aetherv1.ClientMessage_Commit:
		return b.Commit.GetRoomId()
	case *aetherv1.ClientMessage_Broadcast:
		return b.Broadcast.GetRoomId()
	}
	return ""
}

// enqueue puts a decoded frame into its room's line without blocking the read loop, the only caller. The
// outcome under pressure depends on the tier:
//
//   - An ephemeral Broadcast is droppable (design §9: ephemerals are dropped first under load). It is
//     dropped once ephemeralOpsLimit frames are waiting, well before the line is full: otherwise a
//     cursor stream against a frozen owner fills the whole line, one 1s Broadcast at a time, and
//     the client's next Commit finds it full and is disconnected. So a cursor flood is dropped,
//     never fatal.
//   - A durable frame is not droppable. One that finds its line full, or too much waiting on the connection,
//     disconnects the client (it resumes from lastSeq on reconnect), rather than blocking the read loop and
//     starving WS keepalive.
func (c *conn) enqueue(ctx, live context.Context, m *aetherv1.ClientMessage, size int) {
	room := roomOf(m)
	_, droppable := m.GetBody().(*aetherv1.ClientMessage_Broadcast)
	f := queued{m: m, size: size, token: c.token}
	if m.GetRefresh() != nil {
		f.next = &reign{begun: make(chan struct{})}
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	l := c.lines[room]
	waiting := 0
	if l != nil {
		waiting = len(l.frames)
	}
	crowded := c.queued >= maxQueued || c.queuedBytes+size > maxQueuedBytes
	if droppable && (crowded || waiting >= ephemeralOpsLimit) {
		return
	}
	if crowded || waiting >= opsQueue {
		c.cancel()
		return
	}
	if f.next != nil {
		c.token = f.next
	}
	if l == nil {
		l = &line{}
		c.lines[room] = l
	}
	l.frames = append(l.frames, f)
	c.queued++
	c.queuedBytes += size
	if !l.serving {
		l.serving = true
		c.serving.Add(1)
		go func() {
			defer c.serving.Done()
			c.serve(ctx, live, room, l)
		}()
	}
}

// serve works through a room's line, and ends when it is empty. Owner calls run under ctx (run's opsCtx);
// relays started by a Join, and answers, run under live, the connection's context, which ends the moment the
// client is gone. What was queued by then is served all the same, until the drain bound has passed.
func (c *conn) serve(ctx, live context.Context, room string, l *line) {
	for {
		c.mu.Lock()
		if len(l.frames) == 0 || ctx.Err() != nil || c.drainOver() {
			l.serving = false
			if l.seat == nil && len(l.frames) == 0 {
				delete(c.lines, room)
			}
			c.mu.Unlock()
			return
		}
		f := l.frames[0]
		l.frames[0] = queued{}
		l.frames = l.frames[1:]
		c.queued--
		c.queuedBytes -= f.size
		c.mu.Unlock()

		select {
		case <-f.token.begun:
		case <-ctx.Done():
			return
		}
		c.dispatch(ctx, live, l, f.token.who, f.m)
		if f.next != nil {
			f.next.who = c.who()
			close(f.next.begun)
		}
	}
}

// drainOver reports whether the client has gone and the drain bound (c.drainUntil) has passed, so
// that no more frames may be started. Reading drainUntil is safe once readDone is closed: run
// writes it before the close.
func (c *conn) drainOver() bool {
	select {
	case <-c.readDone:
		return !time.Now().Before(c.drainUntil)
	default:
		return false
	}
}

// admit lets a Join in, or returns the code and the text of its refusal. A room that was let in counts as joined
// for a Refresh that comes meanwhile; joinOver ends that.
//
// A room outlasts the token it was joined on. So if a new one counts by the time the room is noted down, that
// one is asked too. A Refresh looks at the rooms under the same lock before it swaps the tokens, so no room is
// ever held on a token that was not asked about it.
func (c *conn) admit(ctx context.Context, l *line, who *Principal, join *aetherv1.Join) (code, why string) {
	for ; ; who = c.who() {
		// Authorize first: a denied Join must not pin the connection's client_id.
		if code := c.authorizeAs(ctx, *who, join.GetRoomId(), ActionJoin, nil); code != "" {
			return code, "join not permitted"
		}
		if join.GetSessionNonce() == "" {
			// Without a nonce, all of a principal's sessions collapse onto one client_id and their
			// client_seq counters collide in the owner's dedup space — silently dropping commits. Make
			// the session-separation contract a server-enforced requirement, not a client courtesy.
			return "INVALID", "session_nonce required"
		}
		clientID := deriveClientID(c.srv.secret, who.ID, join.GetSessionNonce())
		if code, why, again := c.noteJoin(l, who, clientID); !again {
			return code, why
		}
	}
}

func (c *conn) noteJoin(l *line, who *Principal, clientID string) (code, why string, again bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.who() != who {
		return "", "", true
	}
	// Pin the dedup identity on the FIRST Join. A later Join with a different nonce would shift
	// c.clientID mid-session, so a subsequent commit (even to an earlier room) would go out under a
	// different identity and a replay wouldn't dedup — breaking exactly-once. Reject the mismatch
	// rather than letting last-Join-win.
	if c.clientID == "" {
		c.clientID = clientID
	} else if clientID != c.clientID {
		return "INVALID", "session_nonce must match the connection's first Join", false
	}
	if l.seat == nil {
		if c.rooms >= maxRooms {
			return "INVALID", "this connection has as many rooms as it can", false
		}
		c.rooms++
	}
	l.joining = true
	return "", "", false
}

// joinOver ends what admit began.
func (c *conn) joinOver(l *line) {
	c.mu.Lock()
	defer c.mu.Unlock()
	l.joining = false
	if l.seat == nil {
		c.rooms--
	}
}

// sit gives an admitted room its seat. A Join again replaces the one before.
func (c *conn) sit(l *line, s *seat) {
	c.mu.Lock()
	before := l.seat
	l.seat = s
	c.mu.Unlock()
	if before != nil {
		before.leave()
	}
}

// seatIn returns what the room has on this connection: nil if it is not joined.
func (c *conn) seatIn(l *line) *seat {
	c.mu.Lock()
	defer c.mu.Unlock()
	return l.seat
}

// unseat ends the room on this connection, if s is still what it has.
func (c *conn) unseat(room string, s *seat) {
	c.mu.Lock()
	defer c.mu.Unlock()
	l := c.lines[room]
	if s == nil || l == nil || l.seat != s {
		return
	}
	l.seat = nil
	if !l.joining {
		c.rooms--
	}
	if !l.serving {
		delete(c.lines, room)
	}
	s.leave()
}

// uncheckedLocked returns the rooms that are joined, or being joined, and not in checked. Caller must hold c.mu.
func (c *conn) uncheckedLocked(checked map[string]bool) (rooms []string) {
	for room, l := range c.lines {
		if (l.seat != nil || l.joining) && !checked[room] {
			rooms = append(rooms, room)
		}
	}
	return rooms
}
