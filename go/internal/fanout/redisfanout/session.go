package redisfanout

import (
	"context"
	"errors"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
)

// The subscription side. One goroutine (sessionLoop) owns the shared subscription connection and is
// the only writer of (un)subscribe commands; one reader goroutine per session reads replies and
// messages off it. Callers never touch the connection: Subscribe/Cancel only update the registry of
// wanted channels and kick the session goroutine, which reconciles Redis with the registry. So a
// caller never blocks on a slow or dead Redis, and every (re)connect simply re-subscribes whatever
// the registry holds at that moment.

type sessionState uint8

const (
	stateConnecting sessionState = iota // no session has come up yet
	stateUp                             // subscription connection confirmed working
	stateDown                           // the last session failed; reconnecting with backoff
)

// entry is one Redis channel some local subscriber wants. Guarded by Client.mu.
type entry struct {
	ch   string
	room string
	kind kind
	refs int // live local subscriptions on this channel

	subscribed bool   // a (S)SUBSCRIBE was sent for it in the current session
	subGen     uint64 // the reconcile generation that sent it
	confirmed  bool   // Redis acknowledged it (ready is closed)
	ready      chan struct{}
}

// session is one subscription connection's lifetime.
type session struct {
	ps       *redis.PubSub
	sharded  bool
	gen      uint64       // reconcile generations sent on this connection (session goroutine only)
	lastRead atomic.Int64 // unix nanos of the last reply or message read off the connection
	up       bool         // Redis has answered on this connection (guarded by Client.mu)
}

// pingToken is the PING payload that marks the end of reconcile generation gen. Redis answers a
// connection's commands in order, so when the reader sees this pong every (un)subscribe sent
// before it has taken effect — that is what confirms a subscription.
const pingTokenPrefix = "aether-gen:"

func pingToken(gen uint64) string { return pingTokenPrefix + strconv.FormatUint(gen, 10) }

func parsePingToken(payload string) (uint64, bool) {
	s, ok := strings.CutPrefix(payload, pingTokenPrefix)
	if !ok {
		return 0, false
	}
	gen, err := strconv.ParseUint(s, 10, 64)
	return gen, err == nil
}

var errPongTimeout = errors.New("redisfanout: subscription connection did not answer a ping")

// acquire takes a reference on channel ch and reports what Subscribe should wait on: ready closes
// when Redis confirms the channel, down closes if the session dies first, and wait is false when
// there is nothing worth waiting for (already confirmed, Redis known down, or the Client closed).
func (c *Client) acquire(ch, room string, k kind) (ready, down <-chan struct{}, wait bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e := c.entries[ch]
	if e == nil {
		e = &entry{ch: ch, room: room, kind: k, ready: make(chan struct{})}
		c.entries[ch] = e
		c.waiting[e] = struct{}{}
	}
	e.refs++
	if !e.subscribed {
		c.markDirtyLocked(ch)
	}
	wait = !e.confirmed && c.state != stateDown && !c.closed.Load()
	return e.ready, c.downCh, wait
}

// release drops a reference on ch. The last one leaves the unsubscribe to the session goroutine
// (or forgets the channel at once if it was never subscribed on the current connection).
func (c *Client) release(ch string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e := c.entries[ch]
	if e == nil {
		return
	}
	e.refs--
	if e.refs > 0 {
		return
	}
	if !e.subscribed {
		// Never reached Redis on this connection: forget it now, so churn during an outage (when
		// no reconcile runs) cannot accumulate state.
		delete(c.entries, ch)
		delete(c.dirty, ch)
		delete(c.waiting, e)
		return
	}
	c.markDirtyLocked(ch)
}

func (c *Client) markDirtyLocked(ch string) {
	c.dirty[ch] = struct{}{}
	select {
	case c.kick <- struct{}{}:
	default: // a reconcile is already pending
	}
}

// sessionLoop keeps a subscription session running for the Client's lifetime, reconnecting with
// jittered exponential backoff (reset once a session has come up).
func (c *Client) sessionLoop() {
	defer c.wg.Done()
	backoff := c.cfg.reconnectFloor
	for {
		wasUp, err := c.runSession()
		if c.ctx.Err() != nil {
			return
		}
		c.sessionEnded(err)
		if wasUp {
			backoff = c.cfg.reconnectFloor
		}
		wait := backoff/2 + rand.N(backoff/2+1) // jitter: spread a fleet's reconnects
		select {
		case <-c.done:
			return
		case <-time.After(wait):
		}
		backoff = min(backoff*2, c.cfg.reconnectCeil)
	}
}

// runSession runs one subscription connection until it fails or the Client closes.
func (c *Client) runSession() (wasUp bool, err error) {
	pctx, cancel := context.WithTimeout(c.ctx, c.cfg.commandTimeout)
	sharded, err := c.sharded(pctx)
	cancel()
	if err != nil {
		return false, err
	}

	s := &session{ps: c.rdb.Subscribe(c.ctx), sharded: sharded}
	c.mu.Lock()
	c.sess = s
	for ch, e := range c.entries { // a new connection holds no subscriptions: want them all again
		if e.refs > 0 {
			c.dirty[ch] = struct{}{}
		} else {
			delete(c.entries, ch)
		}
	}
	c.mu.Unlock()

	s.lastRead.Store(time.Now().UnixNano())
	var readErr error
	readDone := make(chan struct{})
	go func() {
		readErr = c.readLoop(s)
		close(readDone)
	}()
	watchdog := time.NewTicker(max(c.cfg.pingInterval/4, time.Millisecond))
	defer watchdog.Stop()
	var pingAt time.Time // when the outstanding liveness ping was sent; zero if none
	defer func() {
		_ = s.ps.Close() // unblocks the reader
		<-readDone
		c.mu.Lock()
		wasUp = wasUp || c.state == stateUp
		c.mu.Unlock()
	}()

	force := true // the first reconcile always pings, which is what brings the session up
	for {
		if err := c.reconcile(s, force); err != nil {
			return false, err
		}
		force = false
		select {
		case <-c.done:
			return false, c.ctx.Err()
		case <-readDone:
			return false, readErr
		case <-c.kick:
		case now := <-watchdog.C:
			if err := c.checkLiveness(s, now, &pingAt); err != nil {
				return false, err
			}
		}
	}
}

// checkLiveness is the subscription connection's watchdog. A connection silent for pingInterval is
// pinged; if nothing at all has been read off it commandTimeout after that ping, it is declared
// dead — so a Redis that vanished without closing the socket (a blackhole, a frozen node, a silent
// partition) is noticed within about pingInterval + commandTimeout. The reader itself never uses a
// read deadline: a deadline firing mid-reply would desynchronise the protocol stream, and coupling
// the pong wait to the ping interval made a loaded process tear down healthy connections.
func (c *Client) checkLiveness(s *session, now time.Time, pingAt *time.Time) error {
	last := time.Unix(0, s.lastRead.Load())
	if !pingAt.IsZero() {
		if last.After(*pingAt) {
			*pingAt = time.Time{} // answered (any read proves the connection is alive)
		} else if now.Sub(*pingAt) > c.cfg.commandTimeout {
			return errPongTimeout
		}
		return nil
	}
	if now.Sub(last) < c.cfg.pingInterval {
		return nil
	}
	ctx, cancel := context.WithTimeout(c.ctx, c.cfg.commandTimeout)
	defer cancel()
	if err := s.ps.Ping(ctx); err != nil {
		return err
	}
	*pingAt = now
	return nil
}

// reconcile brings Redis in line with the registry for the channels marked dirty, then pings with
// this generation's token so the reader can confirm them.
func (c *Client) reconcile(s *session, force bool) error {
	c.mu.Lock()
	var subs, unsubs []string
	for ch := range c.dirty {
		e := c.entries[ch]
		switch {
		case e == nil:
		case e.refs > 0 && !e.subscribed:
			subs = append(subs, ch)
		case e.refs == 0:
			if e.subscribed {
				unsubs = append(unsubs, ch)
			}
			delete(c.entries, ch)
		}
	}
	clear(c.dirty)
	if len(subs) == 0 && len(unsubs) == 0 && !force {
		c.mu.Unlock()
		return nil
	}
	s.gen++
	gen := s.gen
	for _, ch := range subs {
		e := c.entries[ch]
		e.subscribed, e.subGen = true, gen
	}
	c.mu.Unlock()

	ctx, cancel := context.WithTimeout(c.ctx, c.cfg.commandTimeout)
	defer cancel()
	for chunk := range slices.Chunk(unsubs, subscribeChunk) {
		if err := s.unsubscribe(ctx, chunk); err != nil {
			return err
		}
	}
	for chunk := range slices.Chunk(subs, subscribeChunk) {
		if err := s.subscribe(ctx, chunk); err != nil {
			return err
		}
	}
	return s.ps.Ping(ctx, pingToken(gen))
}

func (s *session) subscribe(ctx context.Context, chs []string) error {
	if s.sharded {
		return s.ps.SSubscribe(ctx, chs...)
	}
	return s.ps.Subscribe(ctx, chs...)
}

func (s *session) unsubscribe(ctx context.Context, chs []string) error {
	if s.sharded {
		return s.ps.SUnsubscribe(ctx, chs...)
	}
	return s.ps.Unsubscribe(ctx, chs...)
}

// readLoop reads the subscription connection until it fails (or is closed under it by the
// session goroutine, which is how a dead-but-open connection is torn down — see checkLiveness).
func (c *Client) readLoop(s *session) error {
	for {
		msg, err := s.ps.Receive(c.ctx)
		if err != nil {
			return err
		}
		s.lastRead.Store(time.Now().UnixNano())
		switch m := msg.(type) {
		case *redis.Message:
			l := c.laneOf(m.Channel)
			switch {
			case l == nil: // not a channel this package names
			case len(m.Payload) > maxFrameLen:
				c.malformed.Add(1) // over the cap: dropped before it is queued, let alone decoded
			default:
				select {
				case l.dispQ <- inMsg{channel: m.Channel, payload: m.Payload}:
				default:
					l.dispatchDropped.Add(1) // only this tier's queue is full
				}
			}
		case *redis.Pong:
			if gen, ok := parsePingToken(m.Payload); ok {
				c.confirm(s, gen)
			}
		}
	}
}

// confirm marks every channel subscribed in generations ≤ gen as live, waking their Subscribe
// callers, and marks the session up.
func (c *Client) confirm(s *session, gen uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.sess != s {
		return // a stale reader from a finished session
	}
	if !s.up {
		s.up = true
		c.sessions.Add(1) // counted once Redis has answered on it, not when it was attempted
	}
	if c.state != stateUp {
		if c.state == stateDown {
			c.cfg.logger.Info("redisfanout: Redis subscription restored; cross-node delivery resumed",
				"addr", c.cfg.redis.Addr)
		}
		c.state = stateUp
	}
	for e := range c.waiting {
		switch {
		case c.entries[e.ch] != e:
			delete(c.waiting, e) // released and forgotten: nobody waits on it any more
		case e.subscribed && e.subGen <= gen:
			e.confirmed = true
			close(e.ready)
			delete(c.waiting, e)
		}
	}
}

// sessionEnded resets the registry to "nothing subscribed" after a session fails, so the next
// session re-subscribes everything, and wakes any Subscribe still waiting on the dead one.
func (c *Client) sessionEnded(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.state != stateDown {
		c.cfg.logger.Warn("redisfanout: Redis subscription lost; delivering locally only until it returns",
			"addr", c.cfg.redis.Addr, "err", err)
	}
	c.state = stateDown
	c.sess = nil
	close(c.downCh)
	c.downCh = make(chan struct{})
	clear(c.dirty)
	clear(c.waiting)
	for ch, e := range c.entries {
		if e.refs == 0 {
			delete(c.entries, ch)
			continue
		}
		e.subscribed, e.subGen = false, 0
		if e.confirmed {
			e.confirmed = false
			e.ready = make(chan struct{})
		}
		c.waiting[e] = struct{}{}
	}
}

func isUnknownCommand(err error) bool {
	var re redis.Error
	return errors.As(err, &re) && strings.Contains(strings.ToLower(re.Error()), "unknown command")
}
