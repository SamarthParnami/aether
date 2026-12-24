// Package redisfanout carries the two fan-out tiers (fanout.Fanout and fanout.EphemeralFanout)
// between nodes over Redis pub/sub.
//
// Redis is an ACCELERATOR, never load-bearing (design D4). Three rules follow from that, and the
// code is shaped around them:
//
//   - Local subscribers never depend on Redis. A Publish is delivered in-process to this node's own
//     subscribers first (direct push, the same synchronous, subscription-order, panic-isolated
//     delivery as fanout.Memory) and only then handed to Redis for the other nodes. When the copy
//     comes back from Redis it carries this Client's origin id and is dropped, so a local
//     subscriber sees each message exactly once whether Redis is up, down or flapping.
//   - Nothing ever waits on Redis on the commit path. Publish only enqueues onto a bounded queue
//     that one background goroutine drains into pipelined (S)PUBLISH calls; a full queue drops.
//     Subscribe waits for Redis to confirm the subscription only while the subscription
//     connection is healthy, and then only for a short bound.
//   - The two tiers never share a queue (invariant 6). Each has its own bounded publish queue and
//     its own receive-dispatch queue and goroutine, and the publisher fills every batch with
//     durable wake-ups before ephemerals. So a flood on the ephemeral tier (a cursor storm, a
//     Redis stall that backs everything up) overflows — and drops — only ephemerals, and a slow
//     handler on one tier never stalls the other.
//   - Redis holds nothing that matters. Delivery is live-only pub/sub: no backlog, no keys, so
//     losing Redis (crash, failover, FLUSHALL) loses only wake-ups. The durable tier is a wake-up
//     for roomruntime.Tail, which always reads the log and re-polls it on a timer — that poll is
//     what keeps a cross-node reader correct while Redis is away. The ephemeral tier is lossy by
//     contract.
//
// A Client is one node's whole Redis presence: one publishing connection and ONE shared
// subscription connection multiplexing every room channel this node listens to (subscriptions are
// reference-counted per channel). The subscription connection is re-established with backoff and
// every channel re-subscribed after any error, so delivery resumes on its own when Redis returns.
//
// Channels are aether:{<room>}:ev (durable wake-ups) and aether:{<room>}:eph (ephemerals). Sharded
// pub/sub (SPUBLISH/SSUBSCRIBE, Redis ≥ 7) is used when the server supports it, else classic
// PUBLISH/SUBSCRIBE. The Client speaks to a single endpoint (standalone Redis or a cluster-mode-
// disabled primary); a cluster-mode deployment would need one subscription connection per shard.
//
// Wire format. Every message is a frame: a 9-byte header — byte 0 the frame version (1), bytes 1–8
// the publishing Client's origin id (big-endian uint64, what lets a Client drop its own echoes) —
// then a protobuf body of at most 1 MiB (the gateway's client-frame cap; a larger frame is dropped
// and counted as Malformed). The ephemeral tier's body is the whole aether.v1.Ephemeral. The
// durable tier's body is a wake-up only: an aether.v1.Event carrying just room_seq (the room is the
// channel's), because the only reader, roomruntime.Tail, reads the events themselves from the log.
package redisfanout

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/maintnotifications"
	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/fanout"
)

// Defaults. Every one is an upper bound on how long a Redis problem can be felt somewhere; they
// are small because Redis only ever buys latency here, never correctness.
const (
	defaultPublishQueue   = 4096
	defaultPublishBatch   = 128
	defaultCommandTimeout = 250 * time.Millisecond
	defaultDispatchQueue  = 4096
	defaultSubscribeWait  = 250 * time.Millisecond
	defaultPingInterval   = time.Second
	defaultReconnectFloor = 50 * time.Millisecond
	defaultReconnectCeil  = 2 * time.Second
	defaultIOTimeout      = 500 * time.Millisecond
	subscribeChunk        = 256 // channels per (S)SUBSCRIBE command when re-subscribing in bulk

	// minBackoff is the shortest wait between attempts at a dead Redis that any option can set:
	// a zero or negative wait would make a retry loop spin, dialing as fast as the machine can.
	minBackoff = 10 * time.Millisecond
)

// backoffRange sanitises a configured [lo, hi] retry-wait range: a non-positive bound means the
// default, lo is at least minBackoff, and hi at least lo.
func backoffRange(lo, hi, defLo, defHi time.Duration) (time.Duration, time.Duration) {
	if lo <= 0 {
		lo = defLo
	}
	if hi <= 0 {
		hi = defHi
	}
	lo = max(lo, minBackoff)
	return lo, max(hi, lo)
}

// ShardMode selects between sharded (SPUBLISH/SSUBSCRIBE) and classic pub/sub.
type ShardMode int

const (
	// ShardAuto probes the server once and uses sharded pub/sub if it supports it.
	ShardAuto ShardMode = iota
	// ShardOn forces sharded pub/sub.
	ShardOn
	// ShardOff forces classic PUBLISH/SUBSCRIBE.
	ShardOff
)

type config struct {
	redis          redis.Options
	origin         uint64
	shard          ShardMode
	publishQueue   int
	publishBatch   int
	commandTimeout time.Duration
	dispatchQueue  int
	subscribeWait  time.Duration
	pingInterval   time.Duration
	reconnectFloor time.Duration
	reconnectCeil  time.Duration
	logger         *slog.Logger
}

// Option configures a Client.
type Option func(*config)

// WithRedisOptions adjusts the go-redis options (TLS, credentials, timeouts) before the client is
// built. Addr is already set; the defaults keep every network call short and never retry
// internally — the Client's own reconnect loop does that.
func WithRedisOptions(fn func(*redis.Options)) Option { return func(c *config) { fn(&c.redis) } }

// WithShardMode overrides sharded pub/sub detection. All nodes sharing a Redis must agree, which
// ShardAuto guarantees when they talk to the same server.
func WithShardMode(m ShardMode) Option { return func(c *config) { c.shard = m } }

// WithOrigin fixes this Client's origin id (default: random). Two Clients must never share one,
// or each would drop the other's messages as its own echoes.
func WithOrigin(id uint64) Option { return func(c *config) { c.origin = id } }

// WithSubscribeWait bounds how long Subscribe waits for Redis to confirm a new channel while the
// subscription connection is healthy (it never waits while Redis is known to be down).
func WithSubscribeWait(d time.Duration) Option { return func(c *config) { c.subscribeWait = d } }

// WithPingInterval sets how long the subscription connection may sit silent before it is pinged;
// a ping with no reply within the command timeout declares the connection dead.
func WithPingInterval(d time.Duration) Option { return func(c *config) { c.pingInterval = d } }

// WithCommandTimeout bounds each publish pipeline and each (un)subscribe batch.
func WithCommandTimeout(d time.Duration) Option { return func(c *config) { c.commandTimeout = d } }

// WithReconnectBackoff sets the subscription connection's reconnect backoff range. A non-positive
// bound means the default; the floor is never below 10 ms.
func WithReconnectBackoff(lo, hi time.Duration) Option {
	return func(c *config) { c.reconnectFloor, c.reconnectCeil = lo, hi }
}

// WithQueues sets the bounded publish and receive-dispatch queue lengths (messages), per tier:
// each tier gets queues of these lengths of its own.
func WithQueues(publish, dispatch int) Option {
	return func(c *config) { c.publishQueue, c.dispatchQueue = publish, dispatch }
}

// WithLogger sets where state transitions (Redis lost / Redis back) are logged.
func WithLogger(l *slog.Logger) Option { return func(c *config) { c.logger = l } }

// Stats are cumulative counters, for metrics and tests.
type Stats struct {
	Published       uint64 // messages Redis accepted
	PublishDropped  uint64 // messages never sent (both tiers): queue full, over the size cap, Redis error, or client closed
	Received        uint64 // messages from other Clients delivered to local subscribers
	Echoes          uint64 // this Client's own messages that came back from Redis (dropped)
	Malformed       uint64 // frames that failed to decode or exceed the size cap (dropped)
	DispatchDropped uint64 // received messages dropped because their tier's dispatch queue was full (both tiers)

	// The durable tier's share of PublishDropped and DispatchDropped. Under pressure it is the
	// ephemeral tier that is meant to drop (invariant 6); these say whether a durable wake-up did.
	EventPublishDropped  uint64
	EventDispatchDropped uint64

	Sessions uint64 // subscription connections that came up (1 + reconnects); failed attempts are not counted
}

// lane is one tier's pair of bounded queues: messages waiting to be published, and messages
// received from Redis waiting for that tier's dispatch goroutine. The tiers never share one, so
// each can only ever drop its own messages.
type lane struct {
	pubQ            chan outMsg
	dispQ           chan inMsg
	publishDropped  atomic.Uint64
	dispatchDropped atomic.Uint64
}

func newLane(publish, dispatch int) *lane {
	return &lane{pubQ: make(chan outMsg, max(publish, 1)), dispQ: make(chan inMsg, max(dispatch, 1))}
}

type outMsg struct {
	lane    *lane
	channel string
	payload []byte
}

type inMsg struct {
	channel string
	payload string
}

// Client is one node's connection to the Redis fan-out. Create it with New and close it with
// Close. Events and Ephemerals return the two tiers, which share the Client's connections.
type Client struct {
	cfg    config
	rdb    *redis.Client
	ctx    context.Context // cancelled by Close: aborts in-flight Redis calls
	cancel context.CancelFunc
	done   chan struct{}
	wg     sync.WaitGroup
	closed atomic.Bool
	once   sync.Once

	events *tier[*aetherv1.Event]
	ephem  *tier[*aetherv1.Ephemeral]

	evq, ephq *lane         // the durable and the ephemeral tier's queues (never shared)
	kick      chan struct{} // one-slot: the desired channel set changed

	modeMu sync.Mutex
	mode   atomic.Int32 // 0 unknown, 1 sharded, 2 classic

	// mu guards the subscription registry and session state (see session.go).
	mu      sync.Mutex
	entries map[string]*entry
	dirty   map[string]struct{}
	waiting map[*entry]struct{} // subscribed-or-wanted channels Redis has not confirmed yet
	state   sessionState
	sess    *session
	downCh  chan struct{} // closed (and replaced) whenever a session ends

	published, received, echoes, malformed, sessions atomic.Uint64
}

// New returns a Client for the Redis at addr and starts its background goroutines. It does not
// wait for Redis: a Client whose Redis is unreachable still delivers locally and keeps trying.
func New(addr string, opts ...Option) *Client {
	cfg := config{
		redis: redis.Options{
			Addr:                  addr,
			DialTimeout:           defaultIOTimeout,
			DialerRetries:         1,
			ReadTimeout:           defaultIOTimeout,
			WriteTimeout:          defaultIOTimeout,
			ContextTimeoutEnabled: true,
			MaxRetries:            -1,
			PoolSize:              4,
			DisableIdentity:       true,
			// Maintenance push notifications are a Redis Cloud feature; skip the handshake for it.
			MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
		},
		shard:          ShardAuto,
		publishQueue:   defaultPublishQueue,
		publishBatch:   defaultPublishBatch,
		commandTimeout: defaultCommandTimeout,
		dispatchQueue:  defaultDispatchQueue,
		subscribeWait:  defaultSubscribeWait,
		pingInterval:   defaultPingInterval,
		reconnectFloor: defaultReconnectFloor,
		reconnectCeil:  defaultReconnectCeil,
		logger:         slog.Default(),
	}
	for _, o := range opts {
		o(&cfg)
	}
	cfg.reconnectFloor, cfg.reconnectCeil = backoffRange(cfg.reconnectFloor, cfg.reconnectCeil,
		defaultReconnectFloor, defaultReconnectCeil)
	if cfg.origin == 0 {
		cfg.origin = randomOrigin()
	}
	if cfg.redis.ClientName == "" {
		cfg.redis.ClientName = fmt.Sprintf("aether-fanout-%016x", cfg.origin)
	}

	ctx, cancel := context.WithCancel(context.Background())
	c := &Client{
		cfg:     cfg,
		rdb:     redis.NewClient(&cfg.redis),
		ctx:     ctx,
		cancel:  cancel,
		done:    make(chan struct{}),
		evq:     newLane(cfg.publishQueue, cfg.dispatchQueue),
		ephq:    newLane(cfg.publishQueue, cfg.dispatchQueue),
		kick:    make(chan struct{}, 1),
		entries: map[string]*entry{},
		dirty:   map[string]struct{}{},
		waiting: map[*entry]struct{}{},
		state:   stateConnecting,
		downCh:  make(chan struct{}),
	}
	c.events = newTier(c, kindEvent, c.evq, eventChannel, fanout.NewMemory(),
		func() *aetherv1.Event { return new(aetherv1.Event) }, eventWake, eventFromWake)
	c.ephem = newTier(c, kindEphemeral, c.ephq, ephemeralChannel, fanout.NewMemoryEphemeral(),
		func() *aetherv1.Ephemeral { return new(aetherv1.Ephemeral) }, nil, nil)

	c.wg.Add(4)
	go c.publishLoop()
	go c.dispatchLoop(c.evq)
	go c.dispatchLoop(c.ephq)
	go c.sessionLoop()
	return c
}

// Events returns the durable tier: committed events, used by roomruntime.Tail as wake-ups. A
// subscriber on this node gets each Event exactly as it was published here; a subscriber on another
// node gets a wake-up carrying only room_id and room_seq — all Tail needs, since it reads the events
// themselves from the log. (Shipping the whole Event would cost Redis memory, bandwidth and network
// on every commit for bytes no reader uses.)
func (c *Client) Events() fanout.Fanout { return c.events }

// Ephemerals returns the best-effort ephemeral tier (cursors, presence, reactions).
func (c *Client) Ephemerals() fanout.EphemeralFanout { return c.ephem }

// Healthy reports whether the subscription connection is up, i.e. whether this node is currently
// receiving other nodes' messages. It is for metrics and alerting only: readiness must NOT depend
// on it, because a node without Redis is still fully correct (local direct push + the log poll).
func (c *Client) Healthy() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.state == stateUp
}

// Stats returns a snapshot of the cumulative counters.
func (c *Client) Stats() Stats {
	evPub, evDisp := c.evq.publishDropped.Load(), c.evq.dispatchDropped.Load()
	return Stats{
		Published:            c.published.Load(),
		PublishDropped:       evPub + c.ephq.publishDropped.Load(),
		Received:             c.received.Load(),
		Echoes:               c.echoes.Load(),
		Malformed:            c.malformed.Load(),
		DispatchDropped:      evDisp + c.ephq.dispatchDropped.Load(),
		EventPublishDropped:  evPub,
		EventDispatchDropped: evDisp,
		Sessions:             c.sessions.Load(),
	}
}

// Close stops the background goroutines and closes the Redis connections. Messages still queued
// are dropped. The tiers keep delivering locally after Close; only the Redis leg stops.
func (c *Client) Close() error {
	var err error
	c.once.Do(func() {
		c.closed.Store(true)
		c.cancel()
		close(c.done)
		err = c.rdb.Close() // first: closing the sockets unblocks any goroutine stuck in a read
		c.wg.Wait()
	})
	return err
}

// enqueue hands a framed message to the publisher through its tier's queue without ever blocking:
// a full queue drops it, and so does a body over the frame cap (no node would accept it).
func (c *Client) enqueue(l *lane, channel string, msg proto.Message) {
	if c.closed.Load() {
		l.publishDropped.Add(1)
		return
	}
	body, err := proto.Marshal(msg)
	if err != nil || len(body) > maxBodyLen {
		l.publishDropped.Add(1)
		return
	}
	select {
	case l.pubQ <- outMsg{lane: l, channel: channel, payload: encodeFrame(c.cfg.origin, body)}:
	default:
		l.publishDropped.Add(1)
	}
}

// publishLoop drains the publish queues into pipelined batches, so a burst costs one round trip.
// It is the only goroutine that publishes, so each tier's messages reach Redis in Publish order.
// Durable wake-ups go first: with a backlog in both queues (a Redis stall, an ephemeral burst) a
// batch fills with events before any ephemeral, so the lossy tier is the one that waits.
func (c *Client) publishLoop() {
	defer c.wg.Done()
	batch := make([]outMsg, 0, max(c.cfg.publishBatch, 1))
	for {
		select {
		case <-c.done:
			return
		case m := <-c.evq.pubQ:
			batch = append(batch[:0], m)
		case m := <-c.ephq.pubQ:
			batch = append(batch[:0], m)
		}
		batch = fillBatch(batch, c.evq.pubQ)
		batch = fillBatch(batch, c.ephq.pubQ)
		c.sendBatch(batch)
		clear(batch) // drop payload references while idle
	}
}

func fillBatch(batch []outMsg, q <-chan outMsg) []outMsg {
	for len(batch) < cap(batch) {
		select {
		case m := <-q:
			batch = append(batch, m)
		default:
			return batch
		}
	}
	return batch
}

func (c *Client) sendBatch(batch []outMsg) {
	ctx, cancel := context.WithTimeout(c.ctx, c.cfg.commandTimeout)
	defer cancel()
	sharded, err := c.sharded(ctx)
	if err != nil {
		for _, m := range batch {
			m.lane.publishDropped.Add(1)
		}
		return
	}
	cmds, _ := c.rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
		for _, m := range batch {
			if sharded {
				p.SPublish(ctx, m.channel, m.payload)
			} else {
				p.Publish(ctx, m.channel, m.payload)
			}
		}
		return nil
	})
	// Count per command: a pipeline can fail part-way, or Redis refuse one command, and only the
	// messages Redis took were published.
	for i, m := range batch {
		if i < len(cmds) && cmds[i].Err() == nil {
			c.published.Add(1)
		} else {
			m.lane.publishDropped.Add(1)
		}
	}
}

const (
	modeSharded int32 = 1
	modeClassic int32 = 2
)

// sharded reports whether to use sharded pub/sub, probing the server once (an SPUBLISH to a
// channel no room can have) when the mode is automatic. A probe that fails for any reason other
// than "unknown command" is not cached, so it is retried on the next call.
func (c *Client) sharded(ctx context.Context) (bool, error) {
	switch c.cfg.shard {
	case ShardOn:
		return true, nil
	case ShardOff:
		return false, nil
	}
	if m := c.mode.Load(); m != 0 {
		return m == modeSharded, nil
	}
	c.modeMu.Lock()
	defer c.modeMu.Unlock()
	if m := c.mode.Load(); m != 0 {
		return m == modeSharded, nil
	}
	err := c.rdb.SPublish(ctx, probeChannel, "").Err()
	switch {
	case err == nil:
		c.mode.Store(modeSharded)
	case isUnknownCommand(err):
		c.mode.Store(modeClassic)
	default:
		return false, err
	}
	return c.mode.Load() == modeSharded, nil
}

// dispatchLoop hands one tier's received messages to local subscribers, in Redis delivery order.
// It is separate from the socket reader so a slow handler can never stall reading (and so starve
// the liveness ping, or the confirmation a Subscribe is waiting for), and there is one per tier so
// a slow handler on one tier never delays the other. Within a tier, handlers must not block
// (roomruntime's only coalesce a wake or hand off to a bounded buffer).
func (c *Client) dispatchLoop(l *lane) {
	defer c.wg.Done()
	for {
		select {
		case <-c.done:
			return
		case m := <-l.dispQ:
			c.dispatch(m)
		}
	}
}

// laneOf is the tier queue a received channel's messages go to (nil: not a channel we name).
func (c *Client) laneOf(channel string) *lane {
	switch {
	case strings.HasSuffix(channel, eventSuffix):
		return c.evq
	case strings.HasSuffix(channel, ephemeralSuffix):
		return c.ephq
	}
	return nil
}

func (c *Client) dispatch(m inMsg) {
	c.mu.Lock()
	e := c.entries[m.channel]
	var room string
	var k kind
	if e != nil {
		room, k = e.room, e.kind
	}
	c.mu.Unlock()
	if e == nil {
		return // nobody here listens to this channel any more
	}

	origin, body, err := decodeFrame([]byte(m.payload))
	if err != nil {
		c.malformed.Add(1)
		return
	}
	if origin == c.cfg.origin {
		c.echoes.Add(1) // already delivered in-process when it was published
		return
	}
	var ok bool
	switch k {
	case kindEvent:
		ok = c.events.deliverRemote(room, body)
	case kindEphemeral:
		ok = c.ephem.deliverRemote(room, body)
	}
	if !ok {
		c.malformed.Add(1)
		return
	}
	c.received.Add(1)
}

func randomOrigin() uint64 {
	var b [8]byte
	for {
		if _, err := rand.Read(b[:]); err != nil {
			panic("redisfanout: crypto/rand failed: " + err.Error())
		}
		if v := binary.BigEndian.Uint64(b[:]); v != 0 {
			return v
		}
	}
}
