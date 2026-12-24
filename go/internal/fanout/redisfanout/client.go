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
// PUBLISH/SUBSCRIBE.
//
// Deployment. Redis is OPTIONAL: the launch configuration runs without it (no AETHER_REDIS_ADDR),
// each node fanning out through its own in-memory buses, and is fully correct that way. This Client
// is the opt-in accelerator. It speaks to ONE non-cluster endpoint: a standalone Redis/Valkey, an
// ElastiCache primary (+replica) with cluster mode off, or an ElastiCache Serverless Valkey endpoint
// (TLS: use NewURL with a rediss:// URL). It does not speak cluster mode, which would need one
// subscription connection per shard. Only standalone Redis 7/8 has been tested (no AWS here).
//
// Cost of turning it on (ap-south-1 list prices, estimates): none $0; Serverless Valkey ~$9/mo at
// launch traffic; cache.t4g.small primary+replica ~$48/mo. What it buys over direct push alone is
// only latency for streams left on a node that lost the room (see TestDefaultPathWithoutRedis).
package redisfanout

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"log/slog"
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
	defaultBreakerFloor   = 100 * time.Millisecond
	defaultBreakerCeil    = 5 * time.Second
	subscribeChunk        = 256 // channels per (S)SUBSCRIBE command when re-subscribing in bulk
)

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
	breakerFloor   time.Duration
	breakerCeil    time.Duration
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

// WithReconnectBackoff sets the subscription connection's reconnect backoff range.
func WithReconnectBackoff(lo, hi time.Duration) Option {
	return func(c *config) { c.reconnectFloor, c.reconnectCeil = lo, hi }
}

// WithQueues sets the bounded publish and receive-dispatch queue lengths (messages).
func WithQueues(publish, dispatch int) Option {
	return func(c *config) { c.publishQueue, c.dispatchQueue = publish, dispatch }
}

// WithBreakerCooldown sets the publish circuit breaker's cooldown range: how long remote publishes
// are dropped after a failure before Redis is probed again (doubling per failed probe, up to hi).
func WithBreakerCooldown(lo, hi time.Duration) Option {
	return func(c *config) { c.breakerFloor, c.breakerCeil = lo, hi }
}

// WithLogger sets where state transitions (Redis lost / Redis back) are logged.
func WithLogger(l *slog.Logger) Option { return func(c *config) { c.logger = l } }

// Stats are cumulative counters, for metrics and tests.
type Stats struct {
	Published       uint64 // messages Redis accepted
	PublishDropped  uint64 // messages never sent: queue full, Redis error, or client closed
	Received        uint64 // messages from other Clients delivered to local subscribers
	Echoes          uint64 // this Client's own messages that came back from Redis (dropped)
	Malformed       uint64 // frames or protobufs that failed to decode (dropped)
	DispatchDropped uint64 // received messages dropped because the dispatch queue was full
	Sessions        uint64 // subscription connections established (1 + reconnects)
	BreakerOpens    uint64 // times the publish breaker opened (closed → open)
}

type outMsg struct {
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

	brk   *breaker // publish-path circuit breaker; owned by publishLoop
	pubQ  chan outMsg
	dispQ chan inMsg
	kick  chan struct{} // one-slot: the desired channel set changed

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

	published, publishDropped, received, echoes atomic.Uint64
	malformed, dispatchDropped, sessions        atomic.Uint64
	breakerOpens                                atomic.Uint64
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
		breakerFloor:   defaultBreakerFloor,
		breakerCeil:    defaultBreakerCeil,
	}
	for _, o := range opts {
		o(&cfg)
	}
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
		brk:     newBreaker(cfg.breakerFloor, cfg.breakerCeil, time.Now),
		pubQ:    make(chan outMsg, max(cfg.publishQueue, 1)),
		dispQ:   make(chan inMsg, max(cfg.dispatchQueue, 1)),
		kick:    make(chan struct{}, 1),
		entries: map[string]*entry{},
		dirty:   map[string]struct{}{},
		waiting: map[*entry]struct{}{},
		state:   stateConnecting,
		downCh:  make(chan struct{}),
	}
	c.events = newTier(c, kindEvent, eventChannel, fanout.NewMemory(),
		func() *aetherv1.Event { return new(aetherv1.Event) })
	c.ephem = newTier(c, kindEphemeral, ephemeralChannel, fanout.NewMemoryEphemeral(),
		func() *aetherv1.Ephemeral { return new(aetherv1.Ephemeral) })

	c.wg.Add(3)
	go c.publishLoop()
	go c.dispatchLoop()
	go c.sessionLoop()
	return c
}

// NewURL is New for a redis:// or rediss:// (TLS) URL, which carries credentials and TLS — what an
// ElastiCache Serverless or in-transit-encrypted endpoint needs. Options apply after the URL, so
// WithRedisOptions can still adjust what it set.
func NewURL(rawURL string, opts ...Option) (*Client, error) {
	u, err := redis.ParseURL(rawURL)
	if err != nil {
		return nil, fmt.Errorf("redisfanout: %w", err)
	}
	fromURL := WithRedisOptions(func(o *redis.Options) {
		o.Username, o.Password, o.DB, o.TLSConfig = u.Username, u.Password, u.DB, u.TLSConfig
	})
	return New(u.Addr, append([]Option{fromURL}, opts...)...), nil
}

// Events returns the durable tier: committed events, used by roomruntime.Tail as wake-ups.
func (c *Client) Events() fanout.Fanout { return c.events }

// Ephemerals returns the best-effort ephemeral tier (cursors, presence, reactions).
func (c *Client) Ephemerals() fanout.EphemeralFanout { return c.ephem }

// Healthy reports whether this node is currently exchanging messages with other nodes through
// Redis: the subscription connection is up AND the publish breaker is closed. It is for metrics and
// alerting only — readiness must NOT depend on it, because a node without Redis is still fully
// correct (local direct push + the log poll).
func (c *Client) Healthy() bool {
	if c.brk.open() {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.state == stateUp
}

// Stats returns a snapshot of the cumulative counters.
func (c *Client) Stats() Stats {
	return Stats{
		Published:       c.published.Load(),
		PublishDropped:  c.publishDropped.Load(),
		Received:        c.received.Load(),
		Echoes:          c.echoes.Load(),
		Malformed:       c.malformed.Load(),
		DispatchDropped: c.dispatchDropped.Load(),
		Sessions:        c.sessions.Load(),
		BreakerOpens:    c.breakerOpens.Load(),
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

// enqueue hands a framed message to the publisher without ever blocking: a full queue drops it.
func (c *Client) enqueue(channel string, msg proto.Message) {
	if c.closed.Load() || c.brk.open() { // breaker open: don't even marshal
		c.publishDropped.Add(1)
		return
	}
	body, err := proto.Marshal(msg)
	if err != nil {
		c.publishDropped.Add(1)
		return
	}
	select {
	case c.pubQ <- outMsg{channel: channel, payload: encodeFrame(c.cfg.origin, body)}:
	default:
		c.publishDropped.Add(1)
	}
}

// publishLoop drains the publish queue into pipelined batches, so a burst costs one round trip.
// It is the only goroutine that publishes, so one node's messages reach Redis in Publish order. It
// also owns the circuit breaker: a failed batch opens it, and while it is open the loop waits out
// the cooldown, discards whatever was queued before the outage, and probes Redis until it answers.
func (c *Client) publishLoop() {
	defer c.wg.Done()
	batch := make([]outMsg, 0, max(c.cfg.publishBatch, 1))
	for {
		if c.brk.open() {
			if !c.recoverPublishing() {
				return
			}
			continue
		}
		select {
		case <-c.done:
			return
		case m := <-c.pubQ:
			batch = append(batch[:0], m)
		}
	fill:
		for len(batch) < cap(batch) {
			select {
			case m := <-c.pubQ:
				batch = append(batch, m)
			default:
				break fill
			}
		}
		if err := c.sendBatch(batch); err != nil {
			c.publishDropped.Add(uint64(len(batch)))
			if c.brk.failure() {
				c.breakerOpens.Add(1)
				c.cfg.logger.Warn("redisfanout: Redis publish failing; other nodes get no wake-ups until it recovers",
					"addr", c.cfg.redis.Addr, "err", err)
			}
		} else {
			c.published.Add(uint64(len(batch)))
			c.brk.success()
		}
		clear(batch) // drop payload references while idle
	}
}

// recoverPublishing runs one half-open cycle of the open breaker: wait out the cooldown, drop what
// queued up behind the outage (stale wake-ups are worthless; the poll has covered them), then
// PING. It reports false if the Client closed meanwhile.
func (c *Client) recoverPublishing() bool {
	timer := time.NewTimer(c.brk.probeIn())
	defer timer.Stop()
	select {
	case <-c.done:
		return false
	case <-timer.C:
	}
	for drained := false; !drained; {
		select {
		case <-c.pubQ:
			c.publishDropped.Add(1)
		default:
			drained = true
		}
	}
	ctx, cancel := context.WithTimeout(c.ctx, c.cfg.commandTimeout)
	err := c.rdb.Ping(ctx).Err()
	cancel()
	if err != nil {
		c.brk.failure()
		return true
	}
	if c.brk.success() {
		c.cfg.logger.Info("redisfanout: Redis publish restored", "addr", c.cfg.redis.Addr)
	}
	return true
}

func (c *Client) sendBatch(batch []outMsg) error {
	ctx, cancel := context.WithTimeout(c.ctx, c.cfg.commandTimeout)
	defer cancel()
	sharded, err := c.sharded(ctx)
	if err != nil {
		return err
	}
	_, err = c.rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
		for _, m := range batch {
			if sharded {
				p.SPublish(ctx, m.channel, m.payload)
			} else {
				p.Publish(ctx, m.channel, m.payload)
			}
		}
		return nil
	})
	return err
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

// dispatchLoop hands received messages to local subscribers. It is separate from the socket
// reader so a slow handler can never stall reading (and so starve the liveness ping, or the
// confirmation a Subscribe is waiting for); messages arrive here in Redis delivery order.
func (c *Client) dispatchLoop() {
	defer c.wg.Done()
	for {
		select {
		case <-c.done:
			return
		case m := <-c.dispQ:
			c.dispatch(m)
		}
	}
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
