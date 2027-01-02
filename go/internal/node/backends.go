package node

import (
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/fanout"
	"github.com/SamarthParnami/aether/go/internal/fanout/redisfanout"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/membership"
)

// Backends is everything a node keeps outside its own memory: the durable log, the lease
// coordinator, the membership registry, and the two delivery buses. Every field is an interface the
// domain packages already define, so swapping memory for DynamoDB/Redis changes this file and
// nothing that consumes it.
//
// Tests inject one shared Backends into several in-process nodes (WithBackends) to run a cluster
// without any external service.
type Backends struct {
	Log       logstore.LogStore
	Coord     coord.Coordinator
	Members   membership.Registry
	Fanout    fanout.Fanout
	Ephemeral fanout.EphemeralFanout

	// Redis is the Redis fan-out client behind Fanout and Ephemeral, for metrics only (its health
	// and counters); nil without AETHER_REDIS_ADDR. Nothing may gate on it: a node without Redis
	// is fully correct.
	Redis *redisfanout.Client

	// Close releases clients/connections. Called last, after the drain. Nil means nothing to close.
	Close func(context.Context) error
}

// MemoryBackends returns a fresh in-memory set: a single-node store whose state dies with the
// process. Several nodes given the SAME value share a log, leases and membership, which is how the
// in-process cluster tests stand in for DynamoDB.
func MemoryBackends() Backends {
	return Backends{
		Log:       logstore.NewMemory(),
		Coord:     coord.NewMemory(),
		Members:   membership.NewMemory(),
		Fanout:    fanout.NewMemory(),
		Ephemeral: fanout.NewMemoryEphemeral(),
	}
}

// memoryReapInterval is how often a node sweeps the in-memory registry it owns. Reaping only deletes
// rows past the registry's retention (an hour by default), so a minute is plenty.
const memoryReapInterval = time.Minute

// openBackends builds the configured store and delivery buses. reapEvery is how often this node deletes
// dead member rows; 0 is the default of the store (memoryReapInterval, membership.DefaultSweepInterval).
func openBackends(ctx context.Context, cfg Config, reapEvery time.Duration, log *slog.Logger) (Backends, error) {
	var b Backends
	switch cfg.Store {
	case StoreMemory:
		b = MemoryBackends()
		// This node made the registry, so this node sweeps it — the in-memory stand-in for
		// DynamoDB's TTL deleter. On time.Now, never on the node's lease clock: that clock can be
		// skewed (chaos builds) or faked (tests), and a sweep that runs ahead of a node's clock by
		// more than the retention deletes live rows (membership.Memory.Reap). Injected Backends
		// (WithBackends) are swept by whoever made them.
		if mem, ok := b.Members.(*membership.Memory); ok {
			stop := startReaper(mem, cmp.Or(reapEvery, memoryReapInterval))
			b.Close = func(context.Context) error { stop(); return nil }
		}
	case StoreDynamoDB:
		// All three durable pieces or none: a node with its log in DynamoDB but its leases in memory
		// would let two nodes own one room, and one with leases in DynamoDB but its log in memory
		// would lose every event on restart.
		var err error
		if b, err = dynamoBackends(ctx, cfg, reapEvery, log); err != nil {
			return Backends{}, err
		}
	default:
		return Backends{}, fmt.Errorf("AETHER_STORE: unknown store %q", cfg.Store)
	}
	if cfg.RedisAddr != "" {
		rc, err := openRedis(cfg, log)
		if err != nil {
			if b.Close != nil {
				_ = b.Close(context.Background())
			}
			return Backends{}, err
		}
		b.Fanout, b.Ephemeral, b.Redis = rc.Events(), rc.Ephemerals(), rc
		inner := b.Close
		b.Close = func(ctx context.Context) error {
			err := rc.Close()
			if inner != nil {
				err = errors.Join(err, inner(ctx))
			}
			return err
		}
	}
	return b, nil
}

// openRedis starts the Redis fan-out client (#73) for both delivery tiers. It does not wait for
// Redis: an unreachable or misconfigured Redis costs only cross-node wake-ups, because every
// Publish is pushed to this node's own subscribers first and every reader also polls the log
// (design D4), so a node starts and serves with Redis down. The client logs its own connection
// state; /metrics carries aether_redis_up.
//
// COST (docs/09-cost.md §3.2, Mumbai): the server is #63's cache.m7g.large Valkey pair, $192/mo
// at any scale up to ~5,000 classes; Redis is billed by the node-hour, not per request. Per class-
// hour this adds one PUBLISH per commit (a ~20 B wake-up frame, 600 commits) plus one per
// ephemeral, and one SUBSCRIBE per room this node tails. Buys: cross-node wake-ups in
// milliseconds instead of the 3s log poll — which today wakes nothing, since every Subscribe
// stream ends at the owner (docs/05 §3); it is wired so moving streams off the owner needs no
// node change.
func openRedis(cfg Config, log *slog.Logger) (*redisfanout.Client, error) {
	opts, err := redisOptions(cfg)
	if err != nil {
		return nil, err
	}
	log.Info("redis fan-out configured", "redis_addr", cfg.RedisAddr, "tls", cfg.RedisTLS, "auth", cfg.RedisAuthFile != "")
	return redisfanout.New(cfg.RedisAddr,
		redisfanout.WithRedisOptions(opts),
		redisfanout.WithLogger(log.With("component", "redisfanout")),
	), nil
}

// redisOptions returns the AUTH and TLS settings for the Redis client from AETHER_REDIS_TLS and
// _PASSWORD_FILE. The password is read here, at start, and handed to the client out of band
// (redis.Options.Password), never inside a redis:// URL: a URL ends up in error strings and
// logs. Callers log cfg.RedisAddr, never the options. A configured password file that is missing
// or empty is an ErrInvalidConfig: starting without AUTH against a server that requires it would
// fail every publish later instead of failing now.
func redisOptions(cfg Config) (func(*redis.Options), error) {
	var pw string
	if cfg.RedisAuthFile != "" {
		raw, err := os.ReadFile(cfg.RedisAuthFile) //nolint:gosec // the path is operator configuration
		if err != nil {
			return nil, fmt.Errorf("%w: AETHER_REDIS_PASSWORD_FILE: %w", ErrInvalidConfig, err)
		}
		pw = strings.TrimRight(string(raw), "\r\n")
		if pw == "" {
			return nil, fmt.Errorf("%w: AETHER_REDIS_PASSWORD_FILE: %s is empty", ErrInvalidConfig, cfg.RedisAuthFile)
		}
	}
	var tlsCfg *tls.Config
	if cfg.RedisTLS {
		host, _, err := net.SplitHostPort(cfg.RedisAddr)
		if err != nil {
			return nil, fmt.Errorf("%w: AETHER_REDIS_ADDR: %w", ErrInvalidConfig, err)
		}
		tlsCfg = &tls.Config{MinVersion: tls.VersionTLS12, ServerName: host}
	}
	return func(o *redis.Options) {
		o.Password = pw
		o.TLSConfig = tlsCfg
	}, nil
}

// startReaper sweeps mem every interval on the process's real clock until the returned stop is
// called (idempotent).
func startReaper(mem *membership.Memory, interval time.Duration) (stop func()) {
	quit := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-quit:
				return
			case <-t.C:
				mem.Reap(time.Now())
			}
		}
	}()
	var once sync.Once
	return func() {
		once.Do(func() { close(quit) })
		<-done
	}
}
