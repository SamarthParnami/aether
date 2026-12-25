package node

import (
	"context"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/fanout"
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

// openBackends builds the configured store and delivery buses. reapEvery is the in-memory
// registry's sweep interval (memoryReapInterval outside tests).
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
			stop := startReaper(mem, reapEvery)
			b.Close = func(context.Context) error { stop(); return nil }
		}
	case StoreDynamoDB:
		// All three durable pieces or none: a node with its log in DynamoDB but its leases in memory
		// would let two nodes own one room, and one with leases in DynamoDB but its log in memory
		// would lose every event on restart.
		var err error
		if b, err = dynamoBackends(ctx, cfg, log); err != nil {
			return Backends{}, err
		}
	default:
		return Backends{}, fmt.Errorf("AETHER_STORE: unknown store %q", cfg.Store)
	}
	if cfg.RedisAddr != "" {
		if _, err := redisURL(cfg); err != nil {
			return Backends{}, err
		}
		// Seam: redisfanout.NewURL(url) replaces b.Fanout/b.Ephemeral (#73/#83). Refused rather than
		// ignored, so an operator who configured Redis learns it is not in use.
		return Backends{}, fmt.Errorf("AETHER_REDIS_ADDR=%s: Redis fan-out is %w; unset it to run with local push + log poll",
			cfg.RedisAddr, errNotWired)
	}
	return b, nil
}

// redisURL builds the URL redisfanout.NewURL takes from AETHER_REDIS_ADDR, _TLS and _PASSWORD_FILE.
// The password is read here, at start, and lives only in the returned URL — callers must never log
// it (log cfg.RedisAddr instead). A configured password file that is missing or empty is an
// ErrInvalidConfig: starting without AUTH against a server that requires it would fail every
// publish later instead of failing now.
func redisURL(cfg Config) (string, error) {
	u := url.URL{Scheme: "redis", Host: cfg.RedisAddr}
	if cfg.RedisTLS {
		u.Scheme = "rediss"
	}
	if cfg.RedisAuthFile != "" {
		raw, err := os.ReadFile(cfg.RedisAuthFile) //nolint:gosec // the path is operator configuration
		if err != nil {
			return "", fmt.Errorf("%w: AETHER_REDIS_PASSWORD_FILE: %w", ErrInvalidConfig, err)
		}
		pw := strings.TrimRight(string(raw), "\r\n")
		if pw == "" {
			return "", fmt.Errorf("%w: AETHER_REDIS_PASSWORD_FILE: %s is empty", ErrInvalidConfig, cfg.RedisAuthFile)
		}
		u.User = url.UserPassword("", pw)
	}
	return u.String(), nil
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
