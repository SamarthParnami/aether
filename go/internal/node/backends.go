package node

import (
	"context"
	"fmt"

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

// openBackends builds the configured store and delivery buses.
func openBackends(_ context.Context, cfg Config) (Backends, error) {
	var b Backends
	switch cfg.Store {
	case StoreMemory:
		b = MemoryBackends()
	case StoreDynamoDB:
		// Seam: the DynamoDB logstore, coord and membership adapters land in their own lanes; each
		// becomes one constructor call here over cfg.AWS / cfg.DynamoDB.
		return Backends{}, fmt.Errorf("AETHER_STORE=dynamodb: %w", errNotWired)
	default:
		return Backends{}, fmt.Errorf("AETHER_STORE: unknown store %q", cfg.Store)
	}
	if cfg.RedisAddr != "" {
		// Seam: the Redis fan-out (fanout.Resilient over redisfanout) replaces b.Fanout/b.Ephemeral.
		// Refused rather than ignored, so an operator who configured Redis learns it is not in use.
		return Backends{}, fmt.Errorf("AETHER_REDIS_ADDR=%s: Redis fan-out is %w; unset it to run with local push + log poll",
			cfg.RedisAddr, errNotWired)
	}
	return b, nil
}
