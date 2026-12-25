// Package faultproxy holds the network fault injectors the real-services chaos harness puts
// between real processes: a TCP proxy (Redis, gateway→owner h2c RPC, anything byte-stream), an HTTP
// reverse proxy that speaks DynamoDB's error dialect, and a WebSocket frame proxy between a client
// and a gateway.
//
// Every fault decision is drawn from a [Rand] derived from the scenario seed, so a failing scenario
// re-runs the same fault schedule from its seed. Each independent stream of decisions (one TCP
// connection, one WebSocket direction, the DynamoDB request stream) gets its own sub-source derived
// from the seed and a stable label, so concurrency between streams does not reshuffle the decisions
// inside any one of them. Labels name the client where the protocol allows: a WebSocket session by
// its [StreamHeader], a DynamoDB request by its [StreamKey]. A TCP connection has no such identity
// and is named by accept order (see [NewTCP]).
package faultproxy

import (
	"hash/fnv"
	"math/rand/v2"
	"sync"
	"time"
)

// Rand is a seeded, concurrency-safe random source for fault decisions.
type Rand struct {
	seed  uint64
	label string

	mu sync.Mutex
	r  *rand.Rand
}

// NewRand returns the root source for a scenario seed.
func NewRand(seed uint64) *Rand { return newRand(seed, "") }

func newRand(seed uint64, label string) *Rand {
	return &Rand{seed: seed, label: label, r: rand.New(rand.NewPCG(seed, labelHash(label)))}
}

// Derive returns an independent sub-source for the decision stream named label. The same (seed,
// label) always yields the same sequence, whatever else draws from the parent meanwhile.
func (r *Rand) Derive(label string) *Rand {
	if r.label != "" {
		label = r.label + "/" + label
	}
	return newRand(r.seed, label)
}

// Seed is the scenario seed this source was derived from.
func (r *Rand) Seed() uint64 { return r.seed }

// Float64 returns a uniform float in [0, 1).
func (r *Rand) Float64() float64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.r.Float64()
}

// Int64N returns a uniform int in [0, n). n must be > 0.
func (r *Rand) Int64N(n int64) int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.r.Int64N(n)
}

// Chance reports true with probability p. p ≤ 0 never fires and draws nothing, so a disabled fault
// does not perturb the decision stream of the faults that are enabled; p ≥ 1 always fires.
func (r *Rand) Chance(p float64) bool {
	if p <= 0 {
		return false
	}
	if p >= 1 {
		return true
	}
	return r.Float64() < p
}

// Between returns a uniform duration in [lo, hi]. hi ≤ lo returns lo without drawing.
func (r *Rand) Between(lo, hi time.Duration) time.Duration {
	if hi <= lo {
		return lo
	}
	return lo + time.Duration(r.Int64N(int64(hi-lo)+1))
}

func labelHash(label string) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(label))
	return h.Sum64()
}
