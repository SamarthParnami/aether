package chaostest

import (
	"math/rand/v2"
	"sync"
	"time"
)

// Rand is a seeded, mutex-guarded source shared by every fault decision of one scenario. Under
// synctest the ORDER in which concurrent goroutines draw from it is not pinned (synctest fixes time,
// not interleaving — see 06-design-dst.md §8), so a seed reproduces the same fault profile and the
// same schedule but not necessarily the same draw-by-draw sequence. Under the sim harness the
// caller is single-threaded and a seed replays bit-for-bit.
type Rand struct {
	mu sync.Mutex
	r  *rand.Rand
}

// NewRand returns a Rand seeded with seed.
func NewRand(seed uint64) *Rand {
	return &Rand{r: rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))} //nolint:gosec // determinism
}

// Fork returns an independent Rand derived from this one, so a component (one link, one node) can
// draw without perturbing everyone else's sequence.
func (r *Rand) Fork() *Rand {
	r.mu.Lock()
	defer r.mu.Unlock()
	return NewRand(r.r.Uint64())
}

// Float64 returns a float in [0,1).
func (r *Rand) Float64() float64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.r.Float64()
}

// Int64N returns an int in [0,n). n <= 0 returns 0.
func (r *Rand) Int64N(n int64) int64 {
	if n <= 0 {
		return 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.r.Int64N(n)
}

// IntN returns an int in [0,n). n <= 0 returns 0.
func (r *Rand) IntN(n int) int { return int(r.Int64N(int64(n))) }

// Chance reports true with probability p (p <= 0 never, p >= 1 always).
func (r *Rand) Chance(p float64) bool {
	if p <= 0 {
		return false
	}
	if p >= 1 {
		return true
	}
	return r.Float64() < p
}

// Dur returns a duration uniformly in [0,max].
func (r *Rand) Dur(maxD time.Duration) time.Duration {
	if maxD <= 0 {
		return 0
	}
	return time.Duration(r.Int64N(int64(maxD) + 1))
}

// Between returns a duration uniformly in [lo,hi].
func (r *Rand) Between(lo, hi time.Duration) time.Duration {
	if hi <= lo {
		return lo
	}
	return lo + r.Dur(hi-lo)
}
