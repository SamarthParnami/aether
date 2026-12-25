package chaostest

import (
	"sync"
	"time"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/fanout"
)

// FanoutStats counts what the buses did to deliveries.
type FanoutStats struct {
	Published, Delivered, Dropped, Duplicated, Delayed, LostDown, Wipes, LostToWipe int
}

// bus is one shared, fault-injecting, wipeable delivery bus — the in-process stand-in for the Redis
// fan-out every owner publishes into and every Tail subscribes to. Handlers run synchronously in the
// publisher's goroutine (as the real in-memory bus does) unless a delay is injected, in which case
// they run later from a timer goroutine; either way they never block (the runtime's handlers are
// non-blocking channel signals).
type bus[T any] struct {
	rng  *Rand
	prof *Profile

	mu    sync.Mutex
	gen   int // bumped by Wipe; a subscription from an older generation is silently dead
	next  int
	subs  map[string][]busSub[T]
	rngs  map[string]*Rand // one stream per room ("fanout/<room>"), so rooms never shift each other's draws
	stats FanoutStats
}

type busSub[T any] struct {
	id  int
	gen int
	fn  func(T)
}

func newBus[T any](rng *Rand, prof *Profile) *bus[T] {
	return &bus[T]{rng: rng, prof: prof, subs: map[string][]busSub[T]{}, rngs: map[string]*Rand{}}
}

func (b *bus[T]) subscribe(room string, fn func(T)) fanout.Subscription {
	b.mu.Lock()
	defer b.mu.Unlock()
	id := b.next
	b.next++
	b.subs[room] = append(b.subs[room], busSub[T]{id: id, gen: b.gen, fn: fn})
	return &busCancel[T]{b: b, room: room, id: id}
}

func (b *bus[T]) publish(room string, msg T) {
	f := b.prof.Fanout()
	b.mu.Lock()
	b.stats.Published++
	if f.Down {
		b.stats.LostDown++
		b.mu.Unlock()
		return
	}
	rng := b.rngs[room]
	if rng == nil {
		rng = b.rng.Derive("fanout/" + room)
		b.rngs[room] = rng
	}
	var fns []func(T)
	for _, s := range b.subs[room] {
		if s.gen != b.gen {
			continue
		}
		fns = append(fns, s.fn)
	}
	b.mu.Unlock()

	for _, fn := range fns {
		switch {
		case rng.Chance(f.DropProb):
			b.count(func(s *FanoutStats) { s.Dropped++ })
			continue
		case rng.Chance(f.Delay):
			fn := fn
			b.count(func(s *FanoutStats) { s.Delayed++ })
			time.AfterFunc(rng.Dur(f.MaxDelay), func() { deliver(fn, msg) })
		default:
			deliver(fn, msg)
		}
		b.count(func(s *FanoutStats) { s.Delivered++ })
		if rng.Chance(f.DupProb) {
			b.count(func(s *FanoutStats) { s.Duplicated++ })
			deliver(fn, msg)
		}
	}
}

func (b *bus[T]) count(fn func(*FanoutStats)) { b.mu.Lock(); fn(&b.stats); b.mu.Unlock() }

// wipe drops every live subscription without telling its owner — what a Redis FLUSHALL, a failover
// to an empty replica, or a dropped pub/sub connection does to a subscriber that does not notice.
func (b *bus[T]) wipe() {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, subs := range b.subs {
		for _, s := range subs {
			if s.gen == b.gen {
				b.stats.LostToWipe++
			}
		}
	}
	b.gen++
	b.subs = map[string][]busSub[T]{}
	b.stats.Wipes++
}

func deliver[T any](fn func(T), msg T) {
	defer func() { _ = recover() }()
	fn(msg)
}

type busCancel[T any] struct {
	b    *bus[T]
	room string
	id   int
}

func (c *busCancel[T]) Cancel() {
	c.b.mu.Lock()
	defer c.b.mu.Unlock()
	subs := c.b.subs[c.room]
	for i, s := range subs {
		if s.id == c.id {
			c.b.subs[c.room] = append(subs[:i:i], subs[i+1:]...)
			if len(c.b.subs[c.room]) == 0 {
				delete(c.b.subs, c.room)
			}
			return
		}
	}
}

// Fanout is a shared durable-event bus with injectable faults and Wipe. Every owner in a cluster
// publishes into the same instance, so a commit on one node wakes Tails on every node — the Redis
// shape — and a Wipe silently strands every subscriber, leaving Tail's log poll as the only floor.
type Fanout struct{ b *bus[*aetherv1.Event] }

// NewFanout returns a shared bus drawing faults from prof.
func NewFanout(rng *Rand, prof *Profile) *Fanout {
	return &Fanout{b: newBus[*aetherv1.Event](rng, prof)}
}

// Subscribe implements fanout.Fanout.
func (f *Fanout) Subscribe(roomID string, fn func(*aetherv1.Event)) fanout.Subscription {
	return f.b.subscribe(roomID, fn)
}

// Publish implements fanout.Fanout.
func (f *Fanout) Publish(roomID string, ev *aetherv1.Event) { f.b.publish(roomID, ev) }

// Wipe silently drops every subscription.
func (f *Fanout) Wipe() { f.b.wipe() }

// Stats returns the bus counters.
func (f *Fanout) Stats() FanoutStats { f.b.mu.Lock(); defer f.b.mu.Unlock(); return f.b.stats }

var _ fanout.Fanout = (*Fanout)(nil)

// EphemeralFanout is the ephemeral-tier twin of Fanout (cursors, presence): same faults, same Wipe.
type EphemeralFanout struct{ b *bus[*aetherv1.Ephemeral] }

// NewEphemeralFanout returns a shared ephemeral bus drawing faults from prof.
func NewEphemeralFanout(rng *Rand, prof *Profile) *EphemeralFanout {
	return &EphemeralFanout{b: newBus[*aetherv1.Ephemeral](rng, prof)}
}

// Subscribe implements fanout.EphemeralFanout.
func (f *EphemeralFanout) Subscribe(roomID string, fn func(*aetherv1.Ephemeral)) fanout.Subscription {
	return f.b.subscribe(roomID, fn)
}

// Publish implements fanout.EphemeralFanout.
func (f *EphemeralFanout) Publish(roomID string, e *aetherv1.Ephemeral) { f.b.publish(roomID, e) }

// Wipe silently drops every subscription.
func (f *EphemeralFanout) Wipe() { f.b.wipe() }

// Stats returns the bus counters.
func (f *EphemeralFanout) Stats() FanoutStats { f.b.mu.Lock(); defer f.b.mu.Unlock(); return f.b.stats }

var _ fanout.EphemeralFanout = (*EphemeralFanout)(nil)
