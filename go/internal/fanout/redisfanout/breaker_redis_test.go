package redisfanout

import (
	"context"
	"log/slog"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
)

// The publish breaker itself, not just its effect on Healthy() (which also goes false when the
// subscription drops, so the outage scenarios alone cannot prove the breaker works).

func queued(c *Client) int { return len(c.evq.pubQ) + len(c.ephq.pubQ) }

// It opens on the first failed batch and empties the queues (what queued behind the failure is
// stale); while open, Publish drops at once without queueing; once Redis is back it recovers on
// its own, and none of the stale messages is ever sent.
func TestBreakerOpensDrainsAndDropsWhileOpen(t *testing.T) {
	addr := redisAddr(t)
	px := newChaosProxy(t, addr)
	a := newTestClient(t, px.addr, append(longTimeouts(), WithBreakerCooldown(50*time.Millisecond, 200*time.Millisecond))...)
	b := newTestClient(t, addr)
	room := uniqueRoom(t)
	var atB recorder[uint64]
	defer b.Events().Subscribe(room, func(e *aetherv1.Event) { atB.add(e.GetRoomSeq()) }).Cancel()
	waitHealthy(t, a)
	waitSubscribed(t, b)
	a.Events().Publish(room, ev(room, 1))
	eventually(t, "B to get event 1 and A its reply", func() bool { return atB.len() == 1 && a.Stats().Published == 1 })

	// A batch hangs on the frozen proxy while more queue up behind it; then the connection dies.
	px.Freeze()
	a.Events().Publish(room, ev(room, 2))
	eventually(t, "A's publisher to be held in a pipeline", func() bool { return len(a.evq.pubQ) == 0 })
	for i := uint64(3); i <= 102; i++ {
		a.Events().Publish(room, ev(room, i))
		a.Ephemerals().Publish(room, eph(room, "stale"))
	}
	if queued(a) == 0 {
		t.Fatal("nothing queued behind the hung batch: the test is not exercising the drain")
	}
	px.Kill()
	eventually(t, "the breaker to open on the failed batch", func() bool { return a.Stats().BreakerOpens == 1 })
	eventually(t, "the stale queue to be dropped", func() bool { return queued(a) == 0 })
	if a.Healthy() {
		t.Fatal("Healthy() with the publish breaker open")
	}

	// While open: every Publish is dropped at once — counted, never queued.
	before := a.Stats().PublishDropped
	for i := range 50 {
		a.Events().Publish(room, ev(room, uint64(1000+i)))
		a.Ephemerals().Publish(room, eph(room, "while-open"))
		if n := queued(a); n != 0 {
			t.Fatalf("an open breaker queued %d messages; it must drop them at Publish", n)
		}
	}
	if got := a.Stats().PublishDropped - before; got != 100 {
		t.Fatalf("PublishDropped rose by %d over 100 publishes into an open breaker; want 100", got)
	}

	// Redis back: the breaker closes by itself; the next publish arrives and nothing stale does.
	px.Heal()
	waitHealthy(t, a)
	eventually(t, "a new publish to reach B", func() bool {
		a.Events().Publish(room, ev(room, 5000))
		return slices.Contains(atB.snapshot(), 5000)
	})
	for _, s := range atB.snapshot() {
		if s != 1 && s != 5000 {
			t.Fatalf("B got %v: a message queued before or during the outage was sent after it", atB.snapshot())
		}
	}
	if st := a.Stats(); st.BreakerOpens != 1 {
		t.Fatalf("BreakerOpens = %d over one outage; want 1", st.BreakerOpens)
	}
}

// Against a Redis that takes every dial and hangs up at once, the breaker opens on the first
// failure, stays open, and backs off: a steady stream of publishes costs a handful of connections,
// not one per publish or per probe. A zero cooldown is clamped, not a spin. (Measured over a fixed
// window: what is tested is a rate.)
func TestBreakerBacksOffAgainstAHangUp(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []Option
	}{
		{"default cooldown", nil},
		{"zero cooldown", []Option{WithBreakerCooldown(0, 0)}},
		{"negative cooldown", []Option{WithBreakerCooldown(-time.Second, -time.Second)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			addr, accepts := hangupAddr(t)
			c := New(addr, append([]Option{WithSubscribeWait(time.Millisecond)}, tc.opts...)...)
			t.Cleanup(func() { _ = c.Close() })

			c.Events().Publish("room", ev("room", 1))
			eventually(t, "the breaker to open on the first failure", func() bool { return c.Stats().BreakerOpens == 1 })
			if st := c.Stats(); st.PublishDropped != 1 || st.Published != 0 {
				t.Fatalf("after the first failed publish: %+v; want exactly that one dropped", st)
			}

			window := time.Now().Add(2 * time.Second)
			for n := uint64(2); time.Now().Before(window); n++ {
				c.Events().Publish("room", ev("room", n))
				if q := queued(c); q != 0 {
					t.Fatalf("an open breaker queued %d messages", q)
				}
				if st := c.Stats(); st.PublishDropped != n {
					t.Fatalf("publish %d into an open breaker: PublishDropped = %d; want each dropped at once", n, st.PublishDropped)
				}
				time.Sleep(5 * time.Millisecond)
			}
			st := c.Stats()
			if n := accepts.Load(); n > 20 {
				t.Fatalf("%d connections in ~2s against a hang-up (stats %+v): a retry loop spins", n, st)
			}
			if st.BreakerOpens != 1 || st.Published != 0 {
				t.Fatalf("stats %+v; want one open that lasted (no probe can succeed)", st)
			}
		})
	}
}

// countingHandler counts log records whose message contains match.
type countingHandler struct {
	match string
	n     atomic.Int64
}

func (h *countingHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *countingHandler) Handle(_ context.Context, r slog.Record) error {
	if strings.Contains(r.Message, h.match) {
		h.n.Add(1)
	}
	return nil
}
func (h *countingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *countingHandler) WithGroup(string) slog.Handler      { return h }

// A Redis that answers PING but refuses every publish (here an ACL user without PUBLISH/SPUBLISH;
// equally a proxy that answers PING itself, or an overloaded Redis) must hold the breaker open,
// not flap it: the half-open probe is a real publish, so it fails too. One open, one log line.
// The pub/sub mode is set, not detected: detection itself publishes, and would fail the probe of a
// breaker that probed with PING, hiding the bug this test is for.
func TestBreakerDoesNotFlapWhenPingWorksButPublishFails(t *testing.T) {
	addr := redisAddr(t)
	admin := adminClient(t, addr)
	for _, m := range []struct {
		name string
		mode ShardMode
	}{{"classic", ShardOff}, {"sharded", ShardOn}} {
		t.Run(m.name, func(t *testing.T) {
			user := "aether-test-" + uniqueRoom(t)
			ctx := context.Background()
			if err := admin.Do(ctx, "ACL", "SETUSER", user, "on", ">pw", "allchannels", "+@all",
				"-publish", "-spublish").Err(); err != nil {
				t.Fatalf("ACL SETUSER: %v", err)
			}
			t.Cleanup(func() { _ = admin.Do(ctx, "ACL", "DELUSER", user).Err() }) // after the Client's Close (LIFO)
			logs := &countingHandler{match: "publish failing"}
			c := newTestClient(t, addr, WithShardMode(m.mode), WithBreakerCooldown(10*time.Millisecond, 100*time.Millisecond),
				WithLogger(slog.New(logs)), WithRedisOptions(func(o *redis.Options) { o.Username, o.Password = user, "pw" }))
			if err := c.rdb.Ping(ctx).Err(); err != nil {
				t.Fatalf("the ACL user cannot PING (%v): the test would not be testing a PING-healthy Redis", err)
			}

			// The first refused batch opens the breaker. Wait for that (a loaded runner can take
			// over a second to get the first batch to Redis), then publish through ten cooldown
			// floors and more than ten ceilings' worth of probes: a breaker that closes on a
			// passing PING opens again on the next refused batch, many times over.
			c.Events().Publish("room", ev("room", 1))
			eventually(t, "the first refused batch to open the breaker", func() bool { return c.Stats().BreakerOpens >= 1 })
			window := time.Now().Add(time.Second)
			for n := uint64(2); time.Now().Before(window); n++ {
				c.Events().Publish("room", ev("room", n))
				time.Sleep(5 * time.Millisecond)
			}
			st := c.Stats()
			if st.Published != 0 {
				t.Fatalf("Published = %d through a user that may not publish", st.Published)
			}
			if st.BreakerOpens != 1 || logs.n.Load() != 1 {
				t.Fatalf("breaker opened %d times and logged the outage %d times in 1s; want 1 and 1 (stats %+v)",
					st.BreakerOpens, logs.n.Load(), st)
			}
		})
	}
}
