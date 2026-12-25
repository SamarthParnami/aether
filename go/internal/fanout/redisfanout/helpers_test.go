package redisfanout

import (
	"context"
	"fmt"
	"math/rand/v2"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/testinfra"
)

// waitFor is generous: it bounds a hang, it is not what makes a test pass. Tests poll for the
// condition they need and finish as soon as it holds. A minute, because a -race run at nice 10 on
// a machine at a load average of 140 (8 cores) was seen stalled for over 20 s.
const waitFor = time.Minute

// testOptions make recovery fast enough for tests, give Subscribe a confirmation wait long enough
// that a loaded runner cannot turn it into a flake, and give every Redis call testRedisTimeout.
func testOptions(extra ...Option) []Option {
	return append([]Option{
		WithSubscribeWait(waitFor),
		WithPingInterval(100 * time.Millisecond),
		WithCommandTimeout(testRedisTimeout),
		WithRedisOptions(func(o *redis.Options) {
			o.DialTimeout, o.ReadTimeout, o.WriteTimeout = testRedisTimeout, testRedisTimeout, testRedisTimeout
		}),
		WithReconnectBackoff(10*time.Millisecond, 100*time.Millisecond),
	}, extra...)
}

// testRedisTimeout is far above anything a healthy Redis call takes, so that in a test only an
// injected fault ever makes one fail. Production uses 250 ms; tests used 2 s until a -race run at
// a load average of 150 on 8 cores (other suites sharing the machine) timed out a healthy publish
// or liveness ping about once in 100 test runs. A timed-out call is correct behaviour (the message
// is dropped and counted, readers re-read the log), but it is not what a delivery test is testing.
// It is several times waitFor, so a freeze a test holds while it waits is never cut short by a
// timeout. Tests about noticing a silent Redis opt into short timeouts with fastDetect.
const testRedisTimeout = 5 * time.Minute

// fastDetect gives a Client short Redis timeouts, for tests whose subject is noticing a Redis that
// has gone silent: a frozen connection closes nothing, so only a timeout can notice it. A starved
// runner can trip them too, so a test using them must count only what its fault caused.
func fastDetect() []Option {
	return []Option{WithCommandTimeout(fastDetectTimeout), WithRedisOptions(func(o *redis.Options) {
		o.DialTimeout, o.ReadTimeout, o.WriteTimeout = fastDetectTimeout, fastDetectTimeout, fastDetectTimeout
	})}
}

const fastDetectTimeout = 5 * time.Second

func newTestClient(t *testing.T, addr string, opts ...Option) *Client {
	t.Helper()
	c := New(addr, testOptions(opts...)...)
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// redisAddr is the real Redis for integration tests (skips locally without one, fails in CI).
func redisAddr(t *testing.T) string {
	t.Helper()
	return testinfra.RedisAddr(t)
}

func adminClient(t *testing.T, addr string) *redis.Client {
	t.Helper()
	rc := redis.NewClient(&redis.Options{
		Addr: addr, MaxRetries: -1,
		DialTimeout: testRedisTimeout, ReadTimeout: testRedisTimeout, WriteTimeout: testRedisTimeout,
	})
	t.Cleanup(func() { _ = rc.Close() })
	return rc
}

// uniqueRoom keeps tests apart on a Redis that other packages' tests share in CI.
func uniqueRoom(t *testing.T) string {
	t.Helper()
	return fmt.Sprintf("%s-%016x", strings.ReplaceAll(t.Name(), "/", "."), rand.Uint64())
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(waitFor)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for %s", waitFor, what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func waitHealthy(t *testing.T, cs ...*Client) {
	t.Helper()
	for _, c := range cs {
		eventually(t, "the Redis subscription to come up", c.Healthy)
	}
}

// waitSubscribed waits until Redis has confirmed every channel each Client's subscribers want, so
// another node's next publish is delivered. Subscribe waits for that itself only while the
// subscription connection is up; on a loaded runner the first connection attempt can time out,
// and then Subscribe returns at once (by design) and a test publishing straight after would lose
// its message.
func waitSubscribed(t *testing.T, cs ...*Client) {
	t.Helper()
	for _, c := range cs {
		eventually(t, "Redis to confirm every wanted channel", func() bool {
			c.mu.Lock()
			defer c.mu.Unlock()
			if c.state != stateUp {
				return false
			}
			for _, e := range c.entries {
				if e.refs > 0 && !e.confirmed {
					return false
				}
			}
			return true
		})
	}
}

func recv[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(waitFor):
		t.Fatalf("timed out after %v waiting for a delivery", waitFor)
		var zero T
		return zero
	}
}

func ev(room string, seq uint64) *aetherv1.Event {
	return &aetherv1.Event{RoomId: room, RoomSeq: seq, OriginClientId: "c", OriginClientSeq: seq}
}

func eph(room, origin string) *aetherv1.Ephemeral {
	return &aetherv1.Ephemeral{RoomId: room, OriginClientId: origin}
}

// recorder collects deliveries from any number of goroutines.
type recorder[T any] struct {
	mu  sync.Mutex
	got []T
}

func (r *recorder[T]) add(v T) {
	r.mu.Lock()
	r.got = append(r.got, v)
	r.mu.Unlock()
}

func (r *recorder[T]) snapshot() []T {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]T(nil), r.got...)
}

func (r *recorder[T]) len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.got)
}

// pubsubConns counts the connections of client c that are in pub/sub mode, and the channels they
// hold, from CLIENT LIST.
func pubsubConns(t *testing.T, admin *redis.Client, c *Client) (conns, channels int) {
	t.Helper()
	list, err := admin.ClientList(context.Background()).Result()
	if err != nil {
		t.Fatalf("CLIENT LIST: %v", err)
	}
	for _, line := range strings.Split(strings.TrimSpace(list), "\n") {
		f := clientFields(line)
		if f["name"] != c.cfg.redis.ClientName || !strings.Contains(f["flags"], "P") {
			continue
		}
		conns++
		var sub, ssub int
		_, _ = fmt.Sscan(f["sub"], &sub)
		_, _ = fmt.Sscan(f["ssub"], &ssub)
		channels += sub + ssub
	}
	return conns, channels
}

// killSubscriptionConn has Redis close client c's pub/sub connection (only c's: the Redis may be
// shared with other tests).
func killSubscriptionConn(t *testing.T, admin *redis.Client, c *Client) {
	t.Helper()
	list, err := admin.ClientList(context.Background()).Result()
	if err != nil {
		t.Fatalf("CLIENT LIST: %v", err)
	}
	killed := 0
	for _, line := range strings.Split(strings.TrimSpace(list), "\n") {
		f := clientFields(line)
		if f["name"] != c.cfg.redis.ClientName || !strings.Contains(f["flags"], "P") {
			continue
		}
		if err := admin.Do(context.Background(), "CLIENT", "KILL", "ID", f["id"]).Err(); err != nil {
			t.Fatalf("CLIENT KILL ID %s: %v", f["id"], err)
		}
		killed++
	}
	if killed == 0 {
		t.Fatal("no pub/sub connection to kill")
	}
}

// hangupAddr accepts every connection and closes it at once — a Redis that is up enough to take a
// dial and then drops it, so every command fails immediately. It counts the dials, which is how a
// test tells a backed-off retry loop from a spinning one.
func hangupAddr(t *testing.T) (string, *atomic.Int64) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var accepts atomic.Int64
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			accepts.Add(1)
			_ = c.Close()
		}
	}()
	t.Cleanup(func() { _ = l.Close(); <-done })
	return l.Addr().String(), &accepts
}

func clientFields(line string) map[string]string {
	m := map[string]string{}
	for _, kv := range strings.Fields(line) {
		if k, v, ok := strings.Cut(kv, "="); ok {
			m[k] = v
		}
	}
	return m
}

// numSub is how many subscribers Redis counts on ch, in the given pub/sub flavour.
func numSub(t *testing.T, admin *redis.Client, sharded bool, ch string) int64 {
	t.Helper()
	ctx := context.Background()
	var m map[string]int64
	var err error
	if sharded {
		m, err = admin.PubSubShardNumSub(ctx, ch).Result()
	} else {
		m, err = admin.PubSubNumSub(ctx, ch).Result()
	}
	if err != nil {
		t.Fatalf("PUBSUB NUMSUB: %v", err)
	}
	return m[ch]
}
