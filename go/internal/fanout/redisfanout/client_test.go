package redisfanout

import (
	"context"
	"fmt"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/fanout"
)

var (
	_ fanout.Fanout          = (*tier[*aetherv1.Event])(nil)
	_ fanout.EphemeralFanout = (*tier[*aetherv1.Ephemeral])(nil)
)

// --- no Redis needed ---------------------------------------------------------------------------

func TestFrameRoundTrip(t *testing.T) {
	body, _ := proto.Marshal(ev("r", 7))
	origin, got, err := decodeFrame(encodeFrame(0xfeedface, body))
	if err != nil || origin != 0xfeedface || string(got) != string(body) {
		t.Fatalf("decode(encode) = %x, %x, %v", origin, got, err)
	}
	for _, bad := range [][]byte{nil, {frameVersion}, append([]byte{frameVersion + 1}, make([]byte, 8)...)} {
		if _, _, err := decodeFrame(bad); err == nil {
			t.Fatalf("decodeFrame(%x) accepted a malformed frame", bad)
		}
	}
	// The size cap: a body of exactly 1 MiB is a frame, one byte more is not.
	if _, got, err := decodeFrame(encodeFrame(1, make([]byte, maxBodyLen))); err != nil || len(got) != maxBodyLen {
		t.Fatalf("decodeFrame refused a %d-byte body: %v", maxBodyLen, err)
	}
	if _, _, err := decodeFrame(encodeFrame(1, make([]byte, maxBodyLen+1))); err == nil {
		t.Fatalf("decodeFrame accepted a %d-byte body (cap %d)", maxBodyLen+1, maxBodyLen)
	}
}

func TestBackoffRange(t *testing.T) {
	const dLo, dHi = 50 * time.Millisecond, 2 * time.Second
	for _, c := range []struct{ lo, hi, wantLo, wantHi time.Duration }{
		{0, 0, dLo, dHi},             // unset: the defaults
		{-time.Second, -1, dLo, dHi}, // nonsense: the defaults, never a spin
		{time.Nanosecond, time.Nanosecond, minBackoff, minBackoff},
		{time.Second, time.Millisecond, time.Second, time.Second}, // hi below lo
		{20 * time.Millisecond, time.Second, 20 * time.Millisecond, time.Second},
	} {
		if lo, hi := backoffRange(c.lo, c.hi, dLo, dHi); lo != c.wantLo || hi != c.wantHi {
			t.Errorf("backoffRange(%v, %v) = %v, %v; want %v, %v", c.lo, c.hi, lo, hi, c.wantLo, c.wantHi)
		}
	}
}

// A zero reconnect backoff must not turn the reconnect loop into a spin against a Redis that
// takes the dial and drops it. (Measured over a fixed window: what is tested is a rate.)
func TestZeroBackoffDoesNotSpin(t *testing.T) {
	addr, accepts := hangupAddr(t)
	c := New(addr, WithReconnectBackoff(0, 0), WithSubscribeWait(time.Millisecond))
	t.Cleanup(func() { _ = c.Close() })
	defer c.Events().Subscribe("room", func(*aetherv1.Event) {}).Cancel()
	time.Sleep(2 * time.Second)
	if n := accepts.Load(); n > 20 {
		t.Fatalf("%d connection attempts in 2s with a zero backoff: the reconnect loop spins", n)
	}
}

func TestChannelNamesShareTheRoomsHashSlot(t *testing.T) {
	if got := eventChannel("room-1"); got != "aether:{room-1}:ev" {
		t.Fatalf("eventChannel = %q", got)
	}
	if got := ephemeralChannel("room-1"); got != "aether:{room-1}:eph" {
		t.Fatalf("ephemeralChannel = %q", got)
	}
}

func TestNewURL(t *testing.T) {
	c, err := NewURL("rediss://user:secret@127.0.0.1:1/0", WithSubscribeWait(time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	o := c.cfg.redis
	if o.Addr != "127.0.0.1:1" || o.Username != "user" || o.Password != "secret" || o.TLSConfig == nil {
		t.Fatalf("NewURL options = addr %q user %q tls %v", o.Addr, o.Username, o.TLSConfig != nil)
	}
	if o.MaxRetries != -1 || o.DialTimeout != defaultIOTimeout {
		t.Fatalf("NewURL lost the package defaults: retries %d dial %v", o.MaxRetries, o.DialTimeout)
	}
	for _, bad := range []string{
		"http://nope",
		"unix:///tmp/redis.sock",                // go-redis would take it; this package would drop Network
		"redis://127.0.0.1:1/0?dial_timeout=1s", // query settings would be silently ignored
		"::not a url",
	} {
		if _, err := NewURL(bad); err == nil {
			t.Errorf("NewURL(%q) accepted a URL it cannot honour", bad)
		}
	}
}

// NewURL's errors never carry the password (#83 day-2 review). The URL holds the AUTH token, and
// the parsers quote it: url.Parse prints the whole URL, and both parsers quote the fragment they
// reject, which is a piece of the password whenever it holds an unescaped reserved character.
// Each case below is a URL that fails for a different reason, with the secret where that failure
// would print it. The check ignores case: url.Parse lowercases a scheme, so a token that lands in
// the scheme position comes back lowercased, which is still a leak.
func TestNewURLErrorsNeverShowThePassword(t *testing.T) {
	const secret = "s3cr3tT0ken"
	for _, tc := range []struct{ why, url string }{
		{"bad port", "redis://:" + secret + "@host:notaport/0"},
		{"bad escape in the password", "rediss://user:" + secret + "%zz@host:6379"},
		{"space in the password", "redis://user:" + secret + " x@host:6379"},
		{"unclosed IPv6 host", "redis://:" + secret + "@[::1:6379"},
		{"'/' in the password: the rest becomes a database path", "redis://u:6379/" + secret + "@host"},
		{"'/' in the password: the part before it becomes a bad port", "redis://:pw/" + secret + "@host"},
		{"unsupported scheme", "http://:" + secret + "@host:6379"},
		{"no scheme: the user becomes one", secret + ":pw@host:6379"},
		{"query parameters", "redis://:" + secret + "@host:6379/0?password=" + secret},
		{"query without a value", "redis://host:6379/0?" + secret},
		{"bad database number", "redis://:" + secret + "@host:6379/notadb"},
	} {
		c, err := NewURL(tc.url)
		if err == nil {
			_ = c.Close()
			t.Errorf("%s: NewURL accepted %q", tc.why, tc.url)
			continue
		}
		if msg := err.Error(); strings.Contains(strings.ToLower(msg), strings.ToLower(secret)) || !strings.HasPrefix(msg, "redisfanout: ") {
			t.Errorf("%s: error %q shows the password or lost its prefix", tc.why, msg)
		}
	}
}

// closedAddr is a loopback address nothing listens on: every dial is refused at once.
func closedAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	_ = l.Close()
	return addr
}

// blackholeAddr accepts connections and never answers — a hung or partitioned Redis, the worst
// case for anything that waits on it.
func blackholeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var held []net.Conn
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			held = append(held, c)
		}
	}()
	t.Cleanup(func() {
		_ = l.Close()
		<-done
		for _, c := range held {
			_ = c.Close()
		}
	})
	return l.Addr().String()
}

// With no Redis at all, a node is still a complete single-node bus: local subscribers get every
// publish synchronously and in order, and nothing blocks. Every Redis timeout is 60 s and no call
// may take 20 s: a Publish or Subscribe that waited on the blackhole even once would take 60 s and
// fail, while a correct one, which takes microseconds, still passes on a runner starved of CPU for
// seconds at a time (2.8 s was seen at a load average of 100, longer stalls at 140 and nice 10). The queues hold only 8, so the
// publisher is stuck on the blackhole with them full for almost all of the 2,000 publishes: an
// enqueue that waited for room, rather than dropping, would block.
func TestNoRedisLocalDeliveryStillComplete(t *testing.T) {
	const redisWait, callBound = time.Minute, 20 * time.Second
	for name, addr := range map[string]string{"refused": closedAddr(t), "blackhole": blackholeAddr(t)} {
		t.Run(name, func(t *testing.T) {
			c := New(addr, WithSubscribeWait(200*time.Millisecond), WithCommandTimeout(redisWait),
				WithQueues(8, 8),
				WithRedisOptions(func(o *redis.Options) {
					o.DialTimeout, o.ReadTimeout, o.WriteTimeout = redisWait, redisWait, redisWait
				}))
			t.Cleanup(func() { _ = c.Close() })

			start := time.Now()
			var got recorder[uint64]
			sub := c.Events().Subscribe("room", func(e *aetherv1.Event) { got.add(e.GetRoomSeq()) })
			defer sub.Cancel()
			if d := time.Since(start); d > callBound {
				t.Fatalf("Subscribe took %v with Redis unavailable; it must be bounded by the subscribe wait", d)
			}

			// The publishes run on their own goroutine and the test watches the one in flight, so a
			// Publish that blocks fails the test as soon as it has taken callBound, instead of after
			// it returns (or never, hanging the package until its timeout).
			const n = 2000
			var inFlight atomic.Int64 // unix nanos the current Publish started; 0 between calls
			var done atomic.Uint64
			result := make(chan string, 1)
			go func() {
				for i := uint64(1); i <= n; i++ {
					inFlight.Store(time.Now().UnixNano())
					c.Events().Publish("room", ev("room", i))
					c.Ephemerals().Publish("room", eph("room", fmt.Sprint(i)))
					inFlight.Store(0)
					if got.len() != int(i) {
						result <- fmt.Sprintf("after Publish %d the local subscriber has %d; direct push must be synchronous", i, got.len())
						return
					}
					done.Store(i)
				}
				result <- ""
			}()
			for waiting := true; waiting; {
				select {
				case msg := <-result:
					if msg != "" {
						t.Fatal(msg)
					}
					waiting = false
				case <-time.After(10 * time.Millisecond):
					if s := inFlight.Load(); s != 0 && time.Since(time.Unix(0, s)) > callBound {
						t.Fatalf("Publish %d has been blocked for over %v with Redis unavailable; Publish must never wait on Redis",
							done.Load()+1, callBound)
					}
				}
			}
			for i, s := range got.snapshot() {
				if s != uint64(i+1) {
					t.Fatalf("local delivery %d = seq %d; want publish order", i, s)
				}
			}
			if c.Healthy() {
				t.Fatal("Healthy() with no Redis")
			}
		})
	}
}

// --- against a real Redis ----------------------------------------------------------------------

func forEachShardMode(t *testing.T, fn func(t *testing.T, mode ShardMode)) {
	for _, m := range []struct {
		name string
		mode ShardMode
	}{{"auto", ShardAuto}, {"classic", ShardOff}} {
		t.Run(m.name, func(t *testing.T) { fn(t, m.mode) })
	}
}

// Two Clients are two nodes: a message published on one reaches subscribers on the other, on both
// tiers, intact.
func TestCrossNodeDelivery(t *testing.T) {
	addr := redisAddr(t)
	forEachShardMode(t, func(t *testing.T, mode ShardMode) {
		a := newTestClient(t, addr, WithShardMode(mode))
		b := newTestClient(t, addr, WithShardMode(mode))
		room := uniqueRoom(t)

		events := make(chan *aetherv1.Event, 1)
		ephs := make(chan *aetherv1.Ephemeral, 1)
		defer b.Events().Subscribe(room, func(e *aetherv1.Event) { events <- e }).Cancel()
		defer b.Ephemerals().Subscribe(room, func(e *aetherv1.Ephemeral) { ephs <- e }).Cancel()
		waitSubscribed(t, b)

		// Across nodes the durable tier carries a wake-up: room and room_seq, nothing else.
		a.Events().Publish(room, ev(room, 42))
		if got, want := recv(t, events), (&aetherv1.Event{RoomId: room, RoomSeq: 42}); !proto.Equal(got, want) {
			t.Fatalf("B got %v, want the wake-up %v", got, want)
		}
		wantEph := eph(room, "alice")
		a.Ephemerals().Publish(room, wantEph)
		if got := recv(t, ephs); !proto.Equal(got, wantEph) {
			t.Fatalf("B got ephemeral %v, want %v", got, wantEph)
		}
		if mode == ShardAuto && !mustSharded(t, b) {
			t.Fatal("auto mode did not pick sharded pub/sub on a Redis >= 7")
		}
	})
}

func mustSharded(t *testing.T, c *Client) bool {
	t.Helper()
	s, err := c.sharded(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// Subscribe returns only once Redis has confirmed the channel (while the subscription connection
// is up), so a publish anywhere after it returns is delivered. The publisher here is a raw client
// that publishes straight after each Subscribe returns, which beats a subscription still on its
// way to Redis; with twenty rooms, a Subscribe that returned early loses some of them.
func TestSubscribeReturnsOnceRedisWillDeliver(t *testing.T) {
	addr := redisAddr(t)
	admin := adminClient(t, addr)
	b := newTestClient(t, addr)
	waitHealthy(t, b)
	sharded := mustSharded(t, b)
	body, err := proto.Marshal(&aetherv1.Event{RoomSeq: 1})
	if err != nil {
		t.Fatal(err)
	}
	frame := encodeFrame(b.cfg.origin+1, body)
	const rooms = 20
	var got atomic.Int64
	for range rooms {
		room := uniqueRoom(t)
		defer b.Events().Subscribe(room, func(*aetherv1.Event) { got.Add(1) }).Cancel()
		if sharded {
			err = admin.SPublish(context.Background(), eventChannel(room), frame).Err()
		} else {
			err = admin.Publish(context.Background(), eventChannel(room), frame).Err()
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, fmt.Sprintf("all %d publishes made right after Subscribe returned to arrive", rooms), func() bool {
		return got.Load() == rooms
	})
}

// A node's own subscribers get its publishes exactly once: directly, in-process — and the copy
// Redis echoes back is recognised by its origin and dropped. (Proved by waiting until another
// node has received every message, i.e. the echoes have had every chance to arrive.)
func TestOwnPublishesDeliveredOnceLocally(t *testing.T) {
	addr := redisAddr(t)
	a := newTestClient(t, addr)
	b := newTestClient(t, addr)
	room := uniqueRoom(t)

	var local, remote recorder[uint64]
	var localEph recorder[string]
	defer a.Events().Subscribe(room, func(e *aetherv1.Event) { local.add(e.GetRoomSeq()) }).Cancel()
	defer a.Ephemerals().Subscribe(room, func(e *aetherv1.Ephemeral) { localEph.add(e.GetOriginClientId()) }).Cancel()
	defer b.Events().Subscribe(room, func(e *aetherv1.Event) { remote.add(e.GetRoomSeq()) }).Cancel()
	ephsAtB := make(chan struct{}, 100)
	defer b.Ephemerals().Subscribe(room, func(*aetherv1.Ephemeral) { ephsAtB <- struct{}{} }).Cancel()
	waitSubscribed(t, a, b)

	const n = 100
	for i := uint64(1); i <= n; i++ {
		a.Events().Publish(room, ev(room, i))
		a.Ephemerals().Publish(room, eph(room, fmt.Sprint(i)))
	}
	eventually(t, "B to receive every event", func() bool { return remote.len() == n })
	for range n {
		recv(t, ephsAtB)
	}
	eventually(t, "A to see all its echoes", func() bool { return a.Stats().Echoes == 2*n })

	if got := local.len(); got != n {
		t.Fatalf("A's local event subscriber got %d deliveries, want exactly %d", got, n)
	}
	if got := localEph.len(); got != n {
		t.Fatalf("A's local ephemeral subscriber got %d deliveries, want exactly %d (no dedup on this tier)", got, n)
	}
	if st := a.Stats(); st.Received != 0 {
		t.Fatalf("A delivered %d messages from Redis; all were its own", st.Received)
	}
}

// One publisher's messages arrive at another node in publish order (single publishing goroutine,
// pipelined, one subscription connection, one dispatcher).
func TestPublishOrderPreservedAcrossNodes(t *testing.T) {
	addr := redisAddr(t)
	a := newTestClient(t, addr)
	b := newTestClient(t, addr)
	room := uniqueRoom(t)

	var got recorder[uint64]
	defer b.Events().Subscribe(room, func(e *aetherv1.Event) { got.add(e.GetRoomSeq()) }).Cancel()
	waitSubscribed(t, b)
	const n = 1000
	for i := uint64(1); i <= n; i++ {
		a.Events().Publish(room, ev(room, i))
	}
	eventually(t, "every event at B", func() bool { return got.len() == n })
	for i, s := range got.snapshot() {
		if s != uint64(i+1) {
			t.Fatalf("delivery %d = seq %d; want publish order", i, s)
		}
	}
}

// Subscribers on a node are called in subscription order for remote messages too, and a panicking
// one is contained: later subscribers still run and the receive path keeps working.
func TestRemoteDeliveryOrderAndPanicIsolation(t *testing.T) {
	addr := redisAddr(t)
	a := newTestClient(t, addr)
	b := newTestClient(t, addr)
	room := uniqueRoom(t)

	var calls recorder[string]
	for _, name := range []string{"s1", "boom", "s2", "s3"} {
		defer b.Events().Subscribe(room, func(*aetherv1.Event) {
			calls.add(name)
			if name == "boom" {
				panic("subscriber bug")
			}
		}).Cancel()
	}
	waitSubscribed(t, b)
	a.Events().Publish(room, ev(room, 1))
	a.Events().Publish(room, ev(room, 2))
	eventually(t, "both deliveries to every subscriber", func() bool { return calls.len() == 8 })
	want := []string{"s1", "boom", "s2", "s3", "s1", "boom", "s2", "s3"}
	for i, got := range calls.snapshot() {
		if got != want[i] {
			t.Fatalf("calls = %v, want %v", calls.snapshot(), want)
		}
	}
}

// Live-only: a message published before Subscribe is never delivered, and Cancel stops delivery
// and gives the channel back to Redis. Negatives are proved with a marker: a later message from
// the same publisher, which cannot overtake the earlier one.
func TestLiveOnlyAndCancel(t *testing.T) {
	addr := redisAddr(t)
	admin := adminClient(t, addr)
	a := newTestClient(t, addr)
	b := newTestClient(t, addr)
	room, marker := uniqueRoom(t), uniqueRoom(t)

	markers := make(chan uint64, 4)
	defer b.Events().Subscribe(marker, func(e *aetherv1.Event) { markers <- e.GetRoomSeq() }).Cancel()
	waitSubscribed(t, b)

	a.Events().Publish(room, ev(room, 1)) // nobody on B listens yet: dropped
	eventually(t, "A to hand seq 1 to Redis", func() bool { return a.Stats().Published == 1 })
	var got recorder[uint64]
	sub := b.Events().Subscribe(room, func(e *aetherv1.Event) { got.add(e.GetRoomSeq()) })
	waitSubscribed(t, b)
	a.Events().Publish(room, ev(room, 2))
	eventually(t, "the live message", func() bool { return got.len() >= 1 })
	if s := got.snapshot(); len(s) != 1 || s[0] != 2 {
		t.Fatalf("B got %v; want only [2] (the message published before Subscribe must be dropped)", s)
	}

	sharded := mustSharded(t, b)
	sub.Cancel()
	sub.Cancel() // idempotent: must not drop someone else's reference
	eventually(t, "the channel to be unsubscribed in Redis", func() bool {
		return numSub(t, admin, sharded, eventChannel(room)) == 0
	})
	a.Events().Publish(room, ev(room, 3))
	a.Events().Publish(marker, ev(marker, 99))
	if m := recv(t, markers); m != 99 {
		t.Fatalf("marker = %d", m)
	}
	if s := got.snapshot(); len(s) != 1 {
		t.Fatalf("B got %v after Cancel; want no further deliveries", s)
	}
}

// One subscription connection carries every room and both tiers, and a second subscriber on a
// channel shares the first one's Redis subscription.
func TestOneSubscriptionConnectionForAllRooms(t *testing.T) {
	addr := redisAddr(t)
	admin := adminClient(t, addr)
	b := newTestClient(t, addr)

	const rooms = 100
	var subs []fanout.Subscription
	for i := range rooms {
		room := fmt.Sprintf("%s-%d", uniqueRoom(t), i)
		for range 2 { // two local subscribers per channel → still one Redis subscription
			subs = append(subs,
				b.Events().Subscribe(room, func(*aetherv1.Event) {}),
				b.Ephemerals().Subscribe(room, func(*aetherv1.Ephemeral) {}))
		}
	}
	conns, channels := pubsubConns(t, admin, b)
	if conns != 1 || channels != 2*rooms {
		t.Fatalf("B holds %d pub/sub connections with %d channels; want 1 connection with %d", conns, channels, 2*rooms)
	}
	for _, s := range subs {
		s.Cancel()
	}
	eventually(t, "every channel released", func() bool {
		_, n := pubsubConns(t, admin, b)
		return n == 0
	})
}

// The two tiers stay separate end to end: an ephemeral never reaches an event subscriber of the
// same room, nor the reverse.
func TestTiersStaySeparate(t *testing.T) {
	addr := redisAddr(t)
	a := newTestClient(t, addr)
	b := newTestClient(t, addr)
	room := uniqueRoom(t)

	events := make(chan *aetherv1.Event, 4)
	ephs := make(chan *aetherv1.Ephemeral, 4)
	defer b.Events().Subscribe(room, func(e *aetherv1.Event) { events <- e }).Cancel()
	defer b.Ephemerals().Subscribe(room, func(e *aetherv1.Ephemeral) { ephs <- e }).Cancel()
	waitSubscribed(t, b)

	a.Ephemerals().Publish(room, eph(room, "x"))
	a.Events().Publish(room, ev(room, 1))
	a.Ephemerals().Publish(room, eph(room, "y"))
	if e := recv(t, events); e.GetRoomSeq() != 1 {
		t.Fatalf("event subscriber got %v", e)
	}
	if e := recv(t, ephs); e.GetOriginClientId() != "x" {
		t.Fatalf("ephemeral subscriber got %v", e)
	}
	if e := recv(t, ephs); e.GetOriginClientId() != "y" {
		t.Fatalf("ephemeral subscriber got %v", e)
	}
	select {
	case e := <-events:
		t.Fatalf("event subscriber got a second message %v", e)
	default:
	}
}

// A node whose subscription connection is killed by the server reconnects on its own,
// re-subscribes every channel, and receives again.
func TestResubscribesAfterConnectionKilled(t *testing.T) {
	addr := redisAddr(t)
	admin := adminClient(t, addr)
	a := newTestClient(t, addr)
	b := newTestClient(t, addr)
	room := uniqueRoom(t)

	var got recorder[uint64]
	defer b.Events().Subscribe(room, func(e *aetherv1.Event) { got.add(e.GetRoomSeq()) }).Cancel()
	defer b.Ephemerals().Subscribe(room, func(*aetherv1.Ephemeral) {}).Cancel()
	waitSubscribed(t, b)
	a.Events().Publish(room, ev(room, 1))
	eventually(t, "the first delivery", func() bool { return got.len() == 1 })

	before := b.Stats().Sessions
	killSubscriptionConn(t, admin, b)
	eventually(t, "B to reconnect", func() bool { return b.Stats().Sessions > before && b.Healthy() })
	eventually(t, "B's channels to be re-subscribed", func() bool {
		conns, n := pubsubConns(t, admin, b)
		return conns == 1 && n == 2
	})
	a.Events().Publish(room, ev(room, 2))
	eventually(t, "delivery after the reconnect", func() bool { return got.len() == 2 })
}

// An idle subscription connection is kept alive by pings; it is not torn down and rebuilt every
// ping interval (which would silently drop messages each time).
func TestIdleSessionStaysUp(t *testing.T) {
	addr := redisAddr(t)
	b := newTestClient(t, addr, WithPingInterval(20*time.Millisecond))
	waitHealthy(t, b)
	time.Sleep(300 * time.Millisecond) // ~15 ping intervals of silence (not synchronisation)
	if st := b.Stats(); st.Sessions != 1 || !b.Healthy() {
		t.Fatalf("after idling: sessions=%d healthy=%v; want one session that stayed up", st.Sessions, b.Healthy())
	}
}
