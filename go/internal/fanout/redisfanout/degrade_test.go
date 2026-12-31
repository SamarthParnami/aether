package redisfanout

import (
	"context"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

// These tests prove design D4 — Redis is an accelerator, never load-bearing — end to end through
// the real roomruntime, against a real Redis, under every way the owner↔Redis link can fail:
//
//	(a) with Redis up, a commit on node A wakes a Tail on node B through Redis, far inside the tail
//	    poll interval (the poll is set to an hour, so only a Redis wake can deliver in time);
//	(b) with Redis down, A's own streams keep receiving every commit and broadcast at once (direct
//	    push), commits never block, and B's reader still converges through the log poll;
//	(c) when Redis returns, both nodes recover on their own — no restart — and B's wake-only reader
//	    catches up on everything it missed without a reload;
//	(d) no local subscriber ever sees a message twice, Redis flapping or not.
//
// Every stream is checked against the invariants: no committed event lost, none delivered twice,
// strictly increasing room_seq with no gap (the same order for every reader).

// fault is one way the owner↔Redis link can fail. noticed reports when the affected node(s) have
// detected it (nil: a fault nobody should even notice, e.g. FLUSHALL). wakesStop says whether B's
// cross-node wake-ups may stop while it lasts. check, if set, runs at the end — typically to prove
// the fault really happened, so the scenario cannot pass vacuously.
type fault struct {
	name         string
	wakesStop    bool
	noticed      func(a, b *Client) bool
	optsA, optsB []Option
	down, up     func(t *testing.T, env faultEnv)
	check        func(t *testing.T, env faultEnv)

	// ownerBreakerOpens: the owner's publish breaker must open during the fault. The scenario
	// waits for it (up to noticeWithin) before healing, so a breaker that never opens fails it.
	// Healthy() alone cannot prove that: it also goes false when the subscription drops.
	ownerBreakerOpens bool
	noticeWithin      time.Duration // bound on noticing the fault and on the breaker opening (default waitFor)
}

type faultEnv struct {
	a, b *Client
	room string
}

func bothDown(a, b *Client) bool { return !a.Healthy() && !b.Healthy() }
func aDown(a, _ *Client) bool    { return !a.Healthy() }
func bDown(_, b *Client) bool    { return !b.Healthy() }

// pollingTail runs Tail in the background and records what it delivered.
type pollingTail struct {
	seqs recorder[uint64]
	errc chan error
}

func startTail(ctx context.Context, t *testing.T, rt *roomruntime.Runtime, room string) *pollingTail {
	t.Helper()
	p := &pollingTail{errc: make(chan error, 1)}
	go func() {
		p.errc <- rt.Tail(ctx, room, 0, func(e *aetherv1.Event) error {
			p.seqs.add(e.GetRoomSeq())
			return nil
		})
	}()
	return p
}

// upTo waits until the tail has delivered room_seq through want, and checks it is exactly 1..want.
func (p *pollingTail) upTo(t *testing.T, what string, want uint64, within time.Duration) {
	t.Helper()
	deadline := time.Now().Add(within)
	for {
		got := p.seqs.snapshot()
		checkGapFree(t, what, got)
		if n := len(got); n > 0 && got[n-1] >= want {
			if got[n-1] != want {
				t.Fatalf("%s: delivered up to %d, want exactly %d", what, got[n-1], want)
			}
			return
		}
		select {
		case err := <-p.errc:
			t.Fatalf("%s: Tail ended early: %v", what, err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: after %v delivered %v, want 1..%d", what, within, tailOf(got), want)
		}
		time.Sleep(time.Millisecond)
	}
}

func checkGapFree(t *testing.T, what string, seqs []uint64) {
	t.Helper()
	for i, s := range seqs {
		if s != uint64(i+1) {
			t.Fatalf("%s: delivery %d is room_seq %d (lost, duplicated or out of order): %v", what, i, s, tailOf(seqs))
		}
	}
}

func tailOf(s []uint64) []uint64 {
	if len(s) > 12 {
		return s[len(s)-12:]
	}
	return s
}

func kv(i uint64) *aetherv1.EventBody {
	return &aetherv1.EventBody{Kind: &aetherv1.EventBody_KvSet{
		KvSet: &aetherv1.KeyValueSet{Key: "k", Value: []byte(fmt.Sprint(i))},
	}}
}

func ephBody(i int) *aetherv1.EphemeralBody {
	return &aetherv1.EphemeralBody{Kind: &aetherv1.EphemeralBody_KvSet{
		KvSet: &aetherv1.KeyValueSet{Key: "cursor", Value: []byte(fmt.Sprint(i))},
	}}
}

// degradeOptions make outage detection and recovery quick for the test.
func degradeOptions() []Option {
	return []Option{WithBreakerCooldown(10*time.Millisecond, 100*time.Millisecond)}
}

// wakeWithin is the bound on a Redis-delivered wake. The wake-only readers' tail poll is
// wakeOnlyPoll, so meeting this bound is only possible through Redis (or, for the owner's own
// readers, through direct push). It sits far above CPU starvation on a loaded runner: 1 s was
// enough at a load average of 100, not at 140 under nice 10.
const wakeWithin = waitFor

// wakeOnlyPoll is the tail poll of the readers that only a wake can feed in time: far longer than
// any scenario runs, so a poll never stands in for a lost wake.
const wakeOnlyPoll = time.Hour

// callBound is how long one commit or broadcast may take. A correct one takes microseconds; the
// bound only has to sit far above CPU starvation on a loaded runner (seconds were seen at a load
// average of 100, more at 140 under nice 10) and far below the Redis timeouts of a scenario in
// which a hung Redis must not reach the commit path (slowRedis: 40 s), so that a commit path
// waiting on Redis still fails.
const callBound = 15 * time.Second

// slowRedis gives a node Redis timeouts far above callBound, for the faults where Redis hangs
// rather than refuses: a commit path that waited on Redis would wait the full 40 s.
func slowRedis() []Option {
	const d = 40 * time.Second
	return []Option{WithCommandTimeout(d), WithRedisOptions(func(o *redis.Options) {
		o.DialTimeout, o.ReadTimeout, o.WriteTimeout = d, d, d
	})}
}

func eventuallyWithin(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for %s", d, what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// runOutageScenario drives two nodes through healthy → fault → recovered. addrA/addrB are the
// Redis addresses each node dials (a per-node proxy lets a fault cut off just one of them).
func runOutageScenario(t *testing.T, addrA, addrB string, f fault) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	log, co := logstore.NewMemory(), coord.NewMemory()
	ca := newTestClient(t, addrA, append(degradeOptions(), f.optsA...)...)
	cb := newTestClient(t, addrB, append(degradeOptions(), f.optsB...)...)
	waitHealthy(t, ca, cb)
	mk := func(node string, c *Client, poll time.Duration) *roomruntime.Runtime {
		return roomruntime.New(log, c.Events(),
			roomruntime.WithNodeID(node), roomruntime.WithCoordinator(co),
			roomruntime.WithEphemeralFanout(c.Ephemerals()), roomruntime.WithTailPollInterval(poll))
	}
	a := mk("A", ca, wakeOnlyPoll)
	bWake := mk("B", cb, wakeOnlyPoll)        // a reader only Redis wakes can feed in time
	bPoll := mk("B", cb, 20*time.Millisecond) // the same node's reader with a short log poll
	room := uniqueRoom(t)
	env := faultEnv{a: ca, b: cb, room: room}
	commit := func(rt *roomruntime.Runtime, client string, seq uint64) {
		t.Helper()
		t0 := time.Now()
		if _, applied, err := rt.Commit(ctx, room, client, seq, kv(seq)); err != nil || !applied {
			t.Fatalf("commit %d: applied=%v err=%v", seq, applied, err)
		}
		if d := time.Since(t0); d > callBound {
			t.Fatalf("commit %d took %v: the commit path waited on Redis", seq, d)
		}
	}

	// B owns the room first and opens its streams, then hands the room to A — the re-home case,
	// where B's readers stay attached to a node that no longer owns the room.
	commit(bWake, "b", 1)
	wakeB, pollB := startTail(ctx, t, bWake, room), startTail(ctx, t, bPoll, room)
	wakeB.upTo(t, "B wake-only reader (catch-up)", 1, waitFor)
	pollB.upTo(t, "B polling reader (catch-up)", 1, waitFor)
	ephAtB := startEphTail(ctx, t, bWake, room, "b")
	// Node B runs two Runtimes here (one per reader), and each renews the lease of a room IT holds
	// on every poll tick, so both must release: a release by bWake alone let bPoll's 20 ms tick
	// re-claim the room for B before A's first commit (seen once in 20 runs under load).
	for _, rt := range []*roomruntime.Runtime{bPoll, bWake} {
		if err := rt.Release(ctx, room); err != nil {
			t.Fatal(err)
		}
	}

	// A takes over. Its own readers are the owner's local streams.
	commit(a, "a", 1) // room_seq 2
	localA := startTail(ctx, t, a, room)
	localA.upTo(t, "A local reader", 2, waitFor)
	ephAtA := startEphTail(ctx, t, a, room, "a")

	// (a) Healthy: A's commit reaches B's wake-only reader through Redis, well inside the poll.
	seq := uint64(2)
	seq++
	commit(a, "a", seq-1)
	wakeB.upTo(t, "B wake-only reader, Redis healthy", seq, wakeWithin)
	broadcast(ctx, t, a, room, 0)
	recvEphValue(t, ephAtB, "B ephemeral via Redis", "0")
	if got := ephValue(recvEph(t, ephAtA, "A ephemeral, local")); got != "0" {
		t.Fatalf("A's local ephemeral = %q, want 0", got)
	}

	// (b) The fault.
	notice := f.noticeWithin
	if notice == 0 {
		notice = waitFor
	}
	f.down(t, env)
	// A commit straight after the fault, before anything has noticed it: the breaker is still
	// closed, so a commit path that published to Redis synchronously would wait out a hung Redis
	// here (slowRedis: 40 s) and fail callBound. Once the fault is noticed the breaker is open and
	// drops at Publish, which would hide that.
	seq++
	commit(a, "a", seq-1)
	if f.noticed != nil {
		eventuallyWithin(t, notice, "the cut-off node(s) to notice Redis is gone", func() bool { return f.noticed(ca, cb) })
	}
	const during = 50
	for i := 0; i < during; i++ {
		seq++
		commit(a, "a", seq-1)
		broadcast(ctx, t, a, room, i+1)
	}
	localA.upTo(t, "A local reader during the fault (direct push)", seq, wakeWithin)
	for i := 1; i <= during; i++ {
		if got := ephValue(recvEph(t, ephAtA, "A ephemeral during the fault")); got != fmt.Sprint(i) {
			t.Fatalf("A's local ephemeral %d = %q: lost, duplicated or reordered", i, got)
		}
	}
	pollB.upTo(t, "B polling reader during the fault (log poll)", seq, waitFor)
	if !f.wakesStop {
		wakeB.upTo(t, "B wake-only reader through a fault that must not stop wakes", seq, wakeWithin)
	}

	if f.ownerBreakerOpens {
		eventuallyWithin(t, notice, "the owner's publish breaker to open", func() bool { return ca.Stats().BreakerOpens >= 1 })
	}

	// (c) Recovery, without restarting anything.
	f.up(t, env)
	waitHealthy(t, ca, cb)
	// Healthy means the subscription connection is up, not that Redis has confirmed every channel
	// on it again; a wake or echo published before that is lost (correctly), which is not what the
	// recovery checks below test.
	waitSubscribed(t, ca, cb)
	seq++
	commit(a, "a", seq-1)
	wakeB.upTo(t, "B wake-only reader after recovery (catches up everything it missed)", seq, wakeWithin)
	pollB.upTo(t, "B polling reader after recovery", seq, waitFor)
	localA.upTo(t, "A local reader after recovery", seq, wakeWithin)
	// B may still receive stale ephemerals from the fault window (a thawed connection flushes what
	// it held), and the lossy tier may drop any one message; what must hold is that new ones flow
	// again — so keep broadcasting until one arrives. A raw subscriber sees exactly what A put on
	// the wire, in Redis's order.
	admin := adminClient(t, addrA)
	raw := rawSubscribe(t, admin, ca, ephemeralChannel(room))
	var sent []int
	eventually(t, "B to receive a new ephemeral after recovery", func() bool {
		v := 1000 + len(sent)
		broadcast(ctx, t, a, room, v)
		sent = append(sent, v)
		return gotEphFrom(ephAtB, 1000, 20*time.Millisecond)
	})

	// (d) No duplicate local delivery: once A's own echoes have come back from Redis (and been
	// dropped), A's local ephemeral stream holds each broadcast exactly once, in order.
	//
	// Synchronise on A's subscription connection with markers: ephemerals from another origin,
	// published raw, that A's handlers ignore. A can still be re-subscribing here even though it
	// looked healthy (a starved reader notices the killed connection late, and until then the old
	// session counts as up), and an echo or marker Redis sends while A is unsubscribed is lost —
	// correctly. So first publish markers until A receives one (A is subscribed); then broadcast
	// once more, wait until Redis has taken it (the raw subscriber has it), and publish one more
	// marker: A receives that marker only after the echo of the broadcast before it (one
	// connection, one dispatcher, in order), so by then the echo has been counted and dropped.
	marker, err := proto.Marshal(&aetherv1.Ephemeral{RoomId: room, OriginClientId: "marker"})
	if err != nil {
		t.Fatal(err)
	}
	frame := encodeFrame(ca.cfg.origin+1, marker)
	sharded := mustSharded(t, ca)
	publishMarker := func() {
		t.Helper()
		var err error
		if sharded {
			err = admin.SPublish(ctx, ephemeralChannel(room), frame).Err()
		} else {
			err = admin.Publish(ctx, ephemeralChannel(room), frame).Err()
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	received := ca.Stats().Received
	polls := 0
	eventually(t, "A to receive a marker (its subscription is live)", func() bool {
		if polls++; polls%25 == 1 {
			publishMarker()
		}
		return ca.Stats().Received > received
	})
	last := 1000 + len(sent)
	before := ca.Stats()
	broadcast(ctx, t, a, room, last)
	sent = append(sent, last)
	for {
		m := rawReceive(t, raw)
		if _, body, err := decodeFrame([]byte(m.Payload)); err == nil {
			var e aetherv1.Ephemeral
			if proto.Unmarshal(body, &e) == nil && e.GetOriginClientId() == "a" && ephValue(&e) == fmt.Sprint(last) {
				break
			}
		}
	}
	publishMarker()
	eventually(t, "A to receive the marker behind the echo of its last broadcast", func() bool {
		return ca.Stats().Received > before.Received
	})
	if st := ca.Stats(); st.Echoes == before.Echoes {
		t.Fatalf("the echo of A's last broadcast never came back (stats before %+v, now %+v)", before, st)
	}
	for _, want := range sent {
		if got := ephValue(recvEph(t, ephAtA, "A's local ephemeral")); got != fmt.Sprint(want) {
			t.Fatalf("A's local ephemeral = %q, want %d (sent %v)", got, want, sent)
		}
	}
	select {
	case e := <-ephAtA:
		t.Fatalf("A's local ephemeral stream got an extra message %q: an echo was delivered", ephValue(e))
	default:
	}
	localA.upTo(t, "A local reader, final", seq, wakeWithin) // and still exactly 1..seq
	if f.check != nil {
		f.check(t, env)
	}
}

// startEphTail opens rt's TailEphemeral for room and returns the stream of ephemerals broadcast by
// client "a" (others are ignored: probes, and the other node's traffic). It returns only once the
// stream is live, which it proves by broadcasting probes (as from+"-probe") until one comes back —
// so the caller may then hand the room away without the stream re-claiming it.
func startEphTail(ctx context.Context, t *testing.T, rt *roomruntime.Runtime, room, from string) <-chan *aetherv1.Ephemeral {
	t.Helper()
	out := make(chan *aetherv1.Ephemeral, 1024)
	probes := make(chan struct{}, 1024)
	go func() {
		_ = rt.TailEphemeral(ctx, room, func(e *aetherv1.Ephemeral) error {
			switch e.GetOriginClientId() {
			case from + "-probe":
				probes <- struct{}{}
			case "a":
				out <- e
			}
			return nil
		})
	}()
	eventually(t, from+"'s ephemeral stream to go live", func() bool {
		if err := rt.Broadcast(ctx, room, from+"-probe", ephBody(-1)); err != nil {
			return false // the stream has not claimed the room yet, or lost it to a racing probe
		}
		select {
		case <-probes:
			return true
		case <-time.After(5 * time.Millisecond):
			return false
		}
	})
	return out
}

func ephValue(e *aetherv1.Ephemeral) string { return string(e.GetBody().GetKvSet().GetValue()) }

// recvEphValue skips ephemerals until one with value want arrives.
func recvEphValue(t *testing.T, ch <-chan *aetherv1.Ephemeral, what, want string) {
	t.Helper()
	deadline := time.After(waitFor)
	for {
		select {
		case e := <-ch:
			if ephValue(e) == want {
				return
			}
		case <-deadline:
			t.Fatalf("%s: no ephemeral %q within %v", what, want, waitFor)
		}
	}
}

// gotEphFrom reports whether an ephemeral with a numeric value >= floor arrives within d,
// discarding older ones.
func gotEphFrom(ch <-chan *aetherv1.Ephemeral, floor int, d time.Duration) bool {
	deadline := time.After(d)
	for {
		select {
		case e := <-ch:
			if n, err := strconv.Atoi(ephValue(e)); err == nil && n >= floor {
				return true
			}
		case <-deadline:
			return false
		}
	}
}

func broadcast(ctx context.Context, t *testing.T, rt *roomruntime.Runtime, room string, i int) {
	t.Helper()
	t0 := time.Now()
	if err := rt.Broadcast(ctx, room, "a", ephBody(i)); err != nil {
		t.Fatalf("broadcast %d: %v", i, err)
	}
	if d := time.Since(t0); d > callBound {
		t.Fatalf("broadcast %d took %v: the broadcast path waited on Redis", i, d)
	}
}

func recvEph(t *testing.T, ch <-chan *aetherv1.Ephemeral, what string) *aetherv1.Ephemeral {
	t.Helper()
	select {
	case e := <-ch:
		return e
	case <-time.After(waitFor):
		t.Fatalf("%s: no ephemeral within %v", what, waitFor)
		return nil
	}
}

// The owner↔Redis link failing in each way a proxy can make it fail, against the shared Redis
// (works the same in CI and locally).
func TestRedisOutageThroughRuntime(t *testing.T) {
	addr := redisAddr(t)
	t.Run("redis killed then back (both nodes)", func(t *testing.T) {
		pa, pb := newChaosProxy(t, addr), newChaosProxy(t, addr)
		runOutageScenario(t, pa.addr, pb.addr, fault{
			name: "kill", wakesStop: true, noticed: bothDown, ownerBreakerOpens: true,
			down: func(*testing.T, faultEnv) { pa.Kill(); pb.Kill() },
			up:   func(*testing.T, faultEnv) { pa.Heal(); pb.Heal() },
		})
	})
	t.Run("redis hung (blackhole) then back", func(t *testing.T) {
		pa, pb := newChaosProxy(t, addr), newChaosProxy(t, addr)
		runOutageScenario(t, pa.addr, pb.addr, fault{
			name: "freeze", wakesStop: true, noticed: bothDown, ownerBreakerOpens: true,
			// Redis hangs here, so the nodes get Redis timeouts far above callBound: a commit or
			// broadcast that waited on Redis would take 40 s and fail. Noticing takes a timeout.
			optsA: slowRedis(), optsB: slowRedis(), noticeWithin: 4 * waitFor,
			down: func(*testing.T, faultEnv) { pa.Freeze(); pb.Freeze() },
			up:   func(*testing.T, faultEnv) { pa.Thaw(); pb.Thaw() },
		})
	})
	t.Run("owner partitioned from redis, reader node still connected", func(t *testing.T) {
		pa := newChaosProxy(t, addr)
		runOutageScenario(t, pa.addr, addr, fault{
			name: "partition-owner", wakesStop: true, noticed: aDown, ownerBreakerOpens: true,
			down: func(*testing.T, faultEnv) { pa.Kill() },
			up:   func(*testing.T, faultEnv) { pa.Heal() },
		})
	})
	t.Run("reader node drops wake-ups it cannot keep up with", func(t *testing.T) {
		// W6 on the receive side: B's dispatch queue holds four messages and a slow local handler
		// holds the dispatcher, so a burst overflows it and B discards wake-ups. Delivery to B's
		// readers must still be complete and in order (they re-read the log; the poll is the floor).
		// Once the slow handler is gone, four slots are plenty for the scenario's one-at-a-time
		// traffic, so the recovery checks hold as for every other fault.
		var slow interface{ Cancel() }
		runOutageScenario(t, addr, addr, fault{
			name: "dispatch-overflow", wakesStop: true,
			optsB: []Option{WithQueues(defaultPublishQueue, 4)},
			down: func(t *testing.T, env faultEnv) {
				slow = env.b.Events().Subscribe(env.room, func(*aetherv1.Event) { time.Sleep(2 * time.Millisecond) })
				burst(env)
				eventually(t, "B to drop wake-ups", func() bool { return env.b.Stats().DispatchDropped > 0 })
			},
			up: func(*testing.T, faultEnv) { slow.Cancel() },
		})
	})
	t.Run("redis drops the reader's subscription mid-burst", func(t *testing.T) {
		// W6 on the Redis side: Redis disconnects a subscriber (as it does when one overflows its
		// pub/sub output buffer, or on CLIENT KILL) in the middle of a burst, and everything queued
		// for it is gone. Readers stay complete and ordered; B reconnects and re-subscribes itself.
		admin := adminClient(t, addr)
		var before uint64
		runOutageScenario(t, addr, addr, fault{
			name: "subscriber-dropped", wakesStop: true,
			down: func(t *testing.T, env faultEnv) {
				before = env.b.Stats().Sessions
				burst(env)
				killSubscriptionConn(t, admin, env.b)
				burst(env)
				eventually(t, "B to reconnect", func() bool { return env.b.Stats().Sessions > before })
			},
			up: func(*testing.T, faultEnv) {},
		})
	})
	t.Run("reader node partitioned from redis, owner still connected", func(t *testing.T) {
		pb := newChaosProxy(t, addr)
		runOutageScenario(t, addr, pb.addr, fault{
			name: "partition-reader", wakesStop: true, noticed: bDown,
			// B notices the freeze only by a timed-out ping, so B gets short timeouts.
			optsB: fastDetect(),
			down:  func(*testing.T, faultEnv) { pb.Freeze() },
			up:    func(*testing.T, faultEnv) { pb.Thaw() },
		})
	})
}

// burst publishes a few hundred wake-ups for the room from node A in one go, so they reach Redis in
// a handful of pipelines. They are bare wake-ups (no log entry): readers only ever re-read the log.
func burst(env faultEnv) {
	for i := range 300 {
		env.a.Events().Publish(env.room, ev(env.room, uint64(1_000_000+i)))
	}
}
