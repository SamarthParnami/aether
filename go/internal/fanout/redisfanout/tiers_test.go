package redisfanout

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
)

// Invariant 6 on the Redis leg, and the wire. The tiers never share a queue: a flood on the
// ephemeral tier can only drop ephemerals, and a slow handler on one tier never stalls the other.
// The durable tier puts only a wake-up on the wire, frames are capped at 1 MiB, and drops are
// counted per message.

// Adopted from the #73 review (TestReview_EphemeralFloodDuringBlipDropsDurable, which failed 3 of
// 3 on the shared-queue design): Redis stalls while the owner has a commit in flight, a cursor
// storm overflows the publish queue, and then a second commit is published. That commit must still
// reach the other node. The review stalled Redis with SIGSTOP; freezing A's proxy does the same to
// A's publisher (its pipeline hangs with no error), and works on the shared CI Redis.
func TestEphemeralFloodNeverCostsADurableWake(t *testing.T) {
	addr := redisAddr(t)
	px := newChaosProxy(t, addr)
	// A pipeline caught by the freeze waits it out instead of failing, as on a short Redis stall
	// (every timeout is far above the time the flood takes, even under -race on a loaded runner).
	a := newTestClient(t, px.addr, longTimeouts()...)
	b := newTestClient(t, addr)
	room := uniqueRoom(t)
	var atB recorder[uint64]
	defer b.Events().Subscribe(room, func(e *aetherv1.Event) { atB.add(e.GetRoomSeq()) }).Cancel()
	defer b.Ephemerals().Subscribe(room, func(*aetherv1.Ephemeral) {}).Cancel()
	waitHealthy(t, a)
	waitSubscribed(t, b)
	a.Events().Publish(room, ev(room, 1)) // warms A's publishing connection and pub/sub mode
	eventually(t, "B to get event 1", func() bool { return atB.len() == 1 })
	// And A to have its reply: B can have the message while Redis's reply to A is still in the
	// proxy, where the freeze would catch it and time event 1 out.
	eventually(t, "A's publish of event 1 to complete", func() bool { return a.Stats().Published == 1 })

	px.Freeze()
	a.Events().Publish(room, ev(room, 2))
	eventually(t, "A's publisher to take event 2 into a pipeline that now hangs", func() bool {
		return len(a.evq.pubQ) == 0
	})
	const flood = 5000 // more than the ephemeral publish queue holds
	for j := range flood {
		a.Ephemerals().Publish(room, eph(room, fmt.Sprint(j)))
	}
	a.Events().Publish(room, ev(room, 3))
	st := a.Stats()
	if st.PublishDropped-st.EventPublishDropped == 0 {
		t.Fatalf("the flood overflowed nothing (%+v): the test is not exercising a full queue", st)
	}
	if st.EventPublishDropped != 0 {
		t.Fatalf("a durable wake-up was dropped behind an ephemeral flood (%+v): ephemerals must drop first", st)
	}
	px.Thaw()
	eventually(t, "B to get event 3, published behind the flood", func() bool {
		return slices.Contains(atB.snapshot(), 3)
	})
}

// longTimeouts make a Client wait out a frozen proxy instead of timing out: the freeze, not a
// timeout, decides when its in-flight pipeline completes. testOptions already does this; a test
// that depends on it says so, and stays right if that default changes.
func longTimeouts() []Option {
	return []Option{WithCommandTimeout(testRedisTimeout), WithRedisOptions(func(o *redis.Options) {
		o.ReadTimeout, o.WriteTimeout = testRedisTimeout, testRedisTimeout
	})}
}

// A handler that blocks on one tier must not delay the other tier's deliveries, and the blocked
// tier's overflow is dropped on that tier alone.
func TestSlowHandlerOnOneTierNeverStallsTheOther(t *testing.T) {
	addr := redisAddr(t)
	for _, slowTier := range []kind{kindEphemeral, kindEvent} {
		name := map[kind]string{kindEphemeral: "slow ephemeral handler", kindEvent: "slow durable handler"}[slowTier]
		t.Run(name, func(t *testing.T) {
			a := newTestClient(t, addr)
			b := newTestClient(t, addr, WithQueues(defaultPublishQueue, 16))
			room := uniqueRoom(t)
			release := make(chan struct{})
			defer close(release) // before Close (a t.Cleanup), which waits for the dispatchers
			wedged := make(chan struct{}, 1)
			slow := func() {
				select {
				case wedged <- struct{}{}:
				default:
				}
				<-release
			}
			var fastEvents recorder[uint64]
			var fastEphs recorder[string]
			if slowTier == kindEphemeral {
				defer b.Ephemerals().Subscribe(room, func(*aetherv1.Ephemeral) { slow() }).Cancel()
				defer b.Events().Subscribe(room, func(e *aetherv1.Event) { fastEvents.add(e.GetRoomSeq()) }).Cancel()
			} else {
				defer b.Events().Subscribe(room, func(*aetherv1.Event) { slow() }).Cancel()
				defer b.Ephemerals().Subscribe(room, func(e *aetherv1.Ephemeral) { fastEphs.add(e.GetOriginClientId()) }).Cancel()
			}
			publishSlow := func(i int) {
				if slowTier == kindEphemeral {
					a.Ephemerals().Publish(room, eph(room, fmt.Sprint(i)))
				} else {
					a.Events().Publish(room, ev(room, uint64(i)))
				}
			}
			slowDropped := func(st Stats) uint64 {
				if slowTier == kindEphemeral {
					return st.DispatchDropped - st.EventDispatchDropped
				}
				return st.EventDispatchDropped
			}

			// Wedge the slow tier's dispatcher, then overflow its queue.
			waitSubscribed(t, b)
			publishSlow(0)
			recv(t, wedged)
			for i := 1; i <= 200; i++ {
				publishSlow(i)
			}
			eventually(t, "the wedged tier's dispatch queue to overflow", func() bool { return slowDropped(b.Stats()) > 0 })

			// The other tier flows, complete and in order, while the slow handler is still blocked.
			// One message at a time: the queues hold only 16, and a burst could overflow the fast
			// tier's own queue, which is not what this tests.
			const n = 50
			for i := 1; i <= n; i++ {
				if slowTier == kindEphemeral {
					a.Events().Publish(room, ev(room, uint64(i)))
				} else {
					a.Ephemerals().Publish(room, eph(room, fmt.Sprint(i)))
				}
				eventually(t, fmt.Sprintf("the other tier's message %d to arrive past the blocked handler", i), func() bool {
					return fastEvents.len() == i || fastEphs.len() == i
				})
			}
			for i := 1; i <= n; i++ {
				if slowTier == kindEphemeral && fastEvents.snapshot()[i-1] != uint64(i) ||
					slowTier == kindEvent && fastEphs.snapshot()[i-1] != fmt.Sprint(i) {
					t.Fatalf("the fast tier's delivery %d is out of order", i)
				}
			}
			st := b.Stats()
			if fast := st.DispatchDropped - slowDropped(st); fast != 0 {
				t.Fatalf("the fast tier dropped %d messages because the other tier was slow (%+v)", fast, st)
			}
		})
	}
}

// rawSubscribe subscribes an independent connection to ch in c's pub/sub flavour, so a test can
// see exactly what goes over the wire.
func rawSubscribe(t *testing.T, admin *redis.Client, c *Client, ch string) *redis.PubSub {
	t.Helper()
	ctx := context.Background()
	var ps *redis.PubSub
	if mustSharded(t, c) {
		ps = admin.SSubscribe(ctx, ch)
	} else {
		ps = admin.Subscribe(ctx, ch)
	}
	t.Cleanup(func() { _ = ps.Close() })
	if _, err := ps.Receive(ctx); err != nil { // the subscription confirmation
		t.Fatal(err)
	}
	return ps
}

func rawReceive(t *testing.T, ps *redis.PubSub) *redis.Message {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), waitFor)
	defer cancel()
	m, err := ps.ReceiveMessage(ctx)
	if err != nil {
		t.Fatalf("no message on the raw subscription: %v", err)
	}
	return m
}

// The durable tier ships a wake-up (room_seq alone) while local subscribers still get the whole
// Event; the ephemeral tier ships the whole message.
func TestDurableTierSendsOnlyAWake(t *testing.T) {
	addr := redisAddr(t)
	admin := adminClient(t, addr)
	a := newTestClient(t, addr)
	room := uniqueRoom(t)
	rawEv := rawSubscribe(t, admin, a, eventChannel(room))
	rawEph := rawSubscribe(t, admin, a, ephemeralChannel(room))
	var local recorder[*aetherv1.Event]
	defer a.Events().Subscribe(room, local.add).Cancel()

	full := &aetherv1.Event{
		RoomId: room, RoomSeq: 7, OriginClientId: "alice", OriginClientSeq: 3,
		Body: &aetherv1.EventBody{Kind: &aetherv1.EventBody_KvSet{
			KvSet: &aetherv1.KeyValueSet{Key: "slide", Value: []byte(strings.Repeat("x", 4096))},
		}},
	}
	a.Events().Publish(room, full)
	if got := local.snapshot(); len(got) != 1 || !proto.Equal(got[0], full) {
		t.Fatalf("local subscriber got %v, want the whole event", got)
	}
	m := rawReceive(t, rawEv)
	origin, body, err := decodeFrame([]byte(m.Payload))
	if err != nil || origin != a.cfg.origin {
		t.Fatalf("durable frame: origin %x err %v", origin, err)
	}
	var wake aetherv1.Event
	if err := proto.Unmarshal(body, &wake); err != nil || !proto.Equal(&wake, &aetherv1.Event{RoomSeq: 7}) {
		t.Fatalf("durable tier put %v on the wire (err %v); want room_seq alone", &wake, err)
	}
	if len(m.Payload) > frameHeaderLen+4 {
		t.Fatalf("durable frame is %d bytes for a %d-byte event; want a few bytes", len(m.Payload), proto.Size(full))
	}

	fullEph := &aetherv1.Ephemeral{RoomId: room, OriginClientId: "alice", Body: &aetherv1.EphemeralBody{
		Kind: &aetherv1.EphemeralBody_KvSet{KvSet: &aetherv1.KeyValueSet{Key: "cursor", Value: []byte("12,34")}},
	}}
	a.Ephemerals().Publish(room, fullEph)
	_, body, err = decodeFrame([]byte(rawReceive(t, rawEph).Payload))
	var gotEph aetherv1.Ephemeral
	if err != nil || proto.Unmarshal(body, &gotEph) != nil || !proto.Equal(&gotEph, fullEph) {
		t.Fatalf("ephemeral tier put %v on the wire (err %v); want the whole message", &gotEph, err)
	}
}

// Frames over 1 MiB are dropped on both ends: a reader counts one as Malformed and delivers
// nothing (and keeps its session), and a publisher never sends one, though its own node's
// subscribers still get it (direct push is not capped here; the gateway caps client frames).
func TestOversizedFramesDropped(t *testing.T) {
	addr := redisAddr(t)
	admin := adminClient(t, addr)
	a := newTestClient(t, addr)
	b := newTestClient(t, addr)
	room := uniqueRoom(t)
	var atB, atA recorder[string]
	defer b.Ephemerals().Subscribe(room, func(e *aetherv1.Ephemeral) { atB.add(e.GetOriginClientId()[:min(5, len(e.GetOriginClientId()))]) }).Cancel()
	defer a.Ephemerals().Subscribe(room, func(e *aetherv1.Ephemeral) { atA.add(e.GetOriginClientId()[:min(5, len(e.GetOriginClientId()))]) }).Cancel()
	waitHealthy(t, a)
	waitSubscribed(t, b)
	big := &aetherv1.Ephemeral{RoomId: room, OriginClientId: "huge-" + strings.Repeat("x", maxBodyLen)}

	// Receive side: something else puts a well-formed but oversized frame on the channel.
	pb, err := proto.Marshal(big)
	if err != nil {
		t.Fatal(err)
	}
	frame := encodeFrame(12345, pb)
	if mustSharded(t, b) {
		err = admin.SPublish(context.Background(), ephemeralChannel(room), frame).Err()
	} else {
		err = admin.Publish(context.Background(), ephemeralChannel(room), frame).Err()
	}
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "B to drop the oversized frame", func() bool { return b.Stats().Malformed == 1 })

	// Publish side: A's own subscriber gets it at once; Redis never sees it.
	a.Ephemerals().Publish(room, big)
	if got := atA.snapshot(); len(got) != 1 || got[0] != "huge-" {
		t.Fatalf("A's local subscriber got %v; direct push must deliver it", got)
	}
	if st := a.Stats(); st.PublishDropped != 1 {
		t.Fatalf("A's oversized publish was not dropped before Redis: %+v", st)
	}

	// Both nodes carry on: the next message arrives, and it is the only one B ever got.
	a.Ephemerals().Publish(room, eph(room, "after"))
	eventually(t, "B to get the next ephemeral", func() bool { return atB.len() == 1 })
	if got, st := atB.snapshot(), b.Stats(); got[0] != "after" || st.Sessions != 1 {
		t.Fatalf("B got %v with stats %+v; want only \"after\", on its first session", got, st)
	}
}

// A pipeline that Redis refuses part of counts each message: the ones Redis took are Published,
// only the refused one is dropped. Redis refuses one command of a batch here through an ACL user
// that may publish to one room only (created for this test and deleted after it).
func TestPartialPipelineCountsPerMessage(t *testing.T) {
	addr := redisAddr(t)
	admin := adminClient(t, addr)
	okRoom, deniedRoom := uniqueRoom(t), uniqueRoom(t)
	user := "aether-test-" + okRoom
	ctx := context.Background()
	if err := admin.Do(ctx, "ACL", "SETUSER", user, "on", ">pw", "resetchannels",
		"&"+probeChannel, "&"+eventChannel(okRoom), "+@all").Err(); err != nil {
		t.Fatalf("ACL SETUSER: %v", err)
	}
	t.Cleanup(func() { _ = admin.Do(ctx, "ACL", "DELUSER", user).Err() }) // after A's Close (LIFO)

	px := newChaosProxy(t, addr)
	a := newTestClient(t, px.addr, append(longTimeouts(), WithRedisOptions(func(o *redis.Options) {
		o.Username, o.Password = user, "pw"
	}))...)
	a.Events().Publish(okRoom, ev(okRoom, 1)) // connects, probes the pub/sub mode
	eventually(t, "the first publish", func() bool { return a.Stats().Published == 1 })

	// Hold the publisher in a pipeline so the next three messages queue up and go as one batch.
	px.Freeze()
	a.Events().Publish(okRoom, ev(okRoom, 2))
	eventually(t, "the publisher to be held in a pipeline", func() bool { return len(a.evq.pubQ) == 0 })
	a.Events().Publish(okRoom, ev(okRoom, 3))
	a.Events().Publish(deniedRoom, ev(deniedRoom, 1)) // NOPERM for this command alone
	a.Events().Publish(okRoom, ev(okRoom, 4))
	px.Thaw()
	eventually(t, "every message to be accounted for", func() bool {
		st := a.Stats()
		return st.Published+st.PublishDropped == 5
	})
	if st := a.Stats(); st.Published != 4 || st.PublishDropped != 1 || st.EventPublishDropped != 1 || st.BreakerOpens != 0 {
		t.Fatalf("stats %+v; want 4 published, the one refused message dropped, and no breaker trip (Redis took the rest)", st)
	}
}

// The subscription watchdog notices a Redis that has gone silent without closing anything, and the
// Sessions counter counts connections that came up, not reconnect attempts into the silence. B has
// short timeouts (fastDetect), which a starved runner can also trip before the freeze, so the test
// counts sessions from the freeze on.
func TestWatchdogNoticesFrozenRedis(t *testing.T) {
	addr := redisAddr(t)
	px := newChaosProxy(t, addr)
	a := newTestClient(t, addr)
	b := newTestClient(t, px.addr, fastDetect()...)
	room := uniqueRoom(t)
	var got recorder[uint64]
	defer b.Events().Subscribe(room, func(e *aetherv1.Event) { got.add(e.GetRoomSeq()) }).Cancel()
	waitHealthy(t, a)
	waitSubscribed(t, b)
	// Setup, not the assertion: B is receiving. Republish in case a starved B lost its session.
	eventually(t, "B to get event 1", func() bool {
		if got.len() == 0 {
			a.Events().Publish(room, ev(room, 1))
		}
		return slices.Contains(got.snapshot(), 1)
	})

	sessions := b.Stats().Sessions
	px.Freeze()
	frozenAt := time.Now()
	eventually(t, "B's watchdog to declare the frozen connection dead", func() bool { return !b.Healthy() })
	t.Logf("frozen connection noticed after %v (ping interval 100ms + command timeout %v)", time.Since(frozenAt), fastDetectTimeout)
	before := px.accepted.Load()
	eventually(t, "B to try reconnecting into the freeze", func() bool { return px.accepted.Load() >= before+2 })
	if s := b.Stats().Sessions; s != sessions {
		t.Fatalf("Sessions went %d→%d over reconnect attempts that never came up; want unchanged", sessions, s)
	}

	px.Thaw()
	waitSubscribed(t, b)
	eventually(t, "B's channel to be re-subscribed", func() bool {
		a.Events().Publish(room, ev(room, 2))
		return slices.Contains(got.snapshot(), 2)
	})
	if s := b.Stats().Sessions; s <= sessions {
		t.Fatalf("Sessions = %d after the reconnect; want more than the %d before the freeze", s, sessions)
	}
}
