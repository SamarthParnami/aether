package redisfanout

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
)

// The least-privilege ACL for this Client is pub/sub on the room namespace alone, "&aether:{*", with
// the @pubsub and @connection commands. So every channel the Client names, the two probes' included,
// must sit inside that namespace. A probe outside it is refused (NOPERM), and one WARN is the only
// sign: the capability probe's shard mode never settles, so every publish is dropped and every
// subscription attempt fails; the breaker's probe never closes the breaker after an outage.
//
// Two Clients logged in as a user that may do that and nothing else deliver both tiers to each other
// in automatic shard mode, and deliver again after A's connection to Redis breaks and comes back.
// The user is created for this test and deleted after it.
func TestRoomNamespaceACLIsEnough(t *testing.T) {
	addr := redisAddr(t)
	admin := adminClient(t, addr)
	room := uniqueRoom(t)
	user := "aether-test-" + room
	namespace := channelPrefix + "*"
	ctx := context.Background()
	if err := admin.Do(ctx, "ACL", "SETUSER", user, "on", ">pw", "resetchannels",
		"&"+namespace, "-@all", "+@pubsub", "+@connection").Err(); err != nil {
		t.Fatalf("ACL SETUSER: %v", err)
	}
	t.Cleanup(func() { _ = admin.Do(ctx, "ACL", "DELUSER", user).Err() }) // after the Clients' Close (LIFO)

	asUser := WithRedisOptions(func(o *redis.Options) { o.Username, o.Password = user, "pw" })
	px := newChaosProxy(t, addr)
	a := newTestClient(t, px.addr, asUser, WithBreakerCooldown(50*time.Millisecond, 200*time.Millisecond))
	b := newTestClient(t, addr, asUser)

	for _, ch := range []string{probeChannel, eventChannel(room), ephemeralChannel(room)} {
		if !strings.HasPrefix(ch, channelPrefix) {
			t.Errorf("channel %q is outside %q, so an ACL of %q alone refuses it", ch, channelPrefix, namespace)
		}
	}
	pctx, cancel := context.WithTimeout(ctx, waitFor)
	defer cancel()
	if _, err := a.sharded(pctx); err != nil {
		t.Fatalf("the capability probe was refused under an ACL of %q alone: %v", namespace, err)
	}

	var evs recorder[uint64]
	var ephs recorder[string]
	defer b.Events().Subscribe(room, func(e *aetherv1.Event) { evs.add(e.GetRoomSeq()) }).Cancel()
	defer b.Ephemerals().Subscribe(room, func(e *aetherv1.Ephemeral) { ephs.add(e.GetOriginClientId()) }).Cancel()
	waitSubscribed(t, b)
	a.Events().Publish(room, ev(room, 1))
	a.Ephemerals().Publish(room, eph(room, "a"))
	eventually(t, "B to get A's event and ephemeral over Redis, and A its replies", func() bool {
		return evs.len() == 1 && ephs.len() == 1 && a.Stats().Published == 2
	})
	if st := a.Stats(); st.PublishDropped != 0 {
		t.Fatalf("A's stats %+v; want none dropped", st)
	}

	// An outage opens A's breaker. Only its own probe, under the same ACL, can close it again.
	px.Kill()
	eventually(t, "A's breaker to open", func() bool {
		a.Events().Publish(room, ev(room, 2))
		return a.Stats().BreakerOpens > 0
	})
	px.Heal()
	waitHealthy(t, a)
	eventually(t, "B to get an event A published after the outage", func() bool {
		a.Events().Publish(room, ev(room, 3))
		return slices.Contains(evs.snapshot(), 3)
	})
}
