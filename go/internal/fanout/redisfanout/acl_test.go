package redisfanout

import (
	"context"
	"strings"
	"testing"

	"github.com/redis/go-redis/v9"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
)

// The least-privilege ACL for this Client is pub/sub on the room namespace alone, "&aether:{*". So
// every channel the Client names, the capability probe's included, must sit inside it. A probe
// outside it is refused (NOPERM): the shard mode never settles, every publish is dropped and every
// subscription attempt fails, and one WARN is the only sign. Two Clients logged in as a user that
// may use that namespace and nothing else deliver both tiers to each other in automatic shard mode.
// The user is created for this test and deleted after it.
func TestRoomNamespaceACLIsEnough(t *testing.T) {
	addr := redisAddr(t)
	admin := adminClient(t, addr)
	room := uniqueRoom(t)
	user := "aether-test-" + room
	namespace := channelPrefix + "*"
	ctx := context.Background()
	if err := admin.Do(ctx, "ACL", "SETUSER", user, "on", ">pw", "resetchannels",
		"&"+namespace, "+@all").Err(); err != nil {
		t.Fatalf("ACL SETUSER: %v", err)
	}
	t.Cleanup(func() { _ = admin.Do(ctx, "ACL", "DELUSER", user).Err() }) // after the Clients' Close (LIFO)

	asUser := WithRedisOptions(func(o *redis.Options) { o.Username, o.Password = user, "pw" })
	a := newTestClient(t, addr, asUser)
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
	eventually(t, "B to get A's event and ephemeral over Redis", func() bool {
		return evs.len() == 1 && ephs.len() == 1
	})
	if st := a.Stats(); st.Published != 2 || st.PublishDropped != 0 {
		t.Fatalf("A's stats %+v; want both messages published and none dropped", st)
	}
}
