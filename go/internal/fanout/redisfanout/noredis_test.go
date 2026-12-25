package redisfanout

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/fanout"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

// The launch configuration has NO Redis (AETHER_REDIS_ADDR empty): each node fans out through its
// own in-memory buses only. This is the same re-home scenario the Redis tests run, without Redis,
// to pin down what that default guarantees on its own:
//
//   - the owner's streams (where gateways route every Tail/TailEphemeral) get every commit and every
//     broadcast at once, exactly once, in order — direct push;
//   - a stream left on a node that no longer owns the room still converges on every commit, through
//     the log poll (bounded staleness = the poll interval);
//   - nothing is lost and nothing is delivered twice, on any reader.
//
// What Redis would add on top is only speed for such stranded streams: their commits within
// milliseconds instead of within one poll interval, and their ephemerals at all (the ephemeral tier
// has no poll). Ending a room's streams when its lease is lost — so gateways re-subscribe to the new
// owner — removes that window without Redis.
func TestDefaultPathWithoutRedis(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	log, co := logstore.NewMemory(), coord.NewMemory()
	type node struct {
		ev  *fanout.Memory
		eph *fanout.MemoryEphemeral
	}
	nodeA := node{fanout.NewMemory(), fanout.NewMemoryEphemeral()}
	nodeB := node{fanout.NewMemory(), fanout.NewMemoryEphemeral()}
	mk := func(id string, n node, poll time.Duration) *roomruntime.Runtime {
		return roomruntime.New(log, n.ev, roomruntime.WithNodeID(id), roomruntime.WithCoordinator(co),
			roomruntime.WithEphemeralFanout(n.eph), roomruntime.WithTailPollInterval(poll))
	}
	a := mk("A", nodeA, wakeOnlyPoll)
	bWake := mk("B", nodeB, wakeOnlyPoll)
	bPoll := mk("B", nodeB, 20*time.Millisecond)
	const room = "room"
	commit := func(rt *roomruntime.Runtime, client string, cseq uint64) {
		t.Helper()
		if _, applied, err := rt.Commit(ctx, room, client, cseq, kv(cseq)); err != nil || !applied {
			t.Fatalf("commit %s/%d: applied=%v err=%v", client, cseq, applied, err)
		}
	}

	// B owns the room and opens its streams, then the room moves to A.
	commit(bWake, "b", 1)
	wakeB, pollB := startTail(ctx, t, bWake, room), startTail(ctx, t, bPoll, room)
	wakeB.upTo(t, "B wake-only reader (catch-up)", 1, waitFor)
	pollB.upTo(t, "B polling reader (catch-up)", 1, waitFor)
	// Node B runs two Runtimes here (one per reader), and each renews the lease of a room IT holds
	// on every poll tick, so both must release: a release by bWake alone let bPoll's 20 ms tick
	// re-claim the room for B before A's first commit (seen once in 20 runs under load).
	for _, rt := range []*roomruntime.Runtime{bPoll, bWake} {
		if err := rt.Release(ctx, room); err != nil {
			t.Fatal(err)
		}
	}
	commit(a, "a", 1) // room_seq 2
	localA := startTail(ctx, t, a, room)
	localA.upTo(t, "A local reader", 2, waitFor)
	ephAtA := startEphTail(ctx, t, a, room, "a")

	// A busy stretch on the owner: every commit and broadcast reaches its own streams at once. The
	// ephemeral tier is lossy by design for a stream that falls a whole backlog (64) behind, so the
	// broadcasts go in bursts of 25 that the reader drains before the next: a reader that keeps up
	// must then get every one. (A burst larger than the backlog may drop any message, and did.)
	const n, burstLen = 200, 25
	for i := 1; i <= n; i += burstLen {
		for j := i; j < i+burstLen; j++ {
			commit(a, "a", uint64(j+1)) // room_seq j+2
			broadcast(ctx, t, a, room, j)
		}
		for j := i; j < i+burstLen; j++ {
			if got := ephValue(recvEph(t, ephAtA, "A local ephemeral")); got != fmt.Sprint(j) {
				t.Fatalf("A's local ephemeral %d = %q: lost, duplicated or reordered", j, got)
			}
		}
	}
	final := uint64(n + 2)
	localA.upTo(t, "A local reader (direct push)", final, wakeWithin)
	select {
	case e := <-ephAtA:
		t.Fatalf("A's local ephemeral stream got an extra message %q", ephValue(e))
	default:
	}

	// The stream stranded on B converges through the log poll alone.
	pollB.upTo(t, "B polling reader (log poll, no Redis)", final, waitFor)
	// The documented lag, which is exactly what Redis (or ending stranded streams) buys: B's
	// wake-only reader is woken only by B's own bus, which no commit fires any more, and its poll
	// is an hour away — so it still holds only what it had when the room moved.
	if got := wakeB.seqs.snapshot(); !slices.Equal(got, []uint64{1}) {
		t.Fatalf("B's wake-only reader has %v without Redis; want exactly [1] (no wake reaches it)", got)
	}
}
