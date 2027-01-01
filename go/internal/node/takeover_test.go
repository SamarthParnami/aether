package node

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/coord/coordtest"
)

// TestATakeoverMovesReadersOffAnOwnerThatIsStillAlive: node 1 owns the class and is cut off from the
// lease table for longer than its lease, so node 2 takes the class. Node 1 never dies, so nothing
// breaks its streams. When its link heals it learns that the class has moved and ends them, and every
// reader follows the class, the one connected to node 1 included: each event exactly once and in
// order, and cursors again. The nodes have a bus each, as they do without Redis, so a reader left on
// node 1 would never see another cursor.
//
// Node 2 is the class's primary, so that it is placed there once nobody owns it. Node 1 has it from
// before, as from a time when it was the only node.
func TestATakeoverMovesReadersOffAnOwnerThatIsStillAlive(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	b := MemoryBackends()
	link := coordtest.New(b.Coord) // node 1's link to the lease table
	b1, buses := b, MemoryBackends()
	b1.Coord, b1.Fanout, b1.Ephemeral = link, buses.Fanout, buses.Ephemeral
	env := map[string]string{"AETHER_LEASE_TTL": "1500ms"}
	n1 := startNode(t, testConfig(t, "node-1", env), WithBackends(b1))
	n2 := startNode(t, testConfig(t, "node-2", env), WithBackends(b))

	eventually(t, 5*time.Second, "node 2 seeing both nodes", func() bool { return n2.locator.PlacementView().Len() == 2 })
	class := roomWithPrimary(t, b.Members, n2.ID(), "class")
	if _, err := n1.rt.Join(ctx, class); err != nil {
		t.Fatal(err)
	}

	local := dialNode(ctx, t, n1, "local")
	local.join(ctx, class, "l", 0)
	local.mustRecv(ctx) // Joined
	if l, ok, _ := b.Coord.Current(ctx, class, time.Now()); !ok || l.Owner != n1.ID() {
		t.Fatalf("class owner = %+v, want node 1 (%s) at first", l, n1.ID())
	}
	remote := dialNode(ctx, t, n2, "remote")
	remote.join(ctx, class, "r", 0)
	remote.mustRecv(ctx)
	local.commit(ctx, class, 1, "k", "1")
	for name, c := range map[string]*wsClient{"local": local, "remote": remote} {
		if ev := c.mustRecv(ctx).GetEvent(); ev.GetRoomSeq() != 1 {
			t.Fatalf("%s: got %v, want room_seq 1", name, ev)
		}
	}

	link.FailAll(errors.New("cut off"))
	eventually(t, 30*time.Second, "node 1's lease to run out", func() bool {
		_, held, err := b.Coord.Current(ctx, class, time.Now())
		return err == nil && !held
	})
	teacher := dialNode(ctx, t, n2, "teacher")
	teacher.join(ctx, class, "t", 0)
	if j := teacher.mustRecv(ctx).GetJoined(); j == nil {
		t.Fatal("the teacher could not join through node 2")
	}
	if l, ok, _ := b.Coord.Current(ctx, class, time.Now()); !ok || l.Owner != n2.ID() {
		t.Fatalf("class owner = %+v, want node 2 (%s)", l, n2.ID())
	}
	const last = 6
	for seq := uint64(2); seq <= last; seq++ {
		teacher.commit(ctx, class, seq-1, "k", fmt.Sprint(seq))
	}
	link.FailAll(nil)

	localFrames, remoteFrames := local.pump(ctx), remote.pump(ctx)
	follow := func(name string, frames <-chan *aetherv1.ServerMessage) {
		t.Helper()
		seqs, cursor := []uint64{1}, false
		tick := time.NewTicker(100 * time.Millisecond)
		defer tick.Stop()
		for seqs[len(seqs)-1] < last || !cursor {
			select {
			case m, open := <-frames:
				if !open {
					t.Fatalf("%s: the socket ended; saw %v", name, seqs)
				}
				if ev := m.GetEvent(); ev != nil {
					seqs = append(seqs, ev.GetRoomSeq())
				}
				cursor = cursor || m.GetEphemeral() != nil
			case <-tick.C:
				teacher.send(ctx, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Broadcast{Broadcast: &aetherv1.Broadcast{
					RoomId: class,
					Body:   &aetherv1.EphemeralBody{Kind: &aetherv1.EphemeralBody_Cursor{Cursor: &aetherv1.Cursor{}}},
				}}})
			case <-ctx.Done():
				t.Fatalf("%s: saw room_seqs %v and cursors: %v; want 1 to %d and cursors", name, seqs, cursor, last)
			}
		}
		if !slices.Equal(seqs, []uint64{1, 2, 3, 4, 5, 6}) {
			t.Fatalf("%s: saw room_seqs %v, want each of 1 to %d once, in order", name, seqs, last)
		}
	}
	follow("the reader on node 2", remoteFrames)
	follow("the reader on node 1", localFrames)
}
