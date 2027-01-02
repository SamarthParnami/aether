package gateway

import (
	"context"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/ownerrpc"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

// A cursor flood against a frozen owner (W16 with one very busy client) must neither disconnect the
// client nor lose its Commits. Before, each Broadcast held the ops worker for the full 5s owner-call
// bound and the flood filled all 64 slots of the ops queue, so the client's next Commit found the
// queue full and the connection was cut. Now a Broadcast is bounded at 1s and admitted only while
// fewer than 8 frames wait, so the Commits are queued behind at most 9 Broadcasts (one in flight,
// eight waiting) and are served at 9s + their own 5s bound — Nack UNAVAILABLE for the frozen room,
// applied for the healthy one — on a connection that stays up.
func TestCursorFloodOnAFrozenOwnerNeitherDisconnectsNorLosesACommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		bg := context.Background()
		co := coord.NewMemory()
		n := newDSTNet()
		// The owners' leases outlive the scenario (14s of fake time): a frozen owner cannot renew, and
		// with the default 6s lease the directory would stop naming owner-a mid-flood, so the later
		// Broadcasts and the Commit would fail fast on "no owner" instead of queueing behind the
		// bounded calls this test is about.
		rtA := newRoutedOwner(co, logstore.NewMemory(), "owner-a", roomruntime.WithLeaseTTL(time.Minute))
		rtB := newRoutedOwner(co, logstore.NewMemory(), "owner-b", roomruntime.WithLeaseTTL(time.Minute))
		ownerA := &freezableOwner{Server: ownerrpc.NewServer(rtA)}
		stopA := serveOwnerHandler(n, "owner-a", ownerA)
		stopB := serveOwnerHandler(n, "owner-b", ownerrpc.NewServer(rtB))
		if _, applied, err := rtA.Commit(bg, "room-a", "seed", 1, eventBody("k", "seed")); err != nil || !applied {
			t.Fatalf("seed room-a: applied=%v err=%v", applied, err)
		}
		if _, applied, err := rtB.Commit(bg, "room-b", "seed", 1, eventBody("k", "seed")); err != nil || !applied {
			t.Fatalf("seed room-b: applied=%v err=%v", applied, err)
		}
		// Default locator options: the 5s owner-call bound is in force for the Commits.
		srv := NewServer(DevAuthenticator{Header: "X"}, NewOwnerLocator(co, WithLocatorHTTPClient(n.httpClient())))
		client, hangUp := dialGateway(srv, "presenter")
		defer func() { hangUp(); ownerA.thaw(); stopB(); stopA() }()
		joinFresh(t, client, "room-a")
		joinFresh(t, client, "room-b")

		ownerA.freeze()
		start := time.Now()
		drainSendBroadcast(t, client, "room-a", "0")
		synctest.Wait() // the worker has taken it and is parked on the frozen owner
		for i := 1; i < 200; i++ {
			drainSendBroadcast(t, client, "room-a", fmt.Sprint(i)) // a pointer moving at full speed
		}
		synctest.Wait()
		sendCommit(t, client, "room-a", 1, "frozen")
		sendCommit(t, client, "room-b", 1, "healthy")

		// Literals, not the constants, so a mutated bound or limit fails here: 9 Broadcasts × 1s,
		// then the frozen Commit's 5s bound.
		const wantServed = 9*time.Second + 5*time.Second
		if ev := readWithin(t, client, time.Second).GetEvent(); ev.GetRoomId() != "room-b" || ev.GetRoomSeq() != 2 || time.Since(start) != 0 {
			t.Fatalf("first frame = %v after %v, want the healthy room's Commit, applied at once: it waits for no other room", ev, time.Since(start))
		}
		nack := readWithin(t, client, 2*wantServed).GetNack()
		if nack == nil || nack.GetRoomId() != "room-a" || nack.GetClientSeq() != 1 ||
			nack.GetReason() != aetherv1.NackReason_NACK_REASON_UNAVAILABLE {
			t.Fatalf("next frame nack = %v, want Nack{room-a, client_seq 1, UNAVAILABLE}", nack)
		}
		if took := time.Since(start); took != wantServed {
			t.Fatalf("frozen room's Commit answered after %v, want exactly %v (9 bounded Broadcasts, then its own bound)",
				took, wantServed)
		}
		// 9 Broadcasts (the other 191 dropped at the gateway) + the frozen Commit reached owner A.
		if got := ownerA.parked.Load(); got != 10 {
			t.Fatalf("%d calls reached the frozen owner, want 10 (9 Broadcasts + 1 Commit)", got)
		}

		// Still connected: the next Commit is served at once.
		sendCommit(t, client, "room-b", 2, "after")
		if ev := readWithin(t, client, time.Second).GetEvent(); ev.GetRoomId() != "room-b" || ev.GetRoomSeq() != 3 {
			t.Fatalf("commit after the flood: event = %v, want room-b room_seq 3", ev)
		}
		assertNoPendingFrame(t, client)
	})
}

// The 1s Broadcast bound holds even with the owner-call bound switched off (WithOwnerCallTimeout(0)):
// an ephemeral is never worth a stalled room, so the op queued behind it is served at 1s.
func TestBroadcastBoundHoldsWithTheOwnerCallBoundDisabled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		co := coord.NewMemory()
		n := newDSTNet()
		rt := newRoutedOwner(co, logstore.NewMemory(), "owner-x")
		if _, applied, err := rt.Commit(context.Background(), "room", "seed", 1, eventBody("k", "1")); err != nil || !applied {
			t.Fatalf("seed: applied=%v err=%v", applied, err)
		}
		owner := &freezableOwner{Server: ownerrpc.NewServer(rt)}
		stop := serveOwnerHandler(n, "owner-x", owner)
		srv := NewServer(DevAuthenticator{Header: "X"},
			NewOwnerLocator(co, WithLocatorHTTPClient(n.httpClient()), WithOwnerCallTimeout(0)))
		client, hangUp := dialGateway(srv, "user-1")
		defer func() { hangUp(); owner.thaw(); stop() }()

		joinFresh(t, client, "room")
		owner.freeze()
		start := time.Now()
		drainSendBroadcast(t, client, "room", "1")
		sendLeave(t, client, "room") // queued behind the broadcast
		sendCommit(t, client, "room", 1, "v")

		if nack := readWithin(t, client, time.Minute).GetNack(); nack.GetReason() != aetherv1.NackReason_NACK_REASON_NOT_JOINED {
			t.Fatalf("op after the frozen broadcast = %v, want Nack NOT_JOINED", nack)
		}
		if took := time.Since(start); took != time.Second {
			t.Fatalf("next op served after %v, want exactly 1s (the Broadcast bound)", took)
		}
	})
}
