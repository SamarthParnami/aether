package ownerrpc_test

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/gen/aether/v1/aetherv1connect"
	"github.com/SamarthParnami/aether/go/internal/fanout"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

func snapshotFor(
	ctx context.Context, t *testing.T, client aetherv1connect.RoomServiceClient, clientID string,
) *aetherv1.GetSnapshotResponse {
	t.Helper()
	resp, err := client.GetSnapshot(ctx, connect.NewRequest(&aetherv1.GetSnapshotRequest{
		RoomId: "room", ClientId: clientID,
	}))
	if err != nil {
		t.Errorf("GetSnapshot(%q): %v", clientID, err)
		return nil
	}
	return resp.Msg
}

// GetSnapshot reports the dedup mark of the client_id it is asked for, and only that one: after A
// commits 1..3 and B 1..5, A gets 3, B gets 5, and an unknown or empty id gets 0.
func TestGetSnapshotReportsTheClientsDedupMark(t *testing.T) {
	ctx := context.Background()
	client := newClient(t, roomruntime.New(logstore.NewMemory(), fanout.NewMemory()))
	for _, c := range []struct {
		id string
		n  int
	}{{"A", 3}, {"B", 5}} {
		for seq := 1; seq <= c.n; seq++ {
			if _, err := client.Commit(ctx, commitReq("room", c.id, uint64(seq), c.id, strconv.Itoa(seq))); err != nil {
				t.Fatal(err)
			}
		}
	}

	for id, want := range map[string]uint64{"A": 3, "B": 5, "stranger": 0, "": 0} {
		snap := snapshotFor(ctx, t, client, id)
		if got := snap.GetLastClientSeq(); got != want {
			t.Errorf("GetSnapshot(%q).last_client_seq = %d, want %d", id, got, want)
		}
		if snap.GetRoomSeq() != 8 {
			t.Errorf("GetSnapshot(%q).room_seq = %d, want 8", id, snap.GetRoomSeq())
		}
	}
}

// The mark and the snapshot describe the SAME instant. Two clients commit concurrently while
// snapshots are taken; for every snapshot, the mark must equal the client's highest client_seq
// among the logged events at or below the snapshot's room_seq. A mark read even slightly after the
// state (outside the snapshot's critical section) would run ahead of room_seq, and the client would
// then drop a commit that the snapshot does not hold and the relay will never send it.
func TestGetSnapshotDedupMarkIsAtomicWithState(t *testing.T) {
	ctx := context.Background()
	log := logstore.NewMemory()
	client := newClient(t, roomruntime.New(log, fanout.NewMemory()))
	const perClient = 100
	ids := []string{"A", "B"}

	var done atomic.Bool
	firstSnap := make(chan struct{})
	var checked, midFlight int
	var snapWG sync.WaitGroup
	snapWG.Add(1)
	go func() {
		defer snapWG.Done()
		for i := 0; ; i++ {
			finished := done.Load() // read BEFORE the snapshot, so one final pass sees every commit
			id := ids[i%len(ids)]
			snap := snapshotFor(ctx, t, client, id)
			if snap == nil {
				return
			}
			if i == 0 {
				close(firstSnap)
			}
			events, err := log.Read(ctx, "room", 0)
			if err != nil {
				t.Errorf("log read: %v", err)
				return
			}
			var maxSeq uint64
			for _, ev := range events {
				if ev.GetRoomSeq() <= snap.GetRoomSeq() && ev.GetOriginClientId() == id && ev.GetOriginClientSeq() > maxSeq {
					maxSeq = ev.GetOriginClientSeq()
				}
			}
			if snap.GetLastClientSeq() != maxSeq {
				t.Errorf("snapshot@%d for %s: last_client_seq = %d, but its max client_seq at or below room_seq is %d",
					snap.GetRoomSeq(), id, snap.GetLastClientSeq(), maxSeq)
				return
			}
			checked++
			if rs := snap.GetRoomSeq(); rs > 0 && rs < perClient*uint64(len(ids)) {
				midFlight++
			}
			if finished {
				return
			}
		}
	}()

	<-firstSnap
	var commitWG sync.WaitGroup
	for _, id := range ids {
		commitWG.Add(1)
		go func() {
			defer commitWG.Done()
			for seq := uint64(1); seq <= perClient; seq++ {
				if _, err := client.Commit(ctx, commitReq("room", id, seq, id, strconv.FormatUint(seq, 10))); err != nil {
					t.Errorf("commit %s/%d: %v", id, seq, err)
					return
				}
			}
		}()
	}
	commitWG.Wait()
	done.Store(true)
	snapWG.Wait()

	if midFlight == 0 {
		t.Fatalf("no snapshot landed mid-commit (%d checked) — the test did not exercise concurrency", checked)
	}
	t.Logf("checked %d snapshots, %d taken mid-commit", checked, midFlight)
}
