package ownerrpc_test

import (
	"context"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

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

// The mark and the snapshot describe the SAME instant. Two clients commit in tight loops on the
// owner while snapshots are taken over the RPC; for every snapshot, the mark must equal the client's
// highest client_seq among the logged events at or below the snapshot's room_seq. A mark read
// outside the snapshot's critical section (a second lock, a second call) disagrees with it. Ahead
// is harmless (the relay still streams that commit's Event, after room_seq). Behind is the original
// hang: a commit the snapshot holds is never confirmed. The test demands equality, so it catches
// either. Commits go straight to the runtime so they land microseconds apart: any such window
// between state and mark is hit within a few snapshots.
func TestGetSnapshotDedupMarkIsAtomicWithState(t *testing.T) {
	ctx := context.Background()
	log := &appendTape{LogStore: logstore.NewMemory()}
	rt := roomruntime.New(log, fanout.NewMemory())
	client := newClient(t, rt)
	const (
		snapshots    = 50
		maxPerClient = 50000 // bounds the log if the snapshots are slow
	)
	ids := []string{"A", "B"}

	// Committers run until every snapshot is taken, so each snapshot races live commits.
	var stop atomic.Bool
	var wg sync.WaitGroup
	for _, id := range ids {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for seq := uint64(1); seq <= maxPerClient && !stop.Load(); seq++ {
				if _, applied, err := rt.Commit(ctx, "room", id, seq, kvBody(id, "v")); err != nil || !applied {
					t.Errorf("commit %s/%d: applied=%v err=%v", id, seq, applied, err)
					return
				}
			}
		}()
	}

	type observed struct {
		id            string
		roomSeq, mark uint64
	}
	var obs []observed
	for i := 0; i < snapshots; i++ {
		id := ids[i%len(ids)]
		snap := snapshotFor(ctx, t, client, id)
		if snap == nil {
			break
		}
		obs = append(obs, observed{id, snap.GetRoomSeq(), snap.GetLastClientSeq()})
	}
	stop.Store(true)
	wg.Wait()

	// Check every snapshot against the whole history in one pass. It comes from the tape, not a
	// log Read: the owner compacts the log below its snapshots as the commits pile up.
	// maxAt[id][rs] is id's highest client_seq among events with room_seq <= rs.
	events := log.recorded()
	maxAt := map[string][]uint64{}
	for _, id := range ids {
		maxAt[id] = make([]uint64, len(events)+1)
	}
	for i, ev := range events {
		if ev.GetRoomSeq() != uint64(i+1) {
			t.Fatalf("log[%d] has room_seq %d", i, ev.GetRoomSeq())
		}
		for _, id := range ids {
			maxAt[id][i+1] = maxAt[id][i]
		}
		maxAt[ev.GetOriginClientId()][i+1] = ev.GetOriginClientSeq()
	}
	seen := map[uint64]bool{}
	for _, o := range obs {
		if want := maxAt[o.id][o.roomSeq]; o.mark != want {
			t.Errorf("snapshot@%d for %s: last_client_seq = %d, but its max client_seq at or below room_seq is %d",
				o.roomSeq, o.id, o.mark, want)
		}
		seen[o.roomSeq] = true
	}

	// Guard against a vacuous pass: the snapshots must have landed at many different points of a
	// moving log, not all before or after the commits.
	if len(seen) < snapshots/2 {
		t.Fatalf("only %d distinct room_seqs over %d snapshots — the commits did not race the snapshots", len(seen), len(obs))
	}
	t.Logf("%d snapshots at %d distinct room_seqs over %d commits", len(obs), len(seen), len(events))
}

// appendTape is a LogStore that records every event it accepts, in order, so a test can check
// against the whole history after the owner has compacted the log. The runtime appends under its
// one lock, so the tape's order is the log's.
type appendTape struct {
	logstore.LogStore
	mu     sync.Mutex
	events []*aetherv1.Event
}

func (a *appendTape) Append(ctx context.Context, roomID string, expectedSeq, epoch uint64, ev *aetherv1.Event) error {
	if err := a.LogStore.Append(ctx, roomID, expectedSeq, epoch, ev); err != nil {
		return err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.events = append(a.events, proto.CloneOf(ev))
	return nil
}

func (a *appendTape) recorded() []*aetherv1.Event {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.Clone(a.events)
}
