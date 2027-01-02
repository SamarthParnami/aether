package ownerrpc_test

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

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

// The mark and the snapshot describe the SAME instant. Two clients commit in tight loops on the
// owner while snapshots are taken over the RPC; for every snapshot, the mark must equal the client's
// highest client_seq among the logged events at or below the snapshot's room_seq. A mark read
// outside the snapshot's critical section (a second lock, a second call) disagrees with it. Ahead
// is harmless (the relay still streams that commit's Event, after room_seq). Behind is the original
// hang: a commit the snapshot holds is never confirmed. The test demands equality, so it catches
// either. Commits go straight to the runtime so they land microseconds apart: any such window
// between state and mark is hit within a few snapshots.
//
// Nothing here depends on how the scheduler shares the CPU. On a loaded machine the committers can
// sit unscheduled across a whole snapshot RPC, so the test does not count on them running:
//   - Each snapshot after the first waits until the log has moved past the previous snapshot. Every
//     snapshot is therefore taken at a new point of a moving log.
//   - The committers never run more than maxLead commits past leadBase. That bounds the log
//     without a total cap (a cap could run out before the snapshots do, and the later snapshots
//     would all land after the commits). leadBase moves to the latest snapshot's room_seq when it
//     returns, so the committers can always get past it and the wait cannot deadlock, and to the
//     head when the next RPC starts, so each RPC starts with a fresh budget and the committers are
//     free to run while it is in flight.
//   - The race itself is checked per snapshot. A snapshot "raced" if the log moved both between the
//     Head read just before its RPC and its room_seq, and between its room_seq and the Head read
//     just after. Commits then landed on both sides of its critical section, while it ran.
func TestGetSnapshotDedupMarkIsAtomicWithState(t *testing.T) {
	ctx := context.Background()
	log := &appendTape{LogStore: logstore.NewMemory()}
	rt := roomruntime.New(log, fanout.NewMemory())
	client := newClient(t, rt)
	const (
		snapshots = 50
		maxLead   = 5000          // commits past leadBase before a committer waits
		minRaced  = snapshots / 5 // snapshots whose critical section had commits on both sides
		stallTime = 30 * time.Second
	)
	ids := []string{"A", "B"}
	head := func() uint64 {
		h, err := log.Head(ctx, "room")
		if err != nil {
			t.Fatalf("Head: %v", err)
		}
		return h
	}

	// Committers run until every snapshot is taken, so each snapshot races live commits.
	var stop atomic.Bool
	var leadBase atomic.Uint64 // see the doc above; only rises
	var wg sync.WaitGroup
	for _, id := range ids {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var at uint64 // room_seq of this committer's latest commit
			for seq := uint64(1); !stop.Load(); seq++ {
				for !stop.Load() && at >= leadBase.Load()+maxLead {
					time.Sleep(50 * time.Microsecond) // far enough ahead: wait for the next snapshot
				}
				if stop.Load() {
					return
				}
				ev, applied, err := rt.Commit(ctx, "room", id, seq, kvBody(id, "v"))
				if err != nil || !applied {
					t.Errorf("commit %s/%d: applied=%v err=%v", id, seq, applied, err)
					return
				}
				at = ev.GetRoomSeq()
			}
		}()
	}
	committersDone := make(chan struct{})
	go func() { wg.Wait(); close(committersDone) }()

	// waitPast waits until the log has moved past seq. It returns false if the committers have
	// stopped (a commit failed and was reported), so the loop below ends instead of hanging.
	waitPast := func(seq uint64) bool {
		deadline := time.Now().Add(stallTime)
		for head() <= seq {
			select {
			case <-committersDone:
				return false
			default:
			}
			if time.Now().After(deadline) {
				t.Fatalf("the log stayed at room_seq %d for %v: the committers stalled", seq, stallTime)
			}
			time.Sleep(50 * time.Microsecond)
		}
		return true
	}

	type observed struct {
		id                    string
		roomSeq, mark         uint64
		headBefore, headAfter uint64
	}
	var obs []observed
	for i := 0; i < snapshots; i++ {
		if i > 0 && !waitPast(obs[i-1].roomSeq) {
			break
		}
		id := ids[i%len(ids)]
		before := head()
		leadBase.Store(before)
		snap := snapshotFor(ctx, t, client, id)
		if snap == nil {
			break
		}
		after := head()
		obs = append(obs, observed{id, snap.GetRoomSeq(), snap.GetLastClientSeq(), before, after})
		leadBase.Store(max(leadBase.Load(), snap.GetRoomSeq()))
	}
	stop.Store(true)
	<-committersDone
	if t.Failed() {
		return // a commit or a snapshot failed; it is reported above
	}

	// Check every snapshot against all that was written: the log itself keeps only the end of it.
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
	raced := 0
	for _, o := range obs {
		if want := maxAt[o.id][o.roomSeq]; o.mark != want {
			t.Errorf("snapshot@%d for %s: last_client_seq = %d, but its max client_seq at or below room_seq is %d",
				o.roomSeq, o.id, o.mark, want)
		}
		seen[o.roomSeq] = true
		if o.headBefore < o.roomSeq && o.roomSeq < o.headAfter {
			raced++
		}
	}

	// Guard against a vacuous pass. Every snapshot must have been taken, each at its own point of
	// the log (the wait above makes their room_seqs strictly increase), and enough of them must
	// have had commits landing on both sides of their critical section.
	if len(obs) != snapshots || len(seen) != snapshots {
		t.Fatalf("%d snapshots at %d distinct room_seqs, want %d of each", len(obs), len(seen), snapshots)
	}
	if raced < minRaced {
		t.Fatalf("only %d of %d snapshots raced live commits (want >= %d): the commits did not race the snapshots",
			raced, len(obs), minRaced)
	}
	t.Logf("%d snapshots at %d distinct room_seqs, %d raced, over %d commits", len(obs), len(seen), raced, len(events))
}

// appendTape is a log that also keeps every event it took, in order.
type appendTape struct {
	logstore.LogStore
	mu     sync.Mutex
	events []*aetherv1.Event
}

func (l *appendTape) Append(ctx context.Context, room string, seq, epoch uint64, ev *aetherv1.Event) error {
	if err := l.LogStore.Append(ctx, room, seq, epoch, ev); err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events, ev)
	return nil
}

func (l *appendTape) recorded() []*aetherv1.Event {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.events
}
