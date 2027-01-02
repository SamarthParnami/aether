package ownerrpc_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/fanout"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

// readCountingLog counts whole-log reads.
type readCountingLog struct {
	logstore.LogStore
	reads atomic.Int64
}

func (l *readCountingLog) Read(ctx context.Context, room string, from uint64) ([]*aetherv1.Event, error) {
	l.reads.Add(1)
	return l.LogStore.Read(ctx, room, from)
}

// A gateway asks GetSnapshot with the cursor of a client that is resuming. If the log reaches it, the
// answer is the head alone: no state, and the node neither reads the log nor takes the room. If the log
// is shorter, the answer is the snapshot, with the client's own dedup mark, as for a fresh join.
func TestGetSnapshotForAResume(t *testing.T) {
	ctx := context.Background()
	log := &readCountingLog{LogStore: logstore.NewMemory()}
	writer := newClient(t, roomruntime.New(log, fanout.NewMemory()))
	for seq := range uint64(3) {
		if _, err := writer.Commit(ctx, commitReq("room", "A", seq+1, "k", "v")); err != nil {
			t.Fatal(err)
		}
	}
	co := coord.NewMemory()
	client := newClient(t, roomruntime.New(log, fanout.NewMemory(), roomruntime.WithCoordinator(co)))
	log.reads.Store(0)
	ask := func(room string, from uint64) *aetherv1.GetSnapshotResponse {
		t.Helper()
		resp, err := client.GetSnapshot(ctx, connect.NewRequest(&aetherv1.GetSnapshotRequest{
			RoomId: room, ClientId: "A", FromSeq: from,
		}))
		if err != nil {
			t.Fatalf("GetSnapshot(%s, from %d): %v", room, from, err)
		}
		return resp.Msg
	}
	for _, from := range []uint64{1, 3} {
		if r := ask("room", from); r.GetRoomSeq() != 3 || r.GetState() != nil || r.GetLastClientSeq() != 0 || r.GetStartedOver() {
			t.Errorf("from %d = %v, want room_seq 3 alone", from, r)
		}
	}
	if n := log.reads.Load(); n != 0 {
		t.Errorf("two resumes read the whole log %d times, want none", n)
	}
	if l, held, err := co.Current(ctx, "room", time.Now()); err != nil || held {
		t.Errorf("two resumes took the room: %v, %v", l, err)
	}
	if r := ask("room", 4); r.GetRoomSeq() != 3 || string(r.GetState().GetEntries()["k"]) != "v" || r.GetLastClientSeq() != 3 || !r.GetStartedOver() {
		t.Errorf("from 4 = %v, want the snapshot at 3 with A's mark 3, as a new start", r)
	}
	if r := ask("room", 0); r.GetRoomSeq() != 3 || r.GetStartedOver() {
		t.Errorf("a fresh join = %v, want the snapshot at 3 and nothing started over", r)
	}
	if r := ask("gone", 7); r.GetRoomSeq() != 0 || r.GetState() == nil || !r.GetStartedOver() {
		t.Errorf("from 7 in a room without a log = %v, want an empty snapshot at 0", r)
	}
}

// A Subscribe whose cursor is past the room's log is refused with OUT_OF_RANGE, without a ready marker:
// the gateway must not re-dial with that cursor, it has to have the client start over.
func TestSubscribePastTheEndOfTheLogIsOutOfRange(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client := newClient(t, roomruntime.New(logstore.NewMemory(), fanout.NewMemory()))
	if _, err := client.Commit(ctx, commitReq("room", "A", 1, "k", "v")); err != nil {
		t.Fatal(err)
	}
	stream, err := client.Subscribe(ctx, connect.NewRequest(&aetherv1.SubscribeRequest{
		RoomId: "room", FromSeq: 2, WantReady: true,
	}))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stream.Close() }()
	if stream.Receive() {
		t.Fatalf("received %v", stream.Msg())
	}
	wantCode(t, "Subscribe from 2 with the head at 1", stream.Err(), connect.CodeOutOfRange)
}

// The log keeps only its end. A cursor from before that is answered with a snapshot, and a Subscribe from it is
// refused with the same OUT_OF_RANGE.
func TestACursorFromBeforeTheKeptLog(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	log := logstore.NewMemory()
	client := newClient(t, roomruntime.New(log, fanout.NewMemory(), roomruntime.WithSnapshotEvery(5), roomruntime.WithSnapshotKeep(1)))
	for seq := range uint64(7) {
		if _, err := client.Commit(ctx, commitReq("room", "A", seq+1, "k", "v")); err != nil {
			t.Fatal(err)
		}
	}
	for floor := uint64(0); floor == 0; { // it is written in the background
		var err error
		if floor, err = log.Floor(ctx, "room"); err != nil {
			t.Fatal(err)
		}
	}
	ask := func(from uint64) *aetherv1.GetSnapshotResponse {
		t.Helper()
		resp, err := client.GetSnapshot(ctx, connect.NewRequest(&aetherv1.GetSnapshotRequest{RoomId: "room", ClientId: "A", FromSeq: from}))
		if err != nil {
			t.Fatal(err)
		}
		return resp.Msg
	}
	if r := ask(4); !r.GetStartedOver() || r.GetRoomSeq() != 7 || r.GetLastClientSeq() != 7 || len(r.GetState().GetEntries()) != 1 {
		t.Errorf("from 4 = %v, want the snapshot at 7", r)
	}
	if r := ask(5); r.GetStartedOver() || r.GetState() != nil {
		t.Errorf("from 5 = %v, want to go on from there", r)
	}
	stream, err := client.Subscribe(ctx, connect.NewRequest(&aetherv1.SubscribeRequest{RoomId: "room", FromSeq: 4, WantReady: true}))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stream.Close() }()
	if stream.Receive() {
		t.Fatalf("received %v", stream.Msg())
	}
	wantCode(t, "Subscribe from 4, with the log kept from 5", stream.Err(), connect.CodeOutOfRange)
}
