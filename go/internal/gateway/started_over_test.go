package gateway_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/coder/websocket"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/gen/aether/v1/aetherv1connect"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/fanout"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

// swapLog lets a test put an empty log in the place of the one in use: every room has expired.
type swapLog struct {
	mu sync.Mutex
	logstore.LogStore
	afterHead  func()        // if set, runs when a Head has its answer
	slowReplay time.Duration // what a Read of the whole log takes; set before use
}

func (l *swapLog) expire() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.LogStore = logstore.NewMemory()
}

func (l *swapLog) now() logstore.LogStore {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.LogStore
}

func (l *swapLog) Append(ctx context.Context, room string, seq, epoch uint64, ev *aetherv1.Event) error {
	return l.now().Append(ctx, room, seq, epoch, ev)
}

func (l *swapLog) Read(ctx context.Context, room string, from uint64) ([]*aetherv1.Event, error) {
	if from == 0 && l.slowReplay > 0 {
		select {
		case <-time.After(l.slowReplay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return l.now().Read(ctx, room, from)
}

func (l *swapLog) Head(ctx context.Context, room string) (uint64, error) {
	head, err := l.now().Head(ctx, room)
	l.mu.Lock()
	after := l.afterHead
	l.mu.Unlock()
	if after != nil {
		after()
	}
	return head, err
}

func joinFrom(ctx context.Context, t *testing.T, ws *websocket.Conn, from uint64) *aetherv1.Joined {
	t.Helper()
	writeFrame(ctx, t, ws, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Join{Join: &aetherv1.Join{
		RoomId: "room", SessionNonce: "n", FromSeq: from,
	}}})
	j := readFrame(ctx, t, ws).GetJoined()
	if j == nil {
		t.Fatal("no Joined")
	}
	return j
}

// ownerOn serves an owner "A" on that log.
func ownerOn(t *testing.T, log *swapLog, co coord.Coordinator) (*roomruntime.Runtime, net.Listener) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	rt := roomruntime.New(log, fanout.NewMemory(), roomruntime.WithNodeID("A"),
		roomruntime.WithAddr(ln.Addr().String()), roomruntime.WithCoordinator(co),
		roomruntime.WithLeaseTTL(time.Hour), roomruntime.WithTailPollInterval(50*time.Millisecond))
	serveOwner(t, rt, ln)
	return rt, ln
}

// expiryRig is a gateway in front of one owner whose log can expire, with that many events in "room".
func expiryRig(t *testing.T, events uint64) (*swapLog, *roomruntime.Runtime, *httptest.Server) {
	t.Helper()
	log, co := &swapLog{LogStore: logstore.NewMemory()}, coord.NewMemory()
	rt, _ := ownerOn(t, log, co)
	for seq := range events {
		commitAt(t, rt, seq+1)
	}
	return log, rt, gatewayVia(t, co)
}

// wantSentBack reads whatever is still on its way, up to the close that has the client reconnect.
func wantSentBack(ctx context.Context, t *testing.T, ws *websocket.Conn) {
	t.Helper()
	for {
		if _, _, err := ws.Read(ctx); err != nil {
			if code := websocket.CloseStatus(err); code != websocket.StatusServiceRestart {
				t.Fatalf("the connection ended with %v (%v), want ServiceRestart", code, err)
			}
			return
		}
	}
}

func wantNextEvent(ctx context.Context, t *testing.T, ws *websocket.Conn, seq uint64) {
	t.Helper()
	for {
		if ev := readFrame(ctx, t, ws).GetEvent(); ev != nil {
			if ev.GetRoomSeq() != seq {
				t.Fatalf("the next event is room_seq %d, want %d", ev.GetRoomSeq(), seq)
			}
			return
		}
	}
}

// A class runs out while somebody has it open, and somebody else then writes to it. The writes are
// confirmed, so everybody has to see them. The one who had it open is disconnected with a code that says
// "come back", joins with the cursor it has, as the SDK does, and is answered with a snapshot of the new
// log in place of a resume: the new writes are in it, the old state is not, and new events follow on. Also
// when the new log has reached the old cursor by then, or passed it, so that the numbers look right.
func TestAClientOfARoomThatStartedOverIsGivenTheNewOne(t *testing.T) {
	for _, tc := range []struct{ old, writes uint64 }{{5, 1}, {1, 1}, {5, 5}, {5, 8}, {1, 8}} {
		t.Run(fmt.Sprintf("%d events, then %d", tc.old, tc.writes), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			log, rt, gw := expiryRig(t, tc.old)
			ws := dial(ctx, t, gw, "watcher")
			if j := joinFrom(ctx, t, ws, 0); j.GetSnapshot().GetRoomSeq() != tc.old {
				t.Fatalf("a fresh join = %v, want a snapshot at %d", j, tc.old)
			}
			// A resume within the log is what it was: no snapshot.
			ws2 := dial(ctx, t, gw, "watcher")
			if j := joinFrom(ctx, t, ws2, 1); j.GetSnapshot() != nil || j.GetCurrentSeq() != 1 {
				t.Fatalf("a resume from 1 = %v, want no snapshot", j)
			}
			_ = ws2.Close(websocket.StatusNormalClosure, "")

			log.expire()
			write := func(seq uint64) error {
				_, _, err := rt.Commit(ctx, "room", "student", seq, kvBody("new", fmt.Sprint(seq)))
				return err
			}
			_ = write(1) // a conflict, unless the watcher's stream has found out first
			for seq := range tc.writes {
				if err := write(seq + 1); err != nil {
					t.Fatal(err)
				}
			}
			wantSentBack(ctx, t, ws)

			ws = dial(ctx, t, gw, "watcher")
			defer func() { _ = ws.Close(websocket.StatusNormalClosure, "") }()
			j := joinFrom(ctx, t, ws, tc.old)
			entries := j.GetSnapshot().GetState().GetEntries()
			if j.GetSnapshot().GetRoomSeq() != tc.writes || j.GetCurrentSeq() != tc.writes ||
				string(entries["new"]) != fmt.Sprint(tc.writes) || len(entries) != 1 {
				t.Fatalf("joining with the old cursor = %v, want a snapshot of the new log at %d", j, tc.writes)
			}
			if err := write(tc.writes + 1); err != nil {
				t.Fatal(err)
			}
			wantNextEvent(ctx, t, ws, tc.writes+1)
		})
	}
}

// The owner finds the log shorter than a client's cursor, and before the snapshot is made others have
// written up to that cursor. It is still the snapshot the client needs.
func TestASnapshotForAnOldCursorCountsWhateverItsRoomSeq(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	log, rt, gw := expiryRig(t, 1)
	log.mu.Lock()
	log.afterHead = sync.OnceFunc(func() { commitAt(t, rt, 2) })
	log.mu.Unlock()
	ws := dial(ctx, t, gw, "watcher")
	defer func() { _ = ws.CloseNow() }()
	if j := joinFrom(ctx, t, ws, 2); j.GetSnapshot().GetRoomSeq() != 2 {
		t.Fatalf("joining from 2, past the log's 1 = %v, want the snapshot at 2", j)
	}
}

// The owner needs longer than resumeCheckTimeout to read the room's log, and a client is there with a
// cursor past its end. It may be sent back once, not round and round: the owner makes the snapshot
// before it is sent, so it is there when the client is back.
func TestASlowReplayDoesNotSendAClientRoundInCircles(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	log, co := &swapLog{LogStore: logstore.NewMemory()}, coord.NewMemory()
	for seq := range uint64(5) {
		commitAt(t, roomruntime.New(log, fanout.NewMemory()), seq+1)
	}
	log.slowReplay = 1500 * time.Millisecond
	_, ln := ownerOn(t, log, co)
	mustClaim(t, co, "room", "A", ln.Addr().String(), time.Now(), time.Hour)
	gw := gatewayVia(t, co)

	ws := dial(ctx, t, gw, "watcher")
	if j := joinFrom(ctx, t, ws, 7); j.GetSnapshot() != nil {
		t.Fatalf("the first join = %v: it had the snapshot in time, so this tests nothing", j)
	}
	wantSentBack(ctx, t, ws)
	ws = dial(ctx, t, gw, "watcher")
	defer func() { _ = ws.CloseNow() }()
	if j := joinFrom(ctx, t, ws, 7); j.GetSnapshot().GetRoomSeq() != 5 {
		t.Fatalf("the second join = %v, want the snapshot at 5", j)
	}
}

// The class runs out and nobody writes. The owner still has the old state in memory, and must not hand
// it to the client that comes back: that would be a circle of reconnects. The client gets the empty
// room, and stays.
func TestAClientOfARoomThatRanOutGetsAnEmptyOne(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	log, rt, gw := expiryRig(t, 5)
	ws := dial(ctx, t, gw, "watcher")
	joinFrom(ctx, t, ws, 0)
	log.expire()
	wantSentBack(ctx, t, ws)

	ws = dial(ctx, t, gw, "watcher")
	defer func() { _ = ws.Close(websocket.StatusNormalClosure, "") }()
	j := joinFrom(ctx, t, ws, 5)
	if s := j.GetSnapshot(); s == nil || s.GetRoomSeq() != 0 || len(s.GetState().GetEntries()) != 0 {
		t.Fatalf("joining with the old cursor = %v, want an empty snapshot", j)
	}
	time.Sleep(300 * time.Millisecond) // six polls of the log
	commitAt(t, rt, 6)
	wantNextEvent(ctx, t, ws, 1)
}

// snapshotOwner answers GetSnapshot as told, and holds every Subscribe open.
type snapshotOwner struct {
	aetherv1connect.UnimplementedRoomServiceHandler
	snapshot func(context.Context, *aetherv1.GetSnapshotRequest) (*aetherv1.GetSnapshotResponse, error)
	from     chan uint64
}

func (o *snapshotOwner) GetSnapshot(
	ctx context.Context, req *connect.Request[aetherv1.GetSnapshotRequest],
) (*connect.Response[aetherv1.GetSnapshotResponse], error) {
	resp, err := o.snapshot(ctx, req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

func (o *snapshotOwner) Subscribe(
	ctx context.Context, req *connect.Request[aetherv1.SubscribeRequest], _ *connect.ServerStream[aetherv1.SubscribeResponse],
) error {
	o.from <- req.Msg.GetFromSeq()
	<-ctx.Done()
	return ctx.Err()
}

// failingOwner refuses a cursor and cannot make a snapshot, for as long as broken says.
type failingOwner struct {
	aetherv1connect.UnimplementedRoomServiceHandler
	broken atomic.Bool
}

func (o *failingOwner) GetSnapshot(
	context.Context, *connect.Request[aetherv1.GetSnapshotRequest],
) (*connect.Response[aetherv1.GetSnapshotResponse], error) {
	if o.broken.Load() {
		return nil, connect.NewError(connect.CodeUnavailable, errors.New("the log is down"))
	}
	return connect.NewResponse(&aetherv1.GetSnapshotResponse{RoomSeq: 1, StartedOver: true}), nil
}

func (o *failingOwner) Subscribe(
	context.Context, *connect.Request[aetherv1.SubscribeRequest], *connect.ServerStream[aetherv1.SubscribeResponse],
) error {
	return connect.NewError(connect.CodeOutOfRange, errors.New("the room started over"))
}

// The room started over, and the owner cannot make a snapshot now. Sending the client back would bring it
// here again at once: it hears FROZEN instead, and is sent back when there is something to come back for.
func TestAClientIsSentBackOnlyWhenTheSnapshotIsThere(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	owner := &failingOwner{}
	owner.broken.Store(true)
	mux := http.NewServeMux()
	mux.Handle(aetherv1connect.NewRoomServiceHandler(owner))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	co := coord.NewMemory()
	mustClaim(t, co, "room", "A", srv.Listener.Addr().String(), time.Now(), time.Minute)
	ws := dial(ctx, t, gatewayVia(t, co), "watcher")
	defer func() { _ = ws.CloseNow() }()
	joinFrom(ctx, t, ws, 7)
	if st := readFrame(ctx, t, ws).GetRoomStatus(); st.GetStatus() != aetherv1.RoomStatus_STATUS_FROZEN {
		t.Fatalf("after the refusal: %v, want FROZEN", st)
	}
	owner.broken.Store(false)
	wantSentBack(ctx, t, ws)
}

// What a resume makes of the owner's answer. A resume was served without asking anybody before, so an
// owner that is slow, fails, or is too old to know the question must not make it worse than that.
func TestAResumeGoesByTheOwnersAnswer(t *testing.T) {
	state := &aetherv1.RoomState{Entries: map[string][]byte{"k": []byte("v")}}
	for _, tc := range []struct {
		name     string
		answer   func(context.Context, *aetherv1.GetSnapshotRequest) (*aetherv1.GetSnapshotResponse, error)
		snapshot bool
		from     uint64
	}{
		{"the log reaches the cursor", func(context.Context, *aetherv1.GetSnapshotRequest) (*aetherv1.GetSnapshotResponse, error) {
			return &aetherv1.GetSnapshotResponse{RoomSeq: 7}, nil
		}, false, 7},
		{"an older owner sends the whole snapshot", func(context.Context, *aetherv1.GetSnapshotRequest) (*aetherv1.GetSnapshotResponse, error) {
			return &aetherv1.GetSnapshotResponse{RoomSeq: 9, State: state, LastClientSeq: 4}, nil
		}, false, 7},
		{"the room started over and the log has passed the cursor", func(context.Context, *aetherv1.GetSnapshotRequest) (*aetherv1.GetSnapshotResponse, error) {
			return &aetherv1.GetSnapshotResponse{RoomSeq: 9, State: state, LastClientSeq: 4, StartedOver: true}, nil
		}, true, 9},
		{"an older owner, and the log is shorter", func(context.Context, *aetherv1.GetSnapshotRequest) (*aetherv1.GetSnapshotResponse, error) {
			return &aetherv1.GetSnapshotResponse{RoomSeq: 6, State: state, LastClientSeq: 4}, nil
		}, true, 6},
		{"the owner fails", func(context.Context, *aetherv1.GetSnapshotRequest) (*aetherv1.GetSnapshotResponse, error) {
			return nil, connect.NewError(connect.CodeUnavailable, errors.New("the log is down"))
		}, false, 7},
		{"the owner does not answer", func(ctx context.Context, _ *aetherv1.GetSnapshotRequest) (*aetherv1.GetSnapshotResponse, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		}, false, 7},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			asked := make(chan *aetherv1.GetSnapshotRequest, 4)
			owner := &snapshotOwner{from: make(chan uint64, 4), snapshot: func(
				ctx context.Context, req *aetherv1.GetSnapshotRequest,
			) (*aetherv1.GetSnapshotResponse, error) {
				asked <- req
				return tc.answer(ctx, req)
			}}
			mux := http.NewServeMux()
			mux.Handle(aetherv1connect.NewRoomServiceHandler(owner))
			srv := httptest.NewServer(mux)
			t.Cleanup(srv.Close)
			co := coord.NewMemory()
			mustClaim(t, co, "room", "A", srv.Listener.Addr().String(), time.Now(), time.Minute)
			ws := dial(ctx, t, gatewayVia(t, co), "watcher")
			defer func() { _ = ws.CloseNow() }()

			start := time.Now()
			j := joinFrom(ctx, t, ws, 7)
			if took := time.Since(start); took > 4*time.Second {
				t.Errorf("the resume took %v", took)
			}
			if req := <-asked; req.GetFromSeq() != 7 || req.GetClientId() != j.GetClientId() {
				t.Errorf("the owner was asked %v, want from_seq 7 for %q", req, j.GetClientId())
			}
			if (j.GetSnapshot() != nil) != tc.snapshot || j.GetCurrentSeq() != tc.from {
				t.Fatalf("Joined = %v, want a snapshot: %v, and current_seq %d", j, tc.snapshot, tc.from)
			}
			if tc.snapshot && (string(j.GetSnapshot().GetState().GetEntries()["k"]) != "v" || j.GetLastClientSeq() != 4) {
				t.Errorf("Joined = %v, want the state and the mark 4", j)
			}
			if !tc.snapshot && j.GetLastClientSeq() != 0 {
				t.Errorf("a resume carries last_client_seq %d, want none", j.GetLastClientSeq())
			}
			if from := <-owner.from; from != tc.from {
				t.Errorf("the relay subscribed from %d, want %d", from, tc.from)
			}
		})
	}
}
