package gateway_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/coder/websocket"
	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/gen/aether/v1/aetherv1connect"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

// removals writes removals into a room, as its owner would for an admin.
type removals struct {
	*testing.T
	seq uint64
}

func (r *removals) set(rt *roomruntime.Runtime, who string, removed bool) {
	r.Helper()
	r.seq++
	if _, applied, err := rt.Commit(r.Context(), "room", "admin", r.seq, &aetherv1.EventBody{
		Kind: &aetherv1.EventBody_RemovalSet{RemovalSet: &aetherv1.RemovalSet{ParticipantId: who, Removed: removed}},
	}); err != nil || !applied {
		r.Fatalf("removal of %s (%v): %v %v", who, removed, applied, err)
	}
}

// wantSentAway reads up to the close for somebody who was removed. They are not told of their removal before.
func wantSentAway(ctx context.Context, t *testing.T, who string, ws *websocket.Conn) {
	t.Helper()
	for {
		_, data, err := ws.Read(ctx)
		if err != nil {
			if code := websocket.CloseStatus(err); code != 4403 { // the SDKs know it by this number
				t.Errorf("%s: the connection ended with %v (%v), want 4403", who, code, err)
			}
			return
		}
		m := &aetherv1.ServerMessage{}
		if err := proto.Unmarshal(data, m); err != nil {
			t.Fatal(err)
		}
		if m.GetEvent().GetBody().GetRemovalSet() != nil {
			t.Errorf("%s gets the event of their own removal", who)
		}
	}
}

// answerTo joins and returns the answer.
func answerTo(ctx context.Context, t *testing.T, ws *websocket.Conn, room string, from uint64) *aetherv1.ServerMessage {
	t.Helper()
	sendJoin(ctx, t, ws, room, from, "n")
	return readFrame(ctx, t, ws)
}

func wantRefused(t *testing.T, what string, m *aetherv1.ServerMessage) {
	t.Helper()
	if e := m.GetError(); e.GetCode() != "PERMISSION_DENIED" || e.GetReason() != aetherv1.ErrorReason_ERROR_REASON_REMOVED {
		t.Errorf("%s: %v, want PERMISSION_DENIED because of a removal", what, m)
	}
}

func TestARemovedParticipantIsClosedEverywhereAndStaysOut(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	co, log := coord.NewMemory(), logstore.NewMemory()
	rt, _ := startOwnerWithLog(t, co, log, "owner")
	for _, room := range []string{"room", "other"} {
		if _, err := rt.Join(ctx, room); err != nil {
			t.Fatal(err)
		}
	}
	one, two := gatewayVia(t, co), gatewayVia(t, co)
	admin := &removals{T: t}
	admin.set(rt, "nobody", true) // event 1, so that there is a cursor to come back with

	phone, laptop := dial(ctx, t, one, "sam"), dial(ctx, t, two, "sam")
	asha := dial(ctx, t, one, "asha")
	for _, ws := range []*websocket.Conn{phone, laptop, asha} {
		if m := answerTo(ctx, t, ws, "room", 0); m.GetJoined() == nil {
			t.Fatalf("Join: %v", m)
		}
	}
	if m := answerTo(ctx, t, laptop, "other", 0); m.GetJoined() == nil { // one room of theirs is enough
		t.Fatalf("Join: %v", m)
	}

	admin.set(rt, "sam", true)
	wantNextEvent(ctx, t, asha, 2)
	wantSentAway(ctx, t, "the phone", phone)
	wantSentAway(ctx, t, "the laptop", laptop)

	again := dial(ctx, t, two, "sam")
	wantRefused(t, "a fresh join", answerTo(ctx, t, again, "room", 0))
	wantRefused(t, "a resume", answerTo(ctx, t, again, "room", 1))
	wantRefused(t, "a resume from after the removal", answerTo(ctx, t, again, "room", 2))
	sendCommit(ctx, t, again, "room", 1, "v")
	if n := readFrame(ctx, t, again).GetNack(); n.GetReason() != aetherv1.NackReason_NACK_REASON_NOT_JOINED {
		t.Errorf("a write without a join: %v", n)
	}
	if m := answerTo(ctx, t, again, "other", 0); m.GetJoined() == nil {
		t.Errorf("another room: %v, want Joined", m)
	}

	// Let back in, they are sent the event of their removal, as it is in the log, and stay.
	admin.set(rt, "sam", false)
	if m := answerTo(ctx, t, again, "room", 1); m.GetJoined() == nil {
		t.Fatalf("let back in: %v, want Joined", m)
	}
	wantNextEvent(ctx, t, again, 2)
	wantNextEvent(ctx, t, again, 3)
	sendCommit(ctx, t, again, "room", 1, "v")
	wantNextEvent(ctx, t, again, 4)
	wantNextEvent(ctx, t, asha, 3)
	wantNextEvent(ctx, t, asha, 4)
}

// A removal while the gateway has lost the room's owner: the next owner refuses the stream.
func TestARemovalThatTheGatewayMissed(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	co, log := coord.NewMemory(), logstore.NewMemory()
	rt, stop := startOwnerWithLog(t, co, log, "first")
	admin := &removals{T: t}
	admin.set(rt, "nobody", true)
	ws := dial(ctx, t, gatewayVia(t, co), "sam")
	if m := answerTo(ctx, t, ws, "room", 0); m.GetJoined() == nil {
		t.Fatalf("Join: %v", m)
	}
	stop()
	if err := co.Release(ctx, "room", "first"); err != nil {
		t.Fatal(err)
	}
	next, _ := startOwnerWithLog(t, co, log, "second")
	admin.set(next, "sam", true)
	wantSentAway(ctx, t, "sam", ws)
}

// The owner could not say in time who may join. When it can, whoever was removed goes.
func TestARemovalThatTheJoinCouldNotAskFor(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	var asked atomic.Int64
	owner := &snapshotOwner{from: make(chan uint64, 4), snapshot: func(
		_ context.Context, req *aetherv1.GetSnapshotRequest,
	) (*aetherv1.GetSnapshotResponse, error) {
		if req.GetParticipantId() != "sam" {
			t.Errorf("asked about %q, want sam", req.GetParticipantId())
		}
		if asked.Add(1) == 1 {
			return nil, unavailable(ctx)
		}
		return nil, connect.NewError(connect.CodePermissionDenied, errors.New("removed"))
	}}
	mux := http.NewServeMux()
	mux.Handle(aetherv1connect.NewRoomServiceHandler(owner))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	co := coord.NewMemory()
	mustClaim(t, co, "room", "A", srv.Listener.Addr().String(), time.Now(), time.Minute)
	ws := dial(ctx, t, gatewayVia(t, co), "sam")
	joinFrom(ctx, t, ws, 7)
	wantSentAway(ctx, t, "sam", ws)
	if len(owner.from) != 0 {
		t.Error("something was streamed to them")
	}
}

// strictOwner lets everybody join, and refuses the stream of sam, like an owner that takes over from one too
// old to know of removals. It notes who it is told each request is from.
type strictOwner struct {
	aetherv1connect.UnimplementedRoomServiceHandler
	refuse chan struct{}
	commit chan string
	cursor chan string
}

func (o *strictOwner) Broadcast(
	_ context.Context, req *connect.Request[aetherv1.BroadcastRequest],
) (*connect.Response[aetherv1.BroadcastResponse], error) {
	o.cursor <- req.Msg.GetParticipantId()
	return nil, connect.NewError(connect.CodePermissionDenied, errors.New("removed"))
}

func (o *strictOwner) GetSnapshot(
	context.Context, *connect.Request[aetherv1.GetSnapshotRequest],
) (*connect.Response[aetherv1.GetSnapshotResponse], error) {
	return connect.NewResponse(&aetherv1.GetSnapshotResponse{RoomSeq: 9}), nil
}

func (o *strictOwner) Commit(
	_ context.Context, req *connect.Request[aetherv1.CommitRequest],
) (*connect.Response[aetherv1.CommitResponse], error) {
	o.commit <- req.Msg.GetParticipantId()
	return connect.NewResponse(&aetherv1.CommitResponse{}), nil
}

func (o *strictOwner) Subscribe(
	ctx context.Context, req *connect.Request[aetherv1.SubscribeRequest], _ *connect.ServerStream[aetherv1.SubscribeResponse],
) error {
	select {
	case <-o.refuse:
	case <-ctx.Done():
	}
	if req.Msg.GetParticipantId() == "sam" {
		return connect.NewError(connect.CodePermissionDenied, errors.New("removed"))
	}
	<-ctx.Done()
	return ctx.Err()
}

func TestTheOwnerIsToldWhoCommitsAndWhoReads(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	owner := &strictOwner{refuse: make(chan struct{}), commit: make(chan string, 1), cursor: make(chan string, 1)}
	mux := http.NewServeMux()
	mux.Handle(aetherv1connect.NewRoomServiceHandler(owner))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	co := coord.NewMemory()
	mustClaim(t, co, "room", "A", srv.Listener.Addr().String(), time.Now(), time.Minute)
	ws := dial(ctx, t, gatewayVia(t, co), "sam")
	joinFrom(ctx, t, ws, 7)
	sendCommit(ctx, t, ws, "room", 1, "v")
	if who := next(ctx, t, "a Commit", owner.commit); who != "sam" {
		t.Errorf("the commit is from %q, want sam", who)
	}
	writeFrame(ctx, t, ws, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Broadcast{Broadcast: &aetherv1.Broadcast{
		RoomId: "room", Body: &aetherv1.EphemeralBody{Kind: &aetherv1.EphemeralBody_Cursor{Cursor: &aetherv1.Cursor{ParticipantId: "sam"}}},
	}}})
	if who := next(ctx, t, "a Broadcast", owner.cursor); who != "sam" {
		t.Errorf("the cursor is from %q, want sam", who)
	}
	n := readUntil(ctx, t, ws, func(m *aetherv1.ServerMessage) bool { return m.GetNack() != nil }).GetNack()
	if n.GetReason() != aetherv1.NackReason_NACK_REASON_PERMISSION_DENIED || n.GetClientSeq() != 0 {
		t.Errorf("the answer to the cursor is %v, want PERMISSION_DENIED", n)
	}
	close(owner.refuse)
	wantSentAway(ctx, t, "sam", ws)
}

// unsureOwner has the removal of sam in its log, and that they were let back in. It cannot say at first whether
// the removal counts.
type unsureOwner struct {
	aetherv1connect.UnimplementedRoomServiceHandler
	asked atomic.Int64
}

func (o *unsureOwner) GetSnapshot(
	_ context.Context, req *connect.Request[aetherv1.GetSnapshotRequest],
) (*connect.Response[aetherv1.GetSnapshotResponse], error) {
	if req.Msg.GetFromSeq() == 8 && o.asked.Add(1) == 1 {
		return nil, connect.NewError(connect.CodeUnavailable, errors.New("the log does not answer"))
	}
	return connect.NewResponse(&aetherv1.GetSnapshotResponse{RoomSeq: 9}), nil
}

func (o *unsureOwner) Subscribe(
	ctx context.Context, req *connect.Request[aetherv1.SubscribeRequest], s *connect.ServerStream[aetherv1.SubscribeResponse],
) error {
	for seq := req.Msg.GetFromSeq() + 1; seq <= 9; seq++ {
		if err := s.Send(&aetherv1.SubscribeResponse{Event: &aetherv1.Event{
			RoomId: "room", RoomSeq: seq, OriginClientId: "admin", Body: &aetherv1.EventBody{Kind: &aetherv1.EventBody_RemovalSet{
				RemovalSet: &aetherv1.RemovalSet{ParticipantId: "sam", Removed: seq == 8},
			}},
		}}); err != nil {
			return err
		}
	}
	<-ctx.Done()
	return ctx.Err()
}

// While nobody can say whether a removal counts, its event is not passed on, and not passed over either.
func TestARemovalThatNobodyCanJudgeYet(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	owner := &unsureOwner{}
	mux := http.NewServeMux()
	mux.Handle(aetherv1connect.NewRoomServiceHandler(owner))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	co := coord.NewMemory()
	mustClaim(t, co, "room", "A", srv.Listener.Addr().String(), time.Now(), time.Minute)
	ws := dial(ctx, t, gatewayVia(t, co), "sam")
	joinFrom(ctx, t, ws, 7)
	for _, want := range []uint64{8, 9} {
		ev := readUntil(ctx, t, ws, func(m *aetherv1.ServerMessage) bool { return m.GetEvent() != nil }).GetEvent()
		if ev.GetRoomSeq() != want {
			t.Fatalf("got event %d, want %d", ev.GetRoomSeq(), want)
		}
	}
	if owner.asked.Load() < 2 {
		t.Error("the removal was passed on, and the owner had not said that it does not count")
	}
}
