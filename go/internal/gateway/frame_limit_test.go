package gateway_test

import (
	"context"
	"fmt"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/coder/websocket"
	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/gateway"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/protocol"
)

// commitFrameOfSize returns an encoded ClientMessage carrying a Commit to room at clientSeq whose
// length (the WebSocket frame) is exactly n bytes.
func commitFrameOfSize(t *testing.T, n int, room string, clientSeq uint64) []byte {
	t.Helper()
	buf := make([]byte, n)
	for l := n; l >= 0; l-- {
		data, err := proto.Marshal(&aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Commit{Commit: &aetherv1.Commit{
			RoomId: room, ClientSeq: clientSeq, Body: kvBody("big", string(buf[:l])),
		}}})
		if err != nil {
			t.Fatal(err)
		}
		if len(data) == n {
			return data
		} else if len(data) < n {
			break
		}
	}
	t.Fatalf("no commit frame of exactly %d bytes", n)
	return nil
}

func joinAt(ctx context.Context, t *testing.T, ws *websocket.Conn, room, nonce string, fromSeq uint64) *aetherv1.Joined {
	t.Helper()
	writeFrame(ctx, t, ws, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Join{Join: &aetherv1.Join{
		RoomId: room, SessionNonce: nonce, FromSeq: fromSeq,
	}}})
	joined := readFrame(ctx, t, ws).GetJoined()
	if joined == nil {
		t.Fatalf("join %q from %d: no Joined", room, fromSeq)
	}
	return joined
}

func commitKV(ctx context.Context, t *testing.T, ws *websocket.Conn, room string, clientSeq uint64, val string) {
	t.Helper()
	writeFrame(ctx, t, ws, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Commit{Commit: &aetherv1.Commit{
		RoomId: room, ClientSeq: clientSeq, Body: kvBody("k", val),
	}}})
}

// Worst case W27 at the WebSocket. A client frame over protocol.MaxClientFrameBytes is never read:
// the gateway closes THAT socket with 1009 (message too big). A frame of exactly the cap is read
// and answered on an open socket — here by the owner's own Nack{INVALID} for that client_seq, its
// body being over the event cap — so nothing under the frame cap is a hang-up. Another client in
// the room is unaffected throughout, and the closed client reconnects, resumes from its cursor with
// no gap (I5), and commits again, exactly once.
//
// The owner is mounted as a node mounts it (ownerrpc.NewHandler, via startOwnerWithLog), so the
// at-cap frame also proves the owner's request limit lets a full frame through: were it below one
// frame, the owner would answer RESOURCE_EXHAUSTED and this client would get Nack{UNAVAILABLE},
// which the SDK resubmits forever.
func TestFrameOverTheCapClosesOnlyThatClient(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	co := coord.NewMemory()
	log := logstore.NewMemory()
	owner, _ := startOwnerWithLog(t, co, log, "owner")
	if _, applied, err := owner.Commit(ctx, "room", "seed", 1, kvBody("k", "seed")); err != nil || !applied {
		t.Fatalf("seed commit: applied=%v err=%v", applied, err)
	}
	gw := httptest.NewServer(gateway.NewServer(gateway.DevAuthenticator{Header: authHeader}, gateway.NewOwnerLocator(co)))
	defer gw.Close()

	a := dial(ctx, t, gw, "a")
	defer func() { _ = a.CloseNow() }()
	b := dial(ctx, t, gw, "b")
	defer func() { _ = b.Close(websocket.StatusNormalClosure, "") }()
	aID := joinAt(ctx, t, a, "room", "na", 0).GetClientId()
	joinAt(ctx, t, b, "room", "nb", 0)

	// Exactly the cap: read and answered, and the socket stays open.
	if err := a.Write(ctx, websocket.MessageBinary, commitFrameOfSize(t, protocol.MaxClientFrameBytes, "room", 1)); err != nil {
		t.Fatal(err)
	}
	nack := readFrame(ctx, t, a).GetNack()
	if nack == nil || nack.GetRoomId() != "room" || nack.GetClientSeq() != 1 ||
		nack.GetReason() != aetherv1.NackReason_NACK_REASON_INVALID {
		t.Fatalf("frame of exactly %d bytes: got %v, want Nack{room, client_seq 1, INVALID}", protocol.MaxClientFrameBytes, nack)
	}

	// One byte over: the gateway hangs up with 1009.
	if err := a.Write(ctx, websocket.MessageBinary, commitFrameOfSize(t, protocol.MaxClientFrameBytes+1, "room", 2)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := a.Read(ctx); websocket.CloseStatus(err) != websocket.StatusMessageTooBig {
		t.Fatalf("after a %d-byte frame: read err %v (close status %v), want close 1009",
			protocol.MaxClientFrameBytes+1, err, websocket.CloseStatus(err))
	}

	// B never noticed: its commit is acked through its relay, and it still answers a Ping.
	commitKV(ctx, t, b, "room", 1, "b")
	if ev := readFrame(ctx, t, b).GetEvent(); ev == nil || ev.GetRoomSeq() != 2 || ev.GetOriginClientSeq() != 1 {
		t.Fatalf("B's ack = %v, want Event room_seq 2 for its client_seq 1", ev)
	}
	writeFrame(ctx, t, b, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Ping{Ping: &aetherv1.Ping{Id: "b"}}})
	if got := readFrame(ctx, t, b).GetPong().GetId(); got != "b" {
		t.Fatalf("B pong = %q, want b", got)
	}

	// A comes back with the same session nonce and resumes from its cursor (room_seq 1): B's commit,
	// made while A was away, arrives first — no gap — and A's next commit lands once.
	a2 := dial(ctx, t, gw, "a")
	defer func() { _ = a2.Close(websocket.StatusNormalClosure, "") }()
	if j := joinAt(ctx, t, a2, "room", "na", 1); j.GetClientId() != aID || j.GetCurrentSeq() != 1 {
		t.Fatalf("resume Joined = %v, want client_id %s at current_seq 1", j, aID)
	}
	if ev := readFrame(ctx, t, a2).GetEvent(); ev == nil || ev.GetRoomSeq() != 2 {
		t.Fatalf("A's first event after resuming = %v, want room_seq 2 (no gap)", ev)
	}
	commitKV(ctx, t, a2, "room", 2, "a")
	if ev := readFrame(ctx, t, a2).GetEvent(); ev == nil || ev.GetRoomSeq() != 3 ||
		ev.GetOriginClientId() != aID || ev.GetOriginClientSeq() != 2 {
		t.Fatalf("A's ack = %v, want Event room_seq 3 for its client_seq 2", ev)
	}

	// The log holds the seed, B's and A's small commits: neither big frame got in.
	events, err := log.Read(ctx, "room", 0)
	if err != nil {
		t.Fatal(err)
	}
	var vals []string
	for _, ev := range events {
		v := string(ev.GetBody().GetKvSet().GetValue())
		if len(v) > 16 {
			v = fmt.Sprintf("<%d bytes>", len(v))
		}
		vals = append(vals, v)
	}
	if len(vals) != 3 || vals[0] != "seed" || vals[1] != "b" || vals[2] != "a" {
		t.Fatalf("log values = %q, want [seed b a]", vals)
	}
}
