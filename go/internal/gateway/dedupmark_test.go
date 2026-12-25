package gateway_test

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/gen/aether/v1/aetherv1connect"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/fanout"
	"github.com/SamarthParnami/aether/go/internal/gateway"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/ownerrpc"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

// heldFanout blocks every Publish until release is closed. The owner publishes only after the
// append, so a commit through it is durable in the log while its Event — the ack — has not been
// fanned out: the exact window in which an owner death loses the ack.
type heldFanout struct {
	fanout.Fanout
	release <-chan struct{}
}

func (h heldFanout) Publish(roomID string, ev *aetherv1.Event) {
	<-h.release
	h.Fanout.Publish(roomID, ev)
}

// startOwnerOn is startOwnerWithLog with an injected fan-out bus and extra runtime options.
func startOwnerOn(
	t *testing.T, co coord.Coordinator, log logstore.LogStore, nodeID string, fo fanout.Fanout,
	opts ...roomruntime.Option,
) (*roomruntime.Runtime, func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	opts = append([]roomruntime.Option{
		roomruntime.WithNodeID(nodeID),
		roomruntime.WithAddr(ln.Addr().String()),
		roomruntime.WithCoordinator(co),
	}, opts...)
	rt := roomruntime.New(log, fo, opts...)
	mux := http.NewServeMux()
	mux.Handle(aetherv1connect.NewRoomServiceHandler(ownerrpc.NewServer(rt)))
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = srv.Serve(ln) }()
	stop := func() { _ = srv.Close() }
	t.Cleanup(stop)
	return rt, stop
}

func joinFrame(room string, fromSeq uint64, nonce string) *aetherv1.ClientMessage {
	return &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Join{Join: &aetherv1.Join{
		RoomId: room, FromSeq: fromSeq, SessionNonce: nonce,
	}}}
}

// joinOnce dials a fresh connection, sends one Join and returns the Joined reply.
func joinOnce(
	ctx context.Context, t *testing.T, gw *httptest.Server, principal string, fromSeq uint64, nonce string,
) *aetherv1.Joined {
	t.Helper()
	ws := dial(ctx, t, gw, principal)
	defer func() { _ = ws.Close(websocket.StatusNormalClosure, "") }()
	writeFrame(ctx, t, ws, joinFrame("room", fromSeq, nonce))
	joined := readFrame(ctx, t, ws).GetJoined()
	if joined == nil {
		t.Fatalf("%s Join(from_seq=%d): no Joined frame", principal, fromSeq)
	}
	return joined
}

// W28: the ack of a durable commit is lost, and the re-Join answers with a snapshot that already
// holds the commit. The relay then streams only events AFTER the snapshot, so the Event for that
// commit never arrives and every resend is deduped in silence. Joined.last_client_seq is how the
// client learns the commit is durable. Shape: the first commit in an empty room; the owner appends
// it and dies before the fan-out (the ack); the client's connection dies too; the room re-homes to
// a survivor that rebuilds from the log; the client re-Joins fresh.
func TestRejoinSnapshotReportsTheLostAckCommit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	bg := context.Background()

	co := coord.NewMemory()
	log := logstore.NewMemory()
	release := make(chan struct{})
	var releaseOnce sync.Once
	openGate := func() { releaseOnce.Do(func() { close(release) }) }

	// A never fans the commit out (the held bus) and its Tail never polls, so A produces no live ack.
	a, stopA := startOwnerOn(t, co, log, "A", heldFanout{Fanout: fanout.NewMemory(), release: release},
		roomruntime.WithTailPollInterval(time.Hour))
	b, _ := startOwnerWithLog(t, co, log, "B")
	// Registered AFTER the owners so it runs BEFORE their cleanups (LIFO): A's held handler is
	// released before its server stops, so a server stop that waits for handlers cannot hang.
	t.Cleanup(openGate)
	if _, err := a.Join(bg, "room"); err != nil { // A claims the still-empty room
		t.Fatal(err)
	}

	gw := httptest.NewServer(gateway.NewServer(
		gateway.DevAuthenticator{Header: authHeader},
		gateway.NewOwnerLocator(co),
	))
	defer gw.Close()

	ws1 := dial(ctx, t, gw, "user-1")
	writeFrame(ctx, t, ws1, joinFrame("room", 0, "n"))
	first := readFrame(ctx, t, ws1).GetJoined()
	if first == nil || first.GetSnapshot() == nil || first.GetCurrentSeq() != 0 || first.GetLastClientSeq() != 0 {
		t.Fatalf("first Joined = %v, want an empty snapshot at seq 0 with last_client_seq 0", first)
	}
	writeFrame(ctx, t, ws1, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Commit{Commit: &aetherv1.Commit{
		RoomId: "room", ClientSeq: 1, Body: kvBody("slide", "9"),
	}}})

	// The owner appends: the write is durable. Its ack is still held.
	for {
		if head, err := log.Head(bg, "room"); err == nil && head == 1 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("the commit never reached the log")
		case <-time.After(5 * time.Millisecond):
		}
	}

	// The client's connection dies with the ack outstanding (it reads nothing more from ws1), and so
	// does the owner. Shutdown, not Release: the gateway's relay streams for ws1 may still be on their
	// way to A, and a Tail that reaches A after a Release would re-claim the room from under B;
	// Shutdown makes A refuse every later claim.
	_ = ws1.CloseNow()
	stopA()
	if err := a.Shutdown(bg); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Join(bg, "room"); err != nil { // the survivor re-homes the room from the log
		t.Fatal(err)
	}

	// The fresh re-Join returns a snapshot that holds the write, so it must say the write is durable.
	rejoined := joinOnce(ctx, t, gw, "user-1", 0, "n")
	if rejoined.GetClientId() != first.GetClientId() {
		t.Fatalf("client_id changed across reconnect: %q -> %q", first.GetClientId(), rejoined.GetClientId())
	}
	if got := string(rejoined.GetSnapshot().GetState().GetEntries()["slide"]); got != "9" ||
		rejoined.GetSnapshot().GetRoomSeq() != 1 {
		t.Fatalf("re-Join snapshot = %v, want room_seq 1 holding slide=9", rejoined.GetSnapshot())
	}
	if got := rejoined.GetLastClientSeq(); got != 1 {
		t.Fatalf("re-Join last_client_seq = %d, want 1 (the commit the snapshot holds)", got)
	}

	// Only the caller's own mark: another principal, and another session of the same principal,
	// are different client_ids with no commits, so they learn 0 from the same snapshot.
	for _, other := range []struct{ principal, nonce string }{{"user-2", "n"}, {"user-1", "other-session"}} {
		j := joinOnce(ctx, t, gw, other.principal, 0, other.nonce)
		if j.GetSnapshot().GetRoomSeq() != 1 || j.GetLastClientSeq() != 0 {
			t.Fatalf("%s/%s fresh Join: snapshot room_seq=%d last_client_seq=%d, want 1 and 0",
				other.principal, other.nonce, j.GetSnapshot().GetRoomSeq(), j.GetLastClientSeq())
		}
	}

	// A resume Join carries no snapshot, so it carries no mark either: the client gets the Events
	// after its cursor, and its acks with them.
	resumed := joinOnce(ctx, t, gw, "user-1", 1, "n")
	if resumed.GetSnapshot() != nil || resumed.GetLastClientSeq() != 0 {
		t.Fatalf("resume Joined = %v, want no snapshot and last_client_seq 0", resumed)
	}
}
