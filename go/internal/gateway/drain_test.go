package gateway

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/gen/aether/v1/aetherv1connect"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/ownerrpc"
)

// A client hangs up with room frames still on its connection: one owner call in flight, the next
// frame queued behind it. "Leave" sends a presence goodbye Broadcast and then closes the socket; a
// tab closes right after a Commit. In real browsers the goodbye reached the class in 0/3 runs on
// Chromium and 2/3 on Firefox and WebKit, because the connection cancelled its ops worker the
// moment the read loop saw the close; the person then stayed in everyone's presence list until it
// expired. The connection now finishes what was already queued, under a context the departed
// client cannot cancel, for at most drainTimeout.

// drainGatedOwner is the real ownerrpc server with a gate on Commit and Broadcast. While it is
// held, a call that reaches the owner waits for release, or for its context to end: a call the
// gateway cancels is lost, as on a real owner. A test uses it to have one call in flight and the
// next frame queued behind it at the moment the client hangs up.
type drainGatedOwner struct {
	*ownerrpc.Server

	mu     sync.Mutex
	gate   chan struct{} // non-nil while held; closed by release
	parked atomic.Int32  // calls that reached the owner while it was held
}

func (g *drainGatedOwner) hold() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.gate == nil {
		g.gate = make(chan struct{})
	}
}

func (g *drainGatedOwner) release() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.gate != nil {
		close(g.gate)
		g.gate = nil
	}
}

func (g *drainGatedOwner) wait(ctx context.Context) error {
	g.mu.Lock()
	gate := g.gate
	g.mu.Unlock()
	if gate == nil {
		return nil
	}
	g.parked.Add(1)
	select {
	case <-gate:
		return nil
	case <-ctx.Done():
		return connect.NewError(connect.CodeCanceled, ctx.Err())
	}
}

func (g *drainGatedOwner) Commit(
	ctx context.Context, req *connect.Request[aetherv1.CommitRequest],
) (*connect.Response[aetherv1.CommitResponse], error) {
	if err := g.wait(ctx); err != nil {
		return nil, err
	}
	return g.Server.Commit(ctx, req)
}

func (g *drainGatedOwner) Broadcast(
	ctx context.Context, req *connect.Request[aetherv1.BroadcastRequest],
) (*connect.Response[aetherv1.BroadcastResponse], error) {
	if err := g.wait(ctx); err != nil {
		return nil, err
	}
	return g.Server.Broadcast(ctx, req)
}

// failingWrites is the gateway's end of a frame pipe whose writes fail on demand while reads still
// work: a failed write is the first the gateway sees of the client being gone.
type failingWrites struct {
	*framePipe
	failing atomic.Bool
}

func (f *failingWrites) WriteFrame(ctx context.Context, data []byte) error {
	if f.failing.Load() {
		return net.ErrClosed
	}
	return f.framePipe.WriteFrame(ctx, data)
}

// newDrainCluster serves one owner for "room" on the in-memory network, wrapped by wrap, and returns
// its log and a gateway Server with the default owner-call timeout. The room is seeded, so the owner
// already holds its lease.
func newDrainCluster(
	t *testing.T, wrap func(*ownerrpc.Server) aetherv1connect.RoomServiceHandler,
) (logstore.LogStore, *Server, func()) {
	t.Helper()
	co := coord.NewMemory()
	n := newDSTNet()
	log := logstore.NewMemory()
	rt := newRoutedOwner(co, log, "owner-x")
	if _, applied, err := rt.Commit(context.Background(), "room", "seed", 1, eventBody("k", "seed")); err != nil || !applied {
		t.Fatalf("seed: applied=%v err=%v", applied, err)
	}
	stop := serveOwnerHandler(n, "owner-x", wrap(ownerrpc.NewServer(rt)))
	return log, NewServer(DevAuthenticator{Header: "X"}, NewOwnerLocator(co, WithLocatorHTTPClient(n.httpClient()))), stop
}

// startConn serves a gateway connection over ft for principal, signed in through the server's own
// authenticator so it gets whatever room scope that grants. stop cancels the server's context for
// the connection (a node drain or server shutdown); done is closed when the connection's run returns.
func startConn(
	t *testing.T, srv *Server, principal string, ft frameConn,
) (stop context.CancelFunc, done <-chan struct{}) {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("X", principal)
	p, err := srv.auth.Authenticate(context.Background(), req)
	if err != nil {
		t.Fatalf("sign in %q: %v", principal, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	d := make(chan struct{})
	go func() {
		defer close(d)
		newConn(srv, p, ft).run(ctx)
	}()
	return cancel, d
}

func sendBroadcast(t *testing.T, c *framePipe, room, val string) {
	t.Helper()
	writePipe(context.Background(), t, c, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Broadcast{
		Broadcast: &aetherv1.Broadcast{RoomId: room, Body: ephemeral("presence", val)},
	}})
}

// waitDone fails unless done closes within d.
func waitDone(t *testing.T, done <-chan struct{}, d time.Duration) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(d):
		t.Fatalf("connection still running %v later", d)
	}
}

// connGoroutines counts the goroutines running connection code (run, its loops, its relays) or
// started by it. It first lets the bubble settle: a goroutine that has just called wg.Done is still
// on its way out, and would otherwise be counted.
func connGoroutines() int {
	synctest.Wait()
	buf := make([]byte, 1<<16)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			buf = buf[:n]
			break
		}
		buf = make([]byte, 2*len(buf))
	}
	var count int
	for _, g := range strings.Split(string(buf), "\n\n") {
		if strings.Contains(g, "gateway.(*conn).") {
			count++
		}
	}
	return count
}

// assertLanded checks that the leaver's goodbye Broadcast and its Commit both reached the owner: the
// watcher, another member of the room, sees both, and the Commit is in the log exactly once.
func assertLanded(t *testing.T, log logstore.LogStore, watcher *framePipe, leaverID string) {
	t.Helper()
	var bye, commit bool
	for range 2 { // two relay streams, so the two frames come in either order
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		data, err := watcher.ReadFrame(ctx)
		cancel()
		if err != nil {
			break
		}
		var m aetherv1.ServerMessage
		if err := proto.Unmarshal(data, &m); err != nil {
			t.Fatal(err)
		}
		if e := m.GetEphemeral(); e != nil && e.GetOriginClientId() == leaverID &&
			string(e.GetBody().GetKvSet().GetValue()) == "bye" {
			bye = true
		}
		if ev := m.GetEvent(); ev != nil && ev.GetOriginClientId() == leaverID && kvValue(ev) == "last" {
			commit = true
		}
	}
	if !bye {
		t.Error("the watcher never saw the leaver's goodbye Broadcast: it was lost when the client hung up")
	}
	if !commit {
		t.Error("the watcher never saw the leaver's last Commit")
	}

	events, err := log.Read(context.Background(), "room", 0)
	if err != nil {
		t.Fatal(err)
	}
	var copies int
	for _, e := range events {
		if e.GetOriginClientId() == leaverID && e.GetOriginClientSeq() == 1 {
			copies++
		}
	}
	if copies != 1 {
		t.Errorf("the leaver's Commit is in the log %d times, want exactly 1", copies)
	}
	assertNoPendingFrame(t, watcher)
}

// drainScene joins a watcher and a leaver to "room" behind a gated owner, then holds the owner and
// has the leaver send a goodbye Broadcast and a Commit: the Broadcast is in flight at the owner and
// the Commit is queued behind it.
func drainScene(t *testing.T, leaverEnd frameConn, leaver *framePipe) (
	log logstore.LogStore, owner *drainGatedOwner, watcher *framePipe, leaverID string, done <-chan struct{}, cleanup func(),
) {
	t.Helper()
	owner = &drainGatedOwner{}
	log, srv, stopOwner := newDrainCluster(t, func(s *ownerrpc.Server) aetherv1connect.RoomServiceHandler {
		owner.Server = s
		return owner
	})
	watcher, watcherEnd := newFramePipe()
	stopWatcher, watcherDone := startConn(t, srv, "user-2", watcherEnd)
	joinFresh(t, watcher, "room")
	stop, done := startConn(t, srv, "user-1", leaverEnd)
	leaverID = joinFresh(t, leaver, "room").GetClientId()
	synctest.Wait() // every relay stream is open, so the watcher will see a live ephemeral

	owner.hold()
	sendBroadcast(t, leaver, "room", "bye")
	sendCommit(t, leaver, "room", 1, "last")
	synctest.Wait()
	if got := owner.parked.Load(); got != 1 {
		t.Fatalf("%d calls at the owner, want 1: the Broadcast in flight and the Commit queued behind it", got)
	}
	return log, owner, watcher, leaverID, done, func() {
		stop()
		<-done
		stopWatcher()
		<-watcherDone
		owner.release()
		stopOwner()
	}
}

// Test 1. The client hangs up with a Broadcast in flight and a Commit queued. Both still reach the
// owner: the watcher sees the goodbye and the commit, and the commit is in the log once. The drain
// ends as soon as the queue is empty; it does not wait out its bound.
func TestDrain_HangUpFinishesQueuedFrames(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		leaver, server := newFramePipe()
		log, owner, watcher, leaverID, done, cleanup := drainScene(t, server, leaver)
		defer cleanup()

		hungUp := time.Now()
		_ = leaver.Close() // the tab closes
		synctest.Wait()    // the read loop has seen the close
		owner.release()
		waitDone(t, done, time.Minute)
		if took := time.Since(hungUp); took >= drainTimeout {
			t.Errorf("connection ended %v after the hang-up: the drain waited out its bound with nothing left to do", took)
		}
		assertLanded(t, log, watcher, leaverID)
	})
}

// Test 2. The first the gateway sees of the client being gone is a failed write: the writer exits,
// which cancels the connection's context and ends the read loop. That must not cancel the owner
// call in flight or drop the frame queued behind it.
func TestDrain_FailedWriteDoesNotCutItShort(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		leaver, pipe := newFramePipe()
		server := &failingWrites{framePipe: pipe}
		log, owner, watcher, leaverID, done, cleanup := drainScene(t, server, leaver)
		defer cleanup()

		server.failing.Store(true)
		// The Pong is the next write; it fails, and the writer tears the connection down.
		writePipe(context.Background(), t, leaver, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Ping{
			Ping: &aetherv1.Ping{Id: "p"},
		}})
		synctest.Wait()
		select {
		case leaver.send <- nil:
			t.Fatal("the gateway is still reading after a failed write; the test did not end the connection")
		default:
		}

		owner.release()
		waitDone(t, done, time.Minute)
		assertLanded(t, log, watcher, leaverID)
	})
}

// Test 3. The drain is bounded. The owner is frozen (deaf even to cancellation) with the goodbye
// Broadcast in hand and a Commit queued behind it. The connection ends exactly drainTimeout after
// the hang-up, well inside the 5s per-call owner timeout, and none of its goroutines is left.
func TestDrain_HungOwnerIsBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		owner := &freezableOwner{}
		_, srv, stopOwner := newDrainCluster(t, func(s *ownerrpc.Server) aetherv1connect.RoomServiceHandler {
			owner.Server = s
			return owner
		})
		defer func() { owner.thaw(); stopOwner() }()
		leaver, server := newFramePipe()
		stop, done := startConn(t, srv, "user-1", server)
		defer stop()
		joinFresh(t, leaver, "room")
		synctest.Wait()
		if n := connGoroutines(); n < 6 { // run, reader, writer, pinger, ops worker, relay, ephemeral relay
			t.Fatalf("%d connection goroutines before the hang-up, want at least 6: the count is not seeing them", n)
		}

		owner.freeze()
		sendBroadcast(t, leaver, "room", "bye")
		sendCommit(t, leaver, "room", 1, "last")
		synctest.Wait()
		hungUp := time.Now()
		_ = leaver.Close()
		waitDone(t, done, time.Minute)
		if took := time.Since(hungUp); took != drainTimeout {
			t.Fatalf("connection ended %v after the hang-up, want exactly the %v drain bound", took, drainTimeout)
		}
		if n := connGoroutines(); n != 0 {
			t.Fatalf("%d connection goroutines left after the drain, want 0", n)
		}
		if got := owner.parked.Load(); got != 1 {
			t.Fatalf("%d calls reached the frozen owner, want 1: the queued Commit is abandoned at the bound", got)
		}
	})
}

// Test 4. Server shutdown (the node's SIGTERM drain cancels each connection's request context)
// ends a drain at once, even with the owner frozen and a frame still queued.
func TestDrain_ServerShutdownEndsItAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		owner := &freezableOwner{}
		_, srv, stopOwner := newDrainCluster(t, func(s *ownerrpc.Server) aetherv1connect.RoomServiceHandler {
			owner.Server = s
			return owner
		})
		defer func() { owner.thaw(); stopOwner() }()
		leaver, server := newFramePipe()
		stop, done := startConn(t, srv, "user-1", server)
		defer stop()
		joinFresh(t, leaver, "room")

		owner.freeze()
		sendBroadcast(t, leaver, "room", "bye")
		sendCommit(t, leaver, "room", 1, "last")
		synctest.Wait()
		_ = leaver.Close()
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("connection ended at the hang-up; it should be draining")
		default:
		}

		shutdown := time.Now()
		stop()
		waitDone(t, done, time.Minute)
		if took := time.Since(shutdown); took != 0 {
			t.Fatalf("connection ended %v after shutdown, want at once", took)
		}
		if n := connGoroutines(); n != 0 {
			t.Fatalf("%d connection goroutines left after shutdown, want 0", n)
		}
	})
}
