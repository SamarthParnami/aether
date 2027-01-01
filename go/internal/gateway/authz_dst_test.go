package gateway

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect"
	"github.com/coder/websocket"
	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/ownerrpc"
)

// countingOwner counts every RPC that reaches the owner.
type countingOwner struct {
	*ownerrpc.Server
	calls   atomic.Int64
	commits atomic.Int64
}

func (o *countingOwner) GetSnapshot(ctx context.Context, r *connect.Request[aetherv1.GetSnapshotRequest]) (*connect.Response[aetherv1.GetSnapshotResponse], error) {
	o.calls.Add(1)
	return o.Server.GetSnapshot(ctx, r)
}

func (o *countingOwner) Subscribe(ctx context.Context, r *connect.Request[aetherv1.SubscribeRequest], s *connect.ServerStream[aetherv1.SubscribeResponse]) error {
	o.calls.Add(1)
	return o.Server.Subscribe(ctx, r, s)
}

func (o *countingOwner) SubscribeEphemeral(ctx context.Context, r *connect.Request[aetherv1.SubscribeEphemeralRequest], s *connect.ServerStream[aetherv1.SubscribeEphemeralResponse]) error {
	o.calls.Add(1)
	return o.Server.SubscribeEphemeral(ctx, r, s)
}

type scopedAuthz struct{}

func (scopedAuthz) Authorize(_ context.Context, _ Principal, room string, _ Action, _ proto.Message) error {
	if room == "room-a" {
		return nil
	}
	return ErrForbidden
}

// a denied Join to a room that IS owned makes no owner RPC at all.
func TestAuthzDeniedJoinMakesNoOwnerRPC(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		bg := context.Background()
		co := coord.NewMemory()
		n := newDSTNet()
		rt := newRoutedOwner(co, logstore.NewMemory(), "owner-a")
		own := &countingOwner{Server: ownerrpc.NewServer(rt)}
		stop := serveOwnerHandler(n, "owner-a", own)
		defer stop()
		for _, room := range []string{"room-a", "room-b"} {
			if _, applied, err := rt.Commit(bg, room, "seed", 1, eventBody("k", "seed")); err != nil || !applied {
				t.Fatalf("seed: %v %v", applied, err)
			}
		}
		srv := NewServer(DevAuthenticator{Header: "X"}, NewOwnerLocator(co, WithLocatorHTTPClient(n.httpClient())), WithAuthorizer(scopedAuthz{}))
		client, hangUp := dialGateway(srv, "u")
		defer hangUp()
		writePipe(bg, t, client, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Join{Join: &aetherv1.Join{RoomId: "room-b", SessionNonce: "n"}}})
		if e := readWithin(t, client, time.Minute).GetError(); e.GetCode() != "PERMISSION_DENIED" {
			t.Fatalf("got %v, want PERMISSION_DENIED", e)
		}
		synctest.Wait()
		if got := own.calls.Load(); got != 0 {
			t.Fatalf("a denied Join made %d owner RPCs", got)
		}
	})
}

func (o *countingOwner) Broadcast(ctx context.Context, r *connect.Request[aetherv1.BroadcastRequest]) (*connect.Response[aetherv1.BroadcastResponse], error) {
	o.calls.Add(1)
	return o.Server.Broadcast(ctx, r)
}

func (o *countingOwner) Commit(ctx context.Context, r *connect.Request[aetherv1.CommitRequest]) (*connect.Response[aetherv1.CommitResponse], error) {
	o.calls.Add(1)
	o.commits.Add(1)
	return o.Server.Commit(ctx, r)
}

type transientWrites struct{}

func (transientWrites) Authorize(_ context.Context, _ Principal, _ string, a Action, _ proto.Message) error {
	if a == ActionJoin {
		return nil
	}
	return errors.New("roster unreachable")
}

// a transient authorizer failure on Commit or Broadcast forwards nothing to the owner.
func TestAuthzTransientWriteDenialForwardsNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		bg := context.Background()
		co := coord.NewMemory()
		n := newDSTNet()
		rt := newRoutedOwner(co, logstore.NewMemory(), "owner-a")
		own := &countingOwner{Server: ownerrpc.NewServer(rt)}
		stop := serveOwnerHandler(n, "owner-a", own)
		defer stop()
		if _, applied, err := rt.Commit(bg, "room-a", "seed", 1, eventBody("k", "seed")); err != nil || !applied {
			t.Fatalf("seed: %v %v", applied, err)
		}
		srv := NewServer(DevAuthenticator{Header: "X"}, NewOwnerLocator(co, WithLocatorHTTPClient(n.httpClient())), WithAuthorizer(transientWrites{}))
		client, hangUp := dialGateway(srv, "u")
		defer hangUp()
		joinFresh(t, client, "room-a")
		synctest.Wait()
		before := own.calls.Load() // the Join's snapshot + subscriptions
		writePipe(bg, t, client, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Broadcast{Broadcast: &aetherv1.Broadcast{RoomId: "room-a", Body: ephemeral("cursor", "1")}}})
		sendCommit(t, client, "room-a", 1, "x")
		if nack := readWithin(t, client, time.Minute).GetNack(); nack.GetReason() != aetherv1.NackReason_NACK_REASON_UNAVAILABLE {
			t.Fatalf("commit: got %v, want Nack UNAVAILABLE", nack)
		}
		synctest.Wait()
		if got := own.calls.Load() - before; got != 0 {
			t.Fatalf("%d writes reached the owner after a transient authorization failure", got)
		}
	})
}

// stalledClock is an ExpiryClock whose timers never fire (an expiry timer goroutine that runs late)
// and whose time is set by the test, so the serving paths' own expiry checks are what is tested.
type stalledClock struct{ now atomic.Pointer[time.Time] }

func (c *stalledClock) Now() time.Time                       { return *c.now.Load() }
func (c *stalledClock) After(time.Duration) <-chan time.Time { return make(chan time.Time) }
func (c *stalledClock) set(t time.Time)                      { c.now.Store(&t) }

// holdRoom allows everything, but holds the Join to room "slow" until release is closed.
type holdRoom struct{ entered, release chan struct{} }

func (h *holdRoom) Authorize(_ context.Context, _ Principal, room string, a Action, _ proto.Message) error {
	if a == ActionJoin && room == "slow" {
		close(h.entered)
		<-h.release
	}
	return nil
}

// The client hangs up with a Commit still queued, and by then its token is already past the
// expiry grace (the timer ran late). The drain that serves a departed client's queued frames
// (finishOps) must not forward it: dispatch's expiry check comes first.
func TestAuthzDrainAfterHangUpServesNothingPastGrace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		bg := context.Background()
		co := coord.NewMemory()
		n := newDSTNet()
		rt := newRoutedOwner(co, logstore.NewMemory(), "owner-a")
		own := &countingOwner{Server: ownerrpc.NewServer(rt)}
		stop := serveOwnerHandler(n, "owner-a", own)
		defer stop()
		if _, applied, err := rt.Commit(bg, "room-a", "seed", 1, eventBody("k", "seed")); err != nil || !applied {
			t.Fatalf("seed: %v %v", applied, err)
		}
		t0 := time.Now()
		clk := &stalledClock{}
		clk.set(t0)
		hold := &holdRoom{entered: make(chan struct{}), release: make(chan struct{})}
		srv := NewServer(DevAuthenticator{Header: "X"}, NewOwnerLocator(co, WithLocatorHTTPClient(n.httpClient())),
			WithAuthorizer(hold), WithExpiryClock(clk))
		client, server := newFramePipe()
		done := make(chan struct{})
		go func() {
			defer close(done)
			newConn(srv, Principal{ID: "u", Rooms: []string{AllRooms}, ExpiresAt: t0.Add(time.Minute)}, server).run(bg)
		}()

		joinFresh(t, client, "room-a")
		writePipe(bg, t, client, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Join{Join: &aetherv1.Join{RoomId: "slow", SessionNonce: "n"}}})
		<-hold.entered // the ops worker is held
		sendCommit(t, client, "room-a", 1, "queued")
		synctest.Wait() // read at t0 (valid) and queued behind the held Join
		commitsBefore := own.commits.Load()

		clk.set(t0.Add(time.Minute + expiryGrace)) // past the grace; no timer has fired
		_ = client.Close()                         // the client hangs up: the queue drains
		synctest.Wait()
		close(hold.release)
		<-done

		if got := own.commits.Load() - commitsBefore; got != 0 {
			t.Fatalf("the drain forwarded %d commit(s) past the expiry grace", got)
		}
		if evs, err := rt.Join(bg, "room-a"); err != nil || evs.GetCurrentSeq() != 1 {
			t.Fatalf("room-a head = %d (%v), want 1 (the seed only)", evs.GetCurrentSeq(), err)
		}
	})
}

// A hanging Authorizer is bounded by the owner-call timeout and answered UNAVAILABLE, so the ops
// worker moves on to the next frame.
func TestAuthzHangingAuthorizerIsBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		bg := context.Background()
		co := coord.NewMemory()
		n := newDSTNet()
		rt := newRoutedOwner(co, logstore.NewMemory(), "owner-a")
		stop := serveOwnerHandler(n, "owner-a", ownerrpc.NewServer(rt))
		defer stop()
		if _, applied, err := rt.Commit(bg, "room-a", "seed", 1, eventBody("k", "seed")); err != nil || !applied {
			t.Fatalf("seed: %v %v", applied, err)
		}
		srv := NewServer(DevAuthenticator{Header: "X"}, NewOwnerLocator(co, WithLocatorHTTPClient(n.httpClient())),
			WithAuthorizer(hangingCommits{}))
		client, hangUp := dialGateway(srv, "u")
		defer hangUp()
		joinFresh(t, client, "room-a")

		start := time.Now()
		sendCommit(t, client, "room-a", 1, "x")
		nack := readWithin(t, client, 2*DefaultOwnerCallTimeout).GetNack()
		if nack.GetReason() != aetherv1.NackReason_NACK_REASON_UNAVAILABLE || nack.GetClientSeq() != 1 {
			t.Fatalf("got %v, want Nack UNAVAILABLE for seq 1", nack)
		}
		if waited := time.Since(start); waited != DefaultOwnerCallTimeout {
			t.Fatalf("answered after %v, want exactly the owner-call timeout %v", waited, DefaultOwnerCallTimeout)
		}
		// The worker is free again: a Ping is answered inline anyway, so prove it with a Leave+Join.
		writePipe(bg, t, client, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Leave{Leave: &aetherv1.Leave{RoomId: "room-a"}}})
		joinFresh(t, client, "room-a")
	})
}

// hangingCommits allows Joins and blocks every other check until its context ends.
type hangingCommits struct{}

func (hangingCommits) Authorize(ctx context.Context, _ Principal, _ string, a Action, _ proto.Message) error {
	if a == ActionJoin {
		return nil
	}
	<-ctx.Done()
	return ctx.Err()
}

// orderPipe records whether the connection's read context was already cancelled when the 4401
// status close began. coder/websocket tears the socket down as soon as a Read's context is
// cancelled, so a cancel before the close loses the 4401 (racily, so only an ordering check
// catches it deterministically).
type orderPipe struct {
	*framePipe
	mu             sync.Mutex
	readCtx        context.Context
	cancelledFirst atomic.Bool
	closed         chan struct{}
}

func (p *orderPipe) ReadFrame(ctx context.Context) ([]byte, error) {
	p.mu.Lock()
	p.readCtx = ctx
	p.mu.Unlock()
	return p.framePipe.ReadFrame(ctx)
}

func (p *orderPipe) closeWithStatus(websocket.StatusCode, string) error {
	p.mu.Lock()
	rc := p.readCtx
	p.mu.Unlock()
	if rc != nil && rc.Err() != nil {
		p.cancelledFirst.Store(true)
	}
	close(p.closed)
	return p.Close()
}

// expire sends the 4401 close BEFORE it cancels the connection's context.
func TestAuthzExpiryClosesBeforeCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := NewServer(DevAuthenticator{Header: "X"}, NewOwnerLocator(coord.NewMemory()))
		_, server := newFramePipe()
		p := &orderPipe{framePipe: server, closed: make(chan struct{})}
		done := make(chan struct{})
		go func() {
			defer close(done)
			newConn(srv, Principal{ID: "u", Rooms: []string{AllRooms}, ExpiresAt: time.Now().Add(time.Minute)}, p).run(context.Background())
		}()
		synctest.Wait() // the read loop is blocked in ReadFrame
		time.Sleep(time.Minute)
		<-p.closed
		<-done
		if p.cancelledFirst.Load() {
			t.Fatal("expire cancelled the connection before sending the 4401 close")
		}
	})
}
