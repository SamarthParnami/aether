package gateway

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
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
	"github.com/SamarthParnami/aether/go/internal/fanout"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/ownerrpc"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

// Worst cases W16 (an owner process freezes, then wakes) and W5 (a network split between gateway
// and owner), at the gateway: an owner unary RPC that never returns. The gateway calls owners with
// the connection's context, which has no deadline, so without the locator's unary bound one hung
// Commit or GetSnapshot parks the connection's ops worker forever and every later op queues behind
// it — while the read loop keeps answering app Ping, so the client sees a healthy gateway and never
// gets a Nack.

// freezableOwner is the real ownerrpc server with a freeze switch on its unary RPCs. While frozen, a
// Commit / GetSnapshot / Broadcast that reaches the owner parks, IGNORING its context, as a
// SIGSTOPped process does. On thaw the parked call finishes under a context that can no longer be
// cancelled: the worst case for a gateway timeout, a commit that lands AFTER the gateway has
// already Nacked it. Streams are never frozen.
type freezableOwner struct {
	*ownerrpc.Server

	mu     sync.Mutex
	gate   chan struct{} // non-nil while frozen; closed by thaw
	parked atomic.Int32  // unary calls that reached the owner while frozen
}

func (f *freezableOwner) freeze() {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.gate == nil {
		f.gate = make(chan struct{})
	}
}

func (f *freezableOwner) thaw() {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.gate != nil {
		close(f.gate)
		f.gate = nil
	}
}

// park blocks while the owner is frozen and returns the context the call should finish under.
func (f *freezableOwner) park(ctx context.Context) context.Context {
	f.mu.Lock()
	gate := f.gate
	f.mu.Unlock()
	if gate == nil {
		return ctx
	}
	f.parked.Add(1)
	<-gate                            // frozen: deaf to ctx, like a stopped process
	return context.WithoutCancel(ctx) // woken: it finishes what it had started
}

func (f *freezableOwner) Commit(
	ctx context.Context, req *connect.Request[aetherv1.CommitRequest],
) (*connect.Response[aetherv1.CommitResponse], error) {
	return f.Server.Commit(f.park(ctx), req)
}

func (f *freezableOwner) GetSnapshot(
	ctx context.Context, req *connect.Request[aetherv1.GetSnapshotRequest],
) (*connect.Response[aetherv1.GetSnapshotResponse], error) {
	return f.Server.GetSnapshot(f.park(ctx), req)
}

func (f *freezableOwner) Broadcast(
	ctx context.Context, req *connect.Request[aetherv1.BroadcastRequest],
) (*connect.Response[aetherv1.BroadcastResponse], error) {
	return f.Server.Broadcast(f.park(ctx), req)
}

// serveOwnerHandler is dstNet.serve for any RoomService handler (here: a fault-injecting wrapper
// around the real ownerrpc server). It returns a stop func that kills that owner.
func serveOwnerHandler(n *dstNet, addr string, h aetherv1connect.RoomServiceHandler) func() {
	ln := newMemListener()
	mux := http.NewServeMux()
	mux.Handle(aetherv1connect.NewRoomServiceHandler(h))
	stop := serveMem(ln, mux)
	n.mu.Lock()
	n.listeners[addr] = ln
	n.mu.Unlock()
	return stop
}

// serveBlackHole registers addr on the in-mem network as an owner that accepts connections and then
// never reads or writes them: a network split after the dial (W5). Requests vanish and nothing ever
// comes back. The stop func closes the listener and every held connection.
func serveBlackHole(n *dstNet, addr string) func() {
	ln := newMemListener()
	go func() {
		var held []net.Conn
		for {
			c, err := ln.Accept()
			if err != nil {
				for _, h := range held {
					_ = h.Close()
				}
				return
			}
			held = append(held, c)
		}
	}()
	n.mu.Lock()
	n.listeners[addr] = ln
	n.mu.Unlock()
	return func() { _ = ln.Close() }
}

func ephemeral(key, val string) *aetherv1.EphemeralBody {
	return &aetherv1.EphemeralBody{
		Kind: &aetherv1.EphemeralBody_KvSet{KvSet: &aetherv1.KeyValueSet{Key: key, Value: []byte(val)}},
	}
}

func newRoutedOwner(co coord.Coordinator, log logstore.LogStore, addr string, opts ...roomruntime.Option) *roomruntime.Runtime {
	return roomruntime.New(log, fanout.NewMemory(), append([]roomruntime.Option{
		roomruntime.WithNodeID(addr), roomruntime.WithAddr(addr), roomruntime.WithCoordinator(co),
	}, opts...)...)
}

// dialGateway runs a gateway connection for principal over a frame pipe and returns the client end
// plus a stop func that tears the connection down and waits for all its goroutines.
func dialGateway(srv *Server, principal string) (*framePipe, func()) {
	client, server := newFramePipe()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		newConn(srv, Principal{ID: principal, Rooms: []string{AllRooms}}, server).run(ctx)
	}()
	return client, func() { cancel(); <-done }
}

// readWithin reads the next frame, failing if none arrives within d. The bound is what turns a
// missing owner-call timeout (the mutant) into a test failure instead of a hung test.
func readWithin(t *testing.T, c *framePipe, d time.Duration) *aetherv1.ServerMessage {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	data, err := c.ReadFrame(ctx)
	if errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("no frame within %v: the gateway is still waiting on the owner", d)
	}
	if err != nil {
		t.Fatal(err)
	}
	var m aetherv1.ServerMessage
	if err := proto.Unmarshal(data, &m); err != nil {
		t.Fatal(err)
	}
	return &m
}

// assertNoPendingFrame fails if the gateway has any frame queued for the client. After
// synctest.Wait the writer is durably blocked handing over its next frame, if it has one, so a
// non-blocking receive takes it.
func assertNoPendingFrame(t *testing.T, c *framePipe) {
	t.Helper()
	synctest.Wait()
	select {
	case data := <-c.recv:
		var m aetherv1.ServerMessage
		_ = proto.Unmarshal(data, &m)
		t.Fatalf("unexpected frame %v", &m)
	default:
	}
}

func joinFresh(t *testing.T, c *framePipe, room string) *aetherv1.Joined {
	t.Helper()
	writePipe(context.Background(), t, c, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Join{Join: &aetherv1.Join{
		RoomId: room, SessionNonce: "n",
	}}})
	joined := readWithin(t, c, time.Minute).GetJoined()
	if joined == nil {
		t.Fatalf("join %q: no Joined frame", room)
	}
	return joined
}

func kvValue(ev *aetherv1.Event) string { return string(ev.GetBody().GetKvSet().GetValue()) }

func sendCommit(t *testing.T, c *framePipe, room string, clientSeq uint64, val string) {
	t.Helper()
	writePipe(context.Background(), t, c, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Commit{Commit: &aetherv1.Commit{
		RoomId: room, ClientSeq: clientSeq, Body: eventBody("k", val),
	}}})
}

// Test 1 (W16). A Commit parked on a frozen owner ends in Nack{UNAVAILABLE} for THAT client_seq at
// exactly the default owner-call timeout, and the room's line moves on. A commit to another room on the same
// connection, on a healthy owner, does not wait for any of that: it is served and acked at once. Then the owner
// wakes and lands the commit the gateway already Nacked. That is safe: the client's resend is a
// dedup no-op, the event sits in the log once, and the ack still reaches the client through the
// relay because the event is in the log after the client's cursor.
func TestOwnerCallTimeout_FrozenOwnerCommitNacksAndWorkerMovesOn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		bg := context.Background()
		co := coord.NewMemory()
		n := newDSTNet()
		logA := logstore.NewMemory()
		rtA := newRoutedOwner(co, logA, "owner-a")
		rtB := newRoutedOwner(co, logstore.NewMemory(), "owner-b")
		ownerA := &freezableOwner{Server: ownerrpc.NewServer(rtA)}
		stopA := serveOwnerHandler(n, "owner-a", ownerA)
		stopB := serveOwnerHandler(n, "owner-b", ownerrpc.NewServer(rtB))
		for room, rt := range map[string]*roomruntime.Runtime{"room-a": rtA, "room-b": rtB} {
			if _, applied, err := rt.Commit(bg, room, "seed", 1, eventBody("k", "seed")); err != nil || !applied {
				t.Fatalf("seed %s: applied=%v err=%v", room, applied, err)
			}
		}

		// Default locator options: this pins DefaultOwnerCallTimeout as the bound in force.
		srv := NewServer(DevAuthenticator{Header: "X"}, NewOwnerLocator(co, WithLocatorHTTPClient(n.httpClient())))
		client, hangUp := dialGateway(srv, "user-1")
		defer func() { hangUp(); ownerA.thaw(); stopB(); stopA() }()

		clientID := joinFresh(t, client, "room-a").GetClientId()
		joinFresh(t, client, "room-b")

		ownerA.freeze()
		start := time.Now()
		sendCommit(t, client, "room-a", 1, "late")
		sendCommit(t, client, "room-b", 1, "next") // it has a line of its own

		ev := readWithin(t, client, time.Second).GetEvent()
		// Events carry no room_id on the wire; the body tells the two rooms' commits apart.
		if kvValue(ev) != "next" || ev.GetOriginClientSeq() != 1 || ev.GetRoomSeq() != 2 || time.Since(start) != 0 {
			t.Fatalf("first frame = %v after %v, want room-b's commit acked via its relay at once", ev, time.Since(start))
		}

		// A literal, not DefaultOwnerCallTimeout: compared against the constant, a mutant that sets it
		// to an hour would still pass.
		const wantBound = 5 * time.Second
		nack := readWithin(t, client, 2*wantBound).GetNack()
		if nack == nil || nack.GetRoomId() != "room-a" || nack.GetClientSeq() != 1 ||
			nack.GetReason() != aetherv1.NackReason_NACK_REASON_UNAVAILABLE {
			t.Fatalf("next frame nack = %v, want Nack{room-a, client_seq 1, UNAVAILABLE}", nack)
		}
		if took := time.Since(start); took != wantBound {
			t.Fatalf("Nack after %v, want exactly the %v default owner-call timeout", took, wantBound)
		}
		if got := ownerA.parked.Load(); got != 1 {
			t.Fatalf("%d commits reached the frozen owner, want 1 (the Nack must come from the timeout, not a routing miss)", got)
		}

		// The owner wakes and finishes the commit the gateway already Nacked.
		ownerA.thaw()
		synctest.Wait()
		// The client holds a Nack for client_seq 1, so it resends it (the SDK's retry timer).
		sendCommit(t, client, "room-a", 1, "late")
		synctest.Wait()

		events, err := logA.Read(bg, "room-a", 0)
		if err != nil {
			t.Fatal(err)
		}
		var copies int
		for _, e := range events {
			if e.GetOriginClientId() == clientID && e.GetOriginClientSeq() == 1 {
				copies++
			}
		}
		if copies != 1 || len(events) != 2 {
			t.Fatalf("room-a log has %d events, %d of them client_seq 1; want 2 events, 1 copy (resend must dedup)", len(events), copies)
		}

		// The ack reaches the client through the relay: the late event is after its cursor (1).
		ack := readWithin(t, client, time.Minute).GetEvent()
		if kvValue(ack) != "late" || ack.GetRoomSeq() != 2 ||
			ack.GetOriginClientId() != clientID || ack.GetOriginClientSeq() != 1 {
			t.Fatalf("ack = %v, want room-a room_seq 2 from %s client_seq 1", ack, clientID)
		}
		assertNoPendingFrame(t, client) // no second copy, and no Nack for the deduped resend
	})
}

// Test 2 (W5 and W16). A fresh Join whose GetSnapshot hangs gets Error{UNAVAILABLE} at exactly the
// configured bound, not a hang, and the worker serves the next op. Two ways an owner hangs: the
// network drops everything after the dial, or the owner process is frozen with the request in hand.
func TestOwnerCallTimeout_JoinSnapshotOnHungOwnerErrorsUnavailable(t *testing.T) {
	const bound = 2 * time.Second // non-default, so WithOwnerCallTimeout is what is in force
	for _, tc := range []struct {
		name string
		hang func(t *testing.T, co coord.Coordinator, n *dstNet) (cleanup func())
	}{
		{"network split", func(t *testing.T, co coord.Coordinator, n *dstNet) func() {
			if _, ok, err := co.Claim(context.Background(), "room", "x", "owner-x", time.Now(), time.Hour); err != nil || !ok {
				t.Fatalf("claim: ok=%v err=%v", ok, err)
			}
			return serveBlackHole(n, "owner-x")
		}},
		{"frozen owner", func(t *testing.T, co coord.Coordinator, n *dstNet) func() {
			rt := newRoutedOwner(co, logstore.NewMemory(), "owner-x")
			if _, applied, err := rt.Commit(context.Background(), "room", "seed", 1, eventBody("k", "1")); err != nil || !applied {
				t.Fatalf("seed: applied=%v err=%v", applied, err)
			}
			owner := &freezableOwner{Server: ownerrpc.NewServer(rt)}
			stop := serveOwnerHandler(n, "owner-x", owner)
			owner.freeze()
			return func() { owner.thaw(); stop() }
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				co := coord.NewMemory()
				n := newDSTNet()
				cleanup := tc.hang(t, co, n)
				srv := NewServer(DevAuthenticator{Header: "X"},
					NewOwnerLocator(co, WithLocatorHTTPClient(n.httpClient()), WithOwnerCallTimeout(bound)))
				client, hangUp := dialGateway(srv, "user-1")
				defer func() { hangUp(); cleanup() }()

				start := time.Now()
				writePipe(context.Background(), t, client, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Join{
					Join: &aetherv1.Join{RoomId: "room", SessionNonce: "n"},
				}})
				e := readWithin(t, client, 2*bound).GetError()
				if e.GetCode() != "UNAVAILABLE" {
					t.Fatalf("join on a hung owner = %v, want Error UNAVAILABLE", e)
				}
				if took := time.Since(start); took != bound {
					t.Fatalf("Error after %v, want exactly the %v owner-call timeout", took, bound)
				}

				// The worker moved on, and the failed Join registered no relay: a commit is NOT_JOINED.
				sendCommit(t, client, "room", 1, "v")
				if nack := readWithin(t, client, time.Minute).GetNack(); nack.GetReason() != aetherv1.NackReason_NACK_REASON_NOT_JOINED {
					t.Fatalf("commit after the failed join = %v, want Nack NOT_JOINED", nack)
				}
				assertNoPendingFrame(t, client)
			})
		})
	}
}

// A Broadcast to a frozen owner is bounded too: it is dropped (best effort, no frame) at the bound,
// and the op queued behind it is served right then. The owner-call bound is set BELOW
// broadcastCallTimeout, so the interceptor's deadline is the one that fires: this is what proves
// the interceptor covers Broadcast (with the two equal, an interceptor that skipped it would pass).
func TestOwnerCallTimeout_FrozenBroadcastDoesNotWedgeWorker(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const bound = 300 * time.Millisecond
		if bound >= broadcastCallTimeout {
			t.Fatalf("bound %v must be below broadcastCallTimeout %v, or this test proves nothing", bound, broadcastCallTimeout)
		}
		co := coord.NewMemory()
		n := newDSTNet()
		rt := newRoutedOwner(co, logstore.NewMemory(), "owner-x")
		if _, applied, err := rt.Commit(context.Background(), "room", "seed", 1, eventBody("k", "1")); err != nil || !applied {
			t.Fatalf("seed: applied=%v err=%v", applied, err)
		}
		owner := &freezableOwner{Server: ownerrpc.NewServer(rt)}
		stop := serveOwnerHandler(n, "owner-x", owner)
		srv := NewServer(DevAuthenticator{Header: "X"},
			NewOwnerLocator(co, WithLocatorHTTPClient(n.httpClient()), WithOwnerCallTimeout(bound)))
		client, hangUp := dialGateway(srv, "user-1")
		defer func() { hangUp(); owner.thaw(); stop() }()

		joinFresh(t, client, "room")
		owner.freeze()
		start := time.Now()
		writePipe(context.Background(), t, client, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Broadcast{
			Broadcast: &aetherv1.Broadcast{RoomId: "room", Body: ephemeral("cursor", "1")},
		}})
		sendLeave(t, client, "room") // queued behind the broadcast
		sendCommit(t, client, "room", 1, "v")

		if nack := readWithin(t, client, 2*bound).GetNack(); nack.GetReason() != aetherv1.NackReason_NACK_REASON_NOT_JOINED {
			t.Fatalf("op after the frozen broadcast = %v, want Nack NOT_JOINED", nack)
		}
		if took := time.Since(start); took != bound {
			t.Fatalf("next op served after %v, want exactly the %v owner-call timeout", took, bound)
		}
		if got := owner.parked.Load(); got != 1 {
			t.Fatalf("%d calls reached the frozen owner, want 1 (the broadcast)", got)
		}
	})
}

// Test 3. The bound is for unary calls only: a relay's Subscribe and SubscribeEphemeral streams stay
// open across many timeouts. A stream the bound had cut would show up as RoomStatus FROZEN (the
// relay re-subscribing) ahead of the event, and a cut ephemeral stream would lose the ephemeral.
func TestOwnerCallTimeout_StreamsOutliveTheBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const bound = time.Second
		bg := context.Background()
		co := coord.NewMemory()
		n := newDSTNet()
		rt := newRoutedOwner(co, logstore.NewMemory(), "owner-x")
		if _, applied, err := rt.Commit(bg, "room", "seed", 1, eventBody("k", "1")); err != nil || !applied {
			t.Fatalf("seed: applied=%v err=%v", applied, err)
		}
		stop := serveOwnerHandler(n, "owner-x", ownerrpc.NewServer(rt))
		srv := NewServer(DevAuthenticator{Header: "X"},
			NewOwnerLocator(co, WithLocatorHTTPClient(n.httpClient()), WithOwnerCallTimeout(bound)))
		client, hangUp := dialGateway(srv, "user-1")
		defer func() { hangUp(); stop() }()

		joinFresh(t, client, "room")
		synctest.Wait()                 // both relay streams are open
		time.Sleep(10 * bound)          // ten timeouts of quiet
		assertNoPendingFrame(t, client) // nothing happened: no FROZEN, no LIVE

		if _, applied, err := rt.Commit(bg, "room", "seed", 2, eventBody("k", "2")); err != nil || !applied {
			t.Fatalf("live commit: applied=%v err=%v", applied, err)
		}
		if m := readWithin(t, client, time.Minute); m.GetEvent().GetRoomSeq() != 2 {
			t.Fatalf("first frame after the quiet = %v, want Event room_seq 2 on the original stream", m)
		}
		if err := rt.Broadcast(bg, "room", "seed", ephemeral("cursor", "9")); err != nil {
			t.Fatal(err)
		}
		if m := readWithin(t, client, time.Minute); m.GetEphemeral() == nil {
			t.Fatalf("next frame = %v, want the Ephemeral on the original ephemeral stream", m)
		}
		assertNoPendingFrame(t, client)
	})
}

// WithOwnerCallTimeout(0) (or a negative value) disables the bound: the Join to a black-holed
// owner is still waiting an hour later. This is the documented opt-out, and the shape the bug had.
func TestOwnerCallTimeout_ZeroDisablesTheBound(t *testing.T) {
	for _, d := range []time.Duration{0, -time.Second} {
		t.Run(fmt.Sprintf("timeout=%v", d), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				co := coord.NewMemory()
				n := newDSTNet()
				if _, ok, err := co.Claim(context.Background(), "room", "x", "owner-x", time.Now(), 2*time.Hour); err != nil || !ok {
					t.Fatalf("claim: ok=%v err=%v", ok, err)
				}
				stop := serveBlackHole(n, "owner-x")
				srv := NewServer(DevAuthenticator{Header: "X"},
					NewOwnerLocator(co, WithLocatorHTTPClient(n.httpClient()), WithOwnerCallTimeout(d)))
				client, hangUp := dialGateway(srv, "user-1")
				defer func() { hangUp(); stop() }()

				writePipe(context.Background(), t, client, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Join{
					Join: &aetherv1.Join{RoomId: "room", SessionNonce: "n"},
				}})
				ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
				defer cancel()
				if data, err := client.ReadFrame(ctx); !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("WithOwnerCallTimeout(%v): got frame %x err=%v, want the join still hung after an hour", d, data, err)
				}
			})
		})
	}
}

// boundUnary keeps a caller's earlier deadline, replaces a missing or later one with now+d, and
// leaves streaming calls untouched.
func TestBoundUnaryDeadlines(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const d = 5 * time.Second
		now := time.Now()
		seen := func(parent context.Context) (time.Time, bool) {
			var dl time.Time
			var ok bool
			_, _ = boundUnary(d)(func(ctx context.Context, _ connect.AnyRequest) (connect.AnyResponse, error) {
				dl, ok = ctx.Deadline()
				return nil, nil //nolint:nilnil // a stub
			})(parent, nil)
			return dl, ok
		}
		earlier, cancelE := context.WithTimeout(context.Background(), d/2)
		defer cancelE()
		later, cancelL := context.WithTimeout(context.Background(), 2*d)
		defer cancelL()
		for name, tc := range map[string]struct {
			parent context.Context
			want   time.Time
		}{
			"no deadline":      {context.Background(), now.Add(d)},
			"earlier deadline": {earlier, now.Add(d / 2)},
			"later deadline":   {later, now.Add(d)},
		} {
			if got, ok := seen(tc.parent); !ok || !got.Equal(tc.want) {
				t.Errorf("%s: call deadline = %v (set %v), want %v", name, got, ok, tc.want)
			}
		}

		var streamHasDeadline bool
		stream := boundUnary(d).WrapStreamingClient(func(ctx context.Context, _ connect.Spec) connect.StreamingClientConn {
			_, streamHasDeadline = ctx.Deadline()
			return nil
		})
		stream(context.Background(), connect.Spec{StreamType: connect.StreamTypeServer})
		if streamHasDeadline {
			t.Error("a streaming call got a deadline; streams must stay unbounded")
		}
	})
}

// resolveBlockingDir is a directory whose reads, once blocked, park until their ctx ends.
type resolveBlockingDir struct {
	coord.Coordinator
	blocked atomic.Bool
	parked  atomic.Int32
	ended   atomic.Int32 // parked reads whose ctx has since ended
}

func (d *resolveBlockingDir) Current(ctx context.Context, roomID string, now time.Time) (coord.Lease, bool, error) {
	if d.blocked.Load() {
		d.parked.Add(1)
		<-ctx.Done()
		d.ended.Add(1)
		return coord.Lease{}, false, ctx.Err()
	}
	return d.Coordinator.Current(ctx, roomID, now)
}

// The Broadcast bound covers the owner RESOLVE as well as the RPC: a directory read that hangs
// (DynamoDB slow, W11) costs the worker exactly broadcastCallTimeout, and the op queued behind the
// broadcast runs right then. With the owner-call bound off, so broadcastCallTimeout is the only
// deadline in force.
func TestBroadcastBoundCoversTheOwnerResolve(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		co := coord.NewMemory()
		dir := &resolveBlockingDir{Coordinator: co}
		n := newDSTNet()
		rt := newRoutedOwner(co, logstore.NewMemory(), "owner-x")
		if _, applied, err := rt.Commit(context.Background(), "room", "seed", 1, eventBody("k", "1")); err != nil || !applied {
			t.Fatalf("seed: applied=%v err=%v", applied, err)
		}
		stop := serveOwnerHandler(n, "owner-x", ownerrpc.NewServer(rt))
		srv := NewServer(DevAuthenticator{Header: "X"},
			NewOwnerLocator(dir, WithLocatorHTTPClient(n.httpClient()), WithOwnerCallTimeout(0)))
		client, hangUp := dialGateway(srv, "user-1")
		defer func() { hangUp(); stop() }()

		joinFresh(t, client, "room")
		dir.blocked.Store(true) // from here every directory read hangs
		start := time.Now()
		writePipe(context.Background(), t, client, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Broadcast{
			Broadcast: &aetherv1.Broadcast{RoomId: "room", Body: ephemeral("cursor", "1")},
		}})
		sendLeave(t, client, "room") // queued behind the broadcast; needs no resolve, nor does what follows
		sendCommit(t, client, "room", 1, "v")

		if nack := readWithin(t, client, time.Minute).GetNack(); nack.GetReason() != aetherv1.NackReason_NACK_REASON_NOT_JOINED {
			t.Fatalf("op after the broadcast = %v, want Nack NOT_JOINED", nack)
		}
		if took := time.Since(start); took != broadcastCallTimeout {
			t.Fatalf("next op served after %v, want exactly broadcastCallTimeout (%v)", took, broadcastCallTimeout)
		}
		if got := dir.parked.Load(); got < 1 {
			t.Fatalf("%d directory reads parked, want the broadcast's resolve to have hung", got)
		}
		dir.blocked.Store(false)

		// The resolve is a shared directory read (the locator's per-room singleflight), detached
		// from the Broadcast that started it: the Broadcast stopped waiting at its own bound above,
		// and the read itself ends at the locator's read bound, DefaultOwnerCallTimeout with the
		// owner-call bound off. It must end there, not hang on: wait for it, so nothing outlives the
		// bubble.
		time.Sleep(DefaultOwnerCallTimeout - broadcastCallTimeout)
		synctest.Wait()
		if parked, ended := dir.parked.Load(), dir.ended.Load(); ended != parked {
			t.Fatalf("%d of %d parked directory reads ended by the read bound", ended, parked)
		}
	})
}
