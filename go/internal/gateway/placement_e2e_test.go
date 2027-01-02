package gateway_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/gen/aether/v1/aetherv1connect"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/fanout"
	"github.com/SamarthParnami/aether/go/internal/gateway"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/membership"
	"github.com/SamarthParnami/aether/go/internal/ownerrpc"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

// End-to-end placement: real owner runtimes serving RoomService on loopback, sharing one durable log
// and one coordinator, registered in a membership registry; real gateways in front, real WebSocket
// clients. Nothing claims a room out of band — whatever owns a room got it by being asked.

// recordingCoord records which nodes attempted to Claim each room, and counts directory reads, so a
// test can assert WHO was asked (not just who won) and wait on the resolver deterministically.
type recordingCoord struct {
	coord.Coordinator

	mu       sync.Mutex
	claims   map[string][]string // room -> claimant node ids, in call order
	currents map[string]int      // room -> Current calls (including ones the inner coord fails)
}

func newRecordingCoord(inner coord.Coordinator) *recordingCoord {
	return &recordingCoord{Coordinator: inner, claims: map[string][]string{}, currents: map[string]int{}}
}

func (r *recordingCoord) Claim(
	ctx context.Context, roomID, owner, addr string, now time.Time, ttl time.Duration,
) (coord.Lease, bool, error) {
	r.mu.Lock()
	r.claims[roomID] = append(r.claims[roomID], owner)
	r.mu.Unlock()
	return r.Coordinator.Claim(ctx, roomID, owner, addr, now, ttl)
}

func (r *recordingCoord) Current(ctx context.Context, roomID string, now time.Time) (coord.Lease, bool, error) {
	r.mu.Lock()
	r.currents[roomID]++
	r.mu.Unlock()
	return r.Coordinator.Current(ctx, roomID, now)
}

// claimants returns the distinct nodes that attempted to claim roomID, sorted.
func (r *recordingCoord) claimants(roomID string) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := slices.Clone(r.claims[roomID])
	slices.Sort(out)
	return slices.Compact(out)
}

func (r *recordingCoord) claimCount(roomID, owner string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, o := range r.claims[roomID] {
		if o == owner {
			n++
		}
	}
	return n
}

func (r *recordingCoord) currentCalls(roomID string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.currents[roomID]
}

// node is one owner process in a test fleet.
type node struct {
	id   string
	addr string
	rt   *roomruntime.Runtime
	stop func()
}

// startNode brings up an owner runtime over the shared co + log, serving RoomService on a loopback
// listener, with extra runtime options. It does NOT register in any membership registry.
func startNode(
	t *testing.T, co coord.Coordinator, log logstore.LogStore, id string, opts ...roomruntime.Option,
) *node {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	rt := roomruntime.New(log, fanout.NewMemory(), append([]roomruntime.Option{
		roomruntime.WithNodeID(id),
		roomruntime.WithAddr(addr),
		roomruntime.WithCoordinator(co),
	}, opts...)...)
	mux := http.NewServeMux()
	mux.Handle(aetherv1connect.NewRoomServiceHandler(ownerrpc.NewServer(rt)))
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = srv.Serve(ln) }()
	stop := func() { _ = srv.Close() }
	t.Cleanup(stop)
	return &node{id: id, addr: addr, rt: rt, stop: stop}
}

// fleet is n registered nodes over one coordinator, one log and one registry.
type fleet struct {
	co    *recordingCoord
	log   logstore.LogStore
	reg   *membership.Memory
	nodes []*node
}

func newFleet(t *testing.T, inner coord.Coordinator, n int) *fleet {
	t.Helper()
	f := &fleet{co: newRecordingCoord(inner), log: logstore.NewMemory(), reg: membership.NewMemory()}
	for i := range n {
		f.join(t, startNode(t, f.co, f.log, fmt.Sprintf("node-%d", i)))
	}
	return f
}

// join registers nd in the fleet's membership registry.
func (f *fleet) join(t *testing.T, nd *node) {
	t.Helper()
	if _, err := f.reg.Register(context.Background(), membership.Node{ID: nd.id, Addr: nd.addr}, time.Now(), time.Hour); err != nil {
		t.Fatal(err)
	}
	f.nodes = append(f.nodes, nd)
}

// primary is the node id the fleet's ranking puts first for room — the expected placement, computed
// from the registry directly rather than through any gateway.
func (f *fleet) primary(t *testing.T, room string) string {
	t.Helper()
	v, err := f.reg.View(context.Background(), time.Now())
	if err != nil {
		t.Fatal(err)
	}
	n, ok := v.Primary(room)
	if !ok {
		t.Fatal("empty fleet has no primary")
	}
	return n.ID
}

// gateway starts a placing gateway over reg (the fleet's registry unless another is given), with its
// fleet view loaded.
func (f *fleet) gateway(t *testing.T, reg membership.Registry, opts ...gateway.LocatorOption) (*httptest.Server, *gateway.OwnerLocator) {
	t.Helper()
	if reg == nil {
		reg = f.reg
	}
	loc := placingLocator(t, f.co, reg, opts...)
	gw := httptest.NewServer(gateway.NewServer(gateway.DevAuthenticator{Header: authHeader}, loc))
	t.Cleanup(gw.Close)
	return gw, loc
}

// owner is the node id holding room's live lease ("" if none), read through the fleet's coordinator.
func (f *fleet) owner(t *testing.T, room string) string {
	t.Helper()
	l, ok, err := f.co.Coordinator.Current(context.Background(), room, time.Now())
	if err != nil {
		t.Fatalf("Current(%q): %v", room, err)
	}
	if !ok {
		return ""
	}
	return l.Owner
}

func sendJoin(ctx context.Context, t *testing.T, ws *websocket.Conn, room string, fromSeq uint64, nonce string) {
	t.Helper()
	writeFrame(ctx, t, ws, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Join{Join: &aetherv1.Join{
		RoomId: room, FromSeq: fromSeq, SessionNonce: nonce,
	}}})
}

func sendCommit(ctx context.Context, t *testing.T, ws *websocket.Conn, room string, clientSeq uint64, val string) {
	t.Helper()
	writeFrame(ctx, t, ws, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Commit{Commit: &aetherv1.Commit{
		RoomId: room, ClientSeq: clientSeq, Body: kvBody("k", val),
	}}})
}

// mustJoined reads the next frame and requires it to be Joined.
func mustJoined(ctx context.Context, t *testing.T, ws *websocket.Conn) *aetherv1.Joined {
	t.Helper()
	m := readFrame(ctx, t, ws)
	if m.GetJoined() == nil {
		t.Fatalf("want Joined, got %v", m)
	}
	return m.GetJoined()
}

// awaitEvent reads frames until the Event at roomSeq, skipping RoomStatus frames and failing on any
// Nack or Error — a commit that should have landed must not have been refused along the way.
func awaitEvent(ctx context.Context, t *testing.T, ws *websocket.Conn, roomSeq uint64) *aetherv1.Event {
	t.Helper()
	for {
		m := readFrame(ctx, t, ws)
		switch {
		case m.GetNack() != nil:
			t.Fatalf("waiting for room_seq %d: got %v", roomSeq, m.GetNack())
		case m.GetError() != nil:
			t.Fatalf("waiting for room_seq %d: got %v", roomSeq, m.GetError())
		case m.GetEvent() != nil:
			if got := m.GetEvent().GetRoomSeq(); got != roomSeq {
				t.Fatalf("event room_seq = %d, want %d", got, roomSeq)
			}
			return m.GetEvent()
		}
	}
}

// awaitStatus reads frames until a RoomStatus with the given status, failing on any Error or Nack.
func awaitStatus(ctx context.Context, t *testing.T, ws *websocket.Conn, want aetherv1.RoomStatus_Status) {
	t.Helper()
	for {
		m := readFrame(ctx, t, ws)
		if m.GetRoomStatus().GetStatus() == want {
			return
		}
		if m.GetError() != nil || m.GetNack() != nil {
			t.Fatalf("waiting for %v: got %v", want, m)
		}
	}
}

// eventually polls cond every 10ms until it holds, failing at ctx's deadline.
func eventually(ctx context.Context, t *testing.T, what string, cond func() bool) {
	t.Helper()
	for !cond() {
		select {
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %s", what)
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func testCtx(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// THE case P5 exists for: a client Joins a never-before-seen room through a gateway, with no
// out-of-band claim, and gets Joined — then writes to it and reads its own write back. Without
// placement this room has nobody to claim it and the client sees UNAVAILABLE forever.
func TestUnownedRoomIsJoinableWithoutAPreClaim(t *testing.T) {
	ctx := testCtx(t)
	f := newFleet(t, coord.NewMemory(), 3)
	gw, _ := f.gateway(t, nil)

	ws := dial(ctx, t, gw, "user-1")
	defer func() { _ = ws.Close(websocket.StatusNormalClosure, "") }()
	sendJoin(ctx, t, ws, "lesson-1", 0, "n")
	if j := mustJoined(ctx, t, ws); j.GetCurrentSeq() != 0 || j.GetSnapshot() == nil {
		t.Fatalf("Joined = %v, want current_seq 0 with a (empty) snapshot", j)
	}

	want := f.primary(t, "lesson-1")
	if got := f.owner(t, "lesson-1"); got != want {
		t.Fatalf("room owned by %q, want the placed node %q", got, want)
	}
	if got := f.co.claimants("lesson-1"); !slices.Equal(got, []string{want}) {
		t.Fatalf("nodes asked to claim = %v, want only the placed node %q", got, want)
	}

	sendCommit(ctx, t, ws, "lesson-1", 1, "slide-1")
	if ev := awaitEvent(ctx, t, ws, 1); ev.GetOriginClientSeq() != 1 {
		t.Fatalf("echo = %v, want origin_client_seq 1", ev)
	}
}

// A resume (from_seq > 0) into a room nobody owns takes no snapshot, so it is the relay's Subscribe
// that is sent to the placed node — and claims the room. The log already holds history written by a
// node that has since released it; the resumed client gets exactly the gap, then live.
func TestResumeIntoAnUnownedRoomIsPlacedByTheRelay(t *testing.T) {
	ctx := testCtx(t)
	bg := context.Background()
	f := newFleet(t, coord.NewMemory(), 3)

	// History from a node outside the fleet view, which then gives the room up.
	seeder := roomruntime.New(f.log, fanout.NewMemory(),
		roomruntime.WithNodeID("seeder"), roomruntime.WithAddr("192.0.2.1:1"), roomruntime.WithCoordinator(f.co))
	for seq := uint64(1); seq <= 3; seq++ {
		if _, applied, err := seeder.Commit(bg, "room", "A", seq, kvBody("k", fmt.Sprint(seq))); err != nil || !applied {
			t.Fatalf("seed commit %d: applied=%v err=%v", seq, applied, err)
		}
	}
	if err := seeder.Shutdown(bg); err != nil {
		t.Fatal(err)
	}
	if got := f.owner(t, "room"); got != "" {
		t.Fatalf("room still owned by %q after the seeder shut down", got)
	}

	gw, _ := f.gateway(t, nil)
	ws := dial(ctx, t, gw, "user-1")
	defer func() { _ = ws.Close(websocket.StatusNormalClosure, "") }()
	sendJoin(ctx, t, ws, "room", 1, "n")
	if j := mustJoined(ctx, t, ws); j.GetCurrentSeq() != 1 || j.GetSnapshot() != nil {
		t.Fatalf("resume Joined = %v, want current_seq 1 and no snapshot", j)
	}
	awaitEvent(ctx, t, ws, 2)
	awaitEvent(ctx, t, ws, 3)

	if got, want := f.owner(t, "room"), f.primary(t, "room"); got != want {
		t.Fatalf("room owned by %q after resume, want the placed node %q", got, want)
	}
	sendCommit(ctx, t, ws, "room", 1, "live")
	awaitEvent(ctx, t, ws, 4)
}

// outsiderRoom sets up a room owned by a node OUTSIDE the fleet view, with a client joined to it
// through gw and its relay provably subscribed (a warm-up event was delivered), then releases the room's
// lease in the directory. The room is now unowned while the client's relay keeps reading from the outsider.
// Returns the outsider and the client.
//
// The outsider does not hear of it: its own Release would end the relay's streams, and the relay, coming back
// after a short random wait, would place the room by itself. So the outsider still takes itself for the owner,
// but nothing here asks it (the directory no longer names it), and no renewal loop runs that would tell it.
func outsiderRoom(ctx context.Context, t *testing.T, f *fleet, gw *httptest.Server, room string) (*node, *websocket.Conn) {
	t.Helper()
	bg := context.Background()
	x := startNode(t, f.co, f.log, "outsider", roomruntime.WithTailPollInterval(50*time.Millisecond))
	if _, applied, err := x.rt.Commit(bg, room, "seed", 1, kvBody("k", "1")); err != nil || !applied {
		t.Fatalf("outsider seed commit: applied=%v err=%v", applied, err)
	}

	ws := dial(ctx, t, gw, "user-1")
	t.Cleanup(func() { _ = ws.Close(websocket.StatusNormalClosure, "") })
	sendJoin(ctx, t, ws, room, 0, "n")
	if j := mustJoined(ctx, t, ws); j.GetCurrentSeq() != 1 {
		t.Fatalf("Joined = %v, want current_seq 1", j)
	}
	if _, applied, err := x.rt.Commit(bg, room, "seed", 2, kvBody("k", "2")); err != nil || !applied {
		t.Fatalf("outsider warm-up commit: applied=%v err=%v", applied, err)
	}
	awaitEvent(ctx, t, ws, 2)

	if err := f.co.Release(bg, room, x.id); err != nil {
		t.Fatal(err)
	}
	if got := f.owner(t, room); got != "" {
		t.Fatalf("room still owned by %q after its lease was released", got)
	}
	return x, ws
}

// A Commit to a room that has become unowned is sent to the placed node, which claims and appends.
// The client's relay is still reading the (draining, non-owning) outsider's stream, which picks the
// write up off the shared log — so the echo arrives with no Nack and no re-Join.
func TestCommitToAnUnownedRoomIsPlaced(t *testing.T) {
	ctx := testCtx(t)
	f := newFleet(t, coord.NewMemory(), 3)
	gw, _ := f.gateway(t, nil)
	_, ws := outsiderRoom(ctx, t, f, gw, "room")

	sendCommit(ctx, t, ws, "room", 1, "placed-write")
	if ev := awaitEvent(ctx, t, ws, 3); ev.GetOriginClientSeq() != 1 {
		t.Fatalf("echo = %v, want origin_client_seq 1", ev)
	}
	if got, want := f.owner(t, "room"), f.primary(t, "room"); got != want {
		t.Fatalf("room owned by %q after the commit, want the placed node %q", got, want)
	}
}

// A Broadcast must NOT place. The lossy tier never drives durable-tier work (invariant 6), and the
// cheapest frame to send must not be the one that creates rooms and writes to coord.
func TestBroadcastToAnUnownedRoomDoesNotPlace(t *testing.T) {
	ctx := testCtx(t)
	f := newFleet(t, coord.NewMemory(), 3)
	gw, _ := f.gateway(t, nil)
	_, ws := outsiderRoom(ctx, t, f, gw, "room")
	reads := f.co.currentCalls("room")

	writeFrame(ctx, t, ws, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Broadcast{Broadcast: &aetherv1.Broadcast{
		RoomId: "room", Body: ephBody("cursor", "1,2"),
	}}})
	// Barrier: a room's line is served in order, so the answer to a later frame of THIS room proves the
	// broadcast handler has finished. (Another room has another line.) A beat with an interval out of range is
	// refused by the gateway itself, so the barrier resolves and places nothing either.
	writeFrame(ctx, t, ws, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Broadcast{Broadcast: &aetherv1.Broadcast{
		RoomId: "room",
		Body: &aetherv1.EphemeralBody{Kind: &aetherv1.EphemeralBody_Presence{Presence: &aetherv1.Presence{
			ParticipantId: "u1", IntervalSeconds: 1,
		}}},
	}}})
	readUntil(ctx, t, ws, func(m *aetherv1.ServerMessage) bool {
		return m.GetNack().GetReason() == aetherv1.NackReason_NACK_REASON_INVALID
	})
	if f.co.currentCalls("room") == reads {
		t.Fatal("the broadcast never resolved the room — the test proves nothing")
	}
	if got := f.co.claimants("room"); !slices.Equal(got, []string{"outsider"}) {
		t.Fatalf("nodes asked to claim after a broadcast = %v, want only the outsider's own claims", got)
	}
	if got := f.owner(t, "room"); got != "" {
		t.Fatalf("a broadcast placed the room on %q", got)
	}
}

// The relay's re-subscribe places too. The owner dies once its lease is gone; with nobody to
// claim it the relay used to stay FROZEN forever. Now its re-resolve places the room on the ranked
// node, whose Subscribe claims it, and the feed comes back LIVE with no client action.
func TestRelayRePlacesARoomWhoseOwnerDied(t *testing.T) {
	ctx := testCtx(t)
	f := newFleet(t, coord.NewMemory(), 3)
	gw, _ := f.gateway(t, nil)
	x, ws := outsiderRoom(ctx, t, f, gw, "room")

	x.stop() // the outsider dies: the relay's stream breaks
	awaitStatus(ctx, t, ws, aetherv1.RoomStatus_STATUS_FROZEN)

	// Nothing but the relay is sending this room anywhere, so the placed node owning it is the relay's
	// re-subscribe having placed it. (Waited on before any commit, which would also place it.)
	want := f.primary(t, "room")
	eventually(ctx, t, "the relay's re-subscribe to claim the room on "+want, func() bool { return f.owner(t, "room") == want })
	if got := f.co.claimants("room"); !slices.Equal(got, []string{want, "outsider"}) {
		t.Fatalf("claimants = %v, want the outsider and then only the placed node %q", got, want)
	}

	// LIVE arrives with the first event: a Connect server stream's Subscribe call does not return
	// until the owner's first send (see streamRoom), and this room is quiet until the commit below.
	sendCommit(ctx, t, ws, "room", 1, "after-failover")
	awaitStatus(ctx, t, ws, aetherv1.RoomStatus_STATUS_LIVE)
	awaitEvent(ctx, t, ws, 3)
}

// An empty fleet view freezes (never "place locally" — #52's doc) and recovers by itself once a node
// registers and the view refreshes; the same connection's next Join succeeds.
func TestEmptyFleetViewFreezesThenRecovers(t *testing.T) {
	ctx := testCtx(t)
	f := newFleet(t, coord.NewMemory(), 0)
	gw, loc := f.gateway(t, nil)

	ws := dial(ctx, t, gw, "user-1")
	defer func() { _ = ws.Close(websocket.StatusNormalClosure, "") }()
	sendJoin(ctx, t, ws, "room", 0, "n")
	if e := readFrame(ctx, t, ws).GetError(); e.GetCode() != "UNAVAILABLE" {
		t.Fatalf("Join with an empty fleet view = %v, want UNAVAILABLE", e)
	}
	if got := f.co.claimants("room"); len(got) != 0 {
		t.Fatalf("nodes asked to claim with an empty view: %v", got)
	}

	f.join(t, startNode(t, f.co, f.log, "late-node"))
	if err := loc.RefreshView(ctx); err != nil {
		t.Fatal(err)
	}
	sendJoin(ctx, t, ws, "room", 0, "n")
	mustJoined(ctx, t, ws)
	if got := f.owner(t, "room"); got != "late-node" {
		t.Fatalf("room owned by %q, want late-node", got)
	}
}

// staleReadCoord answers the first n directory reads of a room with "unowned" whatever the store
// holds — an eventually consistent read that has not yet seen a fresh claim (07-design-placement §9
// accepts eventually consistent Current reads), which is how a gateway comes to place a room that
// another gateway has just placed elsewhere.
type staleReadCoord struct {
	coord.Coordinator
	mu     sync.Mutex
	misses map[string]int
}

func (s *staleReadCoord) Current(ctx context.Context, roomID string, now time.Time) (coord.Lease, bool, error) {
	s.mu.Lock()
	miss := s.misses[roomID] > 0
	if miss {
		s.misses[roomID]--
	}
	s.mu.Unlock()
	if miss {
		return coord.Lease{}, false, nil
	}
	return s.Coordinator.Current(ctx, roomID, now)
}

// Placement decides who to ASK, never who OWNS. Gateway A places the room on node-0, which claims it.
// Gateway B has a divergent view (it sees only node-1) and a stale directory read that has not seen
// A's claim yet, so it sends the same room to node-1. node-1's claim bounces off node-0's lease
// (FAILED_PRECONDITION) and B re-resolves straight onto the winner: B's client still gets Joined, both
// clients share one owner, and each sees the other's writes.
func TestPlacementLoserReRoutesOntoTheWinner(t *testing.T) {
	ctx := testCtx(t)
	f := newFleet(t, coord.NewMemory(), 2)
	viewA := registryOf(t, time.Now(), membership.Node{ID: f.nodes[0].id, Addr: f.nodes[0].addr})
	viewB := registryOf(t, time.Now(), membership.Node{ID: f.nodes[1].id, Addr: f.nodes[1].addr})
	gwA, _ := f.gateway(t, viewA)
	locB := placingLocator(t, &staleReadCoord{Coordinator: f.co, misses: map[string]int{"room": 1}}, viewB)
	gwB := httptest.NewServer(gateway.NewServer(gateway.DevAuthenticator{Header: authHeader}, locB))
	t.Cleanup(gwB.Close)

	a := dial(ctx, t, gwA, "user-a")
	defer func() { _ = a.Close(websocket.StatusNormalClosure, "") }()
	sendJoin(ctx, t, a, "room", 0, "na")
	mustJoined(ctx, t, a)

	b := dial(ctx, t, gwB, "user-b")
	defer func() { _ = b.Close(websocket.StatusNormalClosure, "") }()
	sendJoin(ctx, t, b, "room", 0, "nb")
	mustJoined(ctx, t, b)

	if got := f.owner(t, "room"); got != f.nodes[0].id {
		t.Fatalf("room owned by %q, want the first claimant %q", got, f.nodes[0].id)
	}
	// The race really happened: B's gateway did ask its own node, which lost.
	if got := f.co.claimants("room"); !slices.Equal(got, []string{f.nodes[0].id, f.nodes[1].id}) {
		t.Fatalf("claimants = %v, want both nodes (the loser was asked and lost)", got)
	}

	sendCommit(ctx, t, a, "room", 1, "from-a")
	awaitEvent(ctx, t, a, 1)
	if ev := awaitEvent(ctx, t, b, 1); ev.GetOriginClientSeq() != 1 {
		t.Fatalf("B saw %v, want A's commit", ev)
	}
}

// Many clients on two gateways that share a fleet view join the same never-seen room at once. They
// all get Joined, ONLY the placed node is ever asked to claim (the same view gives every gateway the
// same answer, so there is no race to lose), and a write reaches every one of them.
func TestConcurrentJoinsThroughTwoGatewaysConvergeOnOneOwner(t *testing.T) {
	ctx := testCtx(t)
	f := newFleet(t, coord.NewMemory(), 3)
	gws := []*httptest.Server{}
	for range 2 {
		gw, _ := f.gateway(t, nil)
		gws = append(gws, gw)
	}

	const clients = 8
	conns := make([]*websocket.Conn, clients)
	for i := range conns {
		conns[i] = dial(ctx, t, gws[i%2], fmt.Sprintf("user-%d", i))
		defer func() { _ = conns[i].Close(websocket.StatusNormalClosure, "") }()
	}
	var wg sync.WaitGroup
	errs := make(chan error, clients)
	for i, ws := range conns {
		wg.Go(func() {
			sendJoinNoFatal(ctx, ws, "hour-start", fmt.Sprintf("n%d", i), errs)
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	for _, ws := range conns {
		mustJoined(ctx, t, ws)
	}

	want := f.primary(t, "hour-start")
	if got := f.co.claimants("hour-start"); !slices.Equal(got, []string{want}) {
		t.Fatalf("nodes asked to claim = %v, want only the placed node %q", got, want)
	}
	sendCommit(ctx, t, conns[0], "hour-start", 1, "go")
	for _, ws := range conns {
		awaitEvent(ctx, t, ws, 1)
	}
}

// sendJoinNoFatal is sendJoin for use off the test goroutine.
func sendJoinNoFatal(ctx context.Context, ws *websocket.Conn, room, nonce string, errs chan<- error) {
	data, err := proto.Marshal(&aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Join{Join: &aetherv1.Join{
		RoomId: room, SessionNonce: nonce,
	}}})
	if err == nil {
		err = ws.Write(ctx, websocket.MessageBinary, data)
	}
	if err != nil {
		errs <- err
	}
}

// §4.2: the gateway's clock only decides whether to ASK; the claiming node's clock decides whether
// it WINS. A gateway running 30 minutes fast sees a live room's lease as lapsed and places it — the
// placed node, on a sane clock, refuses (the lease is live), the gateway gives up within its bounded
// attempts, and the real owner keeps the room.
func TestFastGatewayClockCannotStealALiveRoom(t *testing.T) {
	ctx := testCtx(t)
	f := newFleet(t, coord.NewMemory(), 3)
	x := startNode(t, f.co, f.log, "outsider")
	if _, applied, err := x.rt.Commit(context.Background(), "room", "seed", 1, kvBody("k", "1")); err != nil || !applied {
		t.Fatalf("outsider seed commit: applied=%v err=%v", applied, err)
	}
	gw, _ := f.gateway(t, nil, gateway.WithLocatorClock(func() time.Time { return time.Now().Add(30 * time.Minute) }))

	ws := dial(ctx, t, gw, "user-1")
	defer func() { _ = ws.Close(websocket.StatusNormalClosure, "") }()
	sendJoin(ctx, t, ws, "room", 0, "n")
	if e := readFrame(ctx, t, ws).GetError(); e.GetCode() != "UNAVAILABLE" {
		t.Fatalf("Join through a fast-clock gateway = %v, want UNAVAILABLE", e)
	}
	if got := f.owner(t, "room"); got != "outsider" {
		t.Fatalf("room owned by %q, want the real owner (outsider) to keep it", got)
	}
	placed := f.primary(t, "room")
	if n := f.co.claimCount("room", placed); n < 2 || n > 3 {
		t.Fatalf("placed node asked to claim %d times, want a re-resolve (>=2) and a bound (<=3)", n)
	}
}

// KNOWN LIMIT (07-design-placement §4.2): W15 holds only while the deciding clock is sane. On a
// co-located node (gateway and runtime in one process sharing one clock, as aether-node runs them)
// the trigger's clock IS the deciding clock. A node 15s fast sees a live 10s lease as expired, and
// sees only its own registration as live, so it places the room on itself and takes it over.
//
// What still holds, and is asserted here: the old owner cannot write again (its next commit is
// refused, so the room never has two owners writing), and no committed event is lost. The cost is
// one needless takeover. The fix belongs in coord: take a lease over only once it has been expired
// for longer than the maximum clock skew on the claimant's clock. When that lands this test must
// flip: the sane owner keeps the room.
func TestKnownLimitCoLocatedFastNodeTakesALiveRoom(t *testing.T) {
	ctx := testCtx(t)
	co := newRecordingCoord(coord.NewMemory())
	log := logstore.NewMemory()
	reg := membership.NewMemory()
	fast := func() time.Time { return time.Now().Add(15 * time.Second) }

	sane := startNode(t, co, log, "sane")
	fastNode := startNode(t, co, log, "fast", roomruntime.WithClock(fast))
	// Each node heartbeats on its own clock, with a 6s registration TTL.
	if _, err := reg.Register(ctx, membership.Node{ID: sane.id, Addr: sane.addr}, time.Now(), 6*time.Second); err != nil {
		t.Fatal(err)
	}
	if _, err := reg.Register(ctx, membership.Node{ID: fastNode.id, Addr: fastNode.addr}, fast(), 6*time.Second); err != nil {
		t.Fatal(err)
	}
	// The sane node owns the room, live: a 10s lease claimed just now.
	if _, applied, err := sane.rt.Commit(context.Background(), "room", "seed", 1, kvBody("k", "1")); err != nil || !applied {
		t.Fatalf("seed: applied=%v err=%v", applied, err)
	}

	// The fast node's own gateway, on the node's clock.
	loc := gateway.NewOwnerLocator(co, gateway.WithLocatorClock(fast), gateway.WithPlacement(reg, time.Second))
	if err := loc.RefreshView(ctx); err != nil {
		t.Fatal(err)
	}
	gw := httptest.NewServer(gateway.NewServer(gateway.DevAuthenticator{Header: authHeader}, loc))
	t.Cleanup(gw.Close)
	ws := dial(ctx, t, gw, "user-1")
	defer func() { _ = ws.Close(websocket.StatusNormalClosure, "") }()
	sendJoin(ctx, t, ws, "room", 0, "n")
	if j := mustJoined(ctx, t, ws); j.GetCurrentSeq() != 1 {
		t.Fatalf("Joined at %d, want 1: the takeover must not lose the seed commit", j.GetCurrentSeq())
	}

	l, ok, err := co.Coordinator.Current(context.Background(), "room", time.Now())
	if err != nil || !ok || l.Owner != fastNode.id {
		t.Fatalf("lease after the Join: owner %q live %v err %v; this test pins the known limit (the fast node takes the room) — if a takeover skew margin has landed, flip it", l.Owner, ok, err)
	}
	// The guards that matter still hold: the deposed owner cannot write again.
	if _, _, err := sane.rt.Commit(context.Background(), "room", "seed", 2, kvBody("k", "2")); !errors.Is(err, roomruntime.ErrNotOwner) {
		t.Fatalf("the deposed sane owner's commit = %v, want ErrNotOwner (two owners writing)", err)
	}
	if head, err := log.Head(context.Background(), "room"); err != nil || head != 1 {
		t.Fatalf("log head %d (%v) after the takeover, want 1", head, err)
	}
}
