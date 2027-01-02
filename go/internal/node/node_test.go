package node

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"connectrpc.com/connect"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/gen/aether/v1/aetherv1connect"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/coord/coordtest"
	"github.com/SamarthParnami/aether/go/internal/membership"
)

// eventLog is a cross-component, ordered record of what the backends saw during a drain.
type eventLog struct {
	mu     sync.Mutex
	events []string
}

func (l *eventLog) add(e string) {
	l.mu.Lock()
	l.events = append(l.events, e)
	l.mu.Unlock()
}

func (l *eventLog) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.events)
}

// index returns the position of the first event with the given prefix, or -1.
func (l *eventLog) index(prefix string) int {
	for i, e := range l.snapshot() {
		if strings.HasPrefix(e, prefix) {
			return i
		}
	}
	return -1
}

// lastIndex returns the position of the last event with the given prefix, or -1.
func (l *eventLog) lastIndex(prefix string) int {
	ev := l.snapshot()
	for i := len(ev) - 1; i >= 0; i-- {
		if strings.HasPrefix(ev[i], prefix) {
			return i
		}
	}
	return -1
}

type recordingRegistry struct {
	membership.Registry
	log *eventLog
}

func (r recordingRegistry) Register(ctx context.Context, n membership.Node, now time.Time, ttl time.Duration) (uint64, error) {
	r.log.add("register " + n.ID)
	return r.Registry.Register(ctx, n, now, ttl)
}

func (r recordingRegistry) Heartbeat(ctx context.Context, id string, epoch uint64, now time.Time, ttl time.Duration) error {
	r.log.add("heartbeat " + id)
	return r.Registry.Heartbeat(ctx, id, epoch, now, ttl)
}

func (r recordingRegistry) Deregister(ctx context.Context, id string, epoch uint64, now time.Time) error {
	r.log.add("deregister " + id)
	return r.Registry.Deregister(ctx, id, epoch, now)
}

type recordingCoord struct {
	coord.Coordinator
	log *eventLog
}

func (c recordingCoord) Release(ctx context.Context, room, owner string) error {
	err := c.Coordinator.Release(ctx, room, owner)
	if err != nil {
		c.log.add("release-failed " + room)
	} else {
		c.log.add("release " + room)
	}
	return err
}

// The smoke test: a dev node on random ports serves a real WebSocket client end to end — join,
// commit, the event back (fan-out is the ack) — and a Drain disconnects the client, releases the
// lease, deregisters the node, and does it in the documented order as seen by the backends.
func TestSmokeJoinCommitDrain(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	events := &eventLog{}
	b := MemoryBackends()
	leases := b.Coord
	registry := b.Members
	b.Coord = recordingCoord{Coordinator: b.Coord, log: events}
	b.Members = recordingRegistry{Registry: b.Members, log: events}

	cfg := testConfig(t, "node-1", map[string]string{"AETHER_VIEW_REFRESH": "150ms"})
	n := startNode(t, cfg, WithBackends(b))

	if got := httpStatus(t, "http://"+n.HTTPAddr().String()+PathHealthz); got != http.StatusOK {
		t.Fatalf("/healthz = %d", got)
	}
	if got := httpStatus(t, "http://"+n.HTTPAddr().String()+PathReadyz); got != http.StatusOK {
		t.Fatalf("/readyz = %d before drain", got)
	}
	if got := httpStatus(t, "http://"+n.AdminAddr().String()+"/debug/pprof/"); got != http.StatusOK {
		t.Fatalf("admin /debug/pprof/ = %d", got)
	}

	c := dialNode(ctx, t, n, "alice")
	c.join(ctx, "room-1", "nonce-1", 0)
	joined := c.mustRecv(ctx).GetJoined()
	if joined == nil || joined.GetRoomId() != "room-1" || joined.GetCurrentSeq() != 0 || joined.GetClientId() == "" {
		t.Fatalf("first frame = %v, want Joined for an empty room", joined)
	}
	c.commit(ctx, "room-1", 1, "slide", "7")
	ev := c.mustRecv(ctx).GetEvent()
	if ev == nil || ev.GetRoomSeq() != 1 || ev.GetOriginClientSeq() != 1 || ev.GetOriginClientId() != joined.GetClientId() {
		t.Fatalf("echo = %v, want room_seq 1 acked to this client (client_seq 1)", ev)
	}

	lease, held, err := leases.Current(ctx, "room-1", time.Now())
	if err != nil || !held || lease.Owner != n.ID() || lease.Addr != n.AdvertisedRPC() {
		t.Fatalf("lease = %+v held=%v err=%v, want owned by node-1 at %s", lease, held, err, n.AdvertisedRPC())
	}
	if view, _ := registry.View(ctx, time.Now()); view.Len() != 1 {
		t.Fatalf("membership view has %d nodes, want this node", view.Len())
	}

	// The relay's Subscribe + SubscribeEphemeral, over h2c loopback. The echo proves the event stream
	// is up; the ephemeral one is started concurrently and may land a moment later.
	eventually(t, 5*time.Second, "both relay streams to be open", func() bool {
		return scrape(t, n)["aether_rpc_streams_active"] == 2
	})
	m := scrape(t, n)
	for name, want := range map[string]float64{
		"aether_commits_total": 1, "aether_rooms_owned": 1, "aether_ws_connections": 1, "aether_ready": 1,
		`aether_rpc_handled_total{procedure="/aether.v1.RoomService/GetSnapshot",code="ok"}`: 1,
		`aether_rpc_handled_total{procedure="/aether.v1.RoomService/Commit",code="ok"}`:      1,
	} {
		if m[name] != want {
			t.Errorf("metric %s = %v, want %v", name, m[name], want)
		}
	}
	for _, name := range []string{"go_goroutines", "go_memstats_heap_alloc_bytes", "process_open_fds"} {
		if m[name] <= 0 {
			t.Errorf("metric %s = %v, want > 0", name, m[name])
		}
	}

	// The client notices the disconnect on its own goroutine; record it in the same event log.
	clientClosed := make(chan struct{})
	go func() {
		defer close(clientClosed)
		for {
			if _, err := c.recv(ctx); err != nil {
				events.add("client-closed")
				return
			}
		}
	}()

	drained := make(chan error, 1)
	go func() {
		dctx, dcancel := context.WithTimeout(context.Background(), cfg.DrainTimeout)
		defer dcancel()
		drained <- n.Drain(dctx)
	}()
	// readyz flips before the view wait ends (the wait is 4×150ms here: Config.viewWait).
	eventually(t, 2*time.Second, "/readyz to report draining", func() bool {
		return httpStatus(t, "http://"+n.HTTPAddr().String()+PathReadyz) == http.StatusServiceUnavailable
	})
	if err := <-drained; err != nil {
		t.Fatalf("Drain: %v", err)
	}
	select {
	case <-clientClosed:
	case <-ctx.Done():
		t.Fatal("client was never disconnected by the drain")
	}

	if _, held, err := leases.Current(ctx, "room-1", time.Now()); err != nil || held {
		t.Fatalf("after drain: lease held=%v err=%v, want released", held, err)
	}
	if view, _ := registry.View(ctx, time.Now()); view.Len() != 0 {
		t.Fatalf("after drain: membership view has %d nodes, want none", view.Len())
	}

	// The order as the backends saw it.
	dereg := events.index("deregister node-1")
	if dereg < 0 {
		t.Fatalf("no deregister recorded: %v", events.snapshot())
	}
	if hb := events.lastIndex("heartbeat node-1"); hb > dereg {
		t.Fatalf("a heartbeat landed after Deregister (would revive the node): %v", events.snapshot())
	}
	closed, released := events.index("client-closed"), events.index("release room-1")
	if closed < dereg || released < closed {
		t.Fatalf("backend order = %v, want deregister < client-closed < release", events.snapshot())
	}

	// Everything is down afterwards; a second Drain is a no-op returning the same result.
	if got := httpStatus(t, "http://"+n.HTTPAddr().String()+PathHealthz); got != 0 {
		t.Fatalf("/healthz after drain = %d, want the listener closed", got)
	}
	if err := n.Drain(context.Background()); err != nil {
		t.Fatalf("second Drain: %v", err)
	}
}

// Once the drain has refused new connections, a WebSocket handshake gets 503 — the client's backoff
// takes it to another node.
func TestDrainRefusesNewWebSockets(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cfg := testConfig(t, "node-1", map[string]string{
		// A long spread with one held socket keeps the node in close-clients long enough to dial it.
		"AETHER_DRAIN_CLOSE_SPREAD": "1s", "AETHER_VIEW_REFRESH": "10ms",
	})
	n := startNode(t, cfg)
	// Two held sockets: the drain closes the first, then waits a full spread before the second.
	dialNode(ctx, t, n, "alice")
	dialNode(ctx, t, n, "bob")

	drained := make(chan error, 1)
	go func() { drained <- n.Drain(context.Background()) }()
	eventually(t, 2*time.Second, "the drain to refuse handshakes", func() bool {
		_, err := dialWS(ctx, n, "carol")
		return err != nil && strings.Contains(err.Error(), "503")
	})
	if m := scrape(t, n); m["aether_ws_rejected_draining_total"] < 1 || m["aether_draining"] != 1 {
		t.Fatalf("rejections not counted: %v / draining %v", m["aether_ws_rejected_draining_total"], m["aether_draining"])
	}
	// Wait the drain out: a drain still running when the test ends logs into a finished test.
	select {
	case err := <-drained:
		if err != nil {
			t.Fatalf("drain: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("the drain did not finish")
	}
}

// Run drains with a FRESH context: the signal context is already cancelled when a signal arrives,
// and coordtest.Faulty (like any durable store) refuses a dead context — so a lease that is released
// here proves the drain did not inherit the signal's cancellation (PR #51's trap).
func TestRunDrainsOnSignalWithAFreshContext(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	b := MemoryBackends()
	faulty := coordtest.New(b.Coord)
	b.Coord = faulty
	n := startNode(t, testConfig(t, "node-1", nil), WithBackends(b))

	c := dialNode(ctx, t, n, "alice")
	c.join(ctx, "room-1", "n", 0)
	c.mustRecv(ctx) // Joined: room-1 is now owned here

	sigs := make(chan os.Signal, 2)
	sigs <- syscall.SIGTERM
	if code := Run(n, sigs); code != 0 {
		t.Fatalf("Run exit code = %d, want 0", code)
	}
	if _, held, err := faulty.Current(ctx, "room-1", time.Now()); err != nil || held {
		t.Fatalf("lease after SIGTERM drain: held=%v err=%v, want released", held, err)
	}
}

// A lease that cannot be released makes the drain fail and the process exit non-zero, so a rollout
// that stranded rooms is visible rather than reported clean.
func TestRunExitsNonZeroWhenLeasesCannotBeReleased(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	b := MemoryBackends()
	faulty := coordtest.New(b.Coord)
	b.Coord = faulty
	n := startNode(t, testConfig(t, "node-1", nil), WithBackends(b))
	c := dialNode(ctx, t, n, "alice")
	c.join(ctx, "room-1", "n", 0)
	c.mustRecv(ctx)

	faulty.FailRelease(errors.New("throttled"))
	sigs := make(chan os.Signal, 1)
	sigs <- syscall.SIGTERM
	if code := Run(n, sigs); code != 1 {
		t.Fatalf("Run exit code = %d, want 1 when a release fails", code)
	}
	if got := n.m.releaseErrors.Load(); got != 1 {
		t.Fatalf("aether_lease_release_errors_total = %d, want 1", got)
	}
}

// A second signal during the drain exits at once with a non-zero code — the operator insisting.
func TestRunSecondSignalExitsImmediately(t *testing.T) {
	cfg := testConfig(t, "node-1", map[string]string{"AETHER_VIEW_REFRESH": "1h", "AETHER_DRAIN_TIMEOUT": "4h"})
	n := startNode(t, cfg)
	sigs := make(chan os.Signal, 2)
	sigs <- syscall.SIGTERM
	go func() { time.Sleep(100 * time.Millisecond); sigs <- syscall.SIGINT }()
	start := time.Now()
	if code := Run(n, sigs); code != 1 {
		t.Fatalf("exit code = %d, want 1", code)
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Fatalf("second signal took %v to exit", took)
	}
	// Run returns without waiting for the drain it started (a real process exits right after), but it
	// cancels the drain's context, so the drain winds down instead of sleeping out its 4h budget.
	// Drain is once-only: this call waits for the first one to return.
	wound := make(chan struct{})
	go func() { _ = n.Drain(context.Background()); close(wound) }()
	select {
	case <-wound:
	case <-time.After(5 * time.Second):
		t.Fatal("the drain abandoned by the second signal is still running 5s after Run returned")
	}
}

// Running out of AETHER_DRAIN_TIMEOUT exits non-zero — and still releases the leases, because the
// tail of the budget is reserved for it.
func TestRunDrainTimeoutExitsNonZeroButReleases(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	b := MemoryBackends()
	// 4s: the reserve is a quarter (1s) and the release keeps at least half of it, enough headroom
	// for a loaded -race run; the 1h view wait guarantees the early phase overruns.
	cfg := testConfig(t, "node-1", map[string]string{"AETHER_VIEW_REFRESH": "1h", "AETHER_DRAIN_TIMEOUT": "4s"})
	n := startNode(t, cfg, WithBackends(b))
	c := dialNode(ctx, t, n, "alice")
	c.join(ctx, "room-1", "n", 0)
	c.mustRecv(ctx)

	sigs := make(chan os.Signal, 1)
	sigs <- syscall.SIGTERM
	if code := Run(n, sigs); code != 1 {
		t.Fatalf("exit code = %d, want 1 on drain timeout", code)
	}
	if _, held, err := b.Coord.Current(ctx, "room-1", time.Now()); err != nil || held {
		t.Fatalf("lease after timed-out drain: held=%v err=%v, want released anyway", held, err)
	}
}

// Two nodes sharing a store form a cluster: a client on node-2 reaches the room node-1 owns over the
// h2c owner RPC (the room is one whose rendezvous primary is node-1, so placement puts it there from
// either gateway). Draining node-1 mid-class hands the room over — node-2's relay goes FROZEN, the
// room re-homes onto node-2, the next commit continues the sequence with no gap and no duplicate,
// and the relay is LIVE again. The client never re-joins.
func TestClusterDrainHandsTheRoomOver(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	b := MemoryBackends()
	n1 := startNode(t, testConfig(t, "node-1", nil), WithBackends(b))
	n2 := startNode(t, testConfig(t, "node-2", nil), WithBackends(b))
	class := roomWithPrimary(t, b.Members, n1.ID(), "class")

	teacher := dialNode(ctx, t, n1, "teacher")
	teacher.join(ctx, class, "t", 0)
	teacher.mustRecv(ctx) // Joined — class is placed on its primary, node-1

	student := dialNode(ctx, t, n2, "student")
	student.join(ctx, class, "s", 0)
	if j := student.mustRecv(ctx).GetJoined(); j == nil {
		t.Fatal("student did not join through node-2")
	}
	if l, ok, _ := b.Coord.Current(ctx, class, time.Now()); !ok || l.Owner != n1.ID() {
		t.Fatalf("class owner = %+v, want node-1 (%s)", l, n1.ID())
	}

	student.commit(ctx, class, 1, "hand", "up")
	var seqs []uint64
	if ev := student.mustRecv(ctx).GetEvent(); ev == nil || ev.GetRoomSeq() != 1 {
		t.Fatalf("student echo = %v, want room_seq 1 via node-2 → node-1", ev)
	} else {
		seqs = append(seqs, ev.GetRoomSeq())
	}

	dctx, dcancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer dcancel()
	if err := n1.Drain(dctx); err != nil {
		t.Fatalf("drain node-1: %v", err)
	}

	// The student behaves like the SDK (packages/client room.ts): an un-acked commit is re-driven by a
	// retry timer that fires whether the room is FROZEN or LIVE, and an UNAVAILABLE Nack just leaves it
	// to that timer. Gating the resend on LIVE would deadlock in a quiet room: after a re-home the
	// relay reports LIVE only once an event flows past its cursor (a Connect server stream returns
	// from Subscribe at the owner's first send), and here that event is this very commit. An earlier
	// version of this test did gate on LIVE and hung whenever the relay skipped the spurious LIVE a
	// refusing owner can produce — 2 runs in 20 under -race.
	frames := student.pump(ctx)
	student.commit(ctx, class, 2, "hand", "down")
	retry := time.NewTicker(250 * time.Millisecond)
	defer retry.Stop()
	var statuses []aetherv1.RoomStatus_Status
	for acked := false; !acked; {
		select {
		case <-ctx.Done():
			t.Fatalf("commit 2 never acked after the drain; statuses %v, seqs %v", statuses, seqs)
		case <-retry.C:
			student.commit(ctx, class, 2, "hand", "down") // same client_seq: dedup makes it idempotent
		case m, ok := <-frames:
			if !ok {
				t.Fatal("the student's socket on node-2 ended during node-1's drain")
			}
			switch {
			case m.GetEvent() != nil:
				seqs = append(seqs, m.GetEvent().GetRoomSeq())
				acked = m.GetEvent().GetOriginClientSeq() == 2
			case m.GetNack() != nil:
				if m.GetNack().GetReason() != aetherv1.NackReason_NACK_REASON_UNAVAILABLE {
					t.Fatalf("commit after re-home rejected: %v", m.GetNack())
				}
			case m.GetRoomStatus() != nil:
				statuses = append(statuses, m.GetRoomStatus().GetStatus())
			}
		}
	}
	// The relay must report the outage, and be LIVE again by the time the next event reaches the
	// client (LIVE is queued ahead of the first event of a fresh subscription).
	if len(statuses) == 0 || statuses[0] != aetherv1.RoomStatus_STATUS_FROZEN {
		t.Fatalf("room statuses after the drain = %v, want FROZEN first", statuses)
	}
	if statuses[len(statuses)-1] != aetherv1.RoomStatus_STATUS_LIVE {
		t.Fatalf("room statuses after the drain = %v, want LIVE before room_seq 2", statuses)
	}
	if l, ok, _ := b.Coord.Current(ctx, class, time.Now()); !ok || l.Owner != n2.ID() {
		t.Fatalf("after drain the class is owned by %+v, want node-2 (%s)", l, n2.ID())
	}
	if !slices.Equal(seqs, []uint64{1, 2}) {
		t.Fatalf("student saw room_seqs %v, want exactly [1 2]", seqs)
	}
	for { // frames delivered before the close may still be buffered; the socket must end
		if _, err := teacher.recv(ctx); err != nil {
			if ctx.Err() != nil {
				t.Fatal("teacher's socket on the drained node is still open")
			}
			break
		}
	}
	// The teacher reconnects (to the survivor) and resumes from its cursor without a reload.
	teacher2 := dialNode(ctx, t, n2, "teacher")
	teacher2.join(ctx, class, "t", 1)
	if j := teacher2.mustRecv(ctx).GetJoined(); j == nil || j.GetSnapshot() != nil {
		t.Fatalf("resume Joined = %v, want a cursor resume (no snapshot)", j)
	}
	if ev := teacher2.mustRecv(ctx).GetEvent(); ev == nil || ev.GetRoomSeq() != 2 {
		t.Fatalf("resumed teacher got %v, want the missed room_seq 2", ev)
	}
}

// Once stopRPC begins, a new RPC is refused UNAVAILABLE even on an HTTP/2 connection that is already
// open — Shutdown alone would let it through, and a gateway re-subscribing to a draining owner would
// get a stream that opens and ends at once instead of a clean refusal.
func TestStoppingRPCRefusesNewCallsOnOpenConnections(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	n := startNode(t, testConfig(t, "node-1", nil))
	client := aetherv1connect.NewRoomServiceClient(newOwnerHTTPClient(time.Second),
		"http://"+n.AdvertisedRPC())

	if _, err := client.GetSnapshot(ctx, connect.NewRequest(&aetherv1.GetSnapshotRequest{RoomId: "r"})); err != nil {
		t.Fatalf("GetSnapshot over h2c before stopping: %v", err)
	}
	n.rpcStopping.Store(true) // the first thing stopRPC does; the listener and connection stay up
	_, err := client.GetSnapshot(ctx, connect.NewRequest(&aetherv1.GetSnapshotRequest{RoomId: "r"}))
	if connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatalf("GetSnapshot while stopping: %v (code %v), want UNAVAILABLE", err, connect.CodeOf(err))
	}
}

// /metrics names the node and its load, so it is not on the client listener the load balancer
// exposes: it has a listener of its own, and the loopback admin listener serves it too.
func TestMetricsAreNotOnTheClientListener(t *testing.T) {
	n := startNode(t, testConfig(t, "node-1", nil))
	if code := httpStatus(t, "http://"+n.HTTPAddr().String()+PathMetrics); code != http.StatusNotFound {
		t.Fatalf("client listener %s = %d, want 404", PathMetrics, code)
	}
	for name, addr := range map[string]string{"metrics": n.MetricsAddr().String(), "admin": n.AdminAddr().String()} {
		if code := httpStatus(t, "http://"+addr+PathMetrics); code != http.StatusOK {
			t.Errorf("%s listener %s = %d, want 200", name, PathMetrics, code)
		}
	}
	off := startNode(t, testConfig(t, "node-2", map[string]string{"AETHER_METRICS_ADDR": "off"}))
	if off.MetricsAddr() != nil {
		t.Fatalf("AETHER_METRICS_ADDR=off still bound %v", off.MetricsAddr())
	}
}

// An ephemeral never places a room (07-design-placement §3.3): a Broadcast to a room whose lease
// has lapsed is dropped, and the room stays unowned until a Join, the relay or a Commit places it.
func TestBroadcastNeverPlacesARoom(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	b := MemoryBackends()
	// A 300ms lease (the dev floor). The relay's stream keeps the room renewed while the renewal loop
	// runs, so the loop is stopped to let the lease lapse under a joined client — the state this test
	// is about (a coord brownout reaches it the same way).
	n := startNode(t, testConfig(t, "node-1", map[string]string{"AETHER_LEASE_TTL": "300ms"}), WithBackends(b))
	c := dialNode(ctx, t, n, "alice")
	c.join(ctx, "room-1", "n", 0)
	joined := c.mustRecv(ctx).GetJoined()
	if joined == nil {
		t.Fatal("no Joined")
	}
	n.rt.Stop()
	eventually(t, 5*time.Second, "the lease to lapse", func() bool {
		_, held, err := b.Coord.Current(ctx, "room-1", time.Now())
		return err == nil && !held
	})
	won := n.m.claimsWon.Load()
	for range 5 {
		c.send(ctx, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Broadcast{Broadcast: &aetherv1.Broadcast{
			RoomId: "room-1",
			Body:   &aetherv1.EphemeralBody{Kind: &aetherv1.EphemeralBody_KvSet{KvSet: &aetherv1.KeyValueSet{Key: "k"}}},
		}}})
	}
	time.Sleep(300 * time.Millisecond) // the ops worker serves frames in order; give it time to try
	if _, held, _ := b.Coord.Current(ctx, "room-1", time.Now()); held || n.m.claimsWon.Load() != won {
		t.Fatalf("a Broadcast placed the room: held=%v, claims won %d → %d", held, won, n.m.claimsWon.Load())
	}
	// A Commit does place it. Its ack proves it: the owner appends only under a lease it holds.
	// Polling for the lease instead watched a 300ms window, which a loaded machine can miss.
	c.commit(ctx, "room-1", 1, "k", "v")
	for {
		m := c.mustRecv(ctx)
		if m.GetNack().GetReason() == aetherv1.NackReason_NACK_REASON_UNAVAILABLE {
			c.commit(ctx, "room-1", 1, "k", "v") // the lease ran out under it: send it again, as the SDK does
			continue
		}
		if ev := m.GetEvent(); ev.GetOriginClientSeq() == 1 && ev.GetOriginClientId() == joined.GetClientId() {
			break
		}
	}
	if n.m.claimsWon.Load() == won {
		t.Fatalf("the commit was acked but no claim was won (claims won %d)", won)
	}
}

// wedgedRegistry stalls membership calls the way a wedged store client can: ignoring their context.
type wedgedRegistry struct {
	membership.Registry
	wedgeBeats atomic.Bool   // Heartbeat blocks until release
	deregDelay time.Duration // Deregister takes this long
	inFlight   atomic.Int32
	release    chan struct{}

	deregOnce    sync.Once
	deregStarted chan struct{} // closed when the first Deregister arrives
	onDeregister func()        // if set, called as the first Deregister arrives
}

func (w *wedgedRegistry) Heartbeat(ctx context.Context, id string, epoch uint64, now time.Time, ttl time.Duration) error {
	if w.wedgeBeats.Load() {
		w.inFlight.Add(1)
		<-w.release
	}
	return w.Registry.Heartbeat(context.WithoutCancel(ctx), id, epoch, now, ttl)
}

func (w *wedgedRegistry) Deregister(ctx context.Context, id string, epoch uint64, now time.Time) error {
	w.deregOnce.Do(func() {
		if w.onDeregister != nil {
			w.onDeregister()
		}
		close(w.deregStarted)
	})
	select {
	case <-time.After(w.deregDelay):
	case <-w.release:
	}
	return w.Registry.Deregister(context.WithoutCancel(ctx), id, epoch, now)
}

func newWedgedRegistry(t *testing.T, b *Backends) *wedgedRegistry {
	w := &wedgedRegistry{Registry: b.Members, release: make(chan struct{}), deregStarted: make(chan struct{})}
	t.Cleanup(func() { close(w.release) })
	b.Members = w
	return w
}

// S1 (W21): a Heartbeat that never returns must not wedge the drain. It used to stop the heartbeat
// first and wait for the call with no bound: no Deregister, /readyz still 200, the lease still held,
// and Close hung too.
func TestDrainSurvivesAWedgedHeartbeat(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	b := MemoryBackends()
	reg := newWedgedRegistry(t, &b)
	// A 10s budget, so the wedged call is abandoned by the drain's own 2s store bound and the lease
	// release keeps a 2.5s reserve. It used to run on a 2s budget, which left the release 250ms; at
	// load 130 on 8 cores that was once too little and the lease stayed held.
	n := startNode(t, testConfig(t, "node-1", map[string]string{"AETHER_DRAIN_TIMEOUT": "10s"}), WithBackends(b))
	c := dialNode(ctx, t, n, "alice")
	c.join(ctx, "room-1", "n", 0)
	c.mustRecv(ctx)
	reg.wedgeBeats.Store(true)
	eventually(t, 5*time.Second, "a heartbeat wedged in flight", func() bool { return reg.inFlight.Load() > 0 })

	// The wedged Heartbeat never returns until the test ends, so a drain that waited for it would
	// never return either: the pass condition is that the drain returns at all, and what it did.
	drained := make(chan error, 1)
	go func() { drained <- n.Drain(context.Background()) }()
	var err error
	select {
	case err = <-drained:
	case <-ctx.Done():
		t.Fatal("the drain never returned: it waited on the wedged heartbeat")
	}
	if !errors.Is(err, errHeartbeatStuck) && !strings.Contains(fmt.Sprint(err), stepStopHeartbeat) {
		t.Fatalf("drain err = %v, want the abandoned heartbeat reported", err)
	}
	if n.m.ready.Load() {
		t.Fatal("/readyz still 200 after the drain")
	}
	if _, held, err := b.Coord.Current(ctx, "room-1", time.Now()); err != nil || held {
		t.Fatalf("lease after the drain: held=%v err=%v, want released", held, err)
	}
	closed := make(chan struct{})
	go func() { n.Close(); close(closed) }()
	select {
	case <-closed:
	case <-ctx.Done():
		t.Fatal("Close hung behind the wedged heartbeat")
	}
}

// S2 (W21): a slow Deregister must neither keep /readyz at 200 (the load balancer would keep sending
// clients) nor eat the close spread (a drained node's clients would reconnect as a burst).
//
// Both are asserted on events, not on the wall clock: readiness as the node holds it at the moment
// the Deregister reaches the store, and, for each socket the drain closes, whether it waited its
// full gap. A machine at load 130 on 8 cores once stretched a goroutine's start to 196ms, which a
// "within 100ms" bound would read as a failure; neither check here depends on how fast anything ran.
func TestSlowDeregisterDelaysNeitherReadyzNorTheCloseSpread(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	b := MemoryBackends()
	reg := newWedgedRegistry(t, &b)
	reg.deregDelay = 15 * time.Second // far past the 2s bound and the 7.5s early-phase deadline
	var (
		closesMu sync.Mutex
		paced    []bool
	)
	n := startNode(t, testConfig(t, "node-1", map[string]string{
		"AETHER_DRAIN_TIMEOUT": "10s", "AETHER_DRAIN_CLOSE_SPREAD": "1s",
	}), WithBackends(b), withDrainCloseObserver(func(p bool) {
		closesMu.Lock()
		paced = append(paced, p)
		closesMu.Unlock()
	}))
	readyAtDeregister := make(chan bool, 1)
	reg.onDeregister = func() { readyAtDeregister <- n.m.ready.Load() }

	const clients = 5
	closed := make(chan struct{}, clients)
	for i := range clients {
		c := dialNode(ctx, t, n, fmt.Sprintf("p%d", i))
		c.join(ctx, "room-1", "n", 0)
		c.mustRecv(ctx)
		go func() {
			for {
				if _, _, err := c.ws.Read(ctx); err != nil {
					closed <- struct{}{}
					return
				}
			}
		}()
	}

	sigs := make(chan os.Signal, 1)
	exited := make(chan int, 1)
	sigs <- syscall.SIGTERM
	go func() { exited <- Run(n, sigs) }()
	// On a failure below, let the drain finish before the test does: it logs into the test.
	t.Cleanup(func() {
		select {
		case code := <-exited:
			exited <- code
		case <-time.After(15 * time.Second):
		}
	})

	// Readiness as it stood when the Deregister reached the store: a drain that flipped /readyz
	// after the store call would still report ready here.
	select {
	case ready := <-readyAtDeregister:
		if ready {
			t.Fatal("/readyz was still 200 when the Deregister reached the store: readiness waited on it")
		}
	case <-ctx.Done():
		t.Fatal("the drain never called Deregister")
	}

	for range clients {
		select {
		case <-closed:
		case <-ctx.Done():
			t.Fatal("not every client was closed")
		}
	}
	select {
	case code := <-exited:
		exited <- code
		// The abandoned Deregister is a failed step, so the exit is 1; what matters is that it was
		// the only one.
		if code != 1 {
			t.Fatalf("exit code = %d, want 1 (the abandoned Deregister)", code)
		}
	case <-ctx.Done():
		t.Fatal("Run never returned")
	}
	closesMu.Lock()
	defer closesMu.Unlock()
	if len(paced) != clients {
		t.Fatalf("the drain closed %d sockets, want %d", len(paced), clients)
	}
	for i, p := range paced {
		if !p {
			t.Fatalf("close %d of %d was hurried: the slow Deregister ate the close spread (paced: %v)", i+1, clients, paced)
		}
	}
	if got := n.m.wsDrainHurried.Load(); got != 0 {
		t.Fatalf("aether_ws_drain_hurried_total = %d, want 0", got)
	}
}

// lostReplyRegistry lands every Register in the store but, while lose is set, reports it failed —
// the reply of a timed-out call whose write still went through.
type lostReplyRegistry struct {
	membership.Registry
	lose atomic.Bool
}

func (r *lostReplyRegistry) Register(ctx context.Context, n membership.Node, now time.Time, ttl time.Duration) (uint64, error) {
	epoch, err := r.Registry.Register(ctx, n, now, ttl)
	if err == nil && r.lose.Load() {
		return 0, context.DeadlineExceeded
	}
	return epoch, err
}

// roomWithPrimary returns the first room named prefix-0, prefix-1, ... whose rendezvous primary in
// reg's current fleet view is the node id: membership placement puts such a room there from every
// gateway that sees the same fleet.
func roomWithPrimary(t *testing.T, reg membership.Registry, id, prefix string) string {
	t.Helper()
	v, err := reg.View(context.Background(), time.Now())
	if err != nil {
		t.Fatalf("fleet view: %v", err)
	}
	for i := range 1000 {
		room := fmt.Sprintf("%s-%d", prefix, i)
		if p, ok := v.Primary(room); ok && p.ID == id {
			return room
		}
	}
	t.Fatalf("no room among %s-0..999 has primary %s in a view of %d nodes", prefix, id, v.Len())
	return ""
}

// inViewAt reports whether node id is routable in reg's view at now.
func inViewAt(t *testing.T, reg membership.Registry, id string, now time.Time) bool {
	t.Helper()
	v, err := reg.View(context.Background(), now)
	if err != nil {
		return false
	}
	for _, n := range v.Nodes() {
		if n.ID == id {
			return true
		}
	}
	return false
}

// A Register whose write landed after the loop gave up on it leaves the node registered under an
// epoch the loop never learned, and Deregister of the old epoch is refused. The drain has then NOT
// happened; it must follow the refusal (the SupersededError names the epoch now registered at its
// own address) and drain that epoch, never Register again (deregisterOwn), or the exiting node
// stays placeable for a whole membership TTL.
func TestDrainDeregistersAnEpochItNeverLearned(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	b := MemoryBackends()
	// An hour between heartbeats: the loop does nothing between the registration and the drain.
	n := startNode(t, testConfig(t, "node-1", map[string]string{"AETHER_HEARTBEAT_INTERVAL": "1h", "AETHER_MEMBERSHIP_TTL": "3h"}), WithBackends(b))
	eventually(t, 2*time.Second, "registered", func() bool { return n.hb.currentEpoch() != 0 })
	// A second write of the same registration lands unseen, superseding the epoch the loop holds.
	if _, err := b.Members.Register(ctx, n.self, time.Now(), n.cfg.MembershipTTL); err != nil {
		t.Fatal(err)
	}
	if err := n.Drain(ctx); err != nil {
		t.Fatalf("drain: %v", err)
	}
	if inViewAt(t, b.Members, n.ID(), time.Now()) {
		t.Fatal("the drained node is still in the fleet view under the epoch it never learned")
	}
}

// The same with no epoch at all: every Register's reply was lost, so the loop holds epoch 0 while
// the store holds a live registration.
func TestDrainDeregistersARegisterWhoseReplyWasLost(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	b := MemoryBackends()
	reg := &lostReplyRegistry{Registry: b.Members}
	reg.lose.Store(true)
	b.Members = reg
	n := startNode(t, testConfig(t, "node-1", map[string]string{"AETHER_HEARTBEAT_INTERVAL": "1h", "AETHER_MEMBERSHIP_TTL": "3h"}), WithBackends(b))
	eventually(t, 2*time.Second, "the lost registration in the view", func() bool {
		return n.m.heartbeatErrors.Load() == 1 && inViewAt(t, reg, n.ID(), time.Now())
	})
	if e := n.hb.currentEpoch(); e != 0 {
		t.Fatalf("loop epoch = %d, want 0 (the reply was lost)", e)
	}
	reg.lose.Store(false) // the store answers again by the time the drain runs
	if err := n.Drain(ctx); err != nil {
		t.Fatalf("drain: %v", err)
	}
	if inViewAt(t, reg, n.ID(), time.Now()) {
		t.Fatal("the drained node is still in the fleet view under a registration whose reply was lost")
	}
}

// A drain whose Deregister is refused because ANOTHER process holds the id leaves that process's
// registration alone. The old "Register once more and Deregister" would have overwritten it and
// then drained it.
func TestDrainLeavesAnotherProcesssRegistrationAlone(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	b := MemoryBackends()
	n := startNode(t, testConfig(t, "node-1", map[string]string{"AETHER_HEARTBEAT_INTERVAL": "1h", "AETHER_MEMBERSHIP_TTL": "3h"}), WithBackends(b))
	eventually(t, 2*time.Second, "registered", func() bool { return n.hb.currentEpoch() != 0 })
	other := membership.Node{ID: n.ID(), Addr: "10.0.0.9:9090"}
	if _, err := b.Members.Register(ctx, other, time.Now(), time.Hour); err != nil {
		t.Fatal(err)
	}
	if err := n.Drain(ctx); err != nil {
		t.Fatalf("drain: %v", err)
	}
	v, err := b.Members.View(ctx, time.Now())
	if err != nil || v.Len() != 1 || v.Nodes()[0].Addr != other.Addr {
		t.Fatalf("view after the drain = %v (%v), want the other process still at %s", v.Nodes(), err, other.Addr)
	}
}

// A node that finds another process serving under its id stops serving and exits non-zero, and
// leaves that process's registration as it found it.
func TestANodeSupersededByAnotherProcessExitsNonZero(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	b := MemoryBackends()
	n := startNode(t, testConfig(t, "node-1", nil), WithBackends(b))
	eventually(t, 2*time.Second, "registered", func() bool { return n.hb.currentEpoch() != 0 })
	other := membership.Node{ID: n.ID(), Addr: "10.0.0.9:9090"}
	if _, err := b.Members.Register(ctx, other, time.Now(), time.Hour); err != nil {
		t.Fatal(err)
	}
	exited := make(chan int, 1)
	go func() { exited <- Run(n, make(chan os.Signal)) }()
	select {
	case code := <-exited:
		if code != 1 {
			t.Fatalf("exit code = %d, want 1", code)
		}
	case <-ctx.Done():
		t.Fatal("the node kept serving under an id another process holds")
	}
	v, err := b.Members.View(ctx, time.Now())
	if err != nil || v.Len() != 1 || v.Nodes()[0].Addr != other.Addr {
		t.Fatalf("view = %v (%v), want the other process untouched at %s", v.Nodes(), err, other.Addr)
	}
}

// The in-memory registry is swept by the node that made it, on the process's real clock — the
// stand-in for DynamoDB's TTL deleter on AWS time — never on the node's own lease clock, which can
// be skewed (chaos) or faked (tests). Seen from a node whose clock lags 3h, its own fresh row is
// past retention on the real clock, so the sweep deletes it and the loop registers again.
func TestTheMemoryRegistryIsSweptOnTheRealClock(t *testing.T) {
	lagging := func() time.Time { return time.Now().Add(-3 * time.Hour) }
	n := startNode(t, testConfig(t, "node-1", nil), WithClock(lagging),
		func(o *options) { o.reapEvery = 20 * time.Millisecond })
	eventually(t, 5*time.Second, "the sweep to reap the lagging row and the loop to rejoin", func() bool {
		return n.m.registrations.Load() >= 2
	})
}
