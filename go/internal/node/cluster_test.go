package node

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/fanout"
)

// This file runs whole classes against an in-process cluster of real nodes — real WebSockets, real
// h2c owner RPC, one shared log/lease/membership store standing in for DynamoDB — while nodes are
// drained and killed under the clients. The clients follow the SDK's recovery protocol
// (packages/client room.ts), and afterwards the log and every client's view are checked against the
// guarantees: no confirmed event lost, nothing applied twice, one order for everyone, and every client
// caught up on its own socket(s) without a reload (a snapshot on resume).

// pool is the load balancer in front of the gateways: the set of HTTP addresses clients may dial.
// A node leaves it the moment it is drained or killed (readyz=false / a dead target).
type pool struct {
	mu    sync.Mutex
	addrs []string
	rng   *rand.Rand
}

func newPool(seed uint64) *pool {
	return &pool{rng: rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))}
}

func (p *pool) add(n *Node) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.addrs = append(p.addrs, n.HTTPAddr().String())
}

func (p *pool) remove(n *Node) {
	p.mu.Lock()
	defer p.mu.Unlock()
	addr := n.HTTPAddr().String()
	p.addrs = slices.DeleteFunc(p.addrs, func(a string) bool { return a == addr })
}

func (p *pool) pick() (string, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.addrs) == 0 {
		return "", false
	}
	return p.addrs[p.rng.IntN(len(p.addrs))], true
}

// cluster is a set of in-process nodes sharing the durable store (log, leases, membership). Each
// node gets its OWN delivery buses, as in a deployment without Redis: a node hears only its own
// commits' wakeups, and cross-node reads ride the runtime's log poll.
type cluster struct {
	t      *testing.T
	shared Backends
	extra  map[string]string
	pool   *pool

	mu    sync.Mutex
	nodes []*Node
	next  int
}

func newCluster(t *testing.T, seed uint64, extra map[string]string) *cluster {
	return &cluster{t: t, shared: MemoryBackends(), extra: extra, pool: newPool(seed)}
}

func (c *cluster) start() *Node {
	c.t.Helper()
	c.mu.Lock()
	c.next++
	id := fmt.Sprintf("node-%d", c.next)
	c.mu.Unlock()
	b := c.shared
	b.Fanout, b.Ephemeral = fanout.NewMemory(), fanout.NewMemoryEphemeral()
	n := startNode(c.t, testConfig(c.t, id, c.extra), WithBackends(b))
	c.mu.Lock()
	c.nodes = append(c.nodes, n)
	c.mu.Unlock()
	c.pool.add(n)
	return n
}

// owner returns the live node that currently holds room's lease, if any.
func (c *cluster) owner(ctx context.Context, room string) *Node {
	l, ok, err := c.shared.Coord.Current(ctx, room, time.Now())
	if err != nil || !ok {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, n := range c.nodes {
		if n.ID() == l.Owner {
			return n
		}
	}
	return nil
}

// classClient is one session (principal + nonce) of the SDK's recovery protocol, surviving any
// number of sockets: it resumes from its cursor on every reconnect, keeps exactly one commit in
// flight, re-drives it on a timer whether the room is FROZEN or LIVE, and treats the commit's own
// event as its ack — or, for a commit that a snapshot rejoin already holds, Joined.last_client_seq
// (see settleUpTo). It records what it saw, and a trace printed if the class fails; the test judges
// it afterwards.
type classClient struct {
	name, room, nonce string
	pool              *pool
	commits           uint64        // client_seqs 1..commits
	retry             time.Duration // re-drive interval for the in-flight commit
	pace              time.Duration // pause between one ack and the next commit

	joined chan struct{} // closed on the first Joined
	start  chan struct{} // closed by the test: begin committing
	target func() uint64 // the room_seq to reach before stopping (0 = not known yet)

	// dropBeforeAck, when set, kills the first socket that sends that client_seq as soon as the
	// commit is durable (durable reports it), before the client reads another frame: a socket
	// closed between the owner's append and the ack's fan-out — by a drain, or a dead link.
	dropBeforeAck uint64
	durable       func(clientID string, clientSeq uint64) bool
	dropped       bool

	// Written only by run's goroutine; read after done is closed.
	done       chan struct{}
	clientID   string
	base       uint64            // room_seq of the adopted snapshot
	applied    []*aetherv1.Event // every event applied, in order (base+1, base+2, …)
	acked      map[uint64]uint64 // client_seq → room_seq of its event
	settled    map[uint64]uint64 // client_seq → room_seq of the snapshot whose last_client_seq covered it
	sent       uint64            // highest client_seq ever sent, on any socket
	next       uint64            // next client_seq to commit (commits+1 = all acked)
	sockets    int
	frozen     int
	violations []string
	t0         time.Time
	trace      []string
}

func (c *classClient) tracef(format string, args ...any) {
	c.trace = append(c.trace, fmt.Sprintf("%6dms ", time.Since(c.t0).Milliseconds())+fmt.Sprintf(format, args...))
}

func newClassClient(name, room string, p *pool, commits uint64, start chan struct{}, target func() uint64) *classClient {
	return &classClient{
		name: name, room: room, nonce: "nonce-" + name, pool: p, commits: commits,
		retry: 200 * time.Millisecond, pace: 5 * time.Millisecond,
		joined: make(chan struct{}), start: start, target: target,
		done: make(chan struct{}), acked: map[uint64]uint64{}, settled: map[uint64]uint64{}, next: 1, t0: time.Now(),
	}
}

func (c *classClient) violate(format string, args ...any) {
	c.violations = append(c.violations, fmt.Sprintf(format, args...))
}

func (c *classClient) cursor() uint64 { return c.base + uint64(len(c.applied)) }

// settleUpTo is the SDK's settleUpTo (packages/client room.ts): a snapshot Joined's last_client_seq
// is this client's dedup mark as of the snapshot, and a commit the snapshot already holds is never
// re-fanned — the relay streams only events after it, and a re-drive is a silent dedup no-op — so
// the mark is its only ack. Only commits actually SENT are settled; the mark can never be ahead of
// those.
func (c *classClient) settleUpTo(mark, snapSeq uint64) {
	if mark > c.sent {
		c.violate("snapshot at room_seq %d has last_client_seq %d, but only client_seqs up to %d were sent", snapSeq, mark, c.sent)
	}
	for c.next <= mark && c.next <= c.sent {
		c.tracef("client_seq %d settled by the snapshot at room_seq %d (last_client_seq %d)", c.next, snapSeq, mark)
		c.settled[c.next] = snapSeq
		c.next++
	}
}

func (c *classClient) finished() bool {
	t := c.target()
	return c.next > c.commits && t > 0 && c.cursor() >= t
}

func (c *classClient) run(ctx context.Context) {
	defer close(c.done)
	for ctx.Err() == nil {
		addr, ok := c.pool.pick()
		if !ok {
			_ = sleepCtx(ctx, 20*time.Millisecond)
			continue
		}
		ws, err := dialWSAddr(ctx, addr, c.name)
		if err != nil {
			_ = sleepCtx(ctx, 20*time.Millisecond)
			continue
		}
		c.sockets++
		c.tracef("socket %d → %s, join from %d", c.sockets, addr, c.cursor())
		finished := c.session(ctx, &wsClient{ws: ws})
		_ = ws.CloseNow()
		if finished {
			return
		}
		_ = sleepCtx(ctx, 20*time.Millisecond)
	}
}

// session drives one socket until it ends (false: reconnect) or the client is finished (true).
func (c *classClient) session(ctx context.Context, ws *wsClient) bool {
	sctx, cancel := context.WithCancel(ctx)
	defer cancel()
	frames := ws.pump(sctx)
	if err := ws.write(sctx, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Join{Join: &aetherv1.Join{
		RoomId: c.room, SessionNonce: c.nonce, FromSeq: c.cursor(),
	}}}); err != nil {
		return false
	}
	joined := false
	started := false
	redrive := time.NewTicker(c.retry)
	defer redrive.Stop()
	poll := time.NewTicker(20 * time.Millisecond) // notices start/target changes
	defer poll.Stop()
	var paceUntil time.Time
	var lastSent, redrives, firstSeq, lastSeq uint64
	defer func() {
		c.tracef("socket %d ended: events %d..%d, %d re-drives", c.sockets, firstSeq, lastSeq, redrives)
	}()

	send := func() bool { // (re)send the in-flight commit, if any
		if !joined || !started || c.next > c.commits || time.Now().Before(paceUntil) {
			return true
		}
		if c.next != lastSent {
			c.tracef("send client_seq %d", c.next)
			lastSent = c.next
		} else {
			redrives++
		}
		c.sent = max(c.sent, c.next)
		if err := ws.write(sctx, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Commit{Commit: &aetherv1.Commit{
			RoomId: c.room, ClientSeq: c.next,
			Body: &aetherv1.EventBody{Kind: &aetherv1.EventBody_KvSet{KvSet: &aetherv1.KeyValueSet{
				Key: c.name, Value: fmt.Appendf(nil, "%d", c.next),
			}}},
		}}}); err != nil {
			return false
		}
		if c.next == c.dropBeforeAck && !c.dropped {
			c.dropped = true
			for !c.durable(c.clientID, c.next) {
				if sleepCtx(ctx, 5*time.Millisecond) != nil {
					return false
				}
			}
			c.tracef("client_seq %d is durable: dropping socket %d before its ack", c.next, c.sockets)
			return false
		}
		return true
	}

	for {
		if c.finished() {
			return true
		}
		select {
		case <-ctx.Done():
			return true
		case <-poll.C:
			if !started {
				select {
				case <-c.start:
					started = true
					if !send() {
						return false
					}
				default:
				}
			}
		case <-redrive.C:
			if !send() {
				return false
			}
		case m, ok := <-frames:
			if !ok {
				return false // the socket ended: reconnect and resume
			}
			switch {
			case m.GetJoined() != nil:
				j := m.GetJoined()
				c.tracef("joined: snapshot=%v snap_seq=%d current_seq=%d last_client_seq=%d",
					j.GetSnapshot() != nil, j.GetSnapshot().GetRoomSeq(), j.GetCurrentSeq(), j.GetLastClientSeq())
				switch {
				case c.clientID == "":
					c.clientID = j.GetClientId()
					// The SDK counts on from this mark (countOnFrom); a fresh nonce has none.
					if j.GetLastClientSeq() != 0 {
						c.violate("first Joined of a fresh session has last_client_seq %d", j.GetLastClientSeq())
					}
				case j.GetClientId() != c.clientID:
					c.violate("client_id changed across reconnects: %s → %s", c.clientID, j.GetClientId())
				}
				if snap := j.GetSnapshot(); snap != nil {
					// A snapshot is a reload unless the client holds nothing yet (cursor 0 is
					// indistinguishable from a first join, so a rejoin from it is a fresh join).
					if c.cursor() > 0 {
						c.violate("resume from cursor %d on socket %d returned a snapshot (a reload)", c.cursor(), c.sockets)
					} else {
						c.base = snap.GetRoomSeq()
						c.settleUpTo(j.GetLastClientSeq(), snap.GetRoomSeq())
					}
				}
				if !joined {
					joined = true
					select {
					case <-c.joined:
					default:
						close(c.joined)
					}
					if !send() {
						return false
					}
				}
			case m.GetEvent() != nil:
				ev := m.GetEvent()
				switch seq, cur := ev.GetRoomSeq(), c.cursor(); {
				case seq <= cur:
					c.violate("room_seq %d delivered again (cursor %d)", seq, cur)
					continue
				case seq > cur+1:
					c.violate("gap: room_seq %d after cursor %d", seq, cur)
					return false // resume from the cursor, as the SDK does
				}
				c.applied = append(c.applied, ev)
				if firstSeq == 0 {
					firstSeq = ev.GetRoomSeq()
				}
				lastSeq = ev.GetRoomSeq()
				if ev.GetOriginClientId() == c.clientID {
					cs := ev.GetOriginClientSeq()
					if prev, dup := c.acked[cs]; dup {
						c.violate("client_seq %d applied twice: room_seq %d and %d", cs, prev, ev.GetRoomSeq())
					}
					if snapSeq, dup := c.settled[cs]; dup {
						c.violate("client_seq %d settled by the snapshot at room_seq %d, then applied again at %d", cs, snapSeq, ev.GetRoomSeq())
					}
					c.acked[cs] = ev.GetRoomSeq()
					if cs == c.next {
						c.next++
						paceUntil = time.Now().Add(c.pace)
					}
				}
			case m.GetNack() != nil:
				c.tracef("nack client_seq %d: %v", m.GetNack().GetClientSeq(), m.GetNack().GetReason())
				switch m.GetNack().GetReason() {
				case aetherv1.NackReason_NACK_REASON_UNAVAILABLE:
					// transient: the re-drive timer resends it
				case aetherv1.NackReason_NACK_REASON_NOT_JOINED:
					return false // this socket's Join failed; rejoin on a fresh one
				default:
					c.violate("commit %d refused: %v", m.GetNack().GetClientSeq(), m.GetNack().GetReason())
				}
			case m.GetError() != nil:
				c.tracef("error frame %v", m.GetError())
				if m.GetError().GetCode() == "UNAVAILABLE" {
					return false // Join found no reachable owner: reconnect
				}
				c.violate("error frame: %v", m.GetError())
			case m.GetRoomStatus() != nil:
				c.tracef("room status %v", m.GetRoomStatus().GetStatus())
				if m.GetRoomStatus().GetStatus() == aetherv1.RoomStatus_STATUS_FROZEN {
					c.frozen++
				}
			}
		}
	}
}

// write sends one ClientMessage, returning the error instead of failing the test (for goroutines).
func (c *wsClient) write(ctx context.Context, m *aetherv1.ClientMessage) error {
	data, err := proto.Marshal(m)
	if err != nil {
		return err
	}
	return c.ws.Write(ctx, websocket.MessageBinary, data)
}

// class is a running class: its clients and the cluster under them.
type class struct {
	t       *testing.T
	c       *cluster
	room    string
	clients []*classClient
	start   chan struct{}
	cancel  context.CancelFunc // stops every client; set by run

	mu     sync.Mutex
	target uint64
}

func newClass(t *testing.T, c *cluster, room string, clients int, commits uint64) *class {
	cl := &class{t: t, c: c, room: room, start: make(chan struct{})}
	for i := range clients {
		cl.clients = append(cl.clients, newClassClient(fmt.Sprintf("p%d", i), room, c.pool, commits, cl.start, cl.getTarget))
	}
	return cl
}

func (cl *class) getTarget() uint64 {
	cl.mu.Lock()
	defer cl.mu.Unlock()
	return cl.target
}

// run joins every client, starts the commits, runs disrupt while they flow, then waits for every
// commit to be acked and every client to reach the log's head.
func (cl *class) run(ctx context.Context, disrupt func(ctx context.Context)) {
	cl.t.Helper()
	cctx, cancel := context.WithCancel(ctx)
	cl.cancel = cancel
	cl.t.Cleanup(cancel)
	for _, c := range cl.clients {
		go c.run(cctx)
	}
	for _, c := range cl.clients {
		select {
		case <-c.joined:
		case <-ctx.Done():
			cl.t.Fatalf("%s never joined", c.name)
		}
	}
	close(cl.start)
	disrupt(ctx)

	// Once every commit has landed the log is final, and its head is what every client must reach.
	// (A commit can land without its client having seen the ack yet, so wait on the log, not acks.)
	want := uint64(0)
	for _, c := range cl.clients {
		want += c.commits
	}
	for {
		// Read past ctx's end, so a timeout reports how far the log got rather than the read's error.
		events, err := cl.c.shared.Log.Read(context.WithoutCancel(ctx), cl.room, 0)
		if err != nil {
			cl.fail("read log: %v", err)
		}
		if uint64(len(events)) >= want {
			cl.mu.Lock()
			cl.target = uint64(len(events))
			cl.mu.Unlock()
			break
		}
		if sleepCtx(ctx, 20*time.Millisecond) != nil {
			cl.fail("log has %d events, want %d: the commits never all landed", len(events), want)
		}
	}
	for _, c := range cl.clients {
		select {
		case <-c.done:
		case <-ctx.Done():
			cl.fail("%s did not finish", c.name)
		}
	}
}

// fail stops the class (its ctx is the test's, so first wait for every client to exit — their
// fields are then safe to read) and reports where each client got to.
func (cl *class) fail(format string, args ...any) {
	cl.t.Helper()
	cl.cancel()
	for _, c := range cl.clients {
		<-c.done
	}
	var b strings.Builder
	for _, c := range cl.clients {
		fmt.Fprintf(&b, "\n  %s (%s): next client_seq %d of %d, base %d, cursor %d of %d, %d sockets, %d frozen, violations %q",
			c.name, c.clientID, c.next, c.commits, c.base, c.cursor(), cl.getTarget(), c.sockets, c.frozen, c.violations)
		if c.next <= c.commits {
			for _, line := range c.trace {
				fmt.Fprintf(&b, "\n      %s", line)
			}
		}
	}
	if log, err := cl.c.shared.Log.Read(context.Background(), cl.room, 0); err == nil {
		per := map[string][]uint64{}
		for _, ev := range log {
			per[ev.GetOriginClientId()] = append(per[ev.GetOriginClientId()], ev.GetOriginClientSeq())
		}
		for id, seqs := range per {
			fmt.Fprintf(&b, "\n  log: %s committed client_seqs %v", id, seqs)
		}
		for _, ev := range log {
			for _, c := range cl.clients {
				if ev.GetOriginClientId() == c.clientID && c.next <= c.commits {
					fmt.Fprintf(&b, "\n  log: %s client_seq %d at room_seq %d", c.name, ev.GetOriginClientSeq(), ev.GetRoomSeq())
				}
			}
		}
	}
	cl.t.Fatalf(format+"%s", append(args, b.String())...)
}

// verify checks the guarantees against the durable log and every client's view.
func (cl *class) verify(ctx context.Context) {
	cl.t.Helper()
	log, err := cl.c.shared.Log.Read(ctx, cl.room, 0)
	if err != nil {
		cl.t.Fatalf("read log: %v", err)
	}
	var problems []string
	type key struct {
		client string
		seq    uint64
	}
	seen := map[key]uint64{}
	for i, ev := range log {
		if ev.GetRoomSeq() != uint64(i+1) {
			problems = append(problems, fmt.Sprintf("log[%d] has room_seq %d", i, ev.GetRoomSeq()))
		}
		k := key{ev.GetOriginClientId(), ev.GetOriginClientSeq()}
		if prev, dup := seen[k]; dup {
			problems = append(problems, fmt.Sprintf("applied twice: %v at room_seq %d and %d", k, prev, ev.GetRoomSeq()))
		}
		seen[k] = ev.GetRoomSeq()
	}
	want := 0
	for _, c := range cl.clients {
		want += int(c.commits)
		for _, v := range c.violations {
			problems = append(problems, c.name+": "+v)
		}
		if uint64(len(c.acked)+len(c.settled)) != c.commits {
			problems = append(problems, fmt.Sprintf("%s: %d of %d commits acked (%d of them by a snapshot's mark)",
				c.name, len(c.acked)+len(c.settled), c.commits, len(c.settled)))
		}
		for cs, snapSeq := range c.settled { // confirmed by the mark: in the log, at or below that snapshot
			if got, ok := seen[key{c.clientID, cs}]; !ok || got > snapSeq {
				problems = append(problems, fmt.Sprintf("%s: client_seq %d settled by the snapshot at room_seq %d, log has it at %d (present=%v)",
					c.name, cs, snapSeq, got, ok))
			}
		}
		for cs, seq := range c.acked { // no confirmed event lost
			if got, ok := seen[key{c.clientID, cs}]; !ok || got != seq {
				problems = append(problems, fmt.Sprintf("%s: acked client_seq %d at room_seq %d, log has %d (present=%v)",
					c.name, cs, seq, got, ok))
			}
		}
		// One order for everyone, and everyone caught up: the client's view IS the log from its base.
		if c.base+uint64(len(c.applied)) != uint64(len(log)) {
			problems = append(problems, fmt.Sprintf("%s: reached room_seq %d, log head is %d",
				c.name, c.base+uint64(len(c.applied)), len(log)))
		}
		for i, ev := range c.applied {
			l := log[int(c.base)+i]
			if ev.GetRoomSeq() != l.GetRoomSeq() || ev.GetOriginClientId() != l.GetOriginClientId() ||
				ev.GetOriginClientSeq() != l.GetOriginClientSeq() {
				problems = append(problems, fmt.Sprintf("%s: applied #%d = (%d %s/%d), log has (%d %s/%d)", c.name, i,
					ev.GetRoomSeq(), ev.GetOriginClientId(), ev.GetOriginClientSeq(),
					l.GetRoomSeq(), l.GetOriginClientId(), l.GetOriginClientSeq()))
				break
			}
		}
	}
	if len(log) != want {
		problems = append(problems, fmt.Sprintf("log has %d events, want exactly %d", len(log), want))
	}
	if len(problems) > 0 {
		if len(problems) > 20 {
			problems = append(problems[:20], fmt.Sprintf("… and %d more", len(problems)-20))
		}
		cl.t.Fatalf("class %s broke its guarantees:\n  %s", cl.room, strings.Join(problems, "\n  "))
	}
}

func (cl *class) summary() string {
	var b strings.Builder
	for _, c := range cl.clients {
		fmt.Fprintf(&b, " %s:%dsockets/%dfrozen", c.name, c.sockets, c.frozen)
	}
	return b.String()
}

// A rolling deploy mid-class: every original node is replaced, one at a time, by draining it while
// six clients keep committing through whichever gateways the load balancer gives them.
func TestRollingDeployMidClass(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	c := newCluster(t, 1, nil)
	old := []*Node{c.start(), c.start(), c.start()}
	cl := newClass(t, c, "class", 6, 25)

	cl.run(ctx, func(ctx context.Context) {
		for _, n := range old {
			_ = sleepCtx(ctx, 150*time.Millisecond)
			c.start() // the replacement comes up first (maxSurge 1, maxUnavailable 0)
			c.pool.remove(n)
			dctx, dcancel := context.WithTimeout(context.Background(), 10*time.Second)
			if err := n.Drain(dctx); err != nil {
				t.Errorf("drain %s: %v", n.ID(), err)
			}
			dcancel()
		}
	})
	cl.verify(ctx)
	t.Logf("rolling deploy:%s", cl.summary())
}

// The room's owner is killed (no drain, no release) in the middle of the writes, and the node that
// takes the room over is killed again while it is recovering — before its lease has even had one
// renewal. The room comes back on a third node once each dead lease runs out.
func TestOwnerKilledMidWriteAndAgainWhileRecovering(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	c := newCluster(t, 2, map[string]string{"AETHER_LEASE_TTL": "1s"})
	for range 4 {
		c.start()
	}
	cl := newClass(t, c, "class", 5, 25)

	cl.run(ctx, func(ctx context.Context) {
		_ = sleepCtx(ctx, 200*time.Millisecond)
		first := c.owner(ctx, "class")
		if first == nil {
			cl.fail("no owner mid-class")
		}
		c.pool.remove(first)
		first.Close() // SIGKILL: the lease is left to expire
		for ctx.Err() == nil {
			if n := c.owner(ctx, "class"); n != nil && n != first {
				c.pool.remove(n)
				n.Close() // killed again, right after it claimed the room
				return
			}
			_ = sleepCtx(ctx, 5*time.Millisecond)
		}
	})
	cl.verify(ctx)
	t.Logf("owner killed twice:%s", cl.summary())
}

// A commit lands while its client's socket dies before the ack, and the client had applied nothing
// yet, so it rejoins from cursor 0: a FRESH join, whose snapshot already holds the commit. The
// commit's event is at or below the snapshot, so the relay never streams it, and a re-drive is a
// silent dedup no-op at the owner; Joined.last_client_seq is the commit's only ack. A client that
// ignores the mark re-drives that commit forever.
//
// TestRollingDeployMidClass hit it under -race: a client stuck re-driving client_seq 1 while that
// commit sat in the log, its cursor at the head, with no violation: its socket had closed (a drain
// closes them) before it applied any event. This pins that interleaving deterministically, so the
// SDK model stays honest about the mark.
func TestCommitHeldBySnapshotOnRejoinIsAckedByMark(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	c := newCluster(t, 3, nil)
	c.start()
	cl := newClass(t, c, "class", 1, 3)
	p := cl.clients[0]
	p.dropBeforeAck = 1
	p.durable = func(clientID string, clientSeq uint64) bool {
		events, err := c.shared.Log.Read(ctx, "class", 0)
		if err != nil {
			return false
		}
		return slices.ContainsFunc(events, func(ev *aetherv1.Event) bool {
			return ev.GetOriginClientId() == clientID && ev.GetOriginClientSeq() == clientSeq
		})
	}

	cl.run(ctx, func(context.Context) {})
	cl.verify(ctx)
	// The path under test was taken: socket 1 died before the ack, and the fresh rejoin's mark —
	// not an event — confirmed commit 1.
	if !p.dropped || p.sockets != 2 {
		t.Fatalf("dropped=%v after %d sockets, want the first socket dropped and one rejoin", p.dropped, p.sockets)
	}
	if snapSeq, ok := p.settled[1]; !ok || snapSeq != 1 || p.base != 1 {
		t.Fatalf("client_seq 1: settled=%v at snapshot %d, base %d; want it settled by the rejoin's snapshot at room_seq 1",
			ok, snapSeq, p.base)
	}
}
