package node

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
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
//
// The tests are bounded by PROGRESS, not by the wall clock: a class fails when neither the log nor
// any client has moved for stallAfter. Their length is set by timers (the app's pace, the SDK's retry,
// the runtime's Tail poll, lease TTLs), and a fixed budget measured the machine's load instead of the
// system: at load ~70 on 8 cores, runs that were still making progress hit a 60s budget. A stall —
// the failure these tests exist to find — still fails, after stallAfter of silence.

const (
	// sdkCommitRetry is the SDK's default re-drive interval for an un-acked commit (room.ts
	// commitRetryMs). The SDK also re-drives at once on every Joined and on each LIVE edge.
	sdkCommitRetry = 5 * time.Second
	// classPace is the app's pause between one commit's ack and its next commit, which keeps the
	// class writing for several seconds, through every drain.
	classPace = 200 * time.Millisecond
	// stallAfter fails a class that has made no progress at all for this long. It is well above the
	// longest legitimate silence: a lease TTL (1–6s here) plus the relay's 5s backoff cap plus one
	// sdkCommitRetry.
	stallAfter = 30 * time.Second
	// classBackstop bounds a class that keeps progressing but never finishes. Progress is bounded
	// (commits × clients, and the log head), so this only fires on a run slower than any seen.
	classBackstop = 5 * time.Minute
	// slowAck is an ack that missed two of the SDK's re-drives. A class that passes still prints the
	// trace of its slowest ones (summary), so a slow ack is explained, not just counted. It is not a
	// ceiling: under load the acks measure the machine (a passing run on 2 starved cores had one of
	// 49s), and a stuck client already fails the class through stallAfter.
	slowAck = 2 * sdkCommitRetry
)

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
	gone  map[*Node]bool // drained or killed
	next  int
}

func newCluster(t *testing.T, seed uint64, extra map[string]string) *cluster {
	return &cluster{t: t, shared: MemoryBackends(), extra: extra, pool: newPool(seed), gone: map[*Node]bool{}}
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

// retire takes n out of the load balancer before it is drained or killed.
func (c *cluster) retire(n *Node) {
	c.pool.remove(n)
	c.mu.Lock()
	c.gone[n] = true
	c.mu.Unlock()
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

// topology names, for each node still serving, how many owner RPC streams it serves (each client's
// relay holds a Subscribe and a SubscribeEphemeral), with * on the lease holder. A relay streaming
// from a node that does not hold the lease is fed by that node's Tail poll, not by commit wake-ups:
// each node has its own bus here.
func (c *cluster) topology(ctx context.Context, room string) string {
	l, ok, err := c.shared.Coord.Current(ctx, room, time.Now())
	c.mu.Lock()
	defer c.mu.Unlock()
	var b strings.Builder
	for _, n := range c.nodes {
		if c.gone[n] {
			continue
		}
		mark := ""
		if ok && err == nil && l.Owner == n.ID() {
			mark = "*"
		}
		fmt.Fprintf(&b, " %s%s:%d", n.configuredID, mark, n.m.rpcActiveStreams.Load())
	}
	if err != nil || !ok {
		b.WriteString(" (no live lease)")
	}
	return b.String()
}

// classClient is one session (principal + nonce) of the SDK's recovery protocol, surviving any
// number of sockets. Like room.ts it keeps exactly one commit on the wire and sends the next one as
// soon as the app commits it (classPace after the previous ack); it re-drives the head commit on
// every Joined, on each LIVE edge and every sdkCommitRetry; it resumes from its cursor on every
// reconnect; and it treats the commit's own event as its ack — or, for a commit that a snapshot
// rejoin already holds, Joined.last_client_seq (see settleUpTo). It re-drives at least as often as
// the SDK, which first probes with a Ping before a timer re-send. It records what it saw, and a
// trace printed if the class fails; the test judges it afterwards.
type classClient struct {
	name, room, nonce string
	pool              *pool
	commits           uint64        // client_seqs 1..commits
	retry             time.Duration // re-drive interval for the in-flight commit
	pace              time.Duration // the app's pause between one ack and its next commit
	t0                time.Time     // the class's start, for the trace

	joined chan struct{} // closed on the first Joined
	start  chan struct{} // closed by the test: begin committing
	target func() uint64 // the room_seq to reach before stopping (0 = not known yet)

	// progress rises on every event applied and every commit acked; the class's stall check reads it.
	progress atomic.Uint64

	// dropBeforeAck, when set, kills the first socket that sends that client_seq as soon as the
	// commit is durable (durable reports it), before the client reads another frame: a socket
	// closed between the owner's append and the ack's fan-out — by a drain, or a dead link.
	dropBeforeAck uint64
	durable       func(clientID string, clientSeq uint64) bool
	dropped       bool

	// Written only by run's goroutine; read after done is closed.
	done       chan struct{}
	clientID   string
	base       uint64                   // room_seq of the adopted snapshot
	applied    []*aetherv1.Event        // every event applied, in order (base+1, base+2, …)
	acked      map[uint64]uint64        // client_seq → room_seq of its event
	settled    map[uint64]uint64        // client_seq → room_seq of the snapshot whose last_client_seq covered it
	sentAt     map[uint64]time.Time     // client_seq → its first send
	latency    map[uint64]time.Duration // client_seq → first send to ack (event or mark)
	sent       uint64                   // highest client_seq ever sent, on any socket
	next       uint64                   // next client_seq to commit (commits+1 = all acked)
	sockets    int
	frozen     int
	redrives   int
	violations []string
	trace      []traceLine
}

type traceLine struct {
	at   time.Duration // since the class's start
	line string
}

func (l traceLine) String() string { return fmt.Sprintf("%6dms %s", l.at.Milliseconds(), l.line) }

func newClassClient(name, room string, p *pool, commits uint64, t0 time.Time, start chan struct{}, target func() uint64) *classClient {
	return &classClient{
		name: name, room: room, nonce: "nonce-" + name, pool: p, commits: commits,
		retry: sdkCommitRetry, pace: classPace, t0: t0,
		joined: make(chan struct{}), start: start, target: target,
		done: make(chan struct{}), acked: map[uint64]uint64{}, settled: map[uint64]uint64{},
		sentAt: map[uint64]time.Time{}, latency: map[uint64]time.Duration{}, next: 1,
	}
}

func (c *classClient) tracef(format string, args ...any) {
	c.trace = append(c.trace, traceLine{at: time.Since(c.t0), line: fmt.Sprintf(format, args...)})
}

func (c *classClient) violate(format string, args ...any) {
	c.violations = append(c.violations, fmt.Sprintf(format, args...))
}

func (c *classClient) cursor() uint64 { return c.base + uint64(len(c.applied)) }

// ackHead records that the head commit is confirmed, by its event or by a snapshot's mark.
func (c *classClient) ackHead(how string) {
	if at, ok := c.sentAt[c.next]; ok {
		c.latency[c.next] = time.Since(at)
		c.tracef("client_seq %d acked by %s, %dms after its first send", c.next, how, c.latency[c.next].Milliseconds())
	}
	c.next++
	c.progress.Add(1)
}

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
		c.settled[c.next] = snapSeq
		c.ackHead(fmt.Sprintf("the snapshot at room_seq %d (last_client_seq %d)", snapSeq, mark))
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
	joined, started := false, false
	inFlight := false // the head commit (c.next) has been sent on this socket
	paced := false    // the app has not committed the head yet: it waits classPace after an ack
	retry := time.NewTicker(c.retry)
	defer retry.Stop()
	poll := time.NewTicker(20 * time.Millisecond) // notices start/target changes
	defer poll.Stop()
	pace := time.NewTimer(time.Hour)
	pace.Stop()
	defer pace.Stop()
	var redrives, firstSeq, lastSeq uint64
	defer func() {
		c.redrives += int(redrives)
		c.tracef("socket %d ended: events %d..%d, %d re-drives", c.sockets, firstSeq, lastSeq, redrives)
	}()

	write := func() bool {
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
	// sendHead sends the head commit unless it is already on this socket's wire (room.ts sendHead).
	sendHead := func() bool {
		if !joined || !started || paced || inFlight || c.next > c.commits {
			return true
		}
		c.tracef("send client_seq %d", c.next)
		if _, ok := c.sentAt[c.next]; !ok {
			c.sentAt[c.next] = time.Now()
		}
		inFlight = true
		return write()
	}
	// redrive re-sends the head commit (room.ts resendOutstanding: the retry timer, the LIVE edge).
	redrive := func() bool {
		if !inFlight {
			return sendHead()
		}
		redrives++
		c.tracef("re-drive client_seq %d", c.next)
		return write()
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
					if !sendHead() {
						return false
					}
				default:
				}
			}
		case <-retry.C:
			if !redrive() {
				return false
			}
		case <-pace.C:
			paced = false
			if !sendHead() {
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
					if !sendHead() { // re-drive on (re)join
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
				c.progress.Add(1)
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
						c.ackHead(fmt.Sprintf("its event at room_seq %d", ev.GetRoomSeq()))
						inFlight = false
						if c.pace > 0 {
							paced = true
							pace.Reset(c.pace)
						} else if !sendHead() {
							return false
						}
					}
				}
			case m.GetNack() != nil:
				c.tracef("nack client_seq %d: %v", m.GetNack().GetClientSeq(), m.GetNack().GetReason())
				switch m.GetNack().GetReason() {
				case aetherv1.NackReason_NACK_REASON_UNAVAILABLE, aetherv1.NackReason_NACK_REASON_NOT_JOINED:
					// Transient, as in room.ts onNack: the commit stays buffered for the re-drive.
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
				switch m.GetRoomStatus().GetStatus() {
				case aetherv1.RoomStatus_STATUS_FROZEN:
					c.frozen++
				case aetherv1.RoomStatus_STATUS_LIVE:
					if !redrive() { // room.ts onRoomStatus: re-drive on the LIVE edge
						return false
					}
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
	t0      time.Time
	cancel  context.CancelFunc // stops every client; set by run

	mu     sync.Mutex
	target uint64
}

func newClass(t *testing.T, c *cluster, room string, clients int, commits uint64) *class {
	cl := &class{t: t, c: c, room: room, start: make(chan struct{}), t0: time.Now()}
	for i := range clients {
		cl.clients = append(cl.clients,
			newClassClient(fmt.Sprintf("p%d", i), room, c.pool, commits, cl.t0, cl.start, cl.getTarget))
	}
	return cl
}

func (cl *class) getTarget() uint64 {
	cl.mu.Lock()
	defer cl.mu.Unlock()
	return cl.target
}

// want is the number of commits the class makes: the log's final length.
func (cl *class) want() uint64 {
	var n uint64
	for _, c := range cl.clients {
		n += c.commits
	}
	return n
}

// since is the class's clock, as the traces print it.
func (cl *class) since() time.Duration { return time.Since(cl.t0).Round(time.Millisecond) }

// waitFor polls until cond(log head) holds. It fails the class if nothing at all progresses — the
// log, or any client's events and acks — for stallAfter (a stall), or at classBackstop.
func (cl *class) waitFor(ctx context.Context, what string, cond func(head uint64) bool) uint64 {
	cl.t.Helper()
	last, since := ^uint64(0), time.Now()
	for {
		// Read past ctx's end, so the failure reports how far the log got rather than the read's error.
		events, err := cl.c.shared.Log.Read(context.WithoutCancel(ctx), cl.room, 0)
		if err != nil {
			cl.fail("%s: read log: %v", what, err)
		}
		head := uint64(len(events))
		if cond(head) {
			return head
		}
		p := head
		for _, c := range cl.clients {
			p += c.progress.Load()
		}
		if p != last {
			last, since = p, time.Now()
		}
		if time.Since(since) > stallAfter {
			cl.fail("%s: STALLED, no progress for %v (log head %d of %d, at %v)", what, stallAfter, head, cl.want(), cl.since())
		}
		if sleepCtx(ctx, 20*time.Millisecond) != nil {
			cl.fail("%s: not done within the %v backstop, still progressing (log head %d of %d)", what, classBackstop, head, cl.want())
		}
	}
}

// run joins every client, starts the commits, runs disrupt while they flow, then waits for every
// commit to land and every client to reach the log's head.
func (cl *class) run(ctx context.Context, disrupt func(ctx context.Context)) {
	cl.t.Helper()
	cctx, cancel := context.WithCancel(ctx)
	cl.cancel = cancel
	cl.t.Cleanup(cancel)
	for _, c := range cl.clients {
		go c.run(cctx)
	}
	allClosed := func(ch func(*classClient) chan struct{}) func(uint64) bool {
		return func(uint64) bool {
			for _, c := range cl.clients {
				select {
				case <-ch(c):
				default:
					return false
				}
			}
			return true
		}
	}
	cl.waitFor(ctx, "every client joined", allClosed(func(c *classClient) chan struct{} { return c.joined }))
	close(cl.start)
	disrupt(ctx)

	// Once every commit has landed the log is final, and its head is what every client must reach.
	// (A commit can land without its client having seen the ack yet, so wait on the log, not acks.)
	want := cl.want()
	head := cl.waitFor(ctx, "every commit landed", func(head uint64) bool { return head >= want })
	cl.mu.Lock()
	cl.target = head
	cl.mu.Unlock()
	cl.waitFor(ctx, "every client caught up", allClosed(func(c *classClient) chan struct{} { return c.done }))
}

// waitHead waits for the log to reach at, mid-class, and returns the head. It fails if the class
// has already ended there: a disruption meant to land mid-writes must land mid-writes.
func (cl *class) waitHead(ctx context.Context, what string, at uint64) uint64 {
	cl.t.Helper()
	head := cl.waitFor(ctx, what, func(head uint64) bool { return head >= at })
	if head >= cl.want() {
		cl.fail("%s: the class already ended (log head %d of %d), so nothing was in flight", what, head, cl.want())
	}
	return head
}

// fail stops the class (its ctx is the test's, so first wait for every client to exit — their
// fields are then safe to read), checks every view against the log as far as it got, and reports
// where each client got to. A wrong ack must not hide behind a stall: the consistency problems are
// reported here too, not only by verify.
func (cl *class) fail(format string, args ...any) {
	cl.t.Helper()
	cl.cancel()
	for _, c := range cl.clients {
		<-c.done
	}
	var b strings.Builder
	log, err := cl.c.shared.Log.Read(context.Background(), cl.room, 0)
	if err != nil {
		fmt.Fprintf(&b, "\n  read log: %v", err)
	} else {
		for _, p := range cl.problems(log, false) {
			fmt.Fprintf(&b, "\n  PROBLEM: %s", p)
		}
	}
	for _, c := range cl.clients {
		fmt.Fprintf(&b, "\n  %s (%s): next client_seq %d of %d, base %d, cursor %d of %d, %d sockets, %d frozen, %d re-drives, settled %v, violations %q",
			c.name, c.clientID, c.next, c.commits, c.base, c.cursor(), cl.getTarget(), c.sockets, c.frozen, c.redrives, c.settled, c.violations)
		if c.next <= c.commits || len(c.settled) > 0 {
			for _, line := range c.trace {
				fmt.Fprintf(&b, "\n      %v", line)
			}
		}
	}
	for _, ev := range log {
		for _, c := range cl.clients {
			if ev.GetOriginClientId() == c.clientID && c.next <= c.commits && ev.GetOriginClientSeq() >= c.next {
				fmt.Fprintf(&b, "\n  log: %s client_seq %d (not acked) at room_seq %d", c.name, ev.GetOriginClientSeq(), ev.GetRoomSeq())
			}
		}
	}
	cl.t.Fatalf(format+"%s", append(args, b.String())...)
}

// problems checks every client's view against the durable log. Always: the log is gap-free and holds
// each commit once; no confirmed commit is missing (an acked one at its room_seq, a settled one at or
// below its snapshot); every client applied exactly the log's events in the log's order; no client
// saw a violation. With complete, also that the class finished: every commit confirmed, every client
// at the head, and the log exactly the class's commits.
func (cl *class) problems(log []*aetherv1.Event, complete bool) []string {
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
	for _, c := range cl.clients {
		for _, v := range c.violations {
			problems = append(problems, c.name+": "+v)
		}
		for cs, seq := range c.acked { // no confirmed event lost
			if got, ok := seen[key{c.clientID, cs}]; !ok || got != seq {
				problems = append(problems, fmt.Sprintf("%s: acked client_seq %d at room_seq %d, log has %d (present=%v)",
					c.name, cs, seq, got, ok))
			}
		}
		for cs, snapSeq := range c.settled { // confirmed by the mark: in the log, at or below that snapshot
			if got, ok := seen[key{c.clientID, cs}]; !ok || got > snapSeq {
				problems = append(problems, fmt.Sprintf("%s: client_seq %d settled by the snapshot at room_seq %d, log has it at %d (present=%v)",
					c.name, cs, snapSeq, got, ok))
			}
		}
		// One order for everyone: the client's view IS the log from its base.
		if c.cursor() > uint64(len(log)) {
			problems = append(problems, fmt.Sprintf("%s: applied up to room_seq %d, past the log head %d", c.name, c.cursor(), len(log)))
		} else {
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
		if !complete {
			continue
		}
		if uint64(len(c.acked)+len(c.settled)) != c.commits {
			problems = append(problems, fmt.Sprintf("%s: %d of %d commits acked (%d of them by a snapshot's mark)",
				c.name, len(c.acked)+len(c.settled), c.commits, len(c.settled)))
		}
		if c.cursor() != uint64(len(log)) { // everyone caught up
			problems = append(problems, fmt.Sprintf("%s: reached room_seq %d, log head is %d", c.name, c.cursor(), len(log)))
		}
	}
	if complete && uint64(len(log)) != cl.want() {
		problems = append(problems, fmt.Sprintf("log has %d events, want exactly %d", len(log), cl.want()))
	}
	return problems
}

// verify checks the guarantees against the durable log and every client's view, once the class ran.
func (cl *class) verify(ctx context.Context) {
	cl.t.Helper()
	log, err := cl.c.shared.Log.Read(ctx, cl.room, 0)
	if err != nil {
		cl.t.Fatalf("read log: %v", err)
	}
	if problems := cl.problems(log, true); len(problems) > 0 {
		if len(problems) > 20 {
			problems = append(problems[:20], fmt.Sprintf("… and %d more", len(problems)-20))
		}
		cl.t.Fatalf("class %s broke its guarantees:\n  %s", cl.room, strings.Join(problems, "\n  "))
	}
}

// summary is one line per client: sockets, FROZEN signals, re-drives, and the commit→ack latency
// (median and worst, with when the worst commit was first sent), then the class's slowest acks, and
// the client's trace from send to ack for each of the slowest that took over slowAck.
func (cl *class) summary() string {
	type slow struct {
		client string
		c      *classClient
		cs     uint64
		at, d  time.Duration
	}
	var all []slow
	var b strings.Builder
	for _, c := range cl.clients {
		var ds []time.Duration
		worst := slow{client: c.name}
		for cs, d := range c.latency {
			ds = append(ds, d)
			s := slow{client: c.name, c: c, cs: cs, at: c.sentAt[cs].Sub(cl.t0).Round(time.Millisecond), d: d.Round(time.Millisecond)}
			all = append(all, s)
			if s.d > worst.d {
				worst = s
			}
		}
		slices.Sort(ds)
		var p50 time.Duration
		if len(ds) > 0 {
			p50 = ds[len(ds)/2].Round(time.Millisecond)
		}
		fmt.Fprintf(&b, "\n  %s: %d sockets, %d frozen, %d re-drives, ack p50 %v, worst %v (client_seq %d sent at %v)",
			c.name, c.sockets, c.frozen, c.redrives, p50, worst.d, worst.cs, worst.at)
	}
	slices.SortFunc(all, func(a, b slow) int { return int(b.d - a.d) })
	b.WriteString("\n  slowest acks:")
	for _, s := range all[:min(8, len(all))] {
		fmt.Fprintf(&b, " %s/%d sent at %v took %v;", s.client, s.cs, s.at, s.d)
	}
	for _, s := range all[:min(3, len(all))] {
		if s.d <= slowAck {
			break
		}
		fmt.Fprintf(&b, "\n  slow ack %s/%d (over %v), the client's trace from its send to its ack:", s.client, s.cs, slowAck)
		for _, l := range s.c.trace {
			if l.at >= s.at-10*time.Millisecond && l.at <= s.at+s.d+10*time.Millisecond {
				fmt.Fprintf(&b, "\n      %v", l)
			}
		}
	}
	return b.String()
}

// A rolling deploy mid-class: every original node is replaced, one at a time, by draining it while
// six clients keep committing through whichever gateways the load balancer gives them. Each drain
// starts at a set point of the class (a sixth, a third and half of the commits landed), so every one
// of them lands mid-writes whatever the machine's speed, and the second half of the class runs on the
// new nodes alone.
func TestRollingDeployMidClass(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), classBackstop)
	defer cancel()
	c := newCluster(t, 1, nil)
	old := []*Node{c.start(), c.start(), c.start()}
	cl := newClass(t, c, "class", 6, 25)

	cl.run(ctx, func(ctx context.Context) {
		for i, n := range old {
			at := uint64(i+1) * cl.want() / uint64(2*len(old))
			head := cl.waitHead(ctx, fmt.Sprintf("drain %d", i+1), at)
			c.start() // the replacement comes up first (maxSurge 1, maxUnavailable 0)
			c.retire(n)
			t.Logf("%v drain %s at log head %d; streams:%s", cl.since(), n.configuredID, head, c.topology(ctx, "class"))
			dctx, dcancel := context.WithTimeout(context.Background(), 10*time.Second)
			if err := n.Drain(dctx); err != nil {
				t.Errorf("drain %s: %v", n.ID(), err)
			}
			dcancel()
			t.Logf("%v drained %s; streams:%s", cl.since(), n.configuredID, c.topology(ctx, "class"))
		}
	})
	t.Logf("%v class done; streams:%s", cl.since(), c.topology(ctx, "class"))
	cl.verify(ctx)
	t.Logf("rolling deploy:%s", cl.summary())
}

// The room's owner is killed (no drain, no release) in the middle of the writes, and the node that
// takes the room over is killed again while it is recovering — before its lease has even had one
// renewal. The room comes back on a third node once each dead lease runs out.
func TestOwnerKilledMidWriteAndAgainWhileRecovering(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), classBackstop)
	defer cancel()
	c := newCluster(t, 2, map[string]string{"AETHER_LEASE_TTL": "1s"})
	for range 4 {
		c.start()
	}
	cl := newClass(t, c, "class", 5, 25)

	cl.run(ctx, func(ctx context.Context) {
		head := cl.waitHead(ctx, "first kill", cl.want()/4)
		first := c.owner(ctx, "class")
		if first == nil {
			cl.fail("no owner mid-class")
		}
		c.retire(first)
		first.Close() // SIGKILL: the lease is left to expire
		t.Logf("%v killed owner %s at log head %d", cl.since(), first.configuredID, head)
		var second *Node
		cl.waitFor(ctx, "a node takes the room over", func(uint64) bool {
			n := c.owner(ctx, "class")
			if n == nil || n == first {
				return false
			}
			second = n
			return true
		})
		head = cl.waitHead(ctx, "second kill", 0)
		c.retire(second)
		second.Close() // killed again, right after it claimed the room
		t.Logf("%v killed the take-over owner %s at log head %d", cl.since(), second.configuredID, head)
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
	// One node, one client, three commits: it takes a second or two even under -race on a loaded
	// machine. The bound only has to let a model that ignores the mark fail by its stall (stallAfter)
	// rather than by the context.
	ctx, cancel := context.WithTimeout(context.Background(), stallAfter+30*time.Second)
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
