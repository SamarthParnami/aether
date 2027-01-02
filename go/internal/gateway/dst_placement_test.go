package gateway

import (
	"context"
	"errors"
	"fmt"
	mathrand "math/rand/v2"
	"net"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/gen/aether/v1/aetherv1connect"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/coord/coordtest"
	"github.com/SamarthParnami/aether/go/internal/fanout"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/membership"
	"github.com/SamarthParnami/aether/go/internal/ownerrpc"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

// Deterministic simulation of failover THROUGH PLACEMENT (worst-case rows W1–W5, W17, W21).
//
// The older chaos sweeps place rooms out of band: a test commits straight to owner-0 so it holds the
// lease, and after a kill commits to owner-1 so it takes over, because before placement nothing
// else could. Here nothing does. Owners heartbeat into a membership registry, every gateway runs
// RunPlacement on its interval, and every claim in a run is a node being ASKED by a gateway
// (GetSnapshot for a fresh Join, Subscribe for a relay, Commit for a write). A killed owner stops
// heartbeating rather than leaving the view at once, so the view converges on the registration TTL
// the way production's does, and its lease lapses on the lease TTL.
//
// Everything runs in one synctest bubble over in-memory pipes. Time is fake and every random choice
// comes from the seed; the interleaving of goroutines within one instant is the Go scheduler's, which
// is what -count=N explores. After each run the oracle checks the invariants from WORST-CASES.md
// against the shared log, the single source of truth:
//
//	I1 no acked commit lost              I2 nothing applied twice
//	I3 one order for everyone            I4 at most one owner writing (the writer of each room_seq)
//	I5 every client converges on the log's head by cursor resume alone — no reload, no snapshot
//
// and the placement-specific one: every node ever asked to claim the room was the fleet's primary
// for it at some point. A thundering herd of claims, or a split that moves a live room, fails it.

const (
	placedRegTTL    = 3 * time.Second // membership registration TTL (heartbeat every TTL/3)
	placedHeartbeat = time.Second
	placedRefresh   = time.Second // gateway fleet-view refresh
	placedTick      = 200 * time.Millisecond
	placedResend    = time.Second // a client re-sends a commit that has had no answer for this long
	placedBudget    = 2 * time.Minute
	placedDirRead   = 10 * time.Millisecond // fake latency of one directory read (a DynamoDB GetItem)
	placedSeeds     = 4                     // per sweep in a plain `go test`; AETHER_DST_SEEDS raises it (see sweep)
)

// partNet is the in-memory network for a placement cluster. Like dstNet, but every gateway dials
// through its own client, so one gateway↔owner link can be cut: new dials are refused and every
// open connection on the link is closed, as a real partition would break them. It also records each
// RPC an owner receives.
type partNet struct {
	mu        sync.Mutex
	listeners map[string]*memListener
	cut       map[[2]string]bool
	conns     map[[2]string][]net.Conn
	rpcs      []rpcRecord
}

type rpcRecord struct {
	addr, path string
	at         time.Time
}

func newPartNet() *partNet {
	return &partNet{listeners: map[string]*memListener{}, cut: map[[2]string]bool{}, conns: map[[2]string][]net.Conn{}}
}

func (n *partNet) serve(addr string, rt *roomruntime.Runtime) func() {
	ln := newMemListener()
	mux := http.NewServeMux()
	mux.Handle(aetherv1connect.NewRoomServiceHandler(ownerrpc.NewServer(rt)))
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n.mu.Lock()
		n.rpcs = append(n.rpcs, rpcRecord{addr: addr, path: r.URL.Path, at: time.Now()})
		n.mu.Unlock()
		mux.ServeHTTP(w, r)
	})}
	go func() { _ = srv.Serve(ln) }()
	n.mu.Lock()
	n.listeners[addr] = ln
	n.mu.Unlock()
	return func() { _ = srv.Close(); _ = ln.Close() }
}

func (n *partNet) client(gw string) *http.Client {
	return &http.Client{Transport: &http.Transport{
		DialContext: func(ctx context.Context, _, hostport string) (net.Conn, error) {
			host, _, err := net.SplitHostPort(hostport)
			if err != nil {
				host = hostport
			}
			link := [2]string{gw, host}
			n.mu.Lock()
			ln, cut := n.listeners[host], n.cut[link]
			n.mu.Unlock()
			if ln == nil || cut {
				return nil, fmt.Errorf("partNet: %s cannot reach %s", gw, host)
			}
			conn, err := ln.dial(ctx)
			if err != nil {
				return nil, err
			}
			n.mu.Lock()
			n.conns[link] = append(n.conns[link], conn)
			n.mu.Unlock()
			return conn, nil
		},
	}}
}

// partition cuts gw↔owner: it refuses new dials and closes every connection already open on the link.
func (n *partNet) partition(gw, owner string) {
	link := [2]string{gw, owner}
	n.mu.Lock()
	n.cut[link] = true
	open := n.conns[link]
	n.conns[link] = nil
	n.mu.Unlock()
	for _, conn := range open {
		_ = conn.Close()
	}
}

func (n *partNet) heal(gw, owner string) {
	n.mu.Lock()
	delete(n.cut, [2]string{gw, owner})
	n.mu.Unlock()
}

// rpcsTo lists the RPC paths owner addr received at or after since.
func (n *partNet) rpcsTo(addr string, since time.Time) []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	var out []string
	for _, r := range n.rpcs {
		if r.addr == addr && !r.at.Before(since) {
			out = append(out, r.path)
		}
	}
	return out
}

// claimRecorder records which nodes asked the store to claim which rooms, and what it answered.
type claimRecorder struct {
	coord.Coordinator
	mu  sync.Mutex
	log map[string][]claimRecord // room -> every Claim call the store answered
}

type claimRecord struct {
	owner string
	won   bool
}

func (r *claimRecorder) Claim(
	ctx context.Context, roomID, owner, addr string, now time.Time, ttl time.Duration,
) (coord.Lease, bool, error) {
	l, ok, err := r.Coordinator.Claim(ctx, roomID, owner, addr, now, ttl)
	if err == nil {
		r.mu.Lock()
		r.log[roomID] = append(r.log[roomID], claimRecord{owner: owner, won: ok})
		r.mu.Unlock()
	}
	return l, ok, err
}

// claimants returns the distinct nodes that ever asked to claim room (wonOnly: that the store granted
// it to), sorted.
func (r *claimRecorder) claimants(room string, wonOnly bool) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []string
	for _, c := range r.log[room] {
		if c.won || !wonOnly {
			out = append(out, c.owner)
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// appendRecorder records which node wrote each room_seq (I4) and every append the log refused.
type appendRecorder struct {
	mu      sync.Mutex
	writers map[string]map[uint64]string // room -> room_seq -> the node whose append succeeded
	refused map[string]int               // node -> appends lost to ErrConflict or ErrFenced
}

// writerLog is one owner's handle on the shared log, tagging its appends with the owner's id.
type writerLog struct {
	logstore.LogStore
	node string
	rec  *appendRecorder
}

func (w *writerLog) Append(ctx context.Context, roomID string, expectedSeq, epoch uint64, ev *aetherv1.Event) error {
	err := w.LogStore.Append(ctx, roomID, expectedSeq, epoch, ev)
	w.rec.mu.Lock()
	defer w.rec.mu.Unlock()
	switch {
	case err == nil:
		if w.rec.writers[roomID] == nil {
			w.rec.writers[roomID] = map[uint64]string{}
		}
		w.rec.writers[roomID][expectedSeq] = w.node
	case errors.Is(err, logstore.ErrConflict), errors.Is(err, logstore.ErrFenced):
		w.rec.refused[w.node]++
	}
	return err
}

type placedOwner struct {
	id       string
	rt       *roomruntime.Runtime
	stop     func()
	stopBeat context.CancelFunc
	epoch    uint64 // its membership registration
	dead     bool
}

type placedGateway struct {
	name string
	dir  *latentDir
	srv  *Server
	stop context.CancelFunc
	dead bool
}

// placedCluster is the placement DST harness: owners heartbeating into one registry, placing
// gateways refreshing from it, one shared coordinator and one shared log.
type placedCluster struct {
	t       *testing.T
	store   coord.Coordinator
	claims  *claimRecorder
	log     logstore.LogStore
	appends *appendRecorder
	reg     *membership.Memory
	net     *partNet
	owners  []*placedOwner
	gws     []*placedGateway
}

// newPlacedCluster wires the cluster. With cfg.divergent, gateway gw-1 disagrees with the rest of the
// fleet about who is alive and who owns what: its view never contains hide (a registry read that
// lags or misses a row), and a seeded 30% of its directory reads miss a live lease (an eventually
// consistent read). It is the setup that sends a second node to claim a live room (W14, 07 §4.1).
func newPlacedCluster(ctx context.Context, t *testing.T, seed uint64, cfg placedConfig, hide string) *placedCluster {
	owners, gateways := cfg.owners, cfg.gateways
	store := coord.NewMemory()
	c := &placedCluster{
		t: t, store: store, claims: &claimRecorder{Coordinator: store, log: map[string][]claimRecord{}},
		log:     logstore.NewMemory(),
		appends: &appendRecorder{writers: map[string]map[uint64]string{}, refused: map[string]int{}},
		reg:     membership.NewMemory(), net: newPartNet(),
	}
	for i := range owners {
		id := fmt.Sprintf("owner-%d", i)
		rt := roomruntime.New(&writerLog{LogStore: c.log, node: id, rec: c.appends}, fanout.NewMemory(),
			roomruntime.WithNodeID(id), roomruntime.WithAddr(id), roomruntime.WithCoordinator(c.claims))
		rt.Start() // the renewal loop, as on a real node
		unserve := c.net.serve(id, rt)
		o := &placedOwner{id: id, rt: rt, stop: func() { rt.Stop(); unserve() }}
		epoch, err := c.reg.Register(ctx, membership.Node{ID: id, Addr: id}, time.Now(), placedRegTTL)
		if err != nil {
			t.Fatal(err)
		}
		o.epoch = epoch
		beatCtx, stopBeat := context.WithCancel(ctx)
		o.stopBeat = stopBeat
		go c.heartbeat(beatCtx, o)
		c.owners = append(c.owners, o)
	}
	for i := range gateways {
		name := fmt.Sprintf("gw-%d", i)
		var inner coord.Coordinator = store
		var reg membership.Registry = c.reg
		if cfg.divergent && i == 1 {
			inner = &missedReads{Coordinator: store, rng: newLockedRand(seed*7 + 3)}
			reg = hidingRegistry{Registry: c.reg, hide: hide}
		}
		dir := &latentDir{Coordinator: inner, inflight: map[string]int{}}
		loc := NewOwnerLocator(dir, WithLocatorHTTPClient(c.net.client(name)), WithPlacement(reg, placedRefresh))
		gwCtx, stop := context.WithCancel(ctx)
		go loc.RunPlacement(gwCtx)
		srv := NewServer(DevAuthenticator{Header: "X"}, loc, WithRand(newLockedRand(seed^uint64(i)+1)))
		c.gws = append(c.gws, &placedGateway{name: name, dir: dir, srv: srv, stop: stop})
	}
	synctest.Wait() // every gateway has read the fleet once
	return c
}

// latentDir is one gateway's directory: every read takes placedDirRead of fake time, and it records
// the most reads of one room it ever had in flight at once (W17: a gateway coalesces them to one).
type latentDir struct {
	coord.Coordinator
	mu       sync.Mutex
	inflight map[string]int
	peak     int
	reads    int
}

func (d *latentDir) Current(ctx context.Context, roomID string, now time.Time) (coord.Lease, bool, error) {
	d.mu.Lock()
	d.inflight[roomID]++
	d.peak = max(d.peak, d.inflight[roomID])
	d.reads++
	d.mu.Unlock()
	defer func() {
		d.mu.Lock()
		d.inflight[roomID]--
		d.mu.Unlock()
	}()
	t := time.NewTimer(placedDirRead)
	defer t.Stop()
	select {
	case <-t.C:
	case <-ctx.Done():
		return coord.Lease{}, false, ctx.Err()
	}
	return d.Coordinator.Current(ctx, roomID, now)
}

func (d *latentDir) stats() (peak, reads int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.peak, d.reads
}

// missedReads is a directory whose reads miss a live lease 30% of the time (seeded).
type missedReads struct {
	coord.Coordinator
	rng *lockedRand
}

func (m *missedReads) Current(ctx context.Context, roomID string, now time.Time) (coord.Lease, bool, error) {
	if m.rng.Int64N(10) < 3 {
		return coord.Lease{}, false, nil
	}
	return m.Coordinator.Current(ctx, roomID, now)
}

// hidingRegistry is a registry read that never shows one node.
type hidingRegistry struct {
	membership.Registry
	hide string
}

func (h hidingRegistry) View(ctx context.Context, now time.Time) (membership.View, error) {
	v, err := h.Registry.View(ctx, now)
	if err != nil {
		return v, err
	}
	return membership.NewView(slices.DeleteFunc(v.Nodes(), func(n membership.Node) bool { return n.ID == h.hide })), nil
}

func (c *placedCluster) heartbeat(ctx context.Context, o *placedOwner) {
	tick := time.NewTicker(placedHeartbeat)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			_ = c.reg.Heartbeat(ctx, o.id, o.epoch, time.Now(), placedRegTTL)
		}
	}
}

// shutdown stops everything still running so the bubble can exit.
func (c *placedCluster) shutdown() {
	for _, o := range c.owners {
		o.stopBeat()
		o.stop()
	}
	for _, g := range c.gws {
		g.stop()
	}
}

func (c *placedCluster) owner(id string) *placedOwner {
	for _, o := range c.owners {
		if o.id == id {
			return o
		}
	}
	c.t.Fatalf("no owner %q", id)
	return nil
}

// kill crashes an owner: its RPC server stops and it stops heartbeating, with no Deregister and no
// Release, so its registration and its leases lapse on their own TTLs.
func (c *placedCluster) kill(id string) {
	o := c.owner(id)
	o.dead = true
	o.stopBeat()
	o.stop()
}

// primary is room's top-ranked node among the owners still alive: where placement must put it.
func (c *placedCluster) primary(room string) string {
	var live []membership.Node
	for _, o := range c.owners {
		if !o.dead {
			live = append(live, membership.Node{ID: o.id, Addr: o.id})
		}
	}
	n, _ := membership.NewView(live).Primary(room)
	return n.ID
}

func (c *placedCluster) ownerOf(room string) string {
	l, ok, err := c.store.Current(context.Background(), room, time.Now())
	if err != nil || !ok {
		return ""
	}
	return l.Owner
}

func (c *placedCluster) head(room string) uint64 {
	h, err := c.log.Head(context.Background(), room)
	if err != nil {
		c.t.Fatal(err)
	}
	return h
}

type joinState int

const (
	joinPending joinState = iota
	joinJoined
	joinFailed
)

// dstClient is a gateway client modelled on the SDK. It keeps a room_seq cursor and resumes from it
// on every reconnect (never reloading), retries a refused Join, and records every event it applies
// so the oracle can check it. Frames from a connection it has left are discarded, as a real client
// drops a closed socket's frames.
//
// Commits go out strictly one at a time, as the SDK's sendHead does: only the lowest un-acked
// client_seq is ever on the wire, re-driven when it is Nacked, when it has gone unanswered for
// placedResend (regardless of FROZEN/LIVE), and the moment a connection is Joined. One at a time is
// load-bearing: the owner dedups on a per-client high-water mark, so a pipelined N+1 that lands while
// N drew a transient Nack would make N permanently unappliable. (An earlier, pipelining version of
// this client lost commits exactly that way once directory reads took time.)
type dstClient struct {
	name, nonce, room string

	mu         sync.Mutex
	gen        int // bumped on every (dis)connect
	id         string
	state      joinState
	start      uint64 // cursor at the first Joined; the snapshot covers everything up to it
	cursor     uint64
	applied    []uint64
	acked      map[uint64]bool
	sentAt     map[uint64]time.Time
	problems   []string
	reconnects int
	joinErrors int             // Joins answered UNAVAILABLE
	limit      uint64          // highest client_seq this client has been told to commit
	resend     []uint64        // un-acked commits to re-send at once, queued by a Joined
	lives      int             // RoomStatus LIVE frames received
	freezes    int             // RoomStatus FROZEN frames received
	frozen     bool            // the last RoomStatus on this connection was FROZEN (a Joined resets it)
	loseAcks   bool            // fault: the socket dies as each own event arrives, once per commit
	lostAck    map[uint64]bool // client_seqs whose ack has been lost once
	dropConn   bool            // set by apply: close this connection once the frame is handled
	pipe       *framePipe
	stop       func()
	gw         int
}

func newDSTClient(name, room string) *dstClient {
	return &dstClient{
		name: name, nonce: "nonce-" + name, room: room,
		acked: map[uint64]bool{}, sentAt: map[uint64]time.Time{}, lostAck: map[uint64]bool{}, gw: -1,
	}
}

func (cl *dstClient) problem(format string, args ...any) {
	cl.problems = append(cl.problems, fmt.Sprintf(format, args...))
}

// connect (re)connects through gateway srv (index gw) and Joins: fresh the first time, a cursor
// resume after.
func (cl *dstClient) connect(ctx context.Context, srv *Server, gw int) {
	cl.disconnect()
	client, server := newFramePipe()
	connCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		newConn(srv, Principal{ID: cl.name, Rooms: []string{AllRooms}}, server).run(connCtx)
	}()
	cl.mu.Lock()
	cl.gen++
	gen := cl.gen
	if cl.gw >= 0 {
		cl.reconnects++
	}
	cl.pipe, cl.gw, cl.state = client, gw, joinPending
	cl.stop = func() { cancel(); <-done }
	clear(cl.sentAt) // a new connection re-sends everything outstanding once it has joined
	cursor := cl.cursor
	cl.mu.Unlock()
	go cl.read(connCtx, client, gen)
	cl.write(ctx, joinMsg(cl.room, cursor, cl.nonce))
}

func joinMsg(room string, cursor uint64, nonce string) *aetherv1.ClientMessage {
	return &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Join{Join: &aetherv1.Join{
		RoomId: room, FromSeq: cursor, SessionNonce: nonce,
	}}}
}

func (cl *dstClient) disconnect() {
	cl.mu.Lock()
	stop := cl.stop
	cl.gen++
	cl.stop, cl.pipe = nil, nil
	cl.mu.Unlock()
	if stop != nil {
		stop()
	}
}

func (cl *dstClient) connected() bool {
	cl.mu.Lock()
	defer cl.mu.Unlock()
	return cl.pipe != nil
}

// live reports whether the client is connected, Joined, and its room's feed is not FROZEN: what the
// SDK shows as a live class.
func (cl *dstClient) live() bool {
	cl.mu.Lock()
	defer cl.mu.Unlock()
	return cl.pipe != nil && cl.state == joinJoined && !cl.frozen
}

// write sends one frame; a write to a connection the gateway has closed drops the connection, and
// the next tick reconnects.
func (cl *dstClient) write(ctx context.Context, m *aetherv1.ClientMessage) {
	data, err := proto.Marshal(m)
	if err != nil {
		panic(err)
	}
	cl.mu.Lock()
	pipe := cl.pipe
	cl.mu.Unlock()
	if pipe == nil {
		return
	}
	if pipe.WriteFrame(ctx, data) != nil {
		cl.mu.Lock()
		if cl.pipe == pipe {
			cl.gen++
			cl.pipe = nil
		}
		cl.mu.Unlock()
	}
}

func (cl *dstClient) read(ctx context.Context, pipe *framePipe, gen int) {
	for {
		data, err := pipe.ReadFrame(ctx)
		if err != nil {
			return
		}
		var m aetherv1.ServerMessage
		if proto.Unmarshal(data, &m) != nil {
			continue
		}
		cl.mu.Lock()
		if cl.gen == gen {
			cl.apply(&m)
		}
		resend, drop := cl.resend, cl.dropConn
		cl.resend, cl.dropConn = nil, false
		cl.mu.Unlock()
		if drop {
			go cl.disconnect() // not inline: disconnect waits for this connection to finish
			return
		}
		cl.sendCommits(ctx, resend)
	}
}

func (cl *dstClient) sendCommits(ctx context.Context, seqs []uint64) {
	for _, s := range seqs {
		cl.write(ctx, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Commit{Commit: &aetherv1.Commit{
			RoomId: cl.room, ClientSeq: s, Body: eventBody(cl.name, fmt.Sprint(s)),
		}}})
	}
}

func (cl *dstClient) apply(m *aetherv1.ServerMessage) {
	switch {
	case m.GetJoined() != nil:
		j := m.GetJoined()
		cl.id, cl.state = j.GetClientId(), joinJoined
		// A Joined starts a fresh relay, which is live until it reports otherwise: a FROZEN seen on
		// an earlier connection says nothing about this one (and no LIVE will ever answer it here).
		cl.frozen = false
		switch {
		case cl.cursor == 0 && len(cl.applied) == 0:
			// A fresh join (the first, or a rejoin before any event): the snapshot is the state.
			cl.start, cl.cursor = j.GetCurrentSeq(), j.GetCurrentSeq()
		case j.GetSnapshot() != nil:
			cl.problem("reload: a resume from %d came back with a snapshot", cl.cursor)
		case j.GetCurrentSeq() != cl.cursor:
			cl.problem("resumed from %d but Joined says %d", cl.cursor, j.GetCurrentSeq())
		}
		// Re-drive the head commit the moment the connection is joined, without waiting for the
		// relay's replay: the SDK does, so a commit that landed just before a crash is submitted
		// again while its event is still on the way, and only dedup keeps it exactly once.
		if head, ok := cl.headLocked(); ok {
			cl.sentAt[head] = time.Now()
			cl.resend = append(cl.resend, head)
		}
	case m.GetError() != nil:
		if cl.state == joinPending && m.GetError().GetCode() == "UNAVAILABLE" {
			cl.state = joinFailed // nowhere to go yet: retry the Join
			cl.joinErrors++
			return
		}
		cl.problem("error %s: %s", m.GetError().GetCode(), m.GetError().GetMessage())
	case m.GetNack() != nil:
		delete(cl.sentAt, m.GetNack().GetClientSeq()) // answered: re-send on the next tick
	case m.GetRoomStatus() != nil:
		cl.frozen = m.GetRoomStatus().GetStatus() == aetherv1.RoomStatus_STATUS_FROZEN
		if cl.frozen {
			cl.freezes++
		} else {
			cl.lives++
		}
	case m.GetEvent() != nil:
		ev := m.GetEvent()
		if own := ev.GetOriginClientId() == cl.id; own && cl.loseAcks && !cl.lostAck[ev.GetOriginClientSeq()] {
			// The commit is in the log, but the socket dies with its ack on the wire: the event is
			// never applied here, and the client must find out by resuming — while it has already
			// re-driven the commit on the new connection's Joined. Dedup alone keeps that one write.
			cl.lostAck[ev.GetOriginClientSeq()] = true
			cl.gen++ // nothing more from this connection
			cl.dropConn = true
			return
		}
		if ev.GetRoomSeq() != cl.cursor+1 {
			cl.problem("event %d after cursor %d", ev.GetRoomSeq(), cl.cursor)
			return
		}
		cl.cursor = ev.GetRoomSeq()
		cl.applied = append(cl.applied, ev.GetRoomSeq())
		if ev.GetOriginClientId() == cl.id {
			cl.acked[ev.GetOriginClientSeq()] = true
		}
	}
}

// tick re-Joins after a refused Join, and (re)sends every un-acked client_seq in [1, upTo] that is
// unsent on this connection, Nacked, or unanswered for placedResend.
func (cl *dstClient) tick(ctx context.Context, upTo uint64) {
	cl.mu.Lock()
	cl.limit = upTo
	state, cursor := cl.state, cl.cursor
	now := time.Now()
	var send []uint64
	if head, ok := cl.headLocked(); ok && state == joinJoined {
		if at, sent := cl.sentAt[head]; !sent || now.Sub(at) >= placedResend {
			cl.sentAt[head] = now
			send = []uint64{head}
		}
	}
	if state == joinFailed {
		cl.state = joinPending
	}
	cl.mu.Unlock()
	if state == joinFailed {
		cl.write(ctx, joinMsg(cl.room, cursor, cl.nonce))
	}
	cl.sendCommits(ctx, send)
}

// headLocked is the lowest un-acked client_seq up to the client's limit: the one commit it may
// have on the wire. Caller holds cl.mu.
func (cl *dstClient) headLocked() (uint64, bool) {
	for s := uint64(1); s <= cl.limit; s++ {
		if !cl.acked[s] {
			return s, true
		}
	}
	return 0, false
}

func (cl *dstClient) numAcked() int {
	cl.mu.Lock()
	defer cl.mu.Unlock()
	return len(cl.acked)
}

func (cl *dstClient) at() uint64 {
	cl.mu.Lock()
	defer cl.mu.Unlock()
	return cl.cursor
}

// placedRun is one seeded scenario: a presenter and watchers in one class, on a placement cluster.
type placedRun struct {
	t         *testing.T
	ctx       context.Context
	c         *placedCluster
	rng       *mathrand.Rand
	room      string
	clients   []*dstClient
	presenter *dstClient
	limit     uint64   // the presenter commits client_seq 1..limit
	primaries []string // the room's expected primary after each fleet change, oldest first
	divergent bool     // a non-primary may be ASKED to claim (and must be refused)
	believers bool     // two nodes both believe they own the room: only the log's guard holds (see I4)
	faults    int      // owner-side faults injected (owner kill, gateway kill, drain, split): bounds LIVE
}

func (r *placedRun) upTo(cl *dstClient) uint64 {
	if cl == r.presenter {
		return r.limit
	}
	return 0
}

// liveGateway returns the first live gateway at or after i, wrapping.
func (r *placedRun) liveGateway(i int) int {
	for k := range len(r.c.gws) {
		if g := (i + k) % len(r.c.gws); !r.c.gws[g].dead {
			return g
		}
	}
	r.t.Fatal("no live gateway")
	return -1
}

// step advances fake time tick by tick, letting every client act (reconnecting a dropped one to a
// live gateway), until cond holds (true) or budget is spent (false).
func (r *placedRun) step(budget time.Duration, cond func() bool) bool {
	for deadline := time.Now().Add(budget); time.Now().Before(deadline); {
		synctest.Wait()
		if cond() {
			return true
		}
		for _, cl := range r.clients {
			if !cl.connected() {
				g := r.liveGateway(cl.gw + 1)
				cl.connect(r.ctx, r.c.gws[g].srv, g)
			}
			cl.tick(r.ctx, r.upTo(cl))
		}
		time.Sleep(placedTick)
	}
	synctest.Wait()
	return cond()
}

func (r *placedRun) idle(d time.Duration) { r.step(d, func() bool { return false }) }

// killOwner crashes the room's current owner and records the primary the fleet now owes it.
func (r *placedRun) killOwner() string {
	o := r.c.ownerOf(r.room)
	if o == "" {
		r.t.Fatal("room has no owner to kill")
	}
	r.c.kill(o)
	r.faults++
	r.primaries = append(r.primaries, r.c.primary(r.room))
	return o
}

// killGateway crashes gateway g: every connection on it drops at once, with whatever it was doing
// in flight; its clients reconnect to another gateway on their next tick.
func (r *placedRun) killGateway(g int) {
	r.c.gws[g].dead = true
	r.c.gws[g].stop()
	r.faults++
	for _, cl := range r.clients {
		if cl.gw == g {
			cl.disconnect()
		}
	}
}

// drain runs the preStop sequence on the room's owner (NODE-CONTRACT): stop heartbeating →
// Deregister → wait 4× view refresh → SetDraining → release every room → keep answering for a grace
// period → exit. It returns the drained node and the instant its rooms were released.
func (r *placedRun) drain(grace time.Duration) (string, time.Time) {
	id := r.c.ownerOf(r.room)
	o := r.c.owner(id)
	r.faults++
	o.stopBeat()
	if err := r.c.reg.Deregister(r.ctx, id, o.epoch, time.Now()); err != nil {
		r.t.Fatal(err)
	}
	r.idle(ViewMaxAge(placedRefresh) + placedRefresh)
	o.rt.SetDraining(true)
	if err := o.rt.Shutdown(r.ctx); err != nil {
		r.t.Fatalf("Shutdown %s: %v", id, err)
	}
	released := time.Now()
	o.dead = true
	r.primaries = append(r.primaries, r.c.primary(r.room))
	r.idle(grace)
	o.stop()
	return id, released
}

type placedConfig struct {
	owners, gateways int
	watchers         int  // 0: 2–4, seeded
	divergent        bool // gw-1 misreads the directory and the fleet (see newPlacedCluster)
	loseAcks         bool // the presenter's socket dies as each of its acks arrives (once per commit)
}

// placedScenario runs one seed: a setup client opens a never-claimed room through the gateways
// (placement claims it), the class joins, the presenter commits a first burst, and fault(r) lands
// with the second burst still in flight. The run must then converge, and the oracle must hold.
func placedScenario(t *testing.T, seed uint64, cfg placedConfig, fault func(r *placedRun)) {
	synctest.Test(t, func(t *testing.T) {
		// Runs last: a shared directory read runs detached from the callers that started it, so let
		// any still in flight finish before the bubble ends.
		defer time.Sleep(time.Second)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		room := fmt.Sprintf("class-%d", seed)
		var all []membership.Node
		for i := range cfg.owners {
			id := fmt.Sprintf("owner-%d", i)
			all = append(all, membership.Node{ID: id, Addr: id})
		}
		first, _ := membership.NewView(all).Primary(room)
		c := newPlacedCluster(ctx, t, seed, cfg, first.ID)
		defer c.shutdown()
		r := &placedRun{
			t: t, ctx: ctx, c: c, rng: mathrand.New(mathrand.NewPCG(seed, seed^0x9e3779b97f4a7c15)),
			room: room, divergent: cfg.divergent,
		}
		r.primaries = []string{c.primary(r.room)}

		// Open the room with one event, through the gateways, so every member of the class joins at
		// a cursor > 0 and every later reconnect is a resume (from_seq 0 means "fresh join").
		setup := newDSTClient("setup", r.room)
		r.presenter, r.limit, r.clients = setup, 1, []*dstClient{setup}
		setup.connect(ctx, c.gws[0].srv, 0)
		if !r.step(time.Minute, func() bool { return setup.numAcked() == 1 }) {
			t.Fatal("the room's first commit never landed")
		}
		setup.disconnect()
		if got := c.ownerOf(r.room); got != r.primaries[0] {
			t.Fatalf("placement put the room on %q, want its primary %q", got, r.primaries[0])
		}

		watchers := cfg.watchers
		if watchers == 0 {
			watchers = 2 + int(r.rng.Int64N(3))
		}
		r.presenter = newDSTClient("presenter", r.room)
		r.presenter.loseAcks = cfg.loseAcks
		r.clients = []*dstClient{r.presenter}
		for i := range watchers {
			r.clients = append(r.clients, newDSTClient(fmt.Sprintf("watcher-%d", i), r.room))
		}
		for i, cl := range r.clients {
			cl.connect(ctx, c.gws[i%cfg.gateways].srv, i%cfg.gateways)
		}
		n1 := uint64(1 + r.rng.Int64N(4))
		n2 := n1 + uint64(1+r.rng.Int64N(4))
		r.limit = n1
		r.idle(time.Duration(1+r.rng.Int64N(4)) * placedTick) // the first burst, not waited on

		r.limit = n2
		synctest.Wait()
		for _, cl := range r.clients {
			cl.tick(ctx, r.upTo(cl)) // the second burst goes out ...
		}
		fault(r) // ... and the fault lands with it in flight

		// Converged: every commit acked, every client at the log's head, and the room claimed again
		// by the fleet's primary. The last part matters when the fault lands after the class has
		// already caught up: the room is live again only once a relay has re-placed it.
		converged := func() bool {
			if uint64(r.presenter.numAcked()) < n2 || c.ownerOf(r.room) != r.primaries[len(r.primaries)-1] {
				return false
			}
			head := c.head(r.room)
			for _, cl := range r.clients {
				// Every client ends LIVE, not just caught up: a relay left FROZEN after the fault is
				// a class whose screen says "reconnecting" over a feed that works (the #79 bug in W21).
				if cl.at() != head || !cl.live() {
					return false
				}
			}
			return true
		}
		if !r.step(placedBudget, converged) {
			t.Fatalf("seed %d did not converge in %v: presenter acked %d/%d, head %d, cursors %v, live %v, owner %q, claimants %v",
				seed, placedBudget, r.presenter.numAcked(), n2, c.head(r.room), cursors(r.clients),
				lives(r.clients), c.ownerOf(r.room), c.claims.claimants(r.room, false))
		}
		for _, cl := range r.clients {
			cl.disconnect()
		}
		synctest.Wait()
		r.check(map[*dstClient]uint64{r.presenter: n2})
		r.checkLiveBounded()
		var reads []int
		for _, g := range c.gws {
			_, n := g.dir.stats()
			reads = append(reads, n)
		}
		t.Logf("LIVE frames per client %v, ends frozen %v, reconnects %v, directory reads per gateway %v",
			r.count(func(cl *dstClient) int { return cl.lives }),
			r.count(func(cl *dstClient) int { return map[bool]int{true: 1}[cl.frozen] }),
			r.count(func(cl *dstClient) int { return cl.reconnects }), reads)
	})
}

func (r *placedRun) count(f func(*dstClient) int) []int {
	out := make([]int, len(r.clients))
	for i, cl := range r.clients {
		cl.mu.Lock()
		out[i] = f(cl)
		cl.mu.Unlock()
	}
	return out
}

// checkLiveBounded fails the run if any client saw more LIVE frames than it had reasons to. A LIVE
// ends a freeze, and a relay freezes only when a connection's first resolve finds nowhere to go, or
// when a stream the owner had confirmed ends. So a client sees at most one LIVE per connection
// (1 + reconnects) plus one per owner-side fault the scenario injected. The relay that signalled
// LIVE whenever Subscribe returned (before #79) flapped FROZEN→LIVE on every refused attempt: about
// 60 LIVE frames per client in W1, 150 on the cut-off gateway in W5, against a bound of 2–4 here.
// It also checks the pairing: every LIVE answers a FROZEN.
func (r *placedRun) checkLiveBounded() {
	r.t.Helper()
	for _, cl := range r.clients {
		cl.mu.Lock()
		lives, freezes, reconnects := cl.lives, cl.freezes, cl.reconnects
		cl.mu.Unlock()
		if bound := 1 + reconnects + r.faults; lives > bound {
			r.t.Errorf("%s got %d LIVE frames (%d FROZEN), want at most %d (1 + %d reconnects + %d faults): the relay flaps",
				cl.name, lives, freezes, bound, reconnects, r.faults)
		}
		if lives > freezes {
			r.t.Errorf("%s got %d LIVE frames for %d FROZEN: a LIVE with no freeze to end", cl.name, lives, freezes)
		}
	}
}

func lives(clients []*dstClient) []bool {
	out := make([]bool, len(clients))
	for i, cl := range clients {
		out[i] = cl.live()
	}
	return out
}

func cursors(clients []*dstClient) []uint64 {
	out := make([]uint64, len(clients))
	for i, cl := range clients {
		out[i] = cl.at()
	}
	return out
}

// check is the oracle: I1–I5 against the shared log for every client, I4 against the writer of each
// room_seq, and the claimant set against the room's primaries.
func (r *placedRun) check(committed map[*dstClient]uint64) {
	t, c := r.t, r.c
	t.Helper()
	events, err := c.log.Read(context.Background(), r.room, 0)
	if err != nil {
		t.Fatal(err)
	}
	for i, ev := range events {
		if ev.GetRoomSeq() != uint64(i+1) {
			t.Fatalf("log position %d holds room_seq %d: the log is not contiguous", i, ev.GetRoomSeq())
		}
	}
	head := uint64(len(events))

	for _, cl := range r.clients {
		cl.mu.Lock()
		problems, applied, start, id := slices.Clone(cl.problems), slices.Clone(cl.applied), cl.start, cl.id
		cl.mu.Unlock()
		if len(problems) > 0 {
			t.Fatalf("%s: %s", cl.name, strings.Join(problems, "; ")) // I3/I5: a gap, a duplicate, a reload
		}
		want := make([]uint64, 0, head-start)
		for s := start + 1; s <= head; s++ {
			want = append(want, s)
		}
		if !slices.Equal(applied, want) { // I3 + I5: exactly start+1..head, in order, by resume alone
			t.Fatalf("%s applied %v, want %v (head %d)", cl.name, applied, want, head)
		}
		if n := committed[cl]; n > 0 { // I1 + I2: every commit in the log exactly once
			seen := map[uint64]int{}
			for _, ev := range events {
				if ev.GetOriginClientId() == id {
					seen[ev.GetOriginClientSeq()]++
				}
			}
			for s := uint64(1); s <= n; s++ {
				if seen[s] != 1 {
					t.Fatalf("%s client_seq %d is in the log %d times, want exactly once", cl.name, s, seen[s])
				}
			}
			if len(seen) != int(n) {
				t.Fatalf("%s has %d distinct commits in the log, want %d", cl.name, len(seen), n)
			}
		}
	}

	// I4: the writer of the room changes only by handover. Each node writes one contiguous run of
	// room_seqs; a node that writes, loses the room, and writes again was a second owner writing.
	c.appends.mu.Lock()
	byWriter := c.appends.writers[r.room]
	refused := fmt.Sprint(c.appends.refused)
	c.appends.mu.Unlock()
	var runs []string
	for s := uint64(1); s <= head; s++ {
		w := byWriter[s]
		if w == "" {
			t.Fatalf("room_seq %d has no recorded writer", s)
		}
		if len(runs) == 0 || runs[len(runs)-1] != w {
			runs = append(runs, w)
		}
	}
	if r.believers {
		// With the soft guard broken on purpose, two nodes DO write by turns. What must hold is the
		// hard guard: it refused the stale writer at least once (so it was exercised, not bypassed),
		// and everything above (contiguous log, exactly once, one order for every client) held.
		c.appends.mu.Lock()
		total := 0
		for _, n := range c.appends.refused {
			total += n
		}
		c.appends.mu.Unlock()
		if total == 0 || len(runs) < 2 {
			t.Fatalf("two believers wrote in runs %v with %d appends refused: the hard guard never ran", runs, total)
		}
		return
	}
	if sorted := slices.Sorted(slices.Values(runs)); len(slices.Compact(sorted)) != len(runs) {
		t.Fatalf("writers by room_seq run %v: a node wrote again after another took over (refused appends %s)", runs, refused)
	}

	// No read herd: a gateway never has two directory reads of the same room in flight (W17).
	for _, g := range c.gws {
		if peak, reads := g.dir.stats(); peak > 1 {
			t.Fatalf("%s had %d directory reads of one room in flight at once (%d reads in all), want at most 1",
				g.name, peak, reads)
		}
	}

	// No herd: every node asked to claim the room was its primary at some point. With divergent
	// gateways another node may be asked, but the store must never have granted it the room.
	for _, n := range c.claims.claimants(r.room, r.divergent) {
		if !slices.Contains(r.primaries, n) {
			t.Fatalf("%s claimed the room (won-only=%v), but its primaries were only %v (claims %v)",
				n, r.divergent, r.primaries, c.claims.claimants(r.room, false))
		}
	}
	if got, want := c.ownerOf(r.room), r.primaries[len(r.primaries)-1]; got != want {
		t.Fatalf("the room ends owned by %q, want the surviving fleet's primary %q", got, want)
	}
}

// sweep runs one subtest per seed. A plain `go test` runs a few seeds per sweep so the package stays
// inside CI's default timeout under -race; a long run sets AETHER_DST_SEEDS (seeds per sweep) and
// AETHER_DST_SEED_BASE (the first seed is base+1), e.g. AETHER_DST_SEEDS=1000 to sweep a thousand
// new seeds a night. A seed that ever fails replays exactly by name: -run 'Test.../seed=N$' with
// AETHER_DST_SEED_BASE=N-1 AETHER_DST_SEEDS=1, and is then kept as a permanent case here.
func sweep(t *testing.T, seeds uint64, run func(t *testing.T, seed uint64)) {
	base := envUint(t, "AETHER_DST_SEED_BASE", 0)
	if n := envUint(t, "AETHER_DST_SEEDS", 0); n > 0 {
		seeds = n
	} else if testing.Short() {
		seeds = min(seeds, 2)
	}
	for seed := base + 1; seed <= base+seeds; seed++ {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) { run(t, seed) })
	}
}

func envUint(t *testing.T, name string, def uint64) uint64 {
	v := os.Getenv(name)
	if v == "" {
		return def
	}
	n, err := strconv.ParseUint(v, 10, 64)
	if err != nil {
		t.Fatalf("%s=%q: %v", name, v, err)
	}
	return n
}

// W1: the placed owner is killed mid-write. Its lease lapses, the view drops it on the registration
// TTL, and the gateways alone re-place the room on the surviving fleet's primary.
func TestDST_PlacementOwnerKilledMidWrite(t *testing.T) {
	sweep(t, placedSeeds, func(t *testing.T, seed uint64) {
		placedScenario(t, seed, placedConfig{owners: 3, gateways: 2}, func(r *placedRun) {
			r.killOwner()
		})
	})
}

// W2: killed again while recovering. The node that takes the room over is killed a seeded moment
// after its claim, before every client has caught up, and the room moves a second time.
func TestDST_PlacementOwnerKilledAgainWhileRecovering(t *testing.T) {
	sweep(t, placedSeeds, func(t *testing.T, seed uint64) {
		placedScenario(t, seed, placedConfig{owners: 3, gateways: 2}, func(r *placedRun) {
			first := r.killOwner()
			if !r.step(time.Minute, func() bool {
				o := r.c.ownerOf(r.room)
				return o != "" && o != first
			}) {
				r.t.Fatalf("no survivor took the room after %s died", first)
			}
			r.idle(time.Duration(r.rng.Int64N(4)) * placedTick)
			r.killOwner()
		})
	})
}

// W3/W4: the gateway the presenter is on is killed mid-write, and the gateway its clients fail over
// to is killed while they are still recovering. Every client resumes from its cursor on a third
// gateway (no reload) and re-sends what was not acked; dedup keeps it exactly once.
func TestDST_PlacementGatewayKilledMidWriteAndAgain(t *testing.T) {
	sweep(t, placedSeeds, func(t *testing.T, seed uint64) {
		placedScenario(t, seed, placedConfig{owners: 3, gateways: 3}, func(r *placedRun) {
			r.killGateway(r.presenter.gw)
			r.idle(time.Duration(1+r.rng.Int64N(3)) * placedTick)
			r.killGateway(r.liveGateway(r.presenter.gw))
		})
	})
}

// W5: a split hides the owner from ONE gateway while the rest of the fleet still reaches it. The
// owner is healthy and its lease is live, so placement must not fire: no other node is asked to
// claim the room (the oracle's claimant check, with a single primary). The cut-off gateway's clients
// ride it out (their commits Nack, their relays freeze) and converge when the link heals.
func TestDST_PlacementSplitHidesTheOwnerDoesNotPlace(t *testing.T) {
	sweep(t, placedSeeds, func(t *testing.T, seed uint64) {
		placedScenario(t, seed, placedConfig{owners: 3, gateways: 2}, func(r *placedRun) {
			owner := r.c.ownerOf(r.room)
			r.c.net.partition(r.c.gws[0].name, owner)
			r.faults++
			r.idle(time.Duration(5+r.rng.Int64N(20)) * time.Second)
			r.c.net.heal(r.c.gws[0].name, owner)
		})
	})
}

// W14 through placement: two gateways disagree. gw-1's view lacks the room's owner and some of its
// directory reads miss the live lease, so it sends a second node to claim a room that is owned and
// healthy. That node must be refused (the lease) and the request re-routed onto the owner; nothing
// it does may reach the log (the oracle's I4 check: one writer per run of room_seqs). The fault on
// top is an owner kill, so the disagreement also spans a handover.
func TestDST_PlacementDivergentGatewaysNeverMakeASecondOwner(t *testing.T) {
	sweep(t, placedSeeds, func(t *testing.T, seed uint64) {
		placedScenario(t, seed, placedConfig{owners: 3, gateways: 2, divergent: true}, func(r *placedRun) {
			if r.rng.Int64N(2) == 0 {
				r.killOwner()
			}
		})
	})
}

// W6/W7 with failover: every ack is lost on the wire once. The presenter's socket dies as each of
// its own events arrives, so every commit is re-driven after it is already in the log, on a new
// connection, often to a new owner (the room's owner is also killed mid-run on half the seeds).
// Exactly-once rests entirely on dedup: the oracle's I1/I2 check sees every client_seq once.
func TestDST_PlacementLostAcksAreResubmittedExactlyOnce(t *testing.T) {
	sweep(t, placedSeeds, func(t *testing.T, seed uint64) {
		placedScenario(t, seed, placedConfig{owners: 3, gateways: 2, loseAcks: true}, func(r *placedRun) {
			if r.rng.Int64N(2) == 0 {
				r.killOwner()
			}
		})
	})
}

// W17: everyone reconnects at once. Thirty clients over three gateways all drop and resume in the
// same instant, into a room whose owner has just died. Only the surviving fleet's primary is ever
// asked to claim it: one view, one answer, no thundering herd of claims.
func TestDST_PlacementReconnectStormClaimsOnce(t *testing.T) {
	sweep(t, placedSeeds/2, func(t *testing.T, seed uint64) {
		placedScenario(t, seed, placedConfig{owners: 4, gateways: 3, watchers: 29}, func(r *placedRun) {
			r.killOwner()
			for i, cl := range r.clients { // the same instant, onto shuffled gateways
				g := (i + int(seed)) % len(r.c.gws)
				cl.connect(r.ctx, r.c.gws[g].srv, g)
			}
		})
	})
}

// W21: a rolling deploy mid-class. The owner drains, and the room is re-placed on the surviving
// primary with no client reload; once its rooms are released and a view refresh has passed, the
// departing pod, still answering during its grace period, is sent no further work.
func TestDST_PlacementRollingDeployDrainsThenRePlaces(t *testing.T) {
	sweep(t, placedSeeds, func(t *testing.T, seed uint64) {
		var drained string
		var released time.Time
		var late []string
		placedScenario(t, seed, placedConfig{owners: 3, gateways: 2}, func(r *placedRun) {
			drained, released = r.drain(5 * time.Second)
			late = r.c.net.rpcsTo(drained, released.Add(placedRefresh))
		})
		if len(late) > 0 {
			t.Fatalf("%s was sent %v after it released its rooms and left the view", drained, late)
		}
	})
}

// countingDir counts directory reads per room, including the ones the inner coordinator fails.
type countingDir struct {
	coord.Coordinator
	mu    sync.Mutex
	reads map[string]int
}

func (d *countingDir) Current(ctx context.Context, roomID string, now time.Time) (coord.Lease, bool, error) {
	d.mu.Lock()
	d.reads[roomID]++
	d.mu.Unlock()
	return d.Coordinator.Current(ctx, roomID, now)
}

func (d *countingDir) readsOf(roomID string) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.reads[roomID]
}

// The bounded Join retry (05-design-gateway §7). A Join that finds its room between owners waits a
// beat and asks again instead of bouncing UNAVAILABLE to the client. A Join that cannot read the
// directory at all answers at once: re-reading a failing store on every Join only adds load to it,
// and the client's reconnect backoff is the right pace for that.
func TestJoinRidesOutABriefGapButNotABrownout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		base := coord.NewMemory()
		faulty := coordtest.New(base)
		dir := &countingDir{Coordinator: faulty, reads: map[string]int{}}
		rt := roomruntime.New(logstore.NewMemory(), fanout.NewMemory(),
			roomruntime.WithNodeID("owner-0"), roomruntime.WithAddr("owner-0"), roomruntime.WithCoordinator(base))
		pn := newPartNet()
		defer pn.serve("owner-0", rt)()
		// No WithPlacement: an unowned room is a gap until something claims it.
		gw := NewServer(DevAuthenticator{Header: "X"}, NewOwnerLocator(dir, WithLocatorHTTPClient(pn.client("gw-0"))),
			WithRand(newLockedRand(1)))

		// The gap: the Join arrives while the room is unowned, and its owner claims it 50ms later,
		// inside the gateway's first retry interval ([100ms, 200ms]).
		gapped := newDSTClient("gapped", "between-owners")
		gapped.connect(ctx, gw, 0)
		time.Sleep(50 * time.Millisecond)
		if _, _, err := rt.Commit(ctx, "between-owners", "teacher", 1, eventBody("k", "v")); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		synctest.Wait()
		gapped.mu.Lock()
		state, errs := gapped.state, gapped.joinErrors
		gapped.mu.Unlock()
		if state != joinJoined || errs != 0 {
			t.Fatalf("a Join 50ms before its room was claimed: state %v after %d UNAVAILABLE answers, want Joined on the first try", state, errs)
		}

		// The brownout: the directory cannot be read. One read, one UNAVAILABLE, no retry.
		faulty.FailCurrent(errors.New("store down"))
		browned := newDSTClient("browned", "unreadable")
		browned.connect(ctx, gw, 0)
		time.Sleep(time.Second)
		synctest.Wait()
		browned.mu.Lock()
		errs = browned.joinErrors
		browned.mu.Unlock()
		if errs != 1 || dir.readsOf("unreadable") != 1 {
			t.Fatalf("a Join during a directory brownout: %d UNAVAILABLE answers after %d directory reads, want 1 after 1",
				errs, dir.readsOf("unreadable"))
		}
		gapped.disconnect()
		browned.disconnect()
	})
}

// P1's payoff. While the directory cannot be read, nothing is placed — not by a fresh Join, not by
// a resume, and not by a relay re-resolving after its owner released the room and died — even
// though every node in the fleet would claim the room if asked. The relay keeps retrying at its
// backoff pace, and places the room within one capped retry once the store answers again.
//
// On fake time: the relay's backoff grows to the 5s cap, and a wall-clock budget raced it on a
// loaded machine (the real-TCP version of this test failed 2 of 3 -race runs there).
func TestDirectoryBrownoutFreezesAndNeverPlaces(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		store := coord.NewMemory()
		claims := &claimRecorder{Coordinator: store, log: map[string][]claimRecord{}}
		faulty := coordtest.New(store)
		dir := &countingDir{Coordinator: faulty, reads: map[string]int{}}
		log := logstore.NewMemory()
		reg := membership.NewMemory()
		pn := newPartNet()
		stops := map[string]func(){}
		defer func() {
			for _, stop := range stops {
				stop()
			}
		}()
		start := func(id string) *roomruntime.Runtime {
			rt := roomruntime.New(log, fanout.NewMemory(),
				roomruntime.WithNodeID(id), roomruntime.WithAddr(id), roomruntime.WithCoordinator(claims))
			stops[id] = pn.serve(id, rt)
			return rt
		}
		fleet := []string{"node-0", "node-1", "node-2"}
		var nodes []membership.Node
		for _, id := range fleet {
			start(id)
			nodes = append(nodes, membership.Node{ID: id, Addr: id})
			if _, err := reg.Register(ctx, membership.Node{ID: id, Addr: id}, time.Now(), time.Hour); err != nil {
				t.Fatal(err)
			}
		}
		primary, _ := membership.NewView(nodes).Primary("relayed")
		outsider := start("outsider") // serves, but is not in the fleet view

		loc := NewOwnerLocator(dir, WithLocatorHTTPClient(pn.client("gw")), WithPlacement(reg, time.Second))
		gwCtx, stopGW := context.WithCancel(ctx)
		go loc.RunPlacement(gwCtx)
		gw := NewServer(DevAuthenticator{Header: "X"}, loc, WithRand(newLockedRand(1)))
		synctest.Wait()

		// A relay mid-recovery: the outsider owns the room and serves a watcher, then releases the
		// room and dies just as the directory fails. The relay's next resolve would place.
		if _, _, err := outsider.Commit(ctx, "relayed", "teacher", 1, eventBody("k", "1")); err != nil {
			t.Fatal(err)
		}
		watcher := newDSTClient("watcher", "relayed")
		watcher.connect(ctx, gw, 0)
		time.Sleep(time.Second)
		synctest.Wait()
		watcher.mu.Lock()
		at, frozenBefore := watcher.cursor, watcher.frozen
		watcher.mu.Unlock()
		if at != 1 || frozenBefore {
			t.Fatalf("the watcher is at %d (frozen %v) before the fault, want LIVE at 1", at, frozenBefore)
		}
		faulty.FailCurrent(errors.New("store down"))
		outsider.SetDraining(true)
		if err := outsider.Release(ctx, "relayed"); err != nil {
			t.Fatal(err)
		}
		stops["outsider"]()
		since := time.Now()
		readsBefore := dir.readsOf("relayed")

		// A fresh Join and a resume into a room nobody owns: both refused at once.
		fresh, resume := newDSTClient("fresh", "cold"), newDSTClient("resume", "cold")
		resume.cursor = 5
		fresh.connect(ctx, gw, 0)
		resume.connect(ctx, gw, 0)

		time.Sleep(30 * time.Second)
		synctest.Wait()
		for _, cl := range []*dstClient{fresh, resume} {
			cl.mu.Lock()
			state, errs := cl.state, cl.joinErrors
			cl.mu.Unlock()
			if state != joinFailed || errs != 1 {
				t.Fatalf("%s Join during a directory brownout: state %v after %d UNAVAILABLE answers, want refused once", cl.name, state, errs)
			}
		}
		watcher.mu.Lock()
		frozen := watcher.frozen
		watcher.mu.Unlock()
		if !frozen {
			t.Fatal("the watcher is not FROZEN during the brownout")
		}
		// The relay kept trying at its backoff pace: 200ms doubling to the 5s cap is ~10 reads in 30s.
		if n := dir.readsOf("relayed") - readsBefore; n < 3 || n > 15 {
			t.Fatalf("the frozen relay read the directory %d times in 30s of brownout, want 3..15 (retrying, backing off)", n)
		}
		if got := claims.claimants("cold", false); len(got) != 0 {
			t.Fatalf("nodes asked to claim an unowned room during the brownout: %v", got)
		}
		if got := claims.claimants("relayed", false); !slices.Equal(got, []string{"outsider"}) {
			t.Fatalf("nodes asked to claim the relayed room during the brownout: %v, want only the outsider's own", got)
		}
		for _, id := range fleet {
			if rpcs := pn.rpcsTo(id, since); len(rpcs) != 0 {
				t.Fatalf("fleet node %s was asked %v during the brownout, want nothing", id, rpcs)
			}
		}

		// The store answers again: the relay places the room on its primary within one capped retry.
		faulty.FailCurrent(nil)
		time.Sleep(relayRetryCap + time.Second)
		synctest.Wait()
		if l, ok, _ := store.Current(ctx, "relayed", time.Now()); !ok || l.Owner != primary.ID {
			t.Fatalf("after the brownout the room is owned by %q (live %v), want its primary %s", l.Owner, ok, primary.ID)
		}
		watcher.mu.Lock()
		frozen = watcher.frozen
		watcher.mu.Unlock()
		if frozen {
			t.Fatal("the watcher is still FROZEN one capped retry after the directory came back")
		}

		for _, cl := range []*dstClient{watcher, fresh, resume} {
			cl.disconnect()
		}
		stopGW()
		synctest.Wait()
	})
}

// rogueCoord is a node's lease view gone wrong: every claim and renewal it makes is granted, whatever the
// store says, so the node believes it owns any room it is asked to serve. Its leases carry the real owner's
// token. With a lower one the log's epoch would stop it before it reads a single event.
type rogueCoord struct{ coord.Coordinator }

func (r rogueCoord) Claim(
	ctx context.Context, roomID, owner, addr string, now time.Time, ttl time.Duration,
) (coord.Lease, bool, error) {
	l, ok, err := r.Coordinator.Claim(ctx, roomID, owner, addr, now, ttl)
	if err != nil || ok {
		return l, ok, err
	}
	return r.believe(ctx, roomID, owner, now, ttl)
}

func (r rogueCoord) Renew(
	ctx context.Context, roomID, owner string, now time.Time, ttl time.Duration,
) (coord.Lease, bool, error) {
	l, ok, err := r.Coordinator.Renew(ctx, roomID, owner, now, ttl)
	if err != nil || ok {
		return l, ok, err
	}
	return r.believe(ctx, roomID, owner, now, ttl)
}

func (r rogueCoord) believe(
	ctx context.Context, roomID, owner string, now time.Time, ttl time.Duration,
) (coord.Lease, bool, error) {
	l, _, err := r.Current(ctx, roomID, now)
	return coord.Lease{Owner: owner, Addr: owner, Expiry: now.Add(ttl), Token: l.Token}, err == nil, err
}

// rogueDir is a gateway's directory gone wrong: it names one node as every room's owner.
type rogueDir struct {
	coord.Coordinator
	node string
}

func (d rogueDir) Current(_ context.Context, _ string, now time.Time) (coord.Lease, bool, error) {
	return coord.Lease{Owner: d.node, Addr: d.node, Expiry: now.Add(time.Hour)}, true, nil
}

// W14 with the soft guard broken (X13a): two nodes both believe they own the room, and both are
// sent writes. "rogue" is granted every claim it makes whatever the store says, and gw-1's directory
// names it as the owner, so gw-1's presenter writes through it while gw-0's presenter writes through
// the real owner. Only the log's conditional Append stands between them. The run must still
// converge with every commit in the log exactly once, a contiguous log, and every client applying
// the same order by resume alone; and the guard must have refused a stale append at least once.
func TestDST_PlacementTwoBelieversTheLogStillFences(t *testing.T) {
	sweep(t, placedSeeds, func(t *testing.T, seed uint64) {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			room := fmt.Sprintf("class-%d", seed)
			store := coord.NewMemory()
			c := &placedCluster{
				t: t, store: store, claims: &claimRecorder{Coordinator: store, log: map[string][]claimRecord{}},
				log:     logstore.NewMemory(),
				appends: &appendRecorder{writers: map[string]map[uint64]string{}, refused: map[string]int{}},
				reg:     membership.NewMemory(), net: newPartNet(),
			}
			for _, id := range []string{"real", "rogue"} {
				var co coord.Coordinator = c.claims
				if id == "rogue" {
					co = rogueCoord{Coordinator: c.claims}
				}
				rt := roomruntime.New(&writerLog{LogStore: c.log, node: id, rec: c.appends}, fanout.NewMemory(),
					roomruntime.WithNodeID(id), roomruntime.WithAddr(id), roomruntime.WithCoordinator(co))
				rt.Start() // or the real owner loses the lease while nobody writes, and then only one believes
				defer rt.Stop()
				c.owners = append(c.owners, &placedOwner{id: id, rt: rt, stop: c.net.serve(id, rt), stopBeat: func() {}})
			}
			// The real owner holds the room's lease before the class starts.
			if _, _, err := c.owner("real").rt.Commit(ctx, room, "opener", 1, eventBody("k", "0")); err != nil {
				t.Fatal(err)
			}
			for i, dir := range []coord.Coordinator{store, rogueDir{Coordinator: store, node: "rogue"}} {
				loc := NewOwnerLocator(dir, WithLocatorHTTPClient(c.net.client(fmt.Sprintf("gw-%d", i))))
				srv := NewServer(DevAuthenticator{Header: "X"}, loc, WithRand(newLockedRand(seed^uint64(i)+1)))
				c.gws = append(c.gws, &placedGateway{name: fmt.Sprintf("gw-%d", i), srv: srv, stop: func() {}})
			}
			defer c.shutdown()

			r := &placedRun{
				t: t, ctx: ctx, c: c, rng: mathrand.New(mathrand.NewPCG(seed, seed^0x9e3779b97f4a7c15)),
				room: room, divergent: true, believers: true, primaries: []string{"real"},
			}
			p0, p1 := newDSTClient("presenter-0", room), newDSTClient("presenter-1", room)
			r.clients = []*dstClient{p0, p1}
			for i := range 2 + int(r.rng.Int64N(3)) {
				r.clients = append(r.clients, newDSTClient(fmt.Sprintf("watcher-%d", i), room))
			}
			// Each client stays on its gateway: a reconnect must not move presenter-1 off the rogue.
			for i, cl := range r.clients {
				cl.connect(ctx, c.gws[i%2].srv, i%2)
			}
			n := uint64(3 + r.rng.Int64N(4)) // each presenter's commits; tick hands the limit over under the lock
			// One more with each tick, so that the two write by turns. All at once, the first node would be
			// done before the second one has the room, and nobody would ever write on what is stale.
			sofar := uint64(0)
			upTo := func(cl *dstClient) uint64 {
				if cl == p0 || cl == p1 {
					return min(n, sofar)
				}
				return 0
			}
			converged := func() bool {
				if p0.numAcked() < int(n) || p1.numAcked() < int(n) {
					return false
				}
				head := c.head(room)
				for _, cl := range r.clients {
					if cl.at() != head {
						return false
					}
				}
				return true
			}
			done := false
			for deadline := time.Now().Add(placedBudget); !done && time.Now().Before(deadline); {
				synctest.Wait()
				if done = converged(); done {
					break
				}
				sofar++
				for _, cl := range r.clients {
					if !cl.connected() {
						cl.connect(ctx, c.gws[cl.gw].srv, cl.gw)
					}
					cl.tick(ctx, upTo(cl))
				}
				time.Sleep(placedTick)
			}
			if !done {
				t.Fatalf("seed %d did not converge: acked %d and %d of %d, head %d, cursors %v",
					seed, p0.numAcked(), p1.numAcked(), n, c.head(room), cursors(r.clients))
			}
			for _, cl := range r.clients {
				cl.disconnect()
			}
			synctest.Wait()
			r.check(map[*dstClient]uint64{p0: n, p1: n})
		})
	})
}
