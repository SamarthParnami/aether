package gateway

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/gen/aether/v1/aetherv1connect"
	"github.com/SamarthParnami/aether/go/internal/chaostest"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/fanout"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/ownerrpc"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

// The full-path fault matrix: real gateways (every per-connection goroutine, unmodified), real
// owners (roomruntime behind ownerrpc's Connect handler), one shared durable log and coordinator,
// SDK-faithful clients — all inside one testing/synctest bubble, so leases, backoffs, poll ticks and
// keepalives run on a fake clock and a 2-hour class costs milliseconds of wall time.
//
// Each run has three phases: CHAOS (the scenario injects its faults while presenters commit and
// everyone watches), HEAL (every fault off, every node back), CONVERGE (run until every commit is
// acked and every client is at the log head, or a deadline). Then the bubble is torn down — any
// goroutine still blocked is a leak synctest reports — and the checker asserts I1–I5 over the log,
// the append record, every "committed" reply and every client's applied stream.

const mxTTL = 10 * time.Second // roomruntime's default lease TTL; scenarios reason in multiples of it

type mxConfig struct {
	owners, gateways, rooms int
	presenters, watchers    int // per room
	quota                   int // commits per presenter during chaos
	mintMin, mintMax        time.Duration
	chaos                   time.Duration
	converge                time.Duration
	emptyRooms              bool // no bootstrap commit: clients first join an EMPTY room (cursor 0)
	slowWatchers            int
	slowDelay               time.Duration
	sockBuf                 int           // frames the gateway-side socket buffer holds (default 256, about 50 KB)
	sampleEvery             time.Duration // >0: read goroutines and heap this often during chaos (soak)
	ephemeral, malformed    bool
}

func (c mxConfig) withDefaults() mxConfig {
	def := func(v *int, d int) {
		if *v == 0 {
			*v = d
		}
	}
	def(&c.owners, 3)
	def(&c.gateways, 2)
	def(&c.rooms, 1)
	def(&c.presenters, 2)
	def(&c.watchers, 3)
	def(&c.quota, 10)
	def(&c.sockBuf, 256)
	if c.mintMin == 0 {
		c.mintMin, c.mintMax = 300*time.Millisecond, 3*time.Second
	}
	if c.chaos == 0 {
		c.chaos = 45 * time.Second
	}
	if c.converge == 0 {
		c.converge = 4 * time.Minute
	}
	return c
}

type mxLinkFaults struct {
	inDelay, inDup, outDelay, outDup float64
	maxDelay                         time.Duration
}

type mxOwner struct {
	slot, version int
	node, addr    string
	rt            *roomruntime.Runtime
	log           *chaostest.Log
	co            *chaostest.Coord
	gate          *chaostest.Gate
	stop          func()
	alive         bool
	draining      bool
}

type mxGateway struct {
	idx         int
	id          string
	srv         *Server
	co          *chaostest.Coord
	ctx         context.Context
	cancel      context.CancelFunc
	alive       bool
	gen         int
	unreachable bool // clients cannot reach it (a client↔gateway partition)
}

type mxCluster struct {
	seed   uint64
	cfg    mxConfig
	rng    *chaostest.Rand
	prof   *chaostest.Profile
	clocks *chaostest.Clocks
	mem    *logstore.Memory
	co     *chaostest.CheckedCoord
	book   *chaostest.AppendBook
	fan    *chaostest.Fanout
	efan   *chaostest.EphemeralFanout
	net    *chaostest.Net
	secret []byte
	rooms  []string

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup // fault loops, delayed writes, the placer
	cwg    sync.WaitGroup // clients

	stormSync atomic.Bool

	// chaosMu makes a fault action and Heal mutually exclusive, so nothing scheduled during the chaos
	// phase (a delayed restart, a thaw) can fire into the convergence phase.
	chaosMu  sync.Mutex
	healed   bool
	chaosEnd time.Time

	mu       sync.Mutex
	owners   []*mxOwner
	gws      []*mxGateway
	taps     []*mxTap
	clients  []*mxClient
	counters map[string]int
	linkF    mxLinkFaults
	links    map[*mxClient]*mxLink
}

func newMXCluster(seed uint64, cfg mxConfig) *mxCluster {
	rng := chaostest.NewRand(seed)
	prof := chaostest.NewProfile()
	clocks := chaostest.NewClocks(time.Now)
	cl := &mxCluster{
		seed: seed, cfg: cfg, rng: rng, prof: prof, clocks: clocks,
		mem:      logstore.NewMemory(),
		book:     chaostest.NewAppendBook(),
		secret:   []byte(fmt.Sprintf("dst-cluster-secret-%d", seed)),
		counters: map[string]int{},
		links:    map[*mxClient]*mxLink{},
	}
	cl.co = chaostest.NewCheckedCoord(coord.NewMemory(), clocks)
	cl.fan = chaostest.NewFanout(rng.Fork(), prof)
	cl.efan = chaostest.NewEphemeralFanout(rng.Fork(), prof)
	cl.net = chaostest.NewNet(rng.Fork(), prof)
	cl.ctx, cl.cancel = context.WithCancel(context.Background())
	for i := 0; i < cfg.rooms; i++ {
		cl.rooms = append(cl.rooms, fmt.Sprintf("room-%d", i))
	}
	for i := 0; i < cfg.owners; i++ {
		cl.owners = append(cl.owners, &mxOwner{slot: i})
		cl.startOwner(cl.owners[i])
	}
	for i := 0; i < cfg.gateways; i++ {
		cl.gws = append(cl.gws, &mxGateway{idx: i, id: fmt.Sprintf("gw-%d", i)})
		cl.startGateway(cl.gws[i])
	}
	return cl
}

func (cl *mxCluster) count(name string) { cl.add(name, 1) }

func (cl *mxCluster) add(name string, n int) {
	cl.mu.Lock()
	cl.counters[name] += n
	cl.mu.Unlock()
}

func (cl *mxCluster) link() mxLinkFaults {
	cl.mu.Lock()
	defer cl.mu.Unlock()
	return cl.linkF
}

func (cl *mxCluster) setLink(f mxLinkFaults) { cl.mu.Lock(); cl.linkF = f; cl.mu.Unlock() }

// ---- owners ---------------------------------------------------------------------------------------

func (cl *mxCluster) startOwner(o *mxOwner) {
	o.node = fmt.Sprintf("owner-%d", o.slot)
	if o.version > 0 {
		o.node = fmt.Sprintf("owner-%d.v%d", o.slot, o.version)
	}
	o.addr = o.node
	o.log = chaostest.NewLog(cl.mem, o.node, cl.co, cl.clocks, cl.book, cl.rng.Fork(), cl.prof)
	o.co = chaostest.NewCoord(cl.co, cl.rng.Fork(), cl.prof)
	o.gate = chaostest.NewGate()
	o.rt = roomruntime.New(o.log, cl.fan,
		roomruntime.WithNodeID(o.node), roomruntime.WithAddr(o.addr),
		roomruntime.WithCoordinator(o.co), roomruntime.WithEphemeralFanout(cl.efan),
		roomruntime.WithClock(cl.clocks.Func(o.node)))
	mux := http.NewServeMux()
	mux.Handle(aetherv1connect.NewRoomServiceHandler(ownerrpc.NewServer(o.rt)))
	o.stop = cl.net.Serve(o.addr, mux, o.gate)
	o.alive, o.draining = true, false
}

// killOwner is a hard crash: nothing the process does afterwards reaches the store or the
// coordinator, its calls are reset, and its lease is left to lapse.
func (cl *mxCluster) killOwnerLocked(o *mxOwner) {
	if !o.alive {
		return
	}
	o.alive = false
	o.log.Kill()
	o.co.Kill()
	o.stop()
	cl.counters["owner.kills"]++
}

func (cl *mxCluster) killOwner(o *mxOwner, restartAfter time.Duration) {
	cl.mu.Lock()
	cl.killOwnerLocked(o)
	cl.mu.Unlock()
	cl.restartOwnerAfter(o, restartAfter)
}

func (cl *mxCluster) restartOwnerAfter(o *mxOwner, d time.Duration) {
	cl.after(d, func() {
		cl.mu.Lock()
		defer cl.mu.Unlock()
		if !o.alive {
			cl.startOwner(o)
			cl.counters["owner.restarts"]++
		}
	})
}

// ownerOf returns the live owner currently holding room's lease (by true time), or nil.
func (cl *mxCluster) ownerOf(room string) *mxOwner {
	l, ok, err := cl.co.Current(context.Background(), room, cl.clocks.True())
	if err != nil || !ok {
		return nil
	}
	cl.mu.Lock()
	defer cl.mu.Unlock()
	for _, o := range cl.owners {
		if o.alive && o.node == l.Owner {
			return o
		}
	}
	return nil
}

func (cl *mxCluster) liveOwners(except *mxOwner) []*mxOwner {
	cl.mu.Lock()
	defer cl.mu.Unlock()
	var out []*mxOwner
	for _, o := range cl.owners {
		if o.alive && o != except {
			out = append(out, o)
		}
	}
	return out
}

func (cl *mxCluster) randomOwner(except *mxOwner) *mxOwner {
	live := cl.liveOwners(except)
	if len(live) == 0 {
		return nil
	}
	return live[cl.rng.IntN(len(live))]
}

func (cl *mxCluster) freezeOwner(o *mxOwner, d time.Duration) {
	o.co.SetFrozen(true)
	o.gate.Freeze()
	cl.count("owner.freezes")
	cl.after(d, func() {
		o.co.SetFrozen(false)
		o.gate.Thaw()
	})
}

// ---- gateways -------------------------------------------------------------------------------------

func (cl *mxCluster) startGateway(g *mxGateway) {
	g.co = chaostest.NewCoord(cl.co, cl.rng.Fork(), cl.prof)
	g.srv = NewServer(DevAuthenticator{Header: "X-Aether-Principal"},
		NewOwnerLocator(g.co,
			WithLocatorHTTPClient(cl.net.Client(g.id)),
			WithLocatorClock(cl.clocks.Func(g.id))),
		WithRand(newLockedRand(cl.seed^uint64(g.idx+1)*0x9e37)),
		WithClientIDSecret(cl.secret))
	g.ctx, g.cancel = context.WithCancel(cl.ctx)
	g.alive = true
	g.gen++
}

func (cl *mxCluster) killGatewayLocked(g *mxGateway) {
	if !g.alive {
		return
	}
	g.alive = false
	g.gen++
	g.cancel()
	cl.net.CutFrom(g.id)
	cl.counters["gateway.kills"]++
}

func (cl *mxCluster) killGateway(g *mxGateway, restartAfter time.Duration) {
	cl.mu.Lock()
	cl.killGatewayLocked(g)
	cl.mu.Unlock()
	cl.after(restartAfter, func() {
		cl.mu.Lock()
		defer cl.mu.Unlock()
		if !g.alive {
			cl.startGateway(g)
			cl.counters["gateway.restarts"]++
		}
	})
}

func (cl *mxCluster) gatewayKilled(l *mxLink) bool {
	cl.mu.Lock()
	defer cl.mu.Unlock()
	g := cl.gws[l.gw]
	return g.gen != l.gen
}

func (cl *mxCluster) randomGateway() *mxGateway {
	cl.mu.Lock()
	defer cl.mu.Unlock()
	var live []*mxGateway
	for _, g := range cl.gws {
		if g.alive {
			live = append(live, g)
		}
	}
	if len(live) == 0 {
		return nil
	}
	return live[cl.rng.IntN(len(live))]
}

var errNoGateway = errors.New("dst: no reachable gateway")

// dial connects c to a random reachable gateway (a load balancer's choice).
func (cl *mxCluster) dial(_ context.Context, c *mxClient) (*mxLink, func(), error) {
	cl.mu.Lock()
	var live []*mxGateway
	for _, g := range cl.gws {
		if g.alive && !g.unreachable {
			live = append(live, g)
		}
	}
	if len(live) == 0 {
		cl.mu.Unlock()
		return nil, nil, errNoGateway
	}
	g := live[cl.rng.IntN(len(live))]
	srv, gctx, gen := g.srv, g.ctx, g.gen
	client, server := newFramePipe()
	tap := &mxTap{frameConn: newMXSock(server, cl.cfg.sockBuf), gw: g.id}
	cl.taps = append(cl.taps, tap)
	link := &mxLink{pipe: client, gw: g.idx, gen: gen, cl: cl}
	cl.links[c] = link
	cl.mu.Unlock()

	connCtx, cancel := context.WithCancel(gctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		newConn(srv, mxPrincipal(c.principal), tap).run(connCtx)
	}()
	return link, func() {
		cancel()
		_ = client.Close()
		<-done
		cl.mu.Lock()
		if cl.links[c] == link {
			delete(cl.links, c)
		}
		cl.mu.Unlock()
	}, nil
}

// cutLinks cuts a fraction of the live client connections (wifi blips, a NAT rebind).
func (cl *mxCluster) cutLinks(frac float64, onlyGW int) int {
	cl.mu.Lock()
	var cut []*mxLink
	for _, l := range cl.links {
		if (onlyGW < 0 || l.gw == onlyGW) && cl.rng.Chance(frac) {
			cut = append(cut, l)
		}
	}
	cl.counters["link.cuts"] += len(cut)
	cl.mu.Unlock()
	for _, l := range cut {
		l.Cut()
	}
	return len(cut)
}

// ---- control plane --------------------------------------------------------------------------------

// placer stands in for placement (P5/P6, not merged yet): a room with no live lease is handed to a
// random live, unfrozen, non-draining owner by asking it for a snapshot — which claims the room and
// rebuilds it from the log, exactly the call a placing gateway will make.
func (cl *mxCluster) placer() {
	defer cl.wg.Done()
	cl.net.Exempt("placer")
	ep := cl.net.Client("placer")
	for sleepCtx(cl.ctx, 250*time.Millisecond) {
		for _, room := range cl.rooms {
			if _, ok, _ := cl.co.Current(cl.ctx, room, cl.clocks.True()); ok {
				continue
			}
			cl.mu.Lock()
			var cands []*mxOwner
			for _, o := range cl.owners {
				if o.alive && !o.draining && !o.gate.Frozen() {
					cands = append(cands, o)
				}
			}
			cl.mu.Unlock()
			if len(cands) == 0 {
				continue
			}
			o := cands[cl.rng.IntN(len(cands))]
			ctx, cancel := context.WithTimeout(cl.ctx, 2*time.Second)
			_, err := aetherv1connect.NewRoomServiceClient(ep, "http://"+o.addr).GetSnapshot(ctx,
				connect.NewRequest(&aetherv1.GetSnapshotRequest{RoomId: room}))
			cancel()
			if err == nil {
				cl.count("placer.placed")
			}
		}
	}
}

// after runs fn after d, unless the cluster has healed by then.
func (cl *mxCluster) after(d time.Duration, fn func()) {
	cl.wg.Add(1)
	go func() {
		defer cl.wg.Done()
		if !sleepCtx(cl.ctx, d) {
			return
		}
		cl.chaosMu.Lock()
		defer cl.chaosMu.Unlock()
		if !cl.healed {
			fn()
		}
	}()
}

// do runs fn now unless the cluster has healed — for multi-step faults (a rolling deploy) that sleep
// between steps and must not hold chaosMu while they do.
func (cl *mxCluster) do(fn func()) bool {
	cl.chaosMu.Lock()
	defer cl.chaosMu.Unlock()
	if cl.healed {
		return false
	}
	fn()
	return true
}

// loop runs fn at random intervals in [lo,hi] until the chaos phase ends.
func (cl *mxCluster) loop(lo, hi time.Duration, fn func()) {
	cl.wg.Add(1)
	go func() {
		defer cl.wg.Done()
		for {
			if !sleepCtx(cl.ctx, cl.rng.Between(lo, hi)) {
				return
			}
			cl.chaosMu.Lock()
			if cl.healed || !time.Now().Before(cl.chaosEnd) {
				cl.chaosMu.Unlock()
				return
			}
			fn()
			cl.chaosMu.Unlock()
		}
	}()
}

// heal turns every fault off and brings every node back, then stops minting: from here the system
// owes every client every commit and the log head, with nothing in the way.
func (cl *mxCluster) heal() {
	cl.chaosMu.Lock()
	defer cl.chaosMu.Unlock()
	cl.healed = true
	cl.prof.Heal()
	cl.net.HealAll()
	cl.net.DisarmAll()
	cl.clocks.Reset()
	cl.stormSync.Store(false)
	cl.setLink(mxLinkFaults{})

	cl.mu.Lock()
	defer cl.mu.Unlock()
	for _, o := range cl.owners {
		o.log.Disarm()
		o.log.SetCut(false)
		o.co.SetCut(false)
		o.co.SetFrozen(false)
		o.gate.Thaw()
		if o.draining && o.alive {
			// A rolling deploy cut short: finish replacing this owner.
			cl.killOwnerLocked(o)
			o.version++
		}
		if !o.alive {
			cl.startOwner(o)
		}
	}
	for _, g := range cl.gws {
		g.unreachable = false
		g.co.SetCut(false)
		if !g.alive {
			cl.startGateway(g)
		}
	}
	for _, c := range cl.clients {
		c.mu.Lock()
		c.stopMint = true
		c.mu.Unlock()
	}
}

// ---- running a scenario -------------------------------------------------------------------------

type mxResult struct {
	violations []string
	counters   map[string]int
	heads      []uint64
	wall       time.Duration
	samples    []mxSample // with cfg.sampleEvery: the process over the chaos phase (see the soak test)
}

// mxSample is one reading of the whole test process, taken after a forced GC.
type mxSample struct {
	at         time.Duration // fake time since the chaos phase started
	goroutines int
	heapBytes  uint64
	appends    int // appends landed in the log so far (the harness keeps every one: heap grows with them)
}

type mxScenario struct {
	name  string
	rows  string // the WORST-CASES rows it covers
	cfg   mxConfig
	chaos func(cl *mxCluster)
	teeth []string // counters that must be > 0 summed over a sweep (the faults actually fired)
	seeds int      // default seed count (AETHER_DST_SEEDS overrides); 0 = mxDefaultSeeds
}

func runMX(t *testing.T, sc mxScenario, seed uint64) mxResult {
	var res mxResult
	start := time.Now()
	synctest.Test(t, func(t *testing.T) {
		res = runMXInBubble(t, sc, seed)
	})
	res.wall = time.Since(start)
	return res
}

func runMXInBubble(t *testing.T, sc mxScenario, seed uint64) mxResult {
	cfg := sc.cfg.withDefaults()
	cl := newMXCluster(seed, cfg)
	bg := context.Background()

	// Bootstrap: each room gets one commit on a random owner, so a client's first join lands on a
	// non-empty room and its cursor is never 0 afterwards (from_seq 0 means "fresh join").
	if !cfg.emptyRooms {
		for _, room := range cl.rooms {
			o := cl.owners[cl.rng.IntN(len(cl.owners))]
			if _, applied, err := o.rt.Commit(bg, room, "bootstrap", 1, &aetherv1.EventBody{
				Kind: &aetherv1.EventBody_KvSet{KvSet: &aetherv1.KeyValueSet{Key: "boot", Value: []byte("boot")}},
			}); err != nil || !applied {
				t.Fatalf("bootstrap %s: applied=%v err=%v", room, applied, err)
			}
		}
	}

	cl.wg.Add(1)
	go cl.placer()

	n := 0
	for _, room := range cl.rooms {
		for p := 0; p < cfg.presenters; p++ {
			c := newMXClient(cl, fmt.Sprintf("p%d", n), room, true)
			c.quota, c.mintMin, c.mintMax = cfg.quota, cfg.mintMin, cfg.mintMax
			c.ephemeral, c.malformed = cfg.ephemeral, cfg.malformed
			cl.clients = append(cl.clients, c)
			n++
		}
		for w := 0; w < cfg.watchers; w++ {
			c := newMXClient(cl, fmt.Sprintf("w%d", n), room, false)
			if w < cfg.slowWatchers {
				c.slow = cfg.slowDelay
			}
			c.malformed = cfg.malformed && w == 0
			cl.clients = append(cl.clients, c)
			n++
		}
	}
	cctx, ccancel := context.WithCancel(cl.ctx)
	for _, c := range cl.clients {
		cl.cwg.Add(1)
		go func(c *mxClient) {
			defer cl.cwg.Done()
			if sleepCtx(cctx, cl.rng.Dur(2*time.Second)) {
				c.run(cctx)
			}
		}(c)
	}

	// CHAOS.
	cl.chaosEnd = time.Now().Add(cfg.chaos)
	if sc.chaos != nil {
		sc.chaos(cl)
	}
	var samples []mxSample
	if cfg.sampleEvery > 0 {
		chaosStart := time.Now()
		for time.Until(cl.chaosEnd) > cfg.sampleEvery {
			time.Sleep(cfg.sampleEvery)
			runtime.GC()
			var ms runtime.MemStats
			runtime.ReadMemStats(&ms)
			samples = append(samples, mxSample{
				at: time.Since(chaosStart), goroutines: runtime.NumGoroutine(), heapBytes: ms.HeapAlloc,
				appends: cl.book.Stats().Appends,
			})
		}
	}
	time.Sleep(time.Until(cl.chaosEnd))

	// HEAL + CONVERGE.
	cl.heal()
	// How far behind the slow readers are at the heal: the catch-up the converge phase must do.
	for _, c := range cl.clients {
		if c.slow == 0 {
			continue
		}
		head, err := cl.mem.Head(bg, c.room)
		c.mu.Lock()
		lag := int(head) - int(c.cursor)
		c.mu.Unlock()
		if err == nil {
			cl.mu.Lock()
			cl.counters["client.slowLagAtHeal"] = max(cl.counters["client.slowLagAtHeal"], lag)
			cl.mu.Unlock()
		}
	}
	converged := false
	deadline := time.Now().Add(cfg.converge)
	for !converged && time.Now().Before(deadline) {
		time.Sleep(500 * time.Millisecond)
		converged = cl.allSettled()
	}
	if converged {
		// Stay settled for a while: nothing may move once every commit is acked.
		time.Sleep(5 * time.Second)
		converged = cl.allSettled()
	}

	// Tear down. Every goroutine in the bubble must exit; synctest fails the test on a leak.
	ccancel()
	cl.cwg.Wait()
	cl.cancel()
	cl.mu.Lock()
	for _, g := range cl.gws {
		cl.killGatewayLocked(g)
	}
	for _, o := range cl.owners {
		cl.killOwnerLocked(o)
	}
	cl.mu.Unlock()
	cl.wg.Wait()

	res := cl.verdict(converged)
	res.samples = samples
	return res
}

func (cl *mxCluster) heads() map[string]uint64 {
	out := map[string]uint64{}
	for _, room := range cl.rooms {
		h, _ := cl.mem.Head(context.Background(), room)
		out[room] = h
	}
	return out
}

func (cl *mxCluster) allSettled() bool {
	heads := cl.heads()
	for _, c := range cl.clients {
		if !c.settled(heads[c.room]) {
			return false
		}
	}
	return true
}

func (cl *mxCluster) verdict(converged bool) mxResult {
	res := mxResult{counters: map[string]int{}}
	bg := context.Background()
	heads := cl.heads()
	if !converged {
		var stuck []string
		for _, c := range cl.clients {
			c.mu.Lock()
			if !c.joinedOnce || len(c.queue) != 0 || c.cursor != heads[c.room] {
				stuck = append(stuck, fmt.Sprintf("%s(cursor %d/%d, %d un-acked, joined=%v)",
					c.name, c.cursor, heads[c.room], len(c.queue), c.joinedOnce))
			}
			c.mu.Unlock()
		}
		res.violations = append(res.violations, fmt.Sprintf(
			"did not converge within %v of healing: %v", cl.cfg.converge, stuck))
	}

	appends := cl.book.Records()
	committed := cl.net.CommittedReplies()
	for _, room := range cl.rooms {
		events, err := cl.mem.Read(bg, room, 0)
		if err != nil {
			res.violations = append(res.violations, err.Error())
			continue
		}
		res.heads = append(res.heads, uint64(len(events)))
		in := chaostest.CheckInput{Room: room, Log: events, TagOf: tagOf}
		for _, a := range appends {
			if a.Room == room {
				in.Appends = append(in.Appends, a)
				if a.Superseded {
					res.counters["log.zombieWrites"]++
				}
			}
		}
		for _, c := range committed {
			if c.RoomID == room {
				in.Committed = append(in.Committed, c)
			}
		}
		for _, c := range cl.clients {
			if c.room == room {
				in.Clients = append(in.Clients, c.report())
			}
		}
		res.violations = append(res.violations, chaostest.CheckRoom(in)...)

		// Convergence from the log alone: a brand-new node rebuilds to the same head and state.
		obs := roomruntime.New(cl.mem, fanout.NewMemory(), roomruntime.WithNodeID("observer"),
			roomruntime.WithCoordinator(coord.NewMemory()))
		j, err := obs.Join(bg, room)
		switch {
		case err != nil:
			res.violations = append(res.violations, fmt.Sprintf("room %s: observer rebuild: %v", room, err))
		case j.GetCurrentSeq() != uint64(len(events)):
			res.violations = append(res.violations, fmt.Sprintf("room %s: observer rebuilt to %d, log head %d",
				room, j.GetCurrentSeq(), len(events)))
		}
	}
	lives := map[[2]string]int{}
	for _, tap := range cl.taps {
		if v := tap.violation(); v != "" {
			res.violations = append(res.violations, "gateway delivery out of order on one connection: "+v)
		}
		tap.mu.Lock()
		lives[[2]string{tap.gw, tap.room}] += tap.lives
		res.counters["gateway.liveFrames"] += tap.lives
		res.counters["gateway.frozenFrames"] += tap.frozens
		tap.mu.Unlock()
	}
	// I5 (no false LIVE): a relay may report a room LIVE only after an owner actually served its
	// subscription. A LIVE on a refused or failed subscribe makes every retry against a dead-but-
	// still-leased owner flap FROZEN→LIVE, resets the relay backoff (a herd of directory reads at the
	// worst moment) and makes clients re-send their pending commit on every flap.
	for k, n := range lives {
		if served := cl.net.ServedSubscribes(k[0], k[1]); n > served {
			res.violations = append(res.violations, fmt.Sprintf(
				"%s sent %d LIVE frames for room %s but owners served only %d of its subscriptions (false LIVE)",
				k[0], n, k[1], served))
		}
	}
	for _, c := range cl.clients {
		c.mu.Lock()
		res.violations = append(res.violations, c.protoErrs...)
		s := c.st
		c.mu.Unlock()
		for k, v := range map[string]int{
			"client.reconnects": s.reconnects, "client.resends": s.resends, "client.nacks": s.nacks,
			"client.dupDeliveries": s.dupDeliveries, "client.frozen": s.frozen, "client.live": s.live,
			"client.serverDrops": s.serverDrops, "client.cutByLink": s.cutByLink,
			"client.ephemerals": s.ephemerals, "client.malformedSent": s.malformedSent,
			"client.invalidSeen": s.invalidSeen, "client.sdkWouldGiveUp": s.sdkWouldGiveUp,
			"client.dialFails": s.dialFails,
		} {
			res.counters[k] += v
		}
		if s.maxAttempts > res.counters["client.maxAttempts"] {
			res.counters["client.maxAttempts"] = s.maxAttempts
		}
		if c.slow > 0 {
			res.counters["client.slowServerDrops"] += s.serverDrops
		}
	}
	res.violations = append(res.violations, cl.co.Violations()...)

	cl.mu.Lock()
	for k, v := range cl.counters {
		res.counters[k] += v
	}
	cl.mu.Unlock()
	ns := cl.net.Stats()
	ls := cl.book.Stats()
	fs, es := cl.fan.Stats(), cl.efan.Stats()
	for k, v := range map[string]int{
		"net.refused": ns.Refused, "net.partitioned": ns.Partitioned, "net.droppedReq": ns.DroppedReq,
		"net.droppedResp": ns.DroppedResp, "net.duplicated": ns.Duplicated, "net.delayed": ns.Delayed,
		"net.streamsCut": ns.StreamsCut, "net.killedCalls": ns.KilledCalls, "net.frozenWaits": ns.FrozenWaits,
		"net.gwKilledMidWrite": ns.GatewayKilledMidWrite, "net.gwKillLanded": ns.GatewayKillLanded,
		"log.appends": ls.Appends, "log.conflicts": ls.Conflicts, "log.throttled": ls.Throttled,
		"log.refused": ls.Refused, "log.ambiguous": ls.Ambiguous, "log.readErrs": ls.ReadErrs, "log.cut": ls.Cut,
		"log.killedMidWrite": ls.KilledMidWrite, "log.killedLanded": ls.KilledLanded,
		"log.killedInRebuild": ls.KilledInRebuild,
		"fanout.dropped":      fs.Dropped + es.Dropped, "fanout.duplicated": fs.Duplicated + es.Duplicated,
		"fanout.delayed": fs.Delayed + es.Delayed, "fanout.lostDown": fs.LostDown + es.LostDown,
		"fanout.wipes": fs.Wipes, "fanout.lostToWipe": fs.LostToWipe + es.LostToWipe,
		"coord.dualBeliefs": cl.co.DualBeliefs(), "coord.takeovers": cl.co.Takeovers(),
		"clients": len(cl.clients),
	} {
		res.counters[k] += v
	}
	for _, o := range cl.owners {
		res.counters["coord.nodeErrors"] += o.co.Errors()
	}
	for _, g := range cl.gws {
		res.counters["coord.gatewayErrors"] += g.co.Errors()
	}
	res.counters["net.duplicateReplies"] = ns.DuplicateReplies
	var maxHead uint64
	for _, h := range res.heads {
		maxHead = max(maxHead, h)
	}
	res.counters["log.maxHead"] = int(maxHead)
	sort.Strings(res.violations)
	return res
}

// mxPrincipal is the principal a dev handshake for id gets, built by DevAuthenticator as
// devPrincipal does, but callable off the test goroutine. It carries whatever room access a dev
// principal has (every room, once principals are scoped to rooms), so no Join is refused for want
// of it.
func mxPrincipal(id string) Principal {
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	r.Header.Set("X-Aether-Principal", id)
	p, err := DevAuthenticator{Header: "X-Aether-Principal"}.Authenticate(context.Background(), r)
	if err != nil {
		panic(fmt.Sprintf("dev principal %q: %v", id, err)) // only an empty id fails, and no client has one
	}
	return p
}
