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
	"google.golang.org/protobuf/proto"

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
	presenters, watchers    int           // per room
	quota                   int           // commits per presenter during chaos
	mintMin, mintMax        time.Duration // explicit spacing; 0 = quota spread over the chaos window
	chaos                   time.Duration
	converge                time.Duration
	emptyRooms              bool // no bootstrap commit: clients first join an EMPTY room (cursor 0)
	slowWatchers            int
	slowDelay               time.Duration
	sockBuf                 int           // frames the gateway-side socket buffer holds (default 256, about 50 KB)
	sampleEvery             time.Duration // >0: read goroutines and heap this often during chaos (soak)
	ephemeral, malformed    bool
	overCap                 bool // presenters also send commits over the event body cap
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
	// mintMin 0 (the default) spreads each presenter's quota over the whole chaos window, one commit
	// in each of quota equal slices, so the log is busy until the faults stop (a quota spent in the
	// first seconds would let every fault hit a quiet log).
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
	inc           int // incarnations started, for its rng streams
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
	seed uint64
	cfg  mxConfig
	// root is the seed's root stream. Nothing draws from it directly: every independent actor (a
	// client, a fault loop, a node incarnation, the placer, a network endpoint, a fan-out room) draws
	// from its own named stream (root.Derive), so what one goroutine draws never depends on what
	// another drew first. synctest pins time, not interleaving; see TestDST_MatrixTraceIsDeterministic.
	root   *chaostest.Rand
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
	// chaosOn is true only while the chaos phase runs: a kill counts toward a scenario's teeth only
	// then (never the heal's replacements or the teardown's).
	chaosOn atomic.Bool
	loops   int // fault loops registered, naming their rng streams (setup is sequential)

	start     time.Time         // fake time the cluster was built
	healAt    time.Time         // fake time of the heal
	healHeads map[string]uint64 // each room's log head at the heal
	healRecs  int               // appends recorded before the heal (the book is in landing order)

	traceMu sync.Mutex
	trace   []string // every fault action, in order, with its fake time

	// chaosMu makes a fault action and Heal mutually exclusive, so nothing scheduled during the chaos
	// phase (a delayed restart, a thaw) can fire into the convergence phase.
	chaosMu  sync.Mutex
	healed   bool
	chaosEnd time.Time

	mu       sync.Mutex
	down     bool // tearing down: nothing restarts any more
	owners   []*mxOwner
	gws      []*mxGateway
	taps     []*mxTap
	clients  []*mxClient
	counters map[string]int
	linkF    mxLinkFaults
	links    map[*mxClient]*mxLink
}

func newMXCluster(seed uint64, cfg mxConfig) *mxCluster {
	root := chaostest.NewRand(seed)
	prof := chaostest.NewProfile()
	clocks := chaostest.NewClocks(time.Now)
	cl := &mxCluster{
		seed: seed, cfg: cfg, root: root, prof: prof, clocks: clocks, start: time.Now(),
		mem:      logstore.NewMemory(),
		book:     chaostest.NewAppendBook(),
		secret:   []byte(fmt.Sprintf("dst-cluster-secret-%d", seed)),
		counters: map[string]int{},
		links:    map[*mxClient]*mxLink{},
	}
	cl.co = chaostest.NewCheckedCoord(coord.NewMemory(), clocks)
	cl.fan = chaostest.NewFanout(root.Derive("fanout"), prof)
	cl.efan = chaostest.NewEphemeralFanout(root.Derive("efanout"), prof)
	cl.net = chaostest.NewNet(root.Derive("net"), prof)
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

// tracef records one fault action at the current fake time. Three kinds of line:
//   - "= " SCHEDULE: a fault loop's step, the storm's picks, the heal. Their times and order are a
//     function of the seed alone.
//   - "~ " TRIGGERED: a kill, which fires from a timer or at the target's next write or rebuild.
//   - anything else: an ACTION a step took. What it does and to whom depend on the cluster's state
//     at that moment (who owns the room, who is alive), so on the goroutine interleaving too.
//
// See TestDST_MatrixTraceIsDeterministic.
func (cl *mxCluster) tracef(format string, args ...any) {
	at := time.Since(cl.start)
	line := fmt.Sprintf("%9.3fs ", at.Seconds()) + fmt.Sprintf(format, args...)
	cl.traceMu.Lock()
	cl.trace = append(cl.trace, line)
	cl.traceMu.Unlock()
}

func (cl *mxCluster) traceLines() []string {
	cl.traceMu.Lock()
	defer cl.traceMu.Unlock()
	return append([]string(nil), cl.trace...)
}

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
	o.inc++
	stream := fmt.Sprintf("owner/%d/%d", o.slot, o.inc)
	o.log = chaostest.NewLog(cl.mem, o.node, cl.co, cl.clocks, cl.book, cl.root.Derive(stream+"/log"), cl.prof)
	o.co = chaostest.NewCoord(cl.co, cl.root.Derive(stream+"/coord"), cl.prof)
	o.gate = chaostest.NewGate()
	o.rt = roomruntime.New(o.log, cl.fan,
		roomruntime.WithNodeID(o.node), roomruntime.WithAddr(o.addr),
		roomruntime.WithCoordinator(o.co), roomruntime.WithEphemeralFanout(cl.efan),
		roomruntime.WithClock(cl.clocks.Func(o.node)))
	// A runtime with a lease-renewal loop (#101) runs it, as the binary does; on a runtime without
	// one (main today: claim-on-serve only) this is a no-op.
	if l, ok := any(o.rt).(renewalLoop); ok {
		l.Start()
	}
	mux := http.NewServeMux()
	mux.Handle(aetherv1connect.NewRoomServiceHandler(ownerrpc.NewServer(o.rt)))
	o.stop = cl.net.Serve(o.addr, mux, o.gate)
	o.alive, o.draining = true, false
}

// renewalLoop is the runtime's background lease renewal, where it has one.
type renewalLoop interface {
	Start()
	Stop()
}

// killOwnerLocked is a hard crash: nothing the process does afterwards reaches the store or the
// coordinator, its calls are reset, and its lease is left to lapse. Only a kill made while the chaos
// phase runs counts as owner.kills (the teeth); the heal's replacements and the teardown do not.
func (cl *mxCluster) killOwnerLocked(o *mxOwner, why string) {
	if !o.alive {
		return
	}
	o.alive = false
	o.log.Kill()
	o.co.Kill()
	o.stop()
	if l, ok := any(o.rt).(renewalLoop); ok {
		// Stop waits for an in-flight renewal pass, which can need the runtime mutex an armed kill
		// is running under: stop the dead process's loop off this goroutine.
		cl.wg.Add(1)
		go func() { defer cl.wg.Done(); l.Stop() }()
	}
	switch why {
	case "chaos":
		cl.counters["owner.kills"]++
	case "late":
		cl.counters["owner.lateKills"]++
	}
}

// killOwner kills o from a fault (a loop, a timer, or an armed kill firing inside the runtime) and
// restarts it after restartAfter. An armed kill can fire just after the heal (it was taken from
// the arm a moment before the heal disarmed it); the heal promised every node back, so such a late
// kill restarts the node at once. It never blocks: an armed kill runs under the runtime's mutex.
func (cl *mxCluster) killOwner(o *mxOwner, restartAfter time.Duration) {
	cl.mu.Lock()
	late := !cl.chaosOn.Load()
	why := "chaos"
	if late {
		why = "late"
	}
	node := o.node
	cl.killOwnerLocked(o, why)
	cl.mu.Unlock()
	cl.tracef("~ kill owner %s (%s), restart in %v", node, why, restartAfter)
	if late {
		cl.reviveLate(func() {
			if !o.alive {
				cl.startOwner(o)
			}
		})
		return
	}
	cl.restartOwnerAfter(o, restartAfter)
}

// reviveLate runs fn under chaosMu and cl.mu (the lock order every restart uses) on its own
// goroutine, unless the cluster is being torn down.
func (cl *mxCluster) reviveLate(fn func()) {
	cl.wg.Add(1)
	go func() {
		defer cl.wg.Done()
		cl.chaosMu.Lock()
		defer cl.chaosMu.Unlock()
		cl.mu.Lock()
		defer cl.mu.Unlock()
		if !cl.down {
			fn()
		}
	}()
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

func (cl *mxCluster) randomOwner(r *chaostest.Rand, except *mxOwner) *mxOwner {
	live := cl.liveOwners(except)
	if len(live) == 0 {
		return nil
	}
	return live[r.IntN(len(live))]
}

// ownerParts reads the fields a restart replaces, under cl.mu.
func (cl *mxCluster) ownerParts(o *mxOwner) (node, addr string, log *chaostest.Log, co *chaostest.Coord, gate *chaostest.Gate) {
	cl.mu.Lock()
	defer cl.mu.Unlock()
	return o.node, o.addr, o.log, o.co, o.gate
}

func (cl *mxCluster) freezeOwner(o *mxOwner, d time.Duration) {
	node, _, _, co, gate := cl.ownerParts(o)
	co.SetFrozen(true)
	gate.Freeze()
	cl.count("owner.freezes")
	cl.tracef("freeze owner %s for %v", node, d)
	cl.after(d, func() { // thaw exactly what was frozen, even if o restarted meanwhile
		co.SetFrozen(false)
		gate.Thaw()
	})
}

// ---- gateways -------------------------------------------------------------------------------------

func (cl *mxCluster) startGateway(g *mxGateway) {
	g.co = chaostest.NewCoord(cl.co, cl.root.Derive(fmt.Sprintf("gw/%d/%d/coord", g.idx, g.gen)), cl.prof)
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

// killGatewayLocked kills a gateway process: every connection and call it had dies. Only a kill
// made while the chaos phase runs counts as gateway.kills.
func (cl *mxCluster) killGatewayLocked(g *mxGateway, why string) {
	if !g.alive {
		return
	}
	g.alive = false
	g.gen++
	g.cancel()
	cl.net.CutFrom(g.id)
	switch why {
	case "chaos":
		cl.counters["gateway.kills"]++
	case "late":
		cl.counters["gateway.lateKills"]++
	}
}

func (cl *mxCluster) killGateway(g *mxGateway, restartAfter time.Duration) {
	cl.mu.Lock()
	late := !cl.chaosOn.Load()
	why := "chaos"
	if late {
		why = "late"
	}
	cl.killGatewayLocked(g, why)
	cl.mu.Unlock()
	cl.tracef("~ kill gateway %s (%s), restart in %v", g.id, why, restartAfter)
	if late {
		cl.reviveLate(func() {
			if !g.alive {
				cl.startGateway(g)
			}
		})
		return
	}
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

func (cl *mxCluster) randomGateway(r *chaostest.Rand) *mxGateway {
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
	return live[r.IntN(len(live))]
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
	g := live[c.rng.IntN(len(live))]
	srv, gctx, gen := g.srv, g.ctx, g.gen
	client, server := newFramePipe()
	tap := &mxTap{frameConn: newMXSock(server, cl.cfg.sockBuf), gw: g.id, client: c.name, slow: c.slow > 0}
	cl.taps = append(cl.taps, tap)
	link := &mxLink{pipe: client, gw: g.idx, gen: gen, cl: cl, rng: c.linkRng}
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

// cutLinks cuts a fraction of the live client connections (wifi blips, a NAT rebind). Links are
// visited in client-name order, so the draws do not follow Go's random map order.
func (cl *mxCluster) cutLinks(r *chaostest.Rand, frac float64, onlyGW int) int {
	cl.mu.Lock()
	clients := make([]*mxClient, 0, len(cl.links))
	for c := range cl.links {
		clients = append(clients, c)
	}
	sort.Slice(clients, func(i, j int) bool { return clients[i].name < clients[j].name })
	var cut []*mxLink
	for _, c := range clients {
		if l := cl.links[c]; (onlyGW < 0 || l.gw == onlyGW) && r.Chance(frac) {
			cut = append(cut, l)
		}
	}
	cl.counters["link.cuts"] += len(cut)
	cl.mu.Unlock()
	for _, l := range cut {
		l.Cut()
	}
	if len(cut) > 0 {
		cl.tracef("cut %d client link(s), gateway %d", len(cut), onlyGW)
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
	r := cl.root.Derive("placer")
	for sleepCtx(cl.ctx, 250*time.Millisecond) {
		for _, room := range cl.rooms {
			// The candidates are read every tick, before knowing whether any room needs placing, as
			// a health checker polls: so every drain window of a rolling deploy (>= 500 ms) holds a
			// read of the draining flag, the read that once raced with the deploy's write.
			cands := cl.placeCandidates()
			if _, ok, _ := cl.co.Current(cl.ctx, room, cl.clocks.True()); ok {
				continue
			}
			if len(cands) == 0 {
				continue
			}
			addr := cands[r.IntN(len(cands))]
			ctx, cancel := context.WithTimeout(cl.ctx, 2*time.Second)
			_, err := aetherv1connect.NewRoomServiceClient(ep, "http://"+addr).GetSnapshot(ctx,
				connect.NewRequest(&aetherv1.GetSnapshotRequest{RoomId: room}))
			cancel()
			if err == nil {
				cl.count("placer.placed")
			}
		}
	}
}

// placeCandidates is every live, unfrozen, non-draining owner's address. Every field a restart
// replaces is read under cl.mu, the address included.
func (cl *mxCluster) placeCandidates() []string {
	cl.mu.Lock()
	defer cl.mu.Unlock()
	var cands []string
	for _, o := range cl.owners {
		if o.alive && o.draining {
			cl.counters["placer.sawDraining"]++
		}
		if o.alive && !o.draining && !o.gate.Frozen() {
			cands = append(cands, o.addr)
		}
	}
	return cands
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

// stream returns a new named rng stream for a fault family's one-off draws (setup is sequential, so
// the n-th stream of a run is always the same one).
func (cl *mxCluster) stream(kind string) *chaostest.Rand {
	cl.loops++
	return cl.root.Derive(fmt.Sprintf("fault/%d/%s", cl.loops, kind))
}

// loop runs fn at random intervals in [lo,hi] until the chaos phase ends. The intervals come from
// the loop's own stream and nothing else draws from it, so the steps' times are a function of the
// seed alone (each is traced as a "= " schedule line). Each step's fn gets a stream of its own,
// forked once per step, so a step that does nothing (its target is down) draws nothing from a
// stream a later step uses.
func (cl *mxCluster) loop(lo, hi time.Duration, fn func(r *chaostest.Rand)) {
	sched := cl.stream("loop")
	id := cl.loops
	act := sched.Derive("act")
	cl.wg.Add(1)
	go func() {
		defer cl.wg.Done()
		for {
			if !sleepCtx(cl.ctx, sched.Between(lo, hi)) {
				return
			}
			cl.chaosMu.Lock()
			if cl.healed || !time.Now().Before(cl.chaosEnd) {
				cl.chaosMu.Unlock()
				return
			}
			cl.tracef("= step %d", id)
			fn(act.Fork())
			cl.chaosMu.Unlock()
		}
	}()
}

// heal turns every fault off and brings every node back, then stops minting: from here the system
// owes every client every commit and the log head, with nothing in the way.
func (cl *mxCluster) heal() {
	cl.chaosMu.Lock()
	defer cl.chaosMu.Unlock()
	cl.chaosOn.Store(false)
	cl.healed = true
	cl.healAt = time.Now()
	cl.tracef("= heal")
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
			cl.killOwnerLocked(o, "heal")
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
	cl.healHeads = cl.heads()
	// synctest time does not move while goroutines run, so a post-heal append can carry the heal's
	// own timestamp: "after the heal" is judged by landing order, not by the clock.
	cl.healRecs = len(cl.book.Records())
	for _, c := range cl.clients {
		c.mu.Lock()
		c.stopMint = true
		c.mu.Unlock()
		if c.presenter {
			// One commit after the heal from every presenter: the converge phase must deliver it to
			// every client, so the system is proven live again, not just caught up on old writes.
			c.mintOne(true)
		}
	}
}

// ---- running a scenario -------------------------------------------------------------------------

type mxResult struct {
	violations []string
	counters   map[string]int
	heads      []uint64
	wall       time.Duration
	samples    []mxSample // with cfg.sampleEvery: the process over the chaos phase (see the soak test)
	// lastBeforeHeal is how long before the heal the last pre-heal append landed (fake time): small
	// means the faults hit a busy log. -1 if nothing landed before the heal.
	lastBeforeHeal time.Duration
	trace          []string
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
		boot := cl.root.Derive("bootstrap")
		for _, room := range cl.rooms {
			o := cl.owners[boot.IntN(len(cl.owners))]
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
			c.ephemeral, c.malformed, c.overCap = cfg.ephemeral, cfg.malformed, cfg.overCap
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
	chaosStart := time.Now()
	cl.chaosEnd = chaosStart.Add(cfg.chaos)
	for _, c := range cl.clients {
		cl.cwg.Add(1)
		go func(c *mxClient) {
			defer cl.cwg.Done()
			if sleepCtx(cctx, c.rng.Dur(2*time.Second)) {
				c.run(cctx)
			}
		}(c)
		if c.presenter {
			cl.cwg.Add(1)
			go func(c *mxClient) {
				defer cl.cwg.Done()
				c.mintLoop(cctx, chaosStart, cl.chaosEnd)
			}(c)
		}
	}

	// CHAOS.
	cl.chaosOn.Store(true)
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
	settledAt := time.Duration(-1)
	if converged {
		// Stay settled for a while: nothing may move once every commit is acked.
		settledAt = time.Since(cl.healAt)
		time.Sleep(5 * time.Second)
		converged = cl.allSettled()
	}

	// What is unsettled, read while the clients still run (cancelling them ends every session).
	stuck := ""
	if !converged {
		stuck = cl.stuckReport(settledAt) + "; " + bubbleStacks(t.Name())
	}

	// Stop the clients, judge, then tear down. The verdict is taken before the teardown so nothing
	// the teardown does (it kills every node) is counted. Every goroutine in the bubble must exit;
	// synctest fails the test on a leak.
	ccancel()
	cl.cwg.Wait()
	res := cl.verdict(converged, stuck)
	res.samples = samples
	cl.cancel()
	cl.mu.Lock()
	cl.down = true
	for _, g := range cl.gws {
		cl.killGatewayLocked(g, "teardown")
	}
	for _, o := range cl.owners {
		cl.killOwnerLocked(o, "teardown")
	}
	cl.mu.Unlock()
	cl.wg.Wait()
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

// mxRequireEpochs makes every append carry its writer's lease token (CheckInput.RequireEpochs).
// main's roomruntime still writes every append at epoch 0 (the log's fencing is in place, the
// runtime does not use it yet: PR #118 threads the lease token through as the epoch and fences on
// every new term). Until that lands, an unfenced write's term is its writer's latest grant, and
// RequireFencing judges zombie writes by grants (AppendRecord.Superseded). Set this to true in the
// change that makes the runtime fence: the matrix then refuses any unfenced write outright.
const mxRequireEpochs = false

// stuckReport describes every client that has not settled and every node, for a seed that did not
// converge. It must be read before the clients are cancelled.
func (cl *mxCluster) stuckReport(settledAt time.Duration) string {
	heads := cl.heads()
	onGW := map[*mxClient]string{}
	cl.mu.Lock()
	for c, l := range cl.links {
		onGW[c] = fmt.Sprintf("gw-%d", l.gw)
	}
	cl.mu.Unlock()
	var stuck []string
	for _, c := range cl.clients {
		c.mu.Lock()
		if !c.joinedOnce || !c.connected || !c.live || len(c.queue) != 0 || c.cursor != heads[c.room] {
			stuck = append(stuck, fmt.Sprintf("%s(on %s, cursor %d/%d, %d un-acked, joined=%v, connected=%v, live=%v, "+
				"session since %v (Joined pending=%v), sessions=%d, gaps=%d, dialFails=%d, last status %s, last end %q)",
				c.name, onGW[c], c.cursor, heads[c.room], len(c.queue), c.joinedOnce, c.connected, c.live,
				c.sessionAt.Round(time.Millisecond), c.joinPendingNow, c.st.joins, c.st.gaps, c.st.dialFails, c.lastStatus, c.lastEnd))
		}
		c.mu.Unlock()
	}
	var nodes []string
	cl.mu.Lock()
	for _, g := range cl.gws {
		nodes = append(nodes, fmt.Sprintf("%s(alive=%v, unreachable=%v)", g.id, g.alive, g.unreachable))
	}
	for _, o := range cl.owners {
		nodes = append(nodes, fmt.Sprintf("%s(alive=%v, draining=%v, frozen=%v)", o.node, o.alive, o.draining, o.gate.Frozen()))
	}
	cl.mu.Unlock()
	if settledAt >= 0 {
		// Every client settled, then one moved again: a flap (a feed going FROZEN on a lease
		// lapse, say), not a client that never caught up.
		return fmt.Sprintf("settled %v after the heal, then unsettled again within 5 s: %v; nodes %v",
			settledAt.Round(time.Millisecond), stuck, nodes)
	}
	return fmt.Sprintf("did not converge within %v of healing: %v; nodes %v", cl.cfg.converge, stuck, nodes)
}

func (cl *mxCluster) verdict(converged bool, stuck string) mxResult {
	res := mxResult{counters: map[string]int{}, lastBeforeHeal: -1, trace: cl.traceLines()}
	bg := context.Background()
	heads := cl.heads()
	if !converged {
		res.violations = append(res.violations, stuck)
	}

	appends := cl.book.Records()
	committed := cl.net.CommittedReplies()
	if n := min(cl.healRecs, len(appends)); n > 0 {
		res.lastBeforeHeal = cl.healAt.Sub(appends[n-1].TrueNow)
	}
	for _, room := range cl.rooms {
		stored, err := cl.mem.ReadWithEpochs(bg, room, 0)
		if err != nil {
			res.violations = append(res.violations, err.Error())
			continue
		}
		events := make([]*aetherv1.Event, len(stored))
		epochs := make([]uint64, len(stored))
		for i, e := range stored {
			events[i], epochs[i] = e.Event, e.Epoch
		}
		res.heads = append(res.heads, uint64(len(events)))
		in := chaostest.CheckInput{
			Room: room, Log: events, TagOf: tagOf, Epochs: epochs, Grants: cl.co.Grants(room),
			RequireFencing: true, RequireEpochs: mxRequireEpochs,
		}
		after := 0
		for i, a := range appends {
			if a.Room == room {
				in.Appends = append(in.Appends, a)
				if i >= cl.healRecs {
					after++
				}
			}
		}
		res.counters["log.appendsAfterHeal"] += after
		if after == 0 || uint64(len(events)) <= cl.healHeads[room] {
			// Every presenter commits once after the heal; if none of it landed, the converge phase
			// proved nothing about a working system (and convergence above already failed).
			res.violations = append(res.violations, fmt.Sprintf(
				"room %s: nothing was appended after the heal (head %d at heal, %d now)", room, cl.healHeads[room], len(events)))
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

		// Convergence from the log alone: a brand-new node rebuilds to the same head and state. It
		// rebuilds from a COPY of the log, so it neither claims the room in the cluster's coordinator
		// nor fences the cluster's log.
		cp := logstore.NewMemory()
		for i, ev := range events {
			if err := cp.Append(bg, room, uint64(i+1), 0, ev); err != nil {
				res.violations = append(res.violations, fmt.Sprintf("room %s: copying the log: %v", room, err))
				break
			}
		}
		obs := roomruntime.New(cp, fanout.NewMemory(), roomruntime.WithNodeID("observer"),
			roomruntime.WithCoordinator(coord.NewMemory()))
		j, err := obs.Join(bg, room)
		switch {
		case err != nil:
			res.violations = append(res.violations, fmt.Sprintf("room %s: observer rebuild: %v", room, err))
		case j.GetCurrentSeq() != uint64(len(events)):
			res.violations = append(res.violations, fmt.Sprintf("room %s: observer rebuilt to %d, log head %d",
				room, j.GetCurrentSeq(), len(events)))
		case !proto.Equal(j.GetSnapshot().GetState(), chaostest.Fold(nil, events)):
			res.violations = append(res.violations, fmt.Sprintf("room %s: observer rebuilt a different state", room))
		}
	}
	lives := map[[2]string]int{}
	slowWrites := map[string]int{} // events the gateways wrote to each slow client, over all its connections
	for _, tap := range cl.taps {
		if v := tap.violation(); v != "" {
			res.violations = append(res.violations, "gateway delivery out of order on one connection: "+v)
		}
		tap.mu.Lock()
		lives[[2]string{tap.gw, tap.room}] += tap.lives
		res.counters["gateway.liveFrames"] += tap.lives
		res.counters["gateway.frozenFrames"] += tap.frozens
		if tap.slow {
			slowWrites[tap.client] += tap.events
		}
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
		if c.slow > 0 {
			// Re-reads: events the gateways sent this slow client beyond the ones it needed once.
			need := int(heads[c.room]) - int(c.baseSeq)
			res.counters["client.slowRereads"] += max(0, slowWrites[c.name]-need)
			res.counters["client.slowEventsNeeded"] += need
		}
		c.mu.Unlock()
		if s.sdkWouldGiveUp > 0 {
			// The real SDK rejects a commit with CommitUnconfirmedError after commitMaxAttempts
			// unanswered sends to a LIVE server (counted as it counts them; see mxClient). A write the
			// system still delivers is then reported to the app as maybe-lost: a liveness defect.
			res.violations = append(res.violations, fmt.Sprintf(
				"client %s: the SDK would have rejected %d commit(s) as unconfirmed after %d attempts",
				c.name, s.sdkWouldGiveUp, sdkCommitMaxAttempts))
		}
		for k, v := range map[string]int{
			"client.reconnects": s.reconnects, "client.resends": s.resends, "client.nacks": s.nacks,
			"client.dupDeliveries": s.dupDeliveries, "client.frozen": s.frozen, "client.live": s.live,
			"client.serverDrops": s.serverDrops, "client.cutByLink": s.cutByLink,
			"client.ephemerals": s.ephemerals, "client.malformedSent": s.malformedSent,
			"client.invalidSeen": s.invalidSeen, "client.sdkWouldGiveUp": s.sdkWouldGiveUp,
			"client.dialFails": s.dialFails, "client.overCapSent": s.overCapSent, "client.overCapRefused": s.overCapRefused, "client.gaps": s.gaps,
			"client.freshRejoins": s.freshRejoins, "client.settledByMark": s.settledByMark,
		} {
			res.counters[k] += v
		}
		res.counters["client.maxAttempts"] = max(res.counters["client.maxAttempts"], s.maxAttempts)
		res.counters["client.maxSends"] = max(res.counters["client.maxSends"], s.maxSends)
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
		"net.oneWayLost": ns.OneWayLost,
		"log.appends":    ls.Appends, "log.conflicts": ls.Conflicts, "log.throttled": ls.Throttled,
		"log.refused": ls.Refused, "log.ambiguous": ls.Ambiguous, "log.ambiguousLost": ls.AmbiguousLost,
		"log.readErrs": ls.ReadErrs, "log.cut": ls.Cut,
		"log.killedMidWrite": ls.KilledMidWrite, "log.killedLanded": ls.KilledLanded,
		"log.killedInRebuild": ls.KilledInRebuild, "log.fences": ls.Fences, "log.fencedOut": ls.Fenced,
		"log.unfencedWrites": ls.Unfenced, "log.zombieWrites": ls.Zombie,
		"fanout.dropped": fs.Dropped + es.Dropped, "fanout.duplicated": fs.Duplicated + es.Duplicated,
		"fanout.delayed": fs.Delayed + es.Delayed, "fanout.lostDown": fs.LostDown + es.LostDown,
		"fanout.wipes": fs.Wipes, "fanout.lostToWipe": fs.LostToWipe + es.LostToWipe,
		"coord.dualBeliefs": cl.co.DualBeliefs(), "coord.takeovers": cl.co.Takeovers(),
		"clients": len(cl.clients),
	} {
		res.counters[k] += v
	}
	cl.mu.Lock()
	for _, o := range cl.owners {
		res.counters["coord.nodeErrors"] += o.co.Errors()
		res.counters["coord.ambiguous"] += o.co.Ambiguous()
	}
	for _, g := range cl.gws {
		res.counters["coord.gatewayErrors"] += g.co.Errors()
	}
	cl.mu.Unlock()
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
