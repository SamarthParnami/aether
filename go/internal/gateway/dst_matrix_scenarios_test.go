package gateway

import (
	"context"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/SamarthParnami/aether/go/internal/chaostest"
)

// ---- seeds ----------------------------------------------------------------------------------------

// mxDefaultSeeds keeps the required CI lane fast; the nightly sets AETHER_DST_SEEDS in the thousands.
const mxDefaultSeeds = 4

// mxSeeds returns the seeds one scenario sweeps: AETHER_DST_SEED_BASE+1 .. +AETHER_DST_SEEDS (env), or
// the scenario's own default. A single seed replays with AETHER_DST_SEED_BASE=<n-1> AETHER_DST_SEEDS=1
// and -run 'TestDST_Matrix/<name>/seeds/seed=<n>$'.
func mxSeeds(sc mxScenario) []uint64 {
	n := sc.seeds
	if n == 0 {
		n = mxDefaultSeeds
	}
	if v, err := strconv.Atoi(os.Getenv("AETHER_DST_SEEDS")); err == nil && v > 0 {
		n = v
		if sc.seeds > 0 && sc.seeds < mxDefaultSeeds {
			// Long scenarios (a two-hour class) scale down: one long seed is worth many short ones.
			n = max(1, v/50)
		}
	}
	base, _ := strconv.ParseUint(os.Getenv("AETHER_DST_SEED_BASE"), 10, 64)
	out := make([]uint64, n)
	for i := range out {
		out[i] = base + uint64(i) + 1
	}
	return out
}

// mxRegressionSeeds are seeds that once found a bug. They run on every `go test`, forever, whatever
// AETHER_DST_SEEDS says. Add the scenario, the seed, and what it found.
var mxRegressionSeeds = []struct {
	scenario string
	seed     uint64
	found    string
}{
	// Found by the nightly's first PR run (shard 5, seeds 41..48, -race): the rolling deploy wrote
	// an owner's draining flag under chaosMu while the placer read it under cl.mu, a data race in
	// the harness that failed every test of the run. The flag is now read and written under cl.mu.
	{"storm", 41, "harness data race: rolling deploy vs placer on mxOwner.draining"},
	{"storm", 42, "same"},
	{"storm", 43, "same"},
	{"storm", 44, "same"},
	{"storm", 45, "same"},
	{"storm", 46, "same"},
	{"storm", 47, "same"},
	{"storm", 48, "same"},
	{"rolling-deploy-mid-class", 41, "same race, in the scenario that owns the fault"},
	{"rolling-deploy-mid-class", 42, "same"},
	{"rolling-deploy-mid-class", 43, "same"},
	{"rolling-deploy-mid-class", 44, "same"},
	{"rolling-deploy-mid-class", 45, "same"},
	{"rolling-deploy-mid-class", 46, "same"},
	{"rolling-deploy-mid-class", 47, "same"},
	{"rolling-deploy-mid-class", 48, "same"},
}

// ---- the matrix -----------------------------------------------------------------------------------

func randomRoom(cl *mxCluster) string { return cl.rooms[cl.rng.IntN(len(cl.rooms))] }

// presenterGateway returns the gateway a random connected presenter is on.
func presenterGateway(cl *mxCluster) *mxGateway {
	cl.mu.Lock()
	defer cl.mu.Unlock()
	var gws []*mxGateway
	for c, l := range cl.links {
		if c.presenter && cl.gws[l.gw].alive {
			gws = append(gws, cl.gws[l.gw])
		}
	}
	if len(gws) == 0 {
		return nil
	}
	sort.Slice(gws, func(i, j int) bool { return gws[i].idx < gws[j].idx })
	return gws[cl.rng.IntN(len(gws))]
}

// Fault families. Each installs its own loops for the chaos phase; scenarios combine them.

func faultOwnerKillMidWrite(cl *mxCluster) {
	cl.loop(3*time.Second, 8*time.Second, func() {
		o := cl.ownerOf(randomRoom(cl))
		if o == nil || len(cl.liveOwners(nil)) < 2 {
			return
		}
		o.log.ArmKillAtAppend(0.5, func() { cl.killOwner(o, cl.rng.Between(2*time.Second, 15*time.Second)) })
	})
}

// faultOwnerKillAgain kills the owner mid-write and then kills whoever is recovering the room: the
// next node to rebuild it from the log (or to make its first write after taking over) dies too, and
// so, sometimes, does the restarted first victim on its own rebuild.
func faultOwnerKillAgain(cl *mxCluster) {
	cl.loop(4*time.Second, 10*time.Second, func() {
		o := cl.ownerOf(randomRoom(cl))
		if o == nil || len(cl.liveOwners(nil)) < 3 {
			return
		}
		o.log.ArmKillAtAppend(0.5, func() {
			restart := cl.rng.Between(3*time.Second, 12*time.Second)
			cl.killOwner(o, restart)
			// Whoever rebuilds next dies doing it: every other live owner is armed, and the first to
			// fire disarms the rest. (Arming one random owner left the tooth to chance: that owner
			// was often not the one that took the room over, and 8 seeds could pass without a
			// single kill in a rebuild.) Half the time the random successor is also armed to die at
			// its first write after taking over.
			var logs []*chaostest.Log // each live owner's current log, read under cl.mu (restarts replace it)
			var owners []*mxOwner
			cl.mu.Lock()
			for _, n := range cl.owners {
				if n.alive && n != o {
					owners, logs = append(owners, n), append(logs, n.log)
				}
			}
			cl.mu.Unlock()
			var fired sync.Once
			for i, n := range owners {
				logs[i].ArmKillAtRebuild(func() {
					fired.Do(func() {
						for j, l := range logs {
							if j != i {
								l.DisarmRebuild()
							}
						}
					})
					cl.killOwner(n, cl.rng.Between(3*time.Second, 12*time.Second))
				})
			}
			if next := cl.randomOwner(o); next != nil && cl.rng.Chance(0.5) {
				next.log.ArmKillAtAppend(0.5, func() { cl.killOwner(next, cl.rng.Between(3*time.Second, 12*time.Second)) })
			}
			// The first victim, once restarted, may die rebuilding as well.
			cl.after(restart+100*time.Millisecond, func() {
				cl.mu.Lock()
				alive := o.alive
				cl.mu.Unlock()
				if alive && cl.rng.Chance(0.4) {
					o.log.ArmKillAtRebuild(func() { cl.killOwner(o, cl.rng.Between(2*time.Second, 8*time.Second)) })
				}
			})
		})
	})
}

func faultGatewayKillMidWrite(cl *mxCluster) {
	cl.loop(2*time.Second, 6*time.Second, func() {
		g := presenterGateway(cl)
		if g == nil {
			return
		}
		cl.net.ArmKillCaller(g.id, 0.5, func() { cl.killGateway(g, cl.rng.Between(time.Second, 8*time.Second)) })
	})
}

// faultGatewayKillAgain kills a presenter's gateway mid-write, then kills the gateway the presenter
// recovers through — at its first resent commit, or outright while everyone is reconnecting.
func faultGatewayKillAgain(cl *mxCluster) {
	cl.loop(3*time.Second, 8*time.Second, func() {
		g := presenterGateway(cl)
		if g == nil {
			return
		}
		cl.net.ArmKillCaller(g.id, 0.5, func() {
			cl.killGateway(g, cl.rng.Between(time.Second, 6*time.Second))
			other := cl.randomGateway()
			if other == nil || other == g {
				return
			}
			if cl.rng.Chance(0.5) {
				cl.net.ArmKillCaller(other.id, 0.5, func() { cl.killGateway(other, cl.rng.Between(time.Second, 6*time.Second)) })
			} else {
				cl.after(cl.rng.Between(100*time.Millisecond, 600*time.Millisecond), func() {
					cl.killGateway(other, cl.rng.Between(time.Second, 6*time.Second))
				})
			}
		})
	})
}

func faultPartitions(cl *mxCluster) {
	// Round-robin from a random start, so every kind of split fires in every seed (a random pick per
	// round leaves one kind out of a seed often enough to make the teeth flaky).
	next := cl.rng.IntN(5)
	cl.loop(2*time.Second, 6*time.Second, func() {
		d := cl.rng.Between(2*time.Second, 14*time.Second)
		kind := next % 5
		next++
		switch kind {
		case 0: // one gateway↔owner link
			g, o := cl.randomGateway(), cl.randomOwner(nil)
			if g == nil || o == nil {
				return
			}
			cl.net.Partition(g.id, o.addr)
			cl.count("partition.gwOwner")
			cl.after(d, func() { cl.net.Heal(g.id, o.addr) })
		case 1: // an owner cut off from every gateway (but not from the store)
			o := cl.randomOwner(nil)
			if o == nil {
				return
			}
			for _, g := range cl.gws {
				cl.net.Partition(g.id, o.addr)
			}
			cl.count("partition.ownerIsolated")
			cl.after(d, func() {
				for _, g := range cl.gws {
					cl.net.Heal(g.id, o.addr)
				}
			})
		case 2: // an owner cut off from the store (log and coordinator) — the one writing, if any
			o := cl.ownerOf(cl.rooms[cl.rng.IntN(len(cl.rooms))])
			if o == nil {
				o = cl.randomOwner(nil)
			}
			if o == nil {
				return
			}
			o.log.SetCut(true)
			o.co.SetCut(true)
			cl.count("partition.ownerStore")
			cl.after(d, func() { o.log.SetCut(false); o.co.SetCut(false) })
		case 3: // clients cannot reach a gateway
			g := cl.randomGateway()
			if g == nil {
				return
			}
			cl.mu.Lock()
			g.unreachable = true
			cl.mu.Unlock()
			cl.cutLinks(1, g.idx)
			cl.count("partition.clientGateway")
			cl.after(d, func() { cl.mu.Lock(); g.unreachable = false; cl.mu.Unlock() })
		default: // a gateway cut off from the directory
			g := cl.randomGateway()
			if g == nil {
				return
			}
			g.co.SetCut(true)
			cl.count("partition.gwDirectory")
			cl.after(d, func() { g.co.SetCut(false) })
		}
	})
}

func faultDrops(cl *mxCluster) {
	cl.prof.UpdateNet(func(f *chaostest.NetFaults) {
		f.DropRequest, f.DropResponse, f.CutStream, f.StreamLife = 0.15, 0.15, 0.3, 15*time.Second
	})
	cl.prof.UpdateFanout(func(f *chaostest.FanoutFaults) { f.DropProb = 0.3 })
	// On a WebSocket a lost frame is a lost connection.
	cl.loop(2*time.Second, 6*time.Second, func() { cl.cutLinks(0.2, -1) })
}

func faultDuplicates(cl *mxCluster) {
	cl.prof.UpdateNet(func(f *chaostest.NetFaults) { f.Duplicate = 0.4 })
	cl.prof.UpdateFanout(func(f *chaostest.FanoutFaults) { f.DupProb = 0.4 })
	cl.setLink(mxLinkFaults{outDup: 0.3, inDup: 0.3, maxDelay: time.Second})
}

func faultDelays(cl *mxCluster) {
	cl.prof.UpdateNet(func(f *chaostest.NetFaults) { f.Delay, f.MaxDelay = 0.5, 3*time.Second })
	cl.prof.UpdateFanout(func(f *chaostest.FanoutFaults) { f.Delay, f.MaxDelay = 0.5, 3*time.Second })
	cl.setLink(mxLinkFaults{inDelay: 0.3, outDelay: 0.3, maxDelay: 1500 * time.Millisecond})
}

// faultReorder makes concurrent messages overtake each other: RPCs from different gateways race to
// the owner with independent delays, fan-out wakeups arrive out of order, and a delayed commit is
// overtaken by its own resend.
func faultReorder(cl *mxCluster) {
	cl.prof.UpdateNet(func(f *chaostest.NetFaults) { f.Delay, f.MaxDelay = 0.6, 2*time.Second })
	cl.prof.UpdateFanout(func(f *chaostest.FanoutFaults) { f.Delay, f.MaxDelay = 0.6, 2*time.Second })
	cl.setLink(mxLinkFaults{outDelay: 0.4, outDup: 0.2, maxDelay: 2 * time.Second})
}

func faultRedisWipe(cl *mxCluster) {
	cl.loop(2*time.Second, 8*time.Second, func() {
		cl.fan.Wipe()
		cl.efan.Wipe()
		if cl.rng.Chance(0.4) {
			cl.prof.UpdateFanout(func(f *chaostest.FanoutFaults) { f.Down = true })
			cl.after(cl.rng.Between(2*time.Second, 10*time.Second), func() {
				cl.prof.UpdateFanout(func(f *chaostest.FanoutFaults) { f.Down = false })
			})
		}
	})
}

// faultStoreSlow: the owner's store answers slowly. In this harness latency is injected on the
// owner's RPC (request and reply), never inside the runtime mutex (see chaostest); the sim owner
// matrix parks a genuinely slow Append.
// faultQuietWakeLost: the fan-out loses every subscription once, early, in a room that is quiet
// apart from a few spaced-out commits, and nothing else goes wrong: no reconnect, no failover, no
// other traffic that would re-subscribe anyone. Every later commit's wake-up goes nowhere, so the
// only way a subscriber (the presenter's own ack included) sees it is Tail's poll of the log.
func faultQuietWakeLost(cl *mxCluster) {
	cl.after(3*time.Second, func() { cl.fan.Wipe() })
}

func faultStoreSlow(cl *mxCluster) {
	cl.prof.UpdateNet(func(f *chaostest.NetFaults) { f.Delay, f.MaxDelay = 0.6, 4*time.Second })
}

func faultStoreThrottled(cl *mxCluster) {
	cl.prof.UpdateLog(func(f *chaostest.LogFaults) { f.ThrottleProb, f.ReadErrProb = 0.3, 0.1 })
	cl.prof.UpdateCoord(func(f *chaostest.CoordFaults) { f.ErrProb = 0.1 })
}

func faultStoreRefusing(cl *mxCluster) {
	cl.prof.UpdateLog(func(f *chaostest.LogFaults) { f.AmbiguousProb = 0.15 })
	cl.loop(3*time.Second, 10*time.Second, func() {
		cl.prof.UpdateLog(func(f *chaostest.LogFaults) { f.RefuseWrites = true })
		cl.count("store.refuseWindows")
		cl.after(cl.rng.Between(2*time.Second, 12*time.Second), func() {
			cl.prof.UpdateLog(func(f *chaostest.LogFaults) { f.RefuseWrites = false })
		})
	})
	cl.loop(8*time.Second, 20*time.Second, func() {
		cl.prof.UpdateCoord(func(f *chaostest.CoordFaults) { f.Down = true })
		cl.count("store.coordOutages")
		cl.after(cl.rng.Between(time.Second, 6*time.Second), func() {
			cl.prof.UpdateCoord(func(f *chaostest.CoordFaults) { f.Down = false })
		})
	})
}

// faultSplitBrain makes two nodes believe they own a room at once: the owner's clock runs behind
// (it thinks its lease lasts longer), the others' run ahead (they think it lapsed sooner), and the
// owner freezes past its lease so a survivor takes over while the frozen one still believes. Its
// held requests and stream bytes resume when it wakes — a zombie with a stale view.
func faultSplitBrain(cl *mxCluster) {
	cl.loop(6*time.Second, 12*time.Second, func() {
		o := cl.ownerOf(randomRoom(cl))
		if o == nil {
			return
		}
		cl.clocks.Set(o.node, -cl.rng.Between(time.Second, 4*time.Second))
		for _, other := range cl.liveOwners(o) {
			cl.clocks.Set(other.node, cl.rng.Between(time.Second, 4*time.Second))
		}
		cl.count("clock.skews")
		cl.freezeOwner(o, mxTTL+cl.rng.Between(time.Second, 15*time.Second))
		if cl.rng.Chance(0.5) {
			// …and the survivor that took over freezes too, so the room can come back to a node holding a
			// stale copy.
			cl.after(mxTTL+cl.rng.Between(2*time.Second, 5*time.Second), func() {
				if n := cl.ownerOf(randomRoom(cl)); n != nil && n != o {
					cl.freezeOwner(n, mxTTL+cl.rng.Between(time.Second, 8*time.Second))
				}
			})
		}
	})
}

func faultClockSkew(cl *mxCluster) {
	nodes := func() []string {
		var out []string
		for _, o := range cl.liveOwners(nil) {
			out = append(out, o.node)
		}
		for _, g := range cl.gws {
			out = append(out, g.id)
		}
		return out
	}
	cl.loop(3*time.Second, 10*time.Second, func() {
		ns := nodes()
		n := ns[cl.rng.IntN(len(ns))]
		bound := mxTTL * 4 / 10
		d := cl.rng.Between(-bound, bound)
		if cl.rng.Chance(0.2) {
			// A clock far outside any NTP bound, for a while.
			d = cl.rng.Between(-mxTTL*3/2, mxTTL*3/2)
			cl.count("clock.extremeSkews")
			cl.after(cl.rng.Between(5*time.Second, 10*time.Second), func() { cl.clocks.Set(n, 0) })
		}
		cl.clocks.Set(n, d)
		cl.count("clock.skews")
	})
}

func faultFreeze(cl *mxCluster) {
	cl.loop(3*time.Second, 10*time.Second, func() {
		o := cl.ownerOf(randomRoom(cl))
		if o == nil || cl.rng.Chance(0.4) {
			o = cl.randomOwner(nil)
		}
		if o == nil || o.gate.Frozen() {
			return
		}
		cl.freezeOwner(o, cl.rng.Between(500*time.Millisecond, 25*time.Second))
	})
}

// faultReconnectStorm drops every client at once and has them all come back on the same beat (no
// jitter — the SDK's backoff has none), by killing every gateway together.
func faultReconnectStorm(cl *mxCluster) {
	cl.loop(8*time.Second, 15*time.Second, func() {
		cl.stormSync.Store(true)
		cl.count("storm.events")
		cl.mu.Lock()
		gws := append([]*mxGateway(nil), cl.gws...)
		cl.mu.Unlock()
		restart := cl.rng.Dur(500 * time.Millisecond)
		for _, g := range gws {
			cl.killGateway(g, restart)
		}
		cl.after(5*time.Second, func() { cl.stormSync.Store(false) })
	})
}

func faultLinkCuts(cl *mxCluster) {
	cl.loop(2*time.Second, 8*time.Second, func() { cl.cutLinks(0.15, -1) })
}

// faultRollingDeploy replaces every owner, then every gateway, one at a time, mid-class: drain (no
// new rooms), release every lease (so survivors claim at once, not after a TTL), exit, start the new
// version under a new identity and address; then restart each gateway, whose clients resume
// elsewhere. Owners are always replaced while another serves.
func faultRollingDeploy(cl *mxCluster) {
	cl.wg.Add(1)
	go func() {
		defer cl.wg.Done()
		if !sleepCtx(cl.ctx, cl.rng.Between(5*time.Second, 12*time.Second)) {
			return
		}
		for i := range cl.owners {
			o := cl.owners[i]
			if !cl.do(func() {
				// The placer reads alive and draining under cl.mu (not chaosMu), so they are read and
				// written under it here too; SetDraining runs outside it, as every runtime call does.
				cl.mu.Lock()
				alive, rt := o.alive, o.rt
				if alive {
					o.draining = true
				}
				cl.mu.Unlock()
				if alive {
					rt.SetDraining(true)
				}
			}) {
				return
			}
			if !sleepCtx(cl.ctx, cl.rng.Between(500*time.Millisecond, 2*time.Second)) {
				return
			}
			if !cl.do(func() {
				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				_ = o.rt.Shutdown(ctx)
				cancel()
				cl.mu.Lock()
				cl.killOwnerLocked(o)
				o.version++
				cl.startOwner(o)
				cl.counters["deploy.ownerSteps"]++
				cl.mu.Unlock()
			}) {
				return
			}
			if !sleepCtx(cl.ctx, cl.rng.Between(2*time.Second, 5*time.Second)) {
				return
			}
		}
		for _, g := range cl.gws {
			if !cl.do(func() {
				cl.killGateway(g, cl.rng.Dur(time.Second))
				cl.count("deploy.gatewaySteps")
			}) {
				return
			}
			if !sleepCtx(cl.ctx, cl.rng.Between(2*time.Second, 4*time.Second)) {
				return
			}
		}
	}()
}

// mxFamilies is every fault family, for the storm.
var mxFamilies = map[string]func(*mxCluster){
	"owner-kill":    faultOwnerKillMidWrite,
	"owner-again":   faultOwnerKillAgain,
	"gateway-kill":  faultGatewayKillMidWrite,
	"gateway-again": faultGatewayKillAgain,
	"partitions":    faultPartitions,
	"drops":         faultDrops,
	"dups":          faultDuplicates,
	"delays":        faultDelays,
	"reorder":       faultReorder,
	"redis-wipe":    faultRedisWipe,
	"store-slow":    faultStoreSlow,
	"throttle":      faultStoreThrottled,
	"refuse":        faultStoreRefusing,
	"split-brain":   faultSplitBrain,
	"skew":          faultClockSkew,
	"freeze":        faultFreeze,
	"storm":         faultReconnectStorm,
	"link-cuts":     faultLinkCuts,
	"deploy":        faultRollingDeploy,
}

func combine(fs ...func(*mxCluster)) func(*mxCluster) {
	return func(cl *mxCluster) {
		for _, f := range fs {
			f(cl)
		}
	}
}

// mxScenarios is the matrix: one scenario per worst case (named after it), each runnable alone, plus
// combinations. teeth name counters that must be > 0 summed over a sweep — proof the faults fired —
// or "counter>=N".
func mxScenarios() []mxScenario {
	return []mxScenario{
		{
			name: "owner-killed-mid-write", rows: "W1", chaos: faultOwnerKillMidWrite,
			teeth: []string{"log.killedMidWrite", "log.killedLanded", "coord.takeovers", "client.nacks", "net.duplicateReplies"},
		},
		{
			name: "owner-killed-again-while-recovering", rows: "W2", chaos: faultOwnerKillAgain,
			cfg:   mxConfig{owners: 4},
			teeth: []string{"log.killedMidWrite", "log.killedInRebuild", "owner.kills>=2", "coord.takeovers"},
		},
		{
			name: "gateway-killed-mid-write", rows: "W3", chaos: faultGatewayKillMidWrite,
			cfg:   mxConfig{gateways: 3},
			teeth: []string{"net.gwKilledMidWrite", "net.gwKillLanded", "gateway.kills", "client.reconnects", "client.resends"},
		},
		{
			name: "gateway-killed-again-while-recovering", rows: "W4", chaos: faultGatewayKillAgain,
			cfg:   mxConfig{gateways: 3},
			teeth: []string{"net.gwKilledMidWrite", "gateway.kills>=2", "client.reconnects"},
		},
		{
			name: "network-split", rows: "W5", chaos: faultPartitions, cfg: mxConfig{gateways: 3},
			teeth: []string{"net.partitioned", "partition.ownerStore", "log.cut", "coord.nodeErrors", "partition.clientGateway", "client.frozen"},
		},
		{
			name: "dropped-messages", rows: "W6", chaos: faultDrops,
			teeth: []string{"net.droppedReq", "net.droppedResp", "net.streamsCut", "fanout.dropped", "link.cuts", "client.resends"},
		},
		{
			name: "repeated-messages", rows: "W7", chaos: faultDuplicates,
			teeth: []string{"net.duplicated", "net.duplicateReplies", "fanout.duplicated", "link.outDuplicated", "link.inDuplicated", "client.dupDeliveries"},
		},
		{
			name: "delayed-messages", rows: "W8", chaos: faultDelays,
			teeth: []string{"net.delayed", "fanout.delayed", "link.inDelayed", "link.outDelayed"},
		},
		{
			name: "reordered-messages", rows: "W9", chaos: faultReorder, cfg: mxConfig{presenters: 4, gateways: 3},
			teeth: []string{"net.delayed", "fanout.delayed", "link.outDelayed"},
		},
		{
			name: "quiet-room-wake-lost", rows: "W10", chaos: faultQuietWakeLost,
			cfg:   mxConfig{presenters: 1, watchers: 3, quota: 2, mintMin: 10 * time.Second, mintMax: 15 * time.Second, chaos: 40 * time.Second},
			teeth: []string{"fanout.wipes", "fanout.lostToWipe"},
		},
		{
			name: "redis-wiped", rows: "W10", chaos: faultRedisWipe,
			teeth: []string{"fanout.wipes", "fanout.lostToWipe", "fanout.lostDown"},
		},
		{
			name: "store-slow", rows: "W11", chaos: faultStoreSlow,
			teeth: []string{"net.delayed"},
		},
		{
			name: "store-throttled", rows: "W12", chaos: faultStoreThrottled,
			teeth: []string{"log.throttled", "log.readErrs", "coord.nodeErrors", "client.nacks"},
		},
		{
			name: "store-refusing-writes", rows: "W13", chaos: faultStoreRefusing,
			teeth: []string{"log.refused", "log.ambiguous", "store.refuseWindows", "store.coordOutages", "net.duplicateReplies"},
		},
		{
			name: "two-owners-believe", rows: "W14", chaos: faultSplitBrain, cfg: mxConfig{chaos: 60 * time.Second},
			teeth: []string{"coord.dualBeliefs", "net.frozenWaits", "owner.freezes", "coord.takeovers"},
		},
		{
			name: "clocks-disagree", rows: "W15", chaos: faultClockSkew, cfg: mxConfig{chaos: 60 * time.Second},
			teeth: []string{"clock.skews", "clock.extremeSkews", "coord.takeovers"},
		},
		{
			name: "freeze-then-wake", rows: "W16", chaos: faultFreeze, cfg: mxConfig{chaos: 60 * time.Second},
			teeth: []string{"owner.freezes", "net.frozenWaits", "coord.takeovers"},
		},
		{
			name: "everyone-reconnects-at-once", rows: "W17", chaos: faultReconnectStorm,
			cfg:   mxConfig{gateways: 3, presenters: 3, watchers: 24},
			teeth: []string{"storm.events", "gateway.kills", "client.reconnects>=27"},
		},
		{
			name: "very-long-class", rows: "W18", seeds: 1,
			chaos: combine(
				func(cl *mxCluster) {
					cl.loop(5*time.Minute, 15*time.Minute, func() {
						switch cl.rng.IntN(5) {
						case 0:
							if o := cl.ownerOf(randomRoom(cl)); o != nil {
								o.log.ArmKillAtAppend(0.5, func() { cl.killOwner(o, cl.rng.Between(5*time.Second, 30*time.Second)) })
							}
						case 1:
							if g := cl.randomGateway(); g != nil {
								cl.killGateway(g, cl.rng.Between(time.Second, 10*time.Second))
							}
						case 2:
							cl.fan.Wipe()
						case 3:
							cl.cutLinks(0.5, -1)
						default:
							if o := cl.randomOwner(nil); o != nil {
								cl.freezeOwner(o, cl.rng.Between(time.Second, 20*time.Second))
							}
						}
					})
				}),
			cfg:   mxConfig{chaos: 2 * time.Hour, quota: 1 << 20, mintMin: 5 * time.Second, mintMax: 30 * time.Second, converge: 5 * time.Minute},
			teeth: []string{"log.maxHead>=400", "owner.kills+gateway.kills+fanout.wipes+link.cuts+owner.freezes>=5"},
		},
		{
			name: "very-slow-client", rows: "W19",
			cfg: mxConfig{
				presenters: 2, watchers: 4, slowWatchers: 2, slowDelay: 100 * time.Millisecond,
				quota: 200, mintMin: 30 * time.Millisecond, mintMax: 120 * time.Millisecond,
				chaos: 20 * time.Second, converge: 8 * time.Minute,
			},
			chaos: faultLinkCuts,
			teeth: []string{"client.slowLagAtHeal>=100"},
		},
		{
			name: "one-very-busy-room", rows: "W20",
			cfg: mxConfig{
				gateways: 3, presenters: 6, watchers: 36,
				quota: 40, mintMin: 50 * time.Millisecond, mintMax: 400 * time.Millisecond, chaos: 30 * time.Second,
			},
			chaos: combine(faultOwnerKillMidWrite, faultLinkCuts),
			teeth: []string{"clients>=42", "log.maxHead>=200", "log.killedMidWrite"},
		},
		{
			name: "rolling-deploy-mid-class", rows: "W21", chaos: faultRollingDeploy,
			cfg:   mxConfig{gateways: 3, rooms: 2, chaos: 60 * time.Second},
			teeth: []string{"deploy.ownerSteps>=3", "deploy.gatewaySteps>=3", "coord.takeovers"},
		},
		{
			name: "broken-messages", rows: "W26", chaos: faultOwnerKillMidWrite,
			cfg:   mxConfig{malformed: true, ephemeral: true},
			teeth: []string{"client.malformedSent", "client.invalidSeen", "client.ephemerals"},
		},
		{
			name: "combo-kill-throttle-reorder", rows: "C1",
			chaos: combine(faultOwnerKillMidWrite, faultStoreThrottled, faultReorder),
			cfg:   mxConfig{presenters: 3, gateways: 3},
			teeth: []string{"log.killedMidWrite", "log.throttled", "net.delayed", "fanout.delayed"},
		},
		{
			name: "storm", rows: "C1", chaos: mxStorm, seeds: 8,
			cfg: mxConfig{
				gateways: 3, rooms: 2, presenters: 2, watchers: 4, slowWatchers: 1, slowDelay: 50 * time.Millisecond,
				ephemeral: true, chaos: 60 * time.Second, converge: 6 * time.Minute,
			},
			teeth: []string{"coord.takeovers", "client.reconnects", "client.resends"},
		},
	}
}

// mxStorm picks a random mix of at least four fault families for this seed.
func mxStorm(cl *mxCluster) {
	names := make([]string, 0, len(mxFamilies))
	for n := range mxFamilies {
		names = append(names, n)
	}
	sort.Strings(names)
	picked := 4 + cl.rng.IntN(5)
	for i := 0; i < picked && len(names) > 0; i++ {
		j := cl.rng.IntN(len(names))
		cl.count("storm.family." + names[j])
		mxFamilies[names[j]](cl)
		names = append(names[:j], names[j+1:]...)
	}
}

// ---- tests ----------------------------------------------------------------------------------------

func TestDST_Matrix(t *testing.T) {
	for _, sc := range mxScenarios() {
		t.Run(sc.name, func(t *testing.T) {
			t.Parallel()
			runMXSweep(t, sc, mxSeeds(sc))
		})
	}
}

// TestDST_MatrixRegressions replays every seed that ever found a bug.
func TestDST_MatrixRegressions(t *testing.T) {
	byName := map[string]mxScenario{}
	for _, sc := range mxScenarios() {
		byName[sc.name] = sc
	}
	for _, r := range mxRegressionSeeds {
		sc, ok := byName[r.scenario]
		if !ok {
			t.Fatalf("regression seed names unknown scenario %q", r.scenario)
		}
		t.Run(fmt.Sprintf("%s/seed=%d", r.scenario, r.seed), func(t *testing.T) {
			t.Parallel()
			if res := runMX(t, sc, r.seed); len(res.violations) > 0 {
				t.Fatalf("regression (%s) is back:\n  %s", r.found, strings.Join(res.violations, "\n  "))
			}
		})
	}
}

func runMXSweep(t *testing.T, sc mxScenario, seeds []uint64) {
	var mu sync.Mutex
	total := map[string]int{}
	var failed []uint64
	t.Run("seeds", func(t *testing.T) {
		for _, seed := range seeds {
			t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
				t.Parallel()
				res := runMX(t, sc, seed)
				mu.Lock()
				for k, v := range res.counters {
					total[k] += v
				}
				if len(res.violations) > 0 {
					failed = append(failed, seed)
				}
				mu.Unlock()
				if len(res.violations) > 0 {
					t.Errorf("%s seed %d (%s): %d violation(s):\n  %s\nreplay: AETHER_DST_SEED_BASE=%d AETHER_DST_SEEDS=1 go test -race -run 'TestDST_Matrix/%s/seeds/seed=%d$' ./internal/gateway/",
						sc.name, seed, sc.rows, len(res.violations), strings.Join(res.violations, "\n  "),
						seed-1, sc.name, seed)
				}
			})
		}
	})
	sort.Slice(failed, func(i, j int) bool { return failed[i] < failed[j] })
	if len(failed) > 0 {
		t.Errorf("%s: failing seeds %v — once fixed, add each to mxRegressionSeeds", sc.name, failed)
	}
	for _, tooth := range sc.teeth {
		if ok, got := toothHolds(tooth, total); !ok {
			t.Errorf("%s (%s): tooth %q did not hold over %d seeds (got %d) — the fault never fired, so the sweep proved nothing",
				sc.name, sc.rows, tooth, len(seeds), got)
		}
	}
	keys := make([]string, 0, len(total))
	for k := range total {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for _, k := range keys {
		if total[k] != 0 {
			fmt.Fprintf(&b, " %s=%d", k, total[k])
		}
	}
	t.Logf("%s (%s) over %d seeds:%s", sc.name, sc.rows, len(seeds), b.String())
}

// toothHolds evaluates "a", "a>=N" or "a+b+c>=N" against the sweep's counters.
func toothHolds(tooth string, total map[string]int) (bool, int) {
	expr, minV := tooth, 1
	if i := strings.Index(tooth, ">="); i >= 0 {
		expr = tooth[:i]
		n, err := strconv.Atoi(tooth[i+2:])
		if err != nil {
			return false, 0
		}
		minV = n
	}
	sum := 0
	for _, k := range strings.Split(expr, "+") {
		sum += total[k]
	}
	return sum >= minV, sum
}
