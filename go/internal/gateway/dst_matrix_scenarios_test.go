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
// AETHER_DST_SEEDS says. Each entry names the scenario, the seed, what it found, and:
//   - requires: a counter that proves the seed still drives the faults that found the bug (a
//     re-derivation of the streams must not quietly turn a regression seed into one that tests
//     something else). Checked per seed;
//   - reaches: a counter of the code path the bug was on, summed over the finding's seeds and
//     logged (it can depend on the goroutine interleaving: synctest pins time only).
//
// A DATA race is caught only in a run whose interleaving makes both racing accesses happen without
// an ordering between them. A seed cannot pin an interleaving, so the harness makes the racy access
// happen every time instead (below), and the seeds fix the faults around it.
var mxRegressionSeeds = []struct {
	scenario string
	seed     uint64
	found    string
	requires string
	reaches  string
}{
	// Found by the nightly's first PR run (CI shards 2, 5 and 13, -race): the rolling deploy wrote
	// an owner's draining flag under chaosMu while the placer read it under cl.mu — a harness data
	// race that failed every test running beside it. The flag is now written under cl.mu. The CI
	// seeds do not carry over (the storm's picks then came from a shared stream in goroutine order),
	// and the placer then read the flag only while some room had no lease, which a drain window
	// rarely overlapped. The placer now reads every owner's flag on every 250 ms tick, so every
	// drain window (>= 500 ms) holds the racy read: each rolling deploy reaches it.
	{"rolling-deploy-mid-class", 1, mxDrainRace, "deploy.ownerSteps", "placer.sawDraining"},
	{"rolling-deploy-mid-class", 2, mxDrainRace, "deploy.ownerSteps", "placer.sawDraining"},
	{"rolling-deploy-mid-class", 3, mxDrainRace, "deploy.ownerSteps", "placer.sawDraining"},
	{"storm", 8, mxDrainRace, "storm.family.deploy", "placer.sawDraining"},
	{"storm", 45, mxDrainRace, "storm.family.deploy", "placer.sawDraining"},
}

const mxDrainRace = "data race: rolling deploy vs placer on mxOwner.draining"

// ---- the matrix -----------------------------------------------------------------------------------

func randomRoom(cl *mxCluster, r *chaostest.Rand) string { return cl.rooms[r.IntN(len(cl.rooms))] }

// presenterGateway returns the gateway a random connected presenter is on.
func presenterGateway(cl *mxCluster, r *chaostest.Rand) *mxGateway {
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
	return gws[r.IntN(len(gws))]
}

// busyOwner is the owner currently serving a room (the one writing), or, if no room has a live
// owner right now, a random live owner.
func busyOwner(cl *mxCluster, r *chaostest.Rand) *mxOwner {
	if o := cl.ownerOf(randomRoom(cl, r)); o != nil {
		return o
	}
	return cl.randomOwner(r, nil)
}

// Fault families. Each installs its own loops for the chaos phase; scenarios combine them. Every
// draw comes from the loop's own stream r (or one forked from it at arm time, for a kill that fires
// later on another goroutine), and every action is traced.

func faultOwnerKillMidWrite(cl *mxCluster) {
	cl.loop(3*time.Second, 8*time.Second, func(r *chaostest.Rand) {
		o := cl.ownerOf(randomRoom(cl, r))
		if o == nil || len(cl.liveOwners(nil)) < 2 {
			return
		}
		node, _, log, _, _ := cl.ownerParts(o)
		restart := r.Between(2*time.Second, 15*time.Second)
		log.ArmKillAtAppend(0.5, func() { cl.killOwner(o, restart) })
		cl.tracef("arm kill-at-append on %s", node)
	})
}

// faultOwnerKillAgain kills the owner mid-write and then kills whoever is recovering the room: the
// next node to rebuild it from the log (or to make its first write after taking over) dies too, and
// so, sometimes, does the restarted first victim on its own rebuild.
func faultOwnerKillAgain(cl *mxCluster) {
	cl.loop(4*time.Second, 10*time.Second, func(r *chaostest.Rand) {
		o := cl.ownerOf(randomRoom(cl, r))
		if o == nil || len(cl.liveOwners(nil)) < 3 {
			return
		}
		node, _, log, _, _ := cl.ownerParts(o)
		kr := r.Fork() // the kill fires later, on the runtime's goroutine: its draws are its own
		log.ArmKillAtAppend(0.5, func() {
			restart := kr.Between(3*time.Second, 12*time.Second)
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
				d := kr.Between(3*time.Second, 12*time.Second)
				logs[i].ArmKillAtRebuild(func() {
					fired.Do(func() {
						for j, l := range logs {
							if j != i {
								l.DisarmRebuild()
							}
						}
					})
					cl.killOwner(n, d)
				})
			}
			if len(owners) > 0 && kr.Chance(0.5) {
				i := kr.IntN(len(owners))
				next, d := owners[i], kr.Between(3*time.Second, 12*time.Second)
				logs[i].ArmKillAtAppend(0.5, func() { cl.killOwner(next, d) })
			}
			// The first victim, once restarted, may die rebuilding as well.
			again, d := kr.Chance(0.4), kr.Between(2*time.Second, 8*time.Second)
			cl.after(restart+100*time.Millisecond, func() {
				cl.mu.Lock()
				alive, l := o.alive, o.log
				cl.mu.Unlock()
				if alive && again {
					l.ArmKillAtRebuild(func() { cl.killOwner(o, d) })
				}
			})
		})
		cl.tracef("arm kill-again on %s", node)
	})
}

func faultGatewayKillMidWrite(cl *mxCluster) {
	cl.loop(2*time.Second, 6*time.Second, func(r *chaostest.Rand) {
		g := presenterGateway(cl, r)
		if g == nil {
			return
		}
		restart := r.Between(time.Second, 8*time.Second)
		cl.net.ArmKillCaller(g.id, 0.5, func() { cl.killGateway(g, restart) })
		cl.tracef("arm kill-at-commit on %s", g.id)
	})
}

// faultEmptyRoomFirstCommit kills gateways at the first commits into EMPTY rooms (cfg.emptyRooms):
// every live gateway is armed, and re-armed, through the first 6 s of chaos, so a presenter's first
// commit dies with its gateway (landed or not) while every cursor in its room is still 0. The
// re-join is fresh (from_seq 0) and gets a snapshot, and only Joined.last_client_seq can ack a commit
// the snapshot holds (room.ts settleUpTo); a commit that did not land must be sent again.
func faultEmptyRoomFirstCommit(cl *mxCluster) {
	until := time.Now().Add(6 * time.Second)
	cl.loop(50*time.Millisecond, 300*time.Millisecond, func(r *chaostest.Rand) {
		if !time.Now().Before(until) {
			return
		}
		cl.mu.Lock()
		var gws []*mxGateway
		for _, g := range cl.gws {
			if g.alive {
				gws = append(gws, g)
			}
		}
		cl.mu.Unlock()
		for _, g := range gws {
			restart := r.Between(500*time.Millisecond, 3*time.Second)
			cl.net.ArmKillCaller(g.id, 0.5, func() { cl.killGateway(g, restart) })
		}
	})
}

// faultGatewayKillAgain kills a presenter's gateway mid-write, then kills the gateway the presenter
// recovers through — at its first resent commit, or outright while everyone is reconnecting.
func faultGatewayKillAgain(cl *mxCluster) {
	cl.loop(3*time.Second, 8*time.Second, func(r *chaostest.Rand) {
		g := presenterGateway(cl, r)
		if g == nil {
			return
		}
		kr := r.Fork()
		cl.net.ArmKillCaller(g.id, 0.5, func() {
			cl.killGateway(g, kr.Between(time.Second, 6*time.Second))
			other := cl.randomGateway(kr)
			if other == nil || other == g {
				return
			}
			d := kr.Between(time.Second, 6*time.Second)
			if kr.Chance(0.5) {
				cl.net.ArmKillCaller(other.id, 0.5, func() { cl.killGateway(other, d) })
			} else {
				cl.after(kr.Between(100*time.Millisecond, 600*time.Millisecond), func() { cl.killGateway(other, d) })
			}
		})
		cl.tracef("arm kill-again on %s", g.id)
	})
}

// faultPartitions cuts the network in every way a real one splits: a gateway from an owner, an
// owner from every gateway, one direction of a gateway→owner link (requests arrive and run, nothing
// comes back), an owner from the log and the coordinator together, from the log ALONE (its lease
// still renews but nothing it writes lands), from the coordinator ALONE (it can write but not renew),
// clients from a gateway, and a gateway from the directory. Owner faults aim at the busy owner — the
// one currently serving a room — most of the time.
func faultPartitions(cl *mxCluster) {
	// Round-robin from a random start, so every kind of split fires in every seed (a random pick per
	// round leaves one kind out of a seed often enough to make the teeth flaky).
	const kinds = 8
	next := cl.stream("partitions").IntN(kinds)
	cl.loop(2*time.Second, 6*time.Second, func(r *chaostest.Rand) {
		d := r.Between(2*time.Second, 14*time.Second)
		kind := next % kinds
		next++
		target := func() *mxOwner {
			if r.Chance(0.8) {
				return busyOwner(cl, r)
			}
			return cl.randomOwner(r, nil)
		}
		switch kind {
		case 0: // one gateway↔owner link
			g, o := cl.randomGateway(r), target()
			if g == nil || o == nil {
				return
			}
			_, addr, _, _, _ := cl.ownerParts(o)
			cl.net.Partition(g.id, addr)
			cl.count("partition.gwOwner")
			cl.tracef("partition %s<->%s for %v", g.id, addr, d)
			cl.after(d, func() { cl.net.Heal(g.id, addr) })
		case 1: // an owner cut off from every gateway (but not from the store)
			o := target()
			if o == nil {
				return
			}
			_, addr, _, _, _ := cl.ownerParts(o)
			for _, g := range cl.gws {
				cl.net.Partition(g.id, addr)
			}
			cl.count("partition.ownerIsolated")
			cl.tracef("isolate %s from every gateway for %v", addr, d)
			cl.after(d, func() {
				for _, g := range cl.gws {
					cl.net.Heal(g.id, addr)
				}
			})
		case 2: // one way: a gateway's calls reach the owner and run, its replies never come back
			g, o := cl.randomGateway(r), target()
			if g == nil || o == nil {
				return
			}
			_, addr, _, _, _ := cl.ownerParts(o)
			cl.net.PartitionOneWay(g.id, addr)
			cl.count("partition.oneWay")
			cl.tracef("one-way partition: replies %s->%s lost for %v", addr, g.id, d)
			cl.after(d, func() { cl.net.Heal(g.id, addr) })
		case 3, 4, 5: // an owner cut off from the log and the coordinator, from the log only, or from the coordinator only
			o := target()
			if o == nil {
				return
			}
			node, _, log, co, _ := cl.ownerParts(o)
			cutLog, cutCoord := kind != 5, kind != 4
			name := map[int]string{3: "partition.ownerStore", 4: "partition.ownerLogOnly", 5: "partition.ownerCoordOnly"}[kind]
			log.SetCut(cutLog)
			co.SetCut(cutCoord)
			cl.count(name)
			cl.tracef("%s: %s (log cut %v, coord cut %v) for %v", name, node, cutLog, cutCoord, d)
			cl.after(d, func() { log.SetCut(false); co.SetCut(false) })
		case 6: // clients cannot reach a gateway
			g := cl.randomGateway(r)
			if g == nil {
				return
			}
			cl.mu.Lock()
			g.unreachable = true
			cl.mu.Unlock()
			cl.cutLinks(r, 1, g.idx)
			cl.count("partition.clientGateway")
			cl.tracef("clients cannot reach %s for %v", g.id, d)
			cl.after(d, func() { cl.mu.Lock(); g.unreachable = false; cl.mu.Unlock() })
		default: // a gateway cut off from the directory
			g := cl.randomGateway(r)
			if g == nil {
				return
			}
			g.co.SetCut(true)
			cl.count("partition.gwDirectory")
			cl.tracef("%s cut from the directory for %v", g.id, d)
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
	cl.loop(2*time.Second, 6*time.Second, func(r *chaostest.Rand) { cl.cutLinks(r, 0.2, -1) })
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
	cl.loop(2*time.Second, 8*time.Second, func(r *chaostest.Rand) {
		cl.fan.Wipe()
		cl.efan.Wipe()
		cl.tracef("fan-out wiped")
		if r.Chance(0.4) {
			d := r.Between(2*time.Second, 10*time.Second)
			cl.prof.UpdateFanout(func(f *chaostest.FanoutFaults) { f.Down = true })
			cl.tracef("fan-out down for %v", d)
			cl.after(d, func() {
				cl.prof.UpdateFanout(func(f *chaostest.FanoutFaults) { f.Down = false })
			})
		}
	})
}

// faultQuietWakeLost: the fan-out loses every subscription once, early, in a room that is quiet
// apart from a few spaced-out commits, and nothing else goes wrong: no reconnect, no failover, no
// other traffic that would re-subscribe anyone. Every later commit's wake-up goes nowhere, so the
// only way a subscriber (the presenter's own ack included) sees it is Tail's poll of the log.
func faultQuietWakeLost(cl *mxCluster) {
	cl.after(3*time.Second, func() { cl.fan.Wipe(); cl.tracef("fan-out wiped") })
}

// faultOwnerCallsSlow: every gateway↔owner RPC (request and reply) is slow. This is NOT W11 (a slow
// store): a store call is made inside roomruntime's one mutex, and under testing/synctest a
// goroutine waiting on a sync.Mutex is not durably blocked, so a Log that slept there would stop
// the bubble's clock and hang the run instead of failing it (see chaostest's package doc). Store
// latency is therefore NOT TESTED in this in-memory matrix; it is covered at the STORE layer
// (DynamoDB Local under the real adapters). What this does test is the same symptom one hop out:
// every commit, join and subscribe takes up to seconds, concurrent calls reorder, and the gateway's
// owner-call bound and the SDK's retry must cope.
func faultOwnerCallsSlow(cl *mxCluster) {
	cl.prof.UpdateNet(func(f *chaostest.NetFaults) { f.Delay, f.MaxDelay = 0.6, 4*time.Second })
}

func faultStoreThrottled(cl *mxCluster) {
	cl.prof.UpdateLog(func(f *chaostest.LogFaults) { f.ThrottleProb, f.ReadErrProb = 0.3, 0.1 })
	cl.prof.UpdateCoord(func(f *chaostest.CoordFaults) { f.ErrProb = 0.1 })
}

// faultStoreRefusing: the store refuses writes for a while, again and again; some writes time out
// AFTER landing and some BEFORE (the writer cannot tell which: the same error); the coordinator goes
// down, and some Claims and Renews land but report a timeout.
func faultStoreRefusing(cl *mxCluster) {
	cl.prof.UpdateLog(func(f *chaostest.LogFaults) { f.AmbiguousProb, f.AmbiguousLostProb = 0.15, 0.1 })
	cl.prof.UpdateCoord(func(f *chaostest.CoordFaults) { f.AmbiguousProb = 0.1 })
	cl.loop(3*time.Second, 10*time.Second, func(r *chaostest.Rand) {
		d := r.Between(2*time.Second, 12*time.Second)
		cl.prof.UpdateLog(func(f *chaostest.LogFaults) { f.RefuseWrites = true })
		cl.count("store.refuseWindows")
		cl.tracef("store refuses writes for %v", d)
		cl.after(d, func() {
			cl.prof.UpdateLog(func(f *chaostest.LogFaults) { f.RefuseWrites = false })
		})
	})
	cl.loop(8*time.Second, 20*time.Second, func(r *chaostest.Rand) {
		d := r.Between(time.Second, 6*time.Second)
		cl.prof.UpdateCoord(func(f *chaostest.CoordFaults) { f.Down = true })
		cl.count("store.coordOutages")
		cl.tracef("coordinator down for %v", d)
		cl.after(d, func() {
			cl.prof.UpdateCoord(func(f *chaostest.CoordFaults) { f.Down = false })
		})
	})
}

// faultSplitBrain makes two nodes believe they own a room at once: the owner's clock runs behind
// (it thinks its lease lasts longer), the others' run ahead (they think it lapsed sooner), and the
// owner freezes past its lease so a survivor takes over while the frozen one still believes. Its
// held requests and stream bytes resume when it wakes — a zombie with a stale view.
func faultSplitBrain(cl *mxCluster) {
	cl.loop(6*time.Second, 12*time.Second, func(r *chaostest.Rand) {
		room := randomRoom(cl, r)
		o := cl.ownerOf(room)
		if o == nil {
			return
		}
		node, _, _, _, _ := cl.ownerParts(o)
		cl.clocks.Set(node, -r.Between(time.Second, 4*time.Second))
		for _, other := range cl.liveOwners(o) {
			n, _, _, _, _ := cl.ownerParts(other)
			cl.clocks.Set(n, r.Between(time.Second, 4*time.Second))
		}
		cl.count("clock.skews")
		cl.tracef("split-brain skew around %s", node)
		cl.freezeOwner(o, mxTTL+r.Between(time.Second, 15*time.Second))
		if r.Chance(0.5) {
			// …and the survivor that took over freezes too, so the room can come back to a node holding a
			// stale copy.
			d := mxTTL + r.Between(time.Second, 8*time.Second)
			cl.after(mxTTL+r.Between(2*time.Second, 5*time.Second), func() {
				if n := cl.ownerOf(room); n != nil && n != o {
					cl.freezeOwner(n, d)
				}
			})
		}
	})
}

func faultClockSkew(cl *mxCluster) {
	nodes := func() []string {
		var out []string
		for _, o := range cl.liveOwners(nil) {
			n, _, _, _, _ := cl.ownerParts(o)
			out = append(out, n)
		}
		for _, g := range cl.gws {
			out = append(out, g.id)
		}
		return out
	}
	cl.loop(3*time.Second, 10*time.Second, func(r *chaostest.Rand) {
		ns := nodes()
		n := ns[r.IntN(len(ns))]
		bound := mxTTL * 4 / 10
		d := r.Between(-bound, bound)
		if r.Chance(0.2) {
			// A clock far outside any NTP bound, for a while.
			d = r.Between(-mxTTL*3/2, mxTTL*3/2)
			cl.count("clock.extremeSkews")
			cl.after(r.Between(5*time.Second, 10*time.Second), func() { cl.clocks.Set(n, 0) })
		}
		cl.clocks.Set(n, d)
		cl.count("clock.skews")
		cl.tracef("clock %s skewed %v", n, d)
	})
}

func faultFreeze(cl *mxCluster) {
	cl.loop(3*time.Second, 10*time.Second, func(r *chaostest.Rand) {
		o := cl.ownerOf(randomRoom(cl, r))
		if o == nil || r.Chance(0.4) {
			o = cl.randomOwner(r, nil)
		}
		if o == nil {
			return
		}
		if _, _, _, _, gate := cl.ownerParts(o); gate.Frozen() {
			return
		}
		cl.freezeOwner(o, r.Between(500*time.Millisecond, 25*time.Second))
	})
}

// faultReconnectStorm drops every client at once and has them all come back on the same beat (no
// jitter — the SDK's backoff has none), by killing every gateway together.
func faultReconnectStorm(cl *mxCluster) {
	cl.loop(8*time.Second, 15*time.Second, func(r *chaostest.Rand) {
		cl.stormSync.Store(true)
		cl.count("storm.events")
		cl.mu.Lock()
		gws := append([]*mxGateway(nil), cl.gws...)
		cl.mu.Unlock()
		restart := r.Dur(500 * time.Millisecond)
		cl.tracef("reconnect storm")
		for _, g := range gws {
			cl.killGateway(g, restart)
		}
		cl.after(5*time.Second, func() { cl.stormSync.Store(false) })
	})
}

func faultLinkCuts(cl *mxCluster) {
	cl.loop(2*time.Second, 8*time.Second, func(r *chaostest.Rand) { cl.cutLinks(r, 0.15, -1) })
}

// faultRollingDeploy replaces every owner, then every gateway, one at a time, mid-class: drain (no
// new rooms), release every lease (so survivors claim at once, not after a TTL), exit, start the new
// version under a new identity and address; then restart each gateway, whose clients resume
// elsewhere. Owners are always replaced while another serves.
func faultRollingDeploy(cl *mxCluster) {
	r := cl.stream("deploy")
	cl.wg.Add(1)
	go func() {
		defer cl.wg.Done()
		if !sleepCtx(cl.ctx, r.Between(5*time.Second, 12*time.Second)) {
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
					cl.tracef("deploy: drain owner slot %d", o.slot)
				}
			}) {
				return
			}
			if !sleepCtx(cl.ctx, r.Between(500*time.Millisecond, 2*time.Second)) {
				return
			}
			if !cl.do(func() {
				cl.mu.Lock()
				rt := o.rt
				cl.mu.Unlock()
				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				_ = rt.Shutdown(ctx)
				cancel()
				cl.mu.Lock()
				cl.killOwnerLocked(o, "chaos")
				o.version++
				cl.startOwner(o)
				cl.counters["deploy.ownerSteps"]++
				cl.mu.Unlock()
				cl.tracef("deploy: replaced owner slot %d", o.slot)
			}) {
				return
			}
			if !sleepCtx(cl.ctx, r.Between(2*time.Second, 5*time.Second)) {
				return
			}
		}
		for _, g := range cl.gws {
			d := r.Dur(time.Second)
			if !cl.do(func() {
				cl.killGateway(g, d)
				cl.count("deploy.gatewaySteps")
			}) {
				return
			}
			if !sleepCtx(cl.ctx, r.Between(2*time.Second, 4*time.Second)) {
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
	"calls-slow":    faultOwnerCallsSlow,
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
// mxEventCapEnforced registers the over-cap scenario (W26-cap): commits over the 64 KiB event body
// cap must be refused with Nack INVALID and never land. main has no cap yet (frames up to 1 MiB, no
// event limit), so the scenario would fail there by design; flip this in the change that lands the
// caps (#126). Proved both ways on a local merge: it passes on #126 and fails on main.
const mxEventCapEnforced = false

func mxScenarios() []mxScenario {
	scs := mxBaseScenarios()
	if mxEventCapEnforced {
		scs = append(scs, mxScenario{
			name: "oversized-commit", rows: "W26-cap", chaos: faultOwnerKillMidWrite,
			cfg:   mxConfig{overCap: true},
			teeth: []string{"client.overCapSent", "client.overCapRefused", "owner.kills"},
		})
	}
	return scs
}

func mxBaseScenarios() []mxScenario {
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
			// S2: the first commit into an empty room, its link lost before the echo. Only the
			// snapshot's Joined.last_client_seq acks it (the J2 mutant, a mark one ahead, loses it).
			name: "empty-room-first-commit", rows: "W3-empty", chaos: faultEmptyRoomFirstCommit,
			cfg:   mxConfig{gateways: 3, rooms: 4, emptyRooms: true},
			teeth: []string{"net.gwKilledMidWrite", "net.gwKillLanded", "client.freshRejoins", "client.settledByMark"},
		},
		{
			name: "gateway-killed-again-while-recovering", rows: "W4", chaos: faultGatewayKillAgain,
			cfg:   mxConfig{gateways: 3},
			teeth: []string{"net.gwKilledMidWrite", "gateway.kills>=2", "client.reconnects"},
		},
		{
			name: "network-split", rows: "W5", chaos: faultPartitions, cfg: mxConfig{gateways: 3},
			teeth: []string{
				"net.partitioned", "partition.gwOwner", "partition.ownerIsolated", "partition.oneWay", "net.oneWayLost",
				"partition.ownerStore", "partition.ownerLogOnly", "partition.ownerCoordOnly", "log.cut", "coord.nodeErrors",
				"partition.clientGateway", "partition.gwDirectory", "client.frozen",
			},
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
			// W11 itself (a slow STORE) is not testable in this matrix; see faultOwnerCallsSlow.
			name: "owner-calls-slow", rows: "W11-partial", chaos: faultOwnerCallsSlow,
			teeth: []string{"net.delayed"},
		},
		{
			name: "store-throttled", rows: "W12", chaos: faultStoreThrottled,
			teeth: []string{"log.throttled", "log.readErrs", "coord.nodeErrors", "client.nacks"},
		},
		{
			name: "store-refusing-writes", rows: "W13", chaos: faultStoreRefusing,
			teeth: []string{
				"log.refused", "log.ambiguous", "log.ambiguousLost", "coord.ambiguous", "store.refuseWindows",
				"store.coordOutages", "net.duplicateReplies",
			},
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
					cl.loop(5*time.Minute, 15*time.Minute, func(r *chaostest.Rand) {
						switch r.IntN(5) {
						case 0:
							if o := cl.ownerOf(randomRoom(cl, r)); o != nil {
								_, _, log, _, _ := cl.ownerParts(o)
								d := r.Between(5*time.Second, 30*time.Second)
								log.ArmKillAtAppend(0.5, func() { cl.killOwner(o, d) })
								cl.tracef("arm kill-at-append")
							}
						case 1:
							if g := cl.randomGateway(r); g != nil {
								cl.killGateway(g, r.Between(time.Second, 10*time.Second))
							}
						case 2:
							cl.fan.Wipe()
							cl.tracef("fan-out wiped")
						case 3:
							cl.cutLinks(r, 0.5, -1)
						default:
							if o := cl.randomOwner(r, nil); o != nil {
								cl.freezeOwner(o, r.Between(time.Second, 20*time.Second))
							}
						}
					})
				}),
			cfg:   mxConfig{chaos: 2 * time.Hour, quota: 1 << 20, mintMin: 5 * time.Second, mintMax: 30 * time.Second, converge: 5 * time.Minute},
			teeth: []string{"log.maxHead>=400", "owner.kills+gateway.kills+fanout.wipes+link.cuts+owner.freezes>=5"},
		},
		{
			name: "very-slow-client", rows: "W19",
			// The slow readers fall far enough behind to overflow the gateway's queue and a small
			// socket buffer, so the server cuts them and they re-read from their cursor: the teeth
			// prove that path ran, and I5 that they still converge without a reload.
			cfg: mxConfig{
				presenters: 2, watchers: 4, slowWatchers: 2, slowDelay: 100 * time.Millisecond,
				quota: 200, sockBuf: 16, chaos: 20 * time.Second, converge: 8 * time.Minute,
			},
			chaos: faultLinkCuts,
			teeth: []string{"client.slowLagAtHeal>=100", "client.slowServerDrops", "client.slowRereads"},
		},
		{
			name: "one-very-busy-room", rows: "W20",
			cfg: mxConfig{
				gateways: 3, presenters: 6, watchers: 36, quota: 80, chaos: 30 * time.Second,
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
	r := cl.stream("storm")
	picked := 4 + r.IntN(5)
	for i := 0; i < picked && len(names) > 0; i++ {
		j := r.IntN(len(names))
		cl.count("storm.family." + names[j])
		cl.tracef("= storm family %s", names[j])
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
	var mu sync.Mutex
	reached := map[string]int{} // finding -> its reaches counter, summed over the seeds that ran
	t.Run("seeds", func(t *testing.T) {
		for _, r := range mxRegressionSeeds {
			sc, ok := byName[r.scenario]
			if !ok {
				t.Fatalf("regression seed names unknown scenario %q", r.scenario)
			}
			t.Run(fmt.Sprintf("%s/seed=%d", r.scenario, r.seed), func(t *testing.T) {
				t.Parallel()
				res := runMX(t, sc, r.seed)
				mu.Lock()
				reached[r.found] += res.counters[r.reaches]
				mu.Unlock()
				if len(res.violations) > 0 {
					t.Fatalf("regression (%s) is back:\n  %s", r.found, strings.Join(res.violations, "\n  "))
				}
				if res.counters[r.requires] < 1 {
					t.Fatalf("seed %d no longer drives the faults that found %q: %s = 0", r.seed, r.found, r.requires)
				}
			})
		}
	})
	for found, n := range reached {
		t.Logf("%s: the code path was reached %d time(s) over its seeds", found, n)
	}
}

// TestDST_MatrixTraceIsDeterministic runs one seed of every scenario twice and compares the fault
// traces (see tracef for the three kinds of line). synctest pins time, not the goroutine
// interleaving within an instant, so the test checks exactly what a seed fixes and reports the rest:
//
//   - the SCHEDULE ("= " lines: every loop step's time, the storm's picks, the heal) must be
//     identical, line for line;
//   - ACTIONS and TRIGGERED kills may differ: a step whose target is down does nothing, and an armed
//     kill fires at the target's next write. The test logs where they part, and whether the whole
//     trace matched.
//
// A failing seed therefore replays the same fault steps at the same times; what a step hits can
// differ with the interleaving. The invariants must hold either way: that is what the sweep checks.
func TestDST_MatrixTraceIsDeterministic(t *testing.T) {
	for _, sc := range mxScenarios() {
		if sc.cfg.chaos > 10*time.Minute {
			continue // the 2-hour class: too long to run twice here; the nightly soak runs it
		}
		t.Run(sc.name, func(t *testing.T) {
			t.Parallel()
			a, b := runMX(t, sc, 1), runMX(t, sc, 1)
			sa, xa := splitTrace(a.trace)
			sb, xb := splitTrace(b.trace)
			if d := firstDiff(sa, sb); d >= 0 {
				t.Errorf("%s seed 1: the fault SCHEDULE differs between two runs at line %d of %d/%d:\n  run 1: %s\n  run 2: %s",
					sc.name, d+1, len(sa), len(sb), lineAt(sa, d), lineAt(sb, d))
			}
			if len(sa) == 0 { // the heal at least; profile-only families (throttle, delays) add no steps
				t.Errorf("%s: no fault schedule traced", sc.name)
			}
			if d := firstDiff(xa, xb); d >= 0 {
				t.Logf("%s seed 1: actions part at %d of %d/%d (cluster state, not schedule):\n  run 1: %s\n  run 2: %s",
					sc.name, d+1, len(xa), len(xb), lineAt(xa, d), lineAt(xb, d))
			} else {
				t.Logf("%s seed 1: the whole trace matched (%d schedule, %d action lines)", sc.name, len(sa), len(xa))
			}
		})
	}
}

// splitTrace separates schedule ("= ") lines from action and triggered lines.
func splitTrace(trace []string) (schedule, actions []string) {
	for _, l := range trace {
		if strings.HasPrefix(strings.TrimLeft(l, " 0123456789."), "s = ") {
			schedule = append(schedule, l)
		} else {
			actions = append(actions, l)
		}
	}
	return schedule, actions
}

func firstDiff(a, b []string) int {
	for i := 0; i < len(a) || i < len(b); i++ {
		if lineAt(a, i) != lineAt(b, i) {
			return i
		}
	}
	return -1
}

func lineAt(s []string, i int) string {
	if i < 0 || i >= len(s) {
		return "(none)"
	}
	return s[i]
}

// mxMaxCounters are per-seed maxima: a sweep takes their max, not their sum.
var mxMaxCounters = map[string]bool{
	"client.maxAttempts": true, "client.maxSends": true, "log.maxHead": true, "client.slowLagAtHeal": true,
}

func runMXSweep(t *testing.T, sc mxScenario, seeds []uint64) {
	var mu sync.Mutex
	total := map[string]int{}
	var failed []uint64
	var shortest, longest time.Duration = -1, -1
	t.Run("seeds", func(t *testing.T) {
		for _, seed := range seeds {
			t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
				t.Parallel()
				res := runMX(t, sc, seed)
				mu.Lock()
				for k, v := range res.counters {
					if mxMaxCounters[k] {
						total[k] = max(total[k], v)
					} else {
						total[k] += v
					}
				}
				if d := res.lastBeforeHeal; d >= 0 {
					if shortest < 0 || d < shortest {
						shortest = d
					}
					longest = max(longest, d)
				}
				if len(res.violations) > 0 {
					failed = append(failed, seed)
				}
				mu.Unlock()
				if len(res.violations) > 0 {
					t.Logf("%s seed %d fault trace:\n  %s", sc.name, seed, strings.Join(res.trace, "\n  "))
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
	// Always shown, zero or not: how busy the log was when the faults stopped, and the I4 evidence.
	t.Logf("%s (%s) over %d seeds: last commit before heal %v..%v; log.appendsAfterHeal=%d log.zombieWrites=%d log.unfencedWrites=%d;%s",
		sc.name, sc.rows, len(seeds), shortest, longest, total["log.appendsAfterHeal"], total["log.zombieWrites"],
		total["log.unfencedWrites"], b.String())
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
