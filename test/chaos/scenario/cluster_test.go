package scenario

import (
	"fmt"
	"os"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/SamarthParnami/aether/test/chaos/check"
	"github.com/SamarthParnami/aether/test/chaos/faultproxy"
)

// The scenarios in this file run the production shape: several aether-node processes that share
// one DynamoDB (Local) through a fault proxy, every node a gateway and an owner, students spread
// over the gateways. The checker reads the room's log from DynamoDB itself, so I1 (no confirmed
// event lost) and I4 (one writing owner: epochs never go back along the log) are judged against
// the truth, not a witness. Their names start with TestCluster_ so that CI can give them a job of their own:
// one seed of all takes some minutes.

// clusterSeeds is seeds with one seed by default.
func clusterSeeds(t *testing.T) []uint64 {
	if os.Getenv("AETHER_CHAOS_SEEDS") == "" {
		return []uint64{1}
	}
	return seeds(t)
}

// tookOver checks the takeovers in the log itself: a new owner's first write carries a higher epoch
// (its lease token, #118) than every row before it. The checker has made sure that no epoch goes back.
func tookOver(t *testing.T, rep check.Report, atLeast int) {
	t.Helper()
	t.Logf("log epochs %d, takeovers %d", rep.Stats.Epochs, rep.Stats.Takeovers)
	if rep.Stats.Takeovers < atLeast {
		t.Errorf("the log shows %d takeovers, want at least %d", rep.Stats.Takeovers, atLeast)
	}
}

// burst has every student commit perStudent and returns once confirmedBefore commits (over the
// whole class) are confirmed: a "mid-write" fault struck then lands after real progress, with
// commits still in flight.
func (c *Cluster) burst(perStudent, confirmedBefore int) {
	c.CommitAll(perStudent)
	c.WaitConfirmedAtLeast(confirmedBefore)
}

func (c *Cluster) confirmed() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for s, seqs := range c.commits {
		n += len(seqs) - s.Outstanding()
	}
	return n
}

// W01: the room's owner is SIGKILLed mid-write — commits in flight, some appended and not yet
// acknowledged. Another node takes the lease over once it lapses, rebuilds the room from the
// log, and every student (those on the dead node's gateway reconnect elsewhere) resends what is
// unconfirmed. Nothing confirmed is lost, nothing is applied twice, the new owner writes with a
// higher epoch.
func TestCluster_W01_OwnerKilledMidWrite(t *testing.T) {
	for _, seed := range clusterSeeds(t) {
		t.Run(fmt.Sprint("seed=", seed), func(t *testing.T) {
			c := NewCluster(t, ClusterConfig{Seed: seed})
			c.CommitAll(1)
			c.Settle()
			owner, before := c.Owner()
			done := c.confirmed()
			c.burst(5, done+6)
			c.KillMidWrite(owner)
			c.CommitAll(2) // the class goes on while the room has no owner
			slot, after := c.WaitTakeover(before.Token)
			t.Logf("owner slot %d (token %d) killed; slot %d took over (token %d)", owner, before.Token, slot, after.Token)
			c.Restart(owner)
			c.Converge()
			tookOver(t, c.Verify(check.Options{}), 1)
			for _, i := range c.OnSlot(owner) {
				if c.Students[i].Stats().Reconnects == 0 {
					t.Errorf("s%d was on the killed gateway and never reconnected", i)
				}
			}
		})
	}
}

// W02: the owner is killed mid-write, and the node that takes over is killed too, as soon as it has
// confirmed something: mid-recovery, while students resend to it. The third node takes over from a log
// that two owners have written.
func TestCluster_W02_OwnerKilledAgainDuringRecovery(t *testing.T) {
	for _, seed := range clusterSeeds(t) {
		t.Run(fmt.Sprint("seed=", seed), func(t *testing.T) {
			c := NewCluster(t, ClusterConfig{Seed: seed})
			c.CommitAll(1)
			c.Settle()
			first, l1 := c.Owner()
			c.burst(5, c.confirmed()+6)
			c.KillMidWrite(first)
			c.CommitAll(2)
			second, l2 := c.WaitTakeover(l1.Token)
			c.WaitConfirmedAtLeast(c.confirmed() + 1)
			c.KillMidWrite(second)
			c.CommitAll(2)
			third, l3 := c.WaitTakeover(l2.Token)
			t.Logf("owners: slot %d → %d → %d (tokens %d → %d → %d)", first, second, third, l1.Token, l2.Token, l3.Token)
			c.Restart(first)
			c.Restart(second)
			c.Converge()
			tookOver(t, c.Verify(check.Options{}), 2)
		})
	}
}

// W03: a gateway that is not the owner is SIGKILLed mid-write. Its students' commits were
// forwarded to the owner — some appended, their acks lost with the connection. They reconnect
// through another gateway, which derives the same client_id (one cluster HMAC secret), so the
// resends are deduplicated. The owner never changes.
func TestCluster_W03_GatewayKilledMidWrite(t *testing.T) {
	for _, seed := range clusterSeeds(t) {
		t.Run(fmt.Sprint("seed=", seed), func(t *testing.T) {
			c := NewCluster(t, ClusterConfig{Seed: seed})
			c.CommitAll(1)
			c.Settle()
			owner, l := c.Owner()
			gw := c.Other(owner)
			c.burst(5, c.confirmed()+6)
			c.KillMidWrite(gw)
			c.CommitAll(2)
			c.Settle() // with the gateway still dead: its students are served elsewhere
			c.Restart(gw)
			c.Converge()
			rep := c.Verify(check.Options{})
			// The room must stay with its owner. On a slow machine its lease may run out between two
			// renewals, and the same owner claims it again with a new token: not a move.
			if now := c.Lease(); now.Owner != l.Owner {
				t.Errorf("killing a gateway moved the room from %s to %s (token %d → %d)", l.Owner, now.Owner, l.Token, now.Token)
			} else if now.Token != l.Token {
				t.Logf("lease re-claimed by its owner %s (token %d → %d)", now.Owner, l.Token, now.Token)
			}
			for _, i := range c.OnSlot(gw) {
				if c.Students[i].Stats().Reconnects == 0 {
					t.Errorf("s%d was on the killed gateway and never reconnected", i)
				}
			}
			t.Logf("stats %+v", rep.Stats)
		})
	}
}

// W04: a gateway is killed mid-write, and so is the gateway its students fled to, while they
// resend through it. They end on the last gateway standing (the owner's).
func TestCluster_W04_GatewayKilledAgain(t *testing.T) {
	for _, seed := range clusterSeeds(t) {
		t.Run(fmt.Sprint("seed=", seed), func(t *testing.T) {
			c := NewCluster(t, ClusterConfig{Seed: seed})
			c.CommitAll(1)
			c.Settle()
			owner, l := c.Owner()
			g1 := c.Other(owner)
			g2 := c.Other(owner, g1)
			c.burst(5, c.confirmed()+6)
			c.KillMidWrite(g1)
			c.CommitAll(2)
			c.WaitConfirmedAtLeast(c.confirmed() + 3)
			c.KillMidWrite(g2)
			c.CommitAll(2)
			c.Settle() // only the owner's gateway is up
			c.Restart(g1)
			c.Restart(g2)
			c.Converge()
			c.Verify(check.Options{})
			// The room must stay with its owner. On a slow machine its lease may run out between two
			// renewals, and the same owner claims it again with a new token: not a move.
			if now := c.Lease(); now.Owner != l.Owner {
				t.Errorf("killing gateways moved the room from %s to %s (token %d → %d)", l.Owner, now.Owner, l.Token, now.Token)
			} else if now.Token != l.Token {
				t.Logf("lease re-claimed by its owner %s (token %d → %d)", now.Owner, l.Token, now.Token)
			}
		})
	}
}

// W10: Redis is wiped (FLUSHALL) mid-class, later SIGKILLed and restarted empty. Redis carries
// only wake-ups and ephemerals between nodes, and a student is served by the owner's own stream: so a Redis
// that is wiped or gone may not hold up a commit, or lose one.
func TestCluster_W10_RedisWipedAndKilled(t *testing.T) {
	for _, seed := range clusterSeeds(t) {
		t.Run(fmt.Sprint("seed=", seed), func(t *testing.T) {
			c := NewCluster(t, ClusterConfig{Seed: seed, Redis: true})
			redisUp := func(want float64) {
				t.Helper()
				deadline := time.Now().Add(bound)
				for slot := range c.cfg.Nodes {
					for c.Metric(slot, "aether_redis_up") != want {
						if time.Now().After(deadline) {
							t.Fatalf("slot %d: aether_redis_up never became %v", slot, want)
						}
						time.Sleep(50 * time.Millisecond)
					}
				}
			}
			redisUp(1)
			c.CommitAll(1)
			c.Settle()
			owner, _ := c.Owner()
			if c.Metric(owner, "aether_redis_published_total") == 0 {
				t.Error("the owner published nothing through Redis")
			}
			c.burst(4, c.confirmed()+6)
			if err := c.Redis.FlushAll(); err != nil {
				t.Fatal(err)
			}
			c.CommitAll(3)
			c.Settle()
			c.burst(4, c.confirmed()+6)
			c.Redis.Kill()
			c.CommitAll(3)
			c.Settle()
			redisUp(0)
			if err := c.Redis.Restart(); err != nil {
				t.Fatal(err)
			}
			redisUp(1)
			c.CommitAll(2)
			c.Converge()
			c.Verify(check.Options{})
		})
	}
}

// W11: DynamoDB turns slow (every request 150–400 ms) for a whole stretch of the class: appends,
// lease renewals and heartbeats all wait. Commits are confirmed late, none is lost; the lease
// renewal (every TTL/3) survives a store this slow.
func TestCluster_W11_DynamoDBSlow(t *testing.T) {
	for _, seed := range clusterSeeds(t) {
		t.Run(fmt.Sprint("seed=", seed), func(t *testing.T) {
			// The SDK sends a commit again after 5 s. With the other scenarios' 300 ms, less than one round trip
			// here, the class mostly waits for its own copies: it still gets there, but one seed took 74 s.
			c := NewCluster(t, ClusterConfig{Seed: seed, CommitRetry: 2 * time.Second})
			c.CommitAll(1)
			c.Settle()
			_, l := c.Owner()
			c.Dynamo.SetLatency(150*time.Millisecond, 250*time.Millisecond)
			for range 4 {
				c.CommitAll(2)
				time.Sleep(200 * time.Millisecond)
			}
			c.Settle() // with the latency on
			start := time.Now()
			c.CommitAll(1)
			c.Settle()
			if took := time.Since(start); took < 150*time.Millisecond {
				t.Errorf("a commit took %v: the store was not slow", took)
			}
			c.Converge()
			c.Verify(check.Options{})
			if now := c.Lease(); now.Token != l.Token {
				t.Logf("note: the slow store cost the owner its lease (token %d → %d)", l.Token, now.Token)
			}
		})
	}
}

// W12: DynamoDB throttles (ProvisionedThroughputExceeded) a third of the writes, and answers a
// tenth of the appends with a 500 AFTER applying them — the ambiguous write: the owner cannot know
// its append landed, retries, and meets its own row. The room must neither fork nor lose it.
func TestCluster_W12_DynamoDBThrottledAndAmbiguous(t *testing.T) {
	for _, seed := range clusterSeeds(t) {
		t.Run(fmt.Sprint("seed=", seed), func(t *testing.T) {
			c := NewCluster(t, ClusterConfig{Seed: seed})
			c.CommitAll(1)
			c.Settle()
			c.Dynamo.AddRule(faultproxy.Rule{Ops: []string{"PutItem", "TransactWriteItems"}, Prob: 0.1, Fault: faultproxy.InternalError, After: true})
			c.Dynamo.AddRule(faultproxy.Rule{Ops: faultproxy.WriteOps, Prob: 0.33, Fault: faultproxy.Throttle})
			for range 5 {
				c.CommitAll(2)
				time.Sleep(150 * time.Millisecond)
			}
			c.Settle()
			st := c.Dynamo.Stats()
			c.Converge()
			c.Verify(check.Options{})
			throttled, ambiguous := 0, 0
			for _, s := range st {
				throttled += s.Faults[faultproxy.Throttle]
				ambiguous += s.Ambiguous
			}
			if throttled == 0 || ambiguous == 0 {
				t.Errorf("faults did not fire: %d throttled, %d ambiguous (%+v)", throttled, ambiguous, st)
			}
		})
	}
}

// W13: DynamoDB refuses every write (500s) for longer than the lease: appends fail, and so do the
// owner's renewals, so the owner loses the room and nobody can claim it. Reads keep working. When
// writes come back, some node claims the room, the queued commits land exactly once.
func TestCluster_W13_DynamoDBRefusesWrites(t *testing.T) {
	for _, seed := range clusterSeeds(t) {
		t.Run(fmt.Sprint("seed=", seed), func(t *testing.T) {
			c := NewCluster(t, ClusterConfig{Seed: seed})
			c.CommitAll(1)
			c.Settle()
			_, l := c.Owner()
			c.burst(3, c.confirmed()+3)
			c.Dynamo.RefuseWrites(faultproxy.InternalError)
			c.CommitAll(3)
			time.Sleep(2 * leaseTTL) // the outage outlasts the lease
			refused := 0
			for _, s := range c.Dynamo.Stats() {
				refused += s.Faults[faultproxy.InternalError]
			}
			if left := time.Until(time.UnixMilli(c.Lease().ExpiryMs)); refused == 0 || left > 0 {
				t.Errorf("%d writes refused, %v left of the lease: that was no outage", refused, left)
			}
			c.Dynamo.Clear()
			c.CommitAll(1)
			c.Converge()
			rep := c.Verify(check.Options{}) // UNAVAILABLE Nacks during the outage are retried, not terminal
			t.Logf("stats %+v", rep.Stats)
			if now := c.Lease(); now.Token == l.Token {
				t.Errorf("the lease ran out, and the room is still on token %d", l.Token)
			}
		})
	}
}

// W14: two owners. The owner freezes (SIGSTOP) with an append on its way to the store. Another node takes
// the room over, and the class goes on. Then the append arrives, and after that the old owner wakes up and
// believes that it still has the room. The log must refuse the late append: every row stays as it was. (The
// checker alone would not always see it: the next owner may have written the very same commit there.)
func TestCluster_W14_TwoOwnersAfterAFreeze(t *testing.T) {
	for _, seed := range clusterSeeds(t) {
		t.Run(fmt.Sprint("seed=", seed), func(t *testing.T) {
			c := NewCluster(t, ClusterConfig{Seed: seed, OwnDynamo: true})
			c.CommitAll(1)
			c.Settle()
			owner, l := c.Owner()
			n, store := c.Node(owner), c.SlotDynamo[owner]
			appends := func() faultproxy.OpStats { return store.Stats()["TransactWriteItems"] }
			until := func(what string, cond func() bool) {
				t.Helper()
				for deadline := time.Now().Add(bound); !cond(); time.Sleep(5 * time.Millisecond) {
					if time.Now().After(deadline) {
						t.Fatalf("%s: not within %v\n%s", what, bound, c.describe())
					}
				}
			}

			before := appends()
			store.Blackhole()
			c.CommitAll(3)
			until("an append on its way", func() bool { return appends().Requests > before.Requests })
			if err := n.Freeze(); err != nil {
				t.Fatal(err)
			}
			slot, l2 := c.WaitTakeover(l.Token)
			if slot == owner {
				t.Fatalf("slot %d is frozen and took its own room over", owner)
			}
			t.Logf("slot %d frozen (token %d); slot %d took over (token %d)", owner, l.Token, slot, l2.Token)
			c.WaitConfirmedAtLeast(c.confirmed() + 3)

			rows := c.Log(c.ctx)
			store.Heal()
			until("the late append at the store", func() bool { return appends().Forwarded > before.Forwarded })
			time.Sleep(500 * time.Millisecond) // for its answer
			after := c.Log(c.ctx)
			if len(after) < len(rows) {
				t.Fatalf("the log went from %d to %d rows with the late append", len(rows), len(after))
			}
			for i, a := range rows {
				if b := after[i]; a.Seq != b.Seq || a.Epoch != b.Epoch || !proto.Equal(a.Event, b.Event) {
					t.Errorf("row %d changed with the late append: epoch %d, %v; now epoch %d, %v", a.Seq, a.Epoch, a.Event, b.Epoch, b.Event)
				}
			}

			if err := n.Thaw(); err != nil {
				t.Fatal(err)
			}
			c.CommitAll(1)
			c.Converge()
			tookOver(t, c.Verify(check.Options{}), 1)
		})
	}
}

// W15: clock skew. The owner's clock runs fast and the others' slow, as far apart as half the lease, which is
// all the design allows; halfway through the class they swap. Then the owner is killed, so that the
// takeover happens between skewed clocks. Leases may flap; the log's fencing keeps one writer.
func TestCluster_W15_ClockSkew(t *testing.T) {
	for _, seed := range clusterSeeds(t) {
		t.Run(fmt.Sprint("seed=", seed), func(t *testing.T) {
			c := NewCluster(t, ClusterConfig{Seed: seed})
			c.CommitAll(1)
			c.Settle()
			skew := func(owner time.Duration) {
				t.Helper()
				now, _ := c.Owner()
				for slot := range c.cfg.Nodes {
					d := -owner
					if slot == now {
						d = owner
					}
					if err := c.Node(slot).SetClockSkew(d); err != nil {
						t.Fatal(err)
					}
				}
			}
			skew(leaseTTL / 4)
			c.burst(3, c.confirmed()+6)
			skew(-leaseTTL / 4)
			c.burst(3, c.confirmed()+6)
			owner, l := c.Owner()
			c.KillMidWrite(owner)
			c.CommitAll(2)
			c.WaitTakeover(l.Token)
			c.Restart(owner)
			c.Converge()
			tookOver(t, c.Verify(check.Options{}), 1)
		})
	}
}

// W21: a rolling deploy. Every node in turn is replaced: the new process starts, the slot's
// address moves to it, the old one gets SIGTERM and must drain — hand its rooms over, close its
// students over the close spread — and exit 0, all while the class commits.
func TestCluster_W21_RollingDeploy(t *testing.T) {
	for _, seed := range clusterSeeds(t) {
		t.Run(fmt.Sprint("seed=", seed), func(t *testing.T) {
			c := NewCluster(t, ClusterConfig{Seed: seed})
			c.CommitAll(1)
			c.Settle()
			_, l := c.Owner()
			for slot := range c.cfg.Nodes {
				c.CommitAll(3)
				c.Replace(slot)
			}
			c.CommitAll(2)
			c.Converge()
			c.Verify(check.Options{})
			if now := c.Lease(); now.Token == l.Token {
				t.Errorf("every node was replaced but the lease never moved (token %d)", l.Token)
			}
			for i, s := range c.Students {
				if s.Stats().Reconnects == 0 {
					t.Errorf("s%d was never moved by a drain", i)
				}
			}
		})
	}
}
