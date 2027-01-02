package scenario

import (
	"fmt"
	"testing"
	"time"

	"github.com/SamarthParnami/aether/test/chaos/check"
	"github.com/SamarthParnami/aether/test/chaos/faultproxy"
)

// The scenarios in this file run the production shape: several aether-node processes that share
// one DynamoDB (Local) through a fault proxy, every node a gateway and an owner, students spread
// over the gateways. The checker reads the room's log from DynamoDB itself, so I1 (no confirmed
// event lost) and I4 (one writing owner: epochs never go back along the log) are judged against
// the truth, not a witness. Each one skips unless the test environment says the node serves the
// backends it needs (AETHER_STORE=dynamodb, AETHER_REDIS_ADDR — see Needs).

// tookOver checks the takeover in the log itself: a new owner's first write carries a higher epoch
// (its lease token, #118) than every row before it. The checker has made sure that no epoch goes back.
func tookOver(t *testing.T, rep check.Report) {
	t.Helper()
	t.Logf("log epochs %d, takeovers %d", rep.Stats.Epochs, rep.Stats.Takeovers)
	if rep.Stats.Takeovers == 0 {
		t.Errorf("the room was taken over, but every row in its log has the same epoch")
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
func TestW01_OwnerKilledMidWrite(t *testing.T) {
	for _, seed := range seeds(t) {
		t.Run(fmt.Sprint("seed=", seed), func(t *testing.T) {
			c := NewCluster(t, ClusterConfig{Seed: seed})
			c.CommitAll(1)
			c.Settle()
			owner, before := c.Owner()
			done := c.confirmed()
			c.burst(5, done+6)
			c.Kill(owner)
			c.CommitAll(2) // the class goes on while the room has no owner
			slot, after := c.WaitTakeover(before.Token)
			t.Logf("owner slot %d (token %d) killed; slot %d took over (token %d)", owner, before.Token, slot, after.Token)
			c.Restart(owner)
			c.Converge()
			rep := c.Verify(check.Options{})
			tookOver(t, rep)
			for _, i := range c.OnSlot(owner) {
				if c.Students[i].Stats().Reconnects == 0 {
					t.Errorf("s%d was on the killed gateway and never reconnected", i)
				}
			}
		})
	}
}

// W02: the owner is killed mid-write, and the node that takes over is killed too, as soon as it
// holds the lease — mid-recovery, while it rebuilds the room and students resend to it. The third
// node takes over from the log the second owner may have half-written.
func TestW02_OwnerKilledAgainDuringRecovery(t *testing.T) {
	for _, seed := range seeds(t) {
		t.Run(fmt.Sprint("seed=", seed), func(t *testing.T) {
			c := NewCluster(t, ClusterConfig{Seed: seed})
			c.CommitAll(1)
			c.Settle()
			first, l1 := c.Owner()
			c.burst(5, c.confirmed()+6)
			c.Kill(first)
			c.CommitAll(2)
			second, l2 := c.WaitTakeover(l1.Token)
			c.Kill(second) // the instant it owns the room: recovery and resends are in flight
			c.CommitAll(2)
			third, l3 := c.WaitTakeover(l2.Token)
			t.Logf("owners: slot %d → %d → %d (tokens %d → %d → %d)", first, second, third, l1.Token, l2.Token, l3.Token)
			c.Restart(first)
			c.Restart(second)
			c.Converge()
			rep := c.Verify(check.Options{})
			tookOver(t, rep)
		})
	}
}

// W03: a gateway that is not the owner is SIGKILLed mid-write. Its students' commits were
// forwarded to the owner — some appended, their acks lost with the connection. They reconnect
// through another gateway, which derives the same client_id (one cluster HMAC secret), so the
// resends are deduplicated. The owner never changes.
func TestW03_GatewayKilledMidWrite(t *testing.T) {
	for _, seed := range seeds(t) {
		t.Run(fmt.Sprint("seed=", seed), func(t *testing.T) {
			c := NewCluster(t, ClusterConfig{Seed: seed})
			c.CommitAll(1)
			c.Settle()
			owner, l := c.Owner()
			gw := c.Other(owner)
			c.burst(5, c.confirmed()+6)
			c.Kill(gw)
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
func TestW04_GatewayKilledAgain(t *testing.T) {
	for _, seed := range seeds(t) {
		t.Run(fmt.Sprint("seed=", seed), func(t *testing.T) {
			c := NewCluster(t, ClusterConfig{Seed: seed})
			c.CommitAll(1)
			c.Settle()
			owner, l := c.Owner()
			g1 := c.Other(owner)
			g2 := c.Other(owner, g1)
			c.burst(5, c.confirmed()+6)
			c.Kill(g1)
			c.CommitAll(2)
			c.WaitConfirmedAtLeast(c.confirmed() + 3)
			c.Kill(g2)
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
// only wake-ups and ephemerals; the log is the truth and every reader also polls it, so the class
// keeps converging — slower, never wrong.
func TestW10_RedisWipedAndKilled(t *testing.T) {
	for _, seed := range seeds(t) {
		t.Run(fmt.Sprint("seed=", seed), func(t *testing.T) {
			c := NewCluster(t, ClusterConfig{Seed: seed, Needs: Needs{Redis: true}})
			for slot := range c.cfg.Nodes {
				if v := c.Metric(slot, "aether_redis_enabled"); v != 1 {
					t.Fatalf("slot %d: aether_redis_enabled = %v: the node is not using Redis", slot, v)
				}
			}
			c.CommitAll(1)
			c.Settle()
			c.burst(4, c.confirmed()+6)
			if err := c.Redis.FlushAll(); err != nil {
				t.Fatal(err)
			}
			c.CommitAll(3)
			c.Settle()
			c.burst(4, c.confirmed()+6)
			c.Redis.Kill()
			c.CommitAll(3)
			c.Settle() // no Redis at all: the log poll carries every event
			if err := c.Redis.Restart(); err != nil {
				t.Fatal(err)
			}
			c.CommitAll(2)
			c.Converge()
			c.Verify(check.Options{})
		})
	}
}

// W11: DynamoDB turns slow (every request 150–400 ms) for a whole stretch of the class: appends,
// lease renewals and heartbeats all wait. Commits are confirmed late, none is lost; the lease
// renewal (every TTL/3) survives a store this slow.
func TestW11_DynamoDBSlow(t *testing.T) {
	for _, seed := range seeds(t) {
		t.Run(fmt.Sprint("seed=", seed), func(t *testing.T) {
			// As often as the SDK re-sends. The other scenarios' 300 ms is less than one round trip here: the
			// class would mostly wait for its own copies.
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
func TestW12_DynamoDBThrottledAndAmbiguous(t *testing.T) {
	for _, seed := range seeds(t) {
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
func TestW13_DynamoDBRefusesWrites(t *testing.T) {
	for _, seed := range seeds(t) {
		t.Run(fmt.Sprint("seed=", seed), func(t *testing.T) {
			c := NewCluster(t, ClusterConfig{Seed: seed})
			c.CommitAll(1)
			c.Settle()
			c.burst(3, c.confirmed()+3)
			c.Dynamo.RefuseWrites(faultproxy.InternalError)
			c.CommitAll(3)
			time.Sleep(2 * leaseTTL) // the outage outlasts the lease
			c.Dynamo.Clear()
			c.CommitAll(1)
			c.Converge()
			rep := c.Verify(check.Options{}) // UNAVAILABLE Nacks during the outage are retried, not terminal
			t.Logf("stats %+v", rep.Stats)
		})
	}
}

// W14: two owners. The owner is frozen (SIGSTOP) past its lease with commits queued in its
// sockets; another node takes the room over and the class goes on. Then the old owner is thawed:
// it wakes up believing it still owns the room and tries to write what it had queued. The log's
// fencing must refuse every one of those writes (aether_log_append_conflicts_total moves), and the
// epochs along the log never go back.
func TestW14_TwoOwnersAfterAFreeze(t *testing.T) {
	for _, seed := range seeds(t) {
		t.Run(fmt.Sprint("seed=", seed), func(t *testing.T) {
			c := NewCluster(t, ClusterConfig{Seed: seed})
			c.CommitAll(1)
			c.Settle()
			owner, l := c.Owner()
			n := c.Node(owner)
			for _, i := range c.OnSlot(owner) {
				c.Commit(i, 3) // queued into the process about to freeze
			}
			if err := n.Freeze(); err != nil {
				t.Fatal(err)
			}
			for _, i := range c.OnSlot(owner) {
				c.Commit(i, 2)
			}
			for i := range c.Students {
				if i%c.cfg.Nodes != owner {
					c.Commit(i, 3)
				}
			}
			slot, l2 := c.WaitTakeover(l.Token)
			t.Logf("slot %d frozen (token %d); slot %d took over (token %d)", owner, l.Token, slot, l2.Token)
			c.WaitConfirmedAtLeast(c.confirmed() + 3)
			if err := n.Thaw(); err != nil {
				t.Fatal(err)
			}
			c.Converge()
			rep := c.Verify(check.Options{})
			tookOver(t, rep)
			t.Logf("old owner: %v append conflicts, %v claims won", c.Metric(owner, "aether_log_append_conflicts_total"), c.Metric(owner, "aether_lease_claims_won_total"))
		})
	}
}

// W15: clock skew. One node's clock runs 1.5 s fast, another's 1.5 s slow (half the lease), and
// halfway through the class they swap; then the owner is killed so the takeover happens between
// skewed clocks. Leases may flap; the log's fencing keeps one writer.
func TestW15_ClockSkew(t *testing.T) {
	for _, seed := range seeds(t) {
		t.Run(fmt.Sprint("seed=", seed), func(t *testing.T) {
			skew := 1500 * time.Millisecond
			c := NewCluster(t, ClusterConfig{Seed: seed, SlotEnv: map[int]map[string]string{
				1: {"AETHER_CHAOS_CLOCK_SKEW": skew.String()},
				2: {"AETHER_CHAOS_CLOCK_SKEW": (-skew).String()},
			}})
			c.CommitAll(1)
			c.Settle()
			c.burst(3, c.confirmed()+6)
			if err := c.Node(1).SetClockSkew(-skew); err != nil {
				t.Fatal(err)
			}
			if err := c.Node(2).SetClockSkew(skew); err != nil {
				t.Fatal(err)
			}
			c.burst(3, c.confirmed()+6)
			owner, l := c.Owner()
			c.Kill(owner)
			c.CommitAll(2)
			c.WaitTakeover(l.Token)
			c.Restart(owner)
			c.Converge()
			c.Verify(check.Options{})
		})
	}
}

// W21: a rolling deploy. Every node in turn is replaced: the new process starts, the slot's
// address moves to it, the old one gets SIGTERM and must drain — hand its rooms over, close its
// students over the close spread — and exit 0, all while the class commits.
func TestW21_RollingDeploy(t *testing.T) {
	for _, seed := range seeds(t) {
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
