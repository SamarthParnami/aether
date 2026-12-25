package gateway

import (
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"
)

// TestDST_LongClassSoak is W18 ("a very long class") as a leak check. It runs the very-long-class
// scenario with the process sampled every 10 fake minutes, after a forced GC, and requires the
// goroutine count and the live heap to stay flat from the 30-minute mark to the end of the class:
// a relay, Tail, timer or connection that outlives its client, or state that grows per reconnect,
// shows up as a slope over two hours of reconnects, re-homes and wipes.
//
// It is a top-level test that does not call t.Parallel, so no other test of this package runs
// while it samples: the readings are this class alone (plus a constant from earlier tests).
// AETHER_DST_SOAK_HOURS lengthens it (the nightly runs 8).
func TestDST_LongClassSoak(t *testing.T) {
	hours := 2
	if v, err := strconv.Atoi(os.Getenv("AETHER_DST_SOAK_HOURS")); err == nil && v > 0 {
		hours = v
	}
	var sc mxScenario
	for _, s := range mxScenarios() {
		if s.name == "very-long-class" {
			sc = s
		}
	}
	if sc.name == "" {
		t.Fatal("very-long-class scenario missing")
	}
	sc.cfg.chaos = time.Duration(hours) * time.Hour
	sc.cfg.sampleEvery = 10 * time.Minute

	res := runMX(t, sc, 1)
	for _, v := range res.violations {
		t.Error(v)
	}
	if len(res.samples) < 6 {
		t.Fatalf("only %d samples over %dh", len(res.samples), hours)
	}
	var base mxSample
	for _, s := range res.samples {
		t.Logf("t=%-6s goroutines=%-5d heap=%.1f MiB", s.at, s.goroutines, float64(s.heapBytes)/(1<<20))
		if base.at == 0 && s.at >= 30*time.Minute {
			base = s
		}
	}
	last := res.samples[len(res.samples)-1]
	// Slack: in-flight work at the sampling instant (a reconnecting client's conn goroutines, a
	// re-home's Tail) — a leak grows without bound instead.
	if grew := last.goroutines - base.goroutines; grew > 40 {
		t.Errorf("goroutines grew by %d from t=%s to t=%s (%d → %d): something outlives its client",
			grew, base.at, last.at, base.goroutines, last.goroutines)
	}
	// The log itself grows (every commit is kept); budget it at 64 KiB per commit, far above an
	// event's size, so only a real leak trips this.
	commits := res.counters["log.maxHead"]
	budget := uint64(commits)*64<<10 + 16<<20
	if last.heapBytes > base.heapBytes && last.heapBytes-base.heapBytes > budget {
		t.Errorf("live heap grew %s from t=%s to t=%s with %d commits (budget %s)",
			mib(last.heapBytes-base.heapBytes), base.at, last.at, commits, mib(budget))
	}
	t.Logf("%dh class: %d commits, %d reconnects, %d owner kills; goroutines %d → %d, heap %s → %s",
		hours, commits, res.counters["client.reconnects"], res.counters["owner.kills"],
		base.goroutines, last.goroutines, mib(base.heapBytes), mib(last.heapBytes))
}

func mib(b uint64) string { return fmt.Sprintf("%.1f MiB", float64(b)/(1<<20)) }
