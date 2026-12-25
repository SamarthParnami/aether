package gateway

import (
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"
)

// TestDST_LongClassSoak is W18 ("a very long class") as a leak check. It runs the very-long-class
// scenario with the process sampled every 10 fake minutes, after a forced GC, and from the 30-minute
// mark (after warm-up) to the end of the class requires:
//
//   - goroutines flat: the second half's peak no higher than the first half's peak, and the last
//     sample no higher than the first post-warm-up one, each within soakGoroutineSlack. A relay,
//     Tail, timer or connection that outlives its client shows up as a slope over hours of
//     reconnects, re-homes and wipes, even when it is cleaned up at teardown (so synctest and goleak
//     never see it);
//   - live heap growth within soakHeapPerAppend per landed append plus soakHeapSlack. The heap is
//     not flat by design: the harness keeps every event (the log, every client's applied stream,
//     every "committed" reply, the append record), and that is what grows. The budget is about
//     twice the measured slope, so state that grows per commit beyond the harness's own retention
//     trips it, and a per-reconnect or per-stream leak trips the goroutine check.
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
	var post []mxSample // after warm-up
	for _, s := range res.samples {
		t.Logf("t=%-8s goroutines=%-5d heap=%.1f MiB appends=%d", s.at, s.goroutines, float64(s.heapBytes)/(1<<20), s.appends)
		if s.at >= soakWarmUp {
			post = append(post, s)
		}
	}
	if len(post) < 6 {
		t.Fatalf("only %d samples after the %s warm-up over %dh", len(post), soakWarmUp, hours)
	}
	base, last := post[0], post[len(post)-1]

	half := len(post) / 2
	peak := func(ss []mxSample) mxSample {
		p := ss[0]
		for _, s := range ss[1:] {
			if s.goroutines > p.goroutines {
				p = s
			}
		}
		return p
	}
	p1, p2 := peak(post[:half]), peak(post[half:])
	if p2.goroutines > p1.goroutines+soakGoroutineSlack {
		t.Errorf("goroutines trend up: second-half peak %d at t=%s, first-half peak %d at t=%s (slack %d): something outlives its client",
			p2.goroutines, p2.at, p1.goroutines, p1.at, soakGoroutineSlack)
	}
	if last.goroutines > base.goroutines+soakGoroutineSlack {
		t.Errorf("goroutines grew by %d from t=%s to t=%s (%d → %d, slack %d): something outlives its client",
			last.goroutines-base.goroutines, base.at, last.at, base.goroutines, last.goroutines, soakGoroutineSlack)
	}

	grown := last.appends - base.appends
	budget := uint64(grown)*soakHeapPerAppend + soakHeapSlack
	var growth uint64
	if last.heapBytes > base.heapBytes {
		growth = last.heapBytes - base.heapBytes
	}
	if growth > budget {
		t.Errorf("live heap grew %s from t=%s to t=%s over %d appends (budget %s = %d B/append + %s)",
			mib(growth), base.at, last.at, grown, mib(budget), soakHeapPerAppend, mib(soakHeapSlack))
	}
	perAppend := 0.0
	if grown > 0 {
		perAppend = float64(growth) / float64(grown)
	}
	t.Logf("%dh class: %d commits, %d reconnects, %d owner kills; goroutines %d → %d (peaks %d / %d); heap %s → %s, %.0f B per append (budget %d)",
		hours, res.counters["log.maxHead"], res.counters["client.reconnects"], res.counters["owner.kills"],
		base.goroutines, last.goroutines, p1.goroutines, p2.goroutines, mib(base.heapBytes), mib(last.heapBytes),
		perAppend, soakHeapPerAppend)
}

// The soak's bounds, set from measurements of seed 1 (Dec 25, go1.26.12, linux/amd64):
//
//	2 h, plain:  goroutines 61 in every sample; heap 3.1 → 5.7 MiB over 563 appends (4.7 KiB each)
//	2 h, -race:  goroutines 61–62;              heap 3.1 → 5.8 MiB over 557 appends (5.0 KiB each)
//	8 h, plain:  goroutines 61 in every sample; heap 3.1 → 16.6 MiB over 3021 appends (4.6 KiB each)
//
// soakHeapPerAppend is about twice that slope. soakHeapSlack covers one step of map or slice
// doubling at the last sample (steps of 1.0–1.4 MiB show up in the 8 h trace). soakGoroutineSlack
// covers what can be in flight at a sampling instant (one client mid-reconnect is a conn, its
// reader, writer and relays, and an owner-side Tail); a leak grows past it without bound. Re-measure
// (the final log line prints the slope) when the harness starts keeping more per commit.
const (
	soakWarmUp         = 30 * time.Minute
	soakHeapPerAppend  = 10 << 10
	soakHeapSlack      = 1 << 20
	soakGoroutineSlack = 8
)

func mib(b uint64) string { return fmt.Sprintf("%.1f MiB", float64(b)/(1<<20)) }
