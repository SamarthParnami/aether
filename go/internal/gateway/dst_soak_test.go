package gateway

import (
	"fmt"
	"os"
	"sort"
	"strconv"
	"testing"
	"time"
)

// TestDST_LongClassSoak is W18 ("a very long class") as a leak check. It runs the very-long-class
// scenario with the process sampled every 10 fake minutes, after a forced GC, and from the 30-minute
// mark (after warm-up) to the end of the class requires:
//
//   - goroutines flat (median within soakGoroutineSlack of the lower quartile, and of the first
//     half's median; see below). A goroutine that lives as long as a stream or a connection and
//     piles up meanwhile, or one that outlives its client, shows up over hours of reconnects,
//     re-homes and wipes even when it ends at teardown, where synctest and goleak cannot see it;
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

	// Goroutines must be flat. Two robust statistics, so one sample that lands mid-reconnect or in a
	// gateway's restart gap (a few goroutines up or down) cannot fail the run:
	//   - the median is within soakGoroutineSlack of the lower quartile: a leak tied to something
	//     that comes and goes (a stream, a connection) climbs between resets, a sawtooth whose
	//     median sits far above its quartile;
	//   - the second half's median is within soakGoroutineSlack of the first half's: a leak that is
	//     never reset climbs from half to half.
	// A leak that never ends at all also fails synctest's own check when the bubble is torn down.
	gs := func(ss []mxSample) []int {
		out := make([]int, len(ss))
		for i, s := range ss {
			out[i] = s.goroutines
		}
		sort.Ints(out)
		return out
	}
	all := gs(post)
	lowerQ, median := all[len(all)/4], all[len(all)/2]
	if median > lowerQ+soakGoroutineSlack {
		t.Errorf("goroutines are not flat: median %d, lower quartile %d over %d samples (slack %d): something lives as long as a stream or a connection and grows meanwhile",
			median, lowerQ, len(all), soakGoroutineSlack)
	}
	half := len(post) / 2
	m1, m2 := gs(post[:half]), gs(post[half:])
	if med1, med2 := m1[len(m1)/2], m2[len(m2)/2]; med2 > med1+soakGoroutineSlack {
		t.Errorf("goroutines trend up: second-half median %d, first-half median %d (slack %d): something outlives its client",
			med2, med1, soakGoroutineSlack)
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
	t.Logf("%dh class: %d commits, %d reconnects, %d owner kills; goroutines %d → %d (min %d, quartile %d, median %d, max %d); heap %s → %s, %.0f B per append (budget %d)",
		hours, res.counters["log.maxHead"], res.counters["client.reconnects"], res.counters["owner.kills"],
		base.goroutines, last.goroutines, all[0], lowerQ, median, all[len(all)-1],
		mib(base.heapBytes), mib(last.heapBytes), perAppend, soakHeapPerAppend)
}

// The soak's bounds, set from measurements of seed 1 (Dec 25, go1.26.12, linux/amd64):
//
//	2 h, plain:  goroutines 61 in every sample; heap 3.1 → 5.7 MiB over 563 appends (4.7 KiB each)
//	2 h, -race:  goroutines 61–62;              heap 3.1 → 5.8 MiB over 557 appends (5.0 KiB each)
//	8 h, plain:  goroutines 61 in every sample; heap 3.1 → 16.6 MiB over 3021 appends (4.6 KiB each)
//
// On Jan 2, with snapshots: 2 h, -race, 2.7 → 4.3 MiB (3.0 KiB each).
//
// soakHeapPerAppend is about twice the first slope and three times the last. soakHeapSlack covers one step of map or slice
// doubling at the last sample (steps of 1.0–1.4 MiB show up in the 8 h trace). soakGoroutineSlack
// covers a gateway's clients being away in its restart gap or mid-reconnect at a sampling instant
// (a conn, its reader, writer and relays, an owner-side Tail: a few each), even if that skews the
// median; the leak mutants move the median by hundreds. Re-measure (the final log line prints
// both) when the harness starts keeping more per commit.
const (
	soakWarmUp         = 30 * time.Minute
	soakHeapPerAppend  = 10 << 10
	soakHeapSlack      = 1 << 20
	soakGoroutineSlack = 16
)

func mib(b uint64) string { return fmt.Sprintf("%.1f MiB", float64(b)/(1<<20)) }
