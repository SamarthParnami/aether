package main

import (
	"context"
	"encoding/csv"
	"os"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// seriesColumns is the CSV header. Counters are cumulative since the run started; d_* and the
// latency columns cover only the interval since the previous row. cpu_ms_per_commit and
// cpu_ms_per_delivered divide the node's CPU over the interval by the commits sent and by the
// messages (Events + Ephemerals) delivered in it, so both include all of the node's work.
var seriesColumns = []string{
	"time", "elapsed_s", "load1", "load5", "load15", "heavy_lock_held",
	"node_rss_mib", "node_swap_mib", "node_heap_mib", "node_go_sys_mib", "goroutines", "fds", "ws_conns",
	"node_cpu_s", "tool_cpu_s", "node_cores", "tool_cores",
	"commits", "acked", "nacked", "unacked_now", "events", "eph_sent", "eph_received", "reconnects", "errors",
	"d_commits", "d_events", "d_eph_received", "cpu_ms_per_commit", "cpu_ms_per_delivered",
	"ack_n", "ack_p50", "ack_p95", "ack_p99", "ack_max",
	"delivery_n", "delivery_p50", "delivery_p95", "delivery_p99", "delivery_max",
}

// series samples the node and the clients every interval and writes one CSV row per sample,
// flushed at once, so a run cut short still leaves its data. It keeps the memory readings for the
// growth fit in the report.
type series struct {
	cfg                *Config
	clients            []*client
	smp                *sampler
	out                *csv.Writer
	file               *os.File
	start, lastT       time.Time
	lastNode, lastTool float64
	last               map[string]int
	mem                []memPoint
}

type memPoint struct{ hours, rssMiB, heapMiB float64 }

func newSeries(cfg *Config, clients []*client, smp *sampler) (*series, error) {
	f, err := os.Create(cfg.CSV)
	if err != nil {
		return nil, err
	}
	s := &series{cfg: cfg, clients: clients, smp: smp, out: csv.NewWriter(f), file: f, last: map[string]int{}}
	if err := s.out.Write(seriesColumns); err != nil {
		_ = f.Close()
		return nil, err
	}
	s.out.Flush()
	return s, s.out.Error()
}

// loop writes a row every cfg.SampleEvery from start until ctx ends, then closes the file.
func (s *series) loop(ctx context.Context, start time.Time) {
	defer func() { _ = s.file.Close() }()
	sleepUntil(ctx, start)
	s.start, s.lastT = start, time.Now()
	s.lastNode, s.lastTool = cpuSeconds(s.cfg.PID), cpuSeconds(os.Getpid())
	for next := start.Add(s.cfg.SampleEvery); ctx.Err() == nil; next = next.Add(s.cfg.SampleEvery) {
		sleepUntil(ctx, next)
		if ctx.Err() == nil {
			s.row(ctx)
		}
	}
}

func (s *series) row(ctx context.Context) {
	m := s.smp.sample(ctx)
	now := time.Now()
	counts := map[string]int{}
	var ack, deliv []int64
	unacked := 0
	for _, c := range s.clients {
		c.mu.Lock()
		for k, v := range c.n {
			counts[k] += v
		}
		ack, deliv = append(ack, c.window("commit_ack")...), append(deliv, c.window("delivery")...)
		unacked += len(c.pending)
		c.mu.Unlock()
	}
	for k, v := range counts {
		switch {
		case strings.HasPrefix(k, "nack:"):
			counts["nacked"] += v
		case strings.HasPrefix(k, "error:"):
			counts["errors"] += v
		}
	}
	node, tool := cpuSeconds(s.cfg.PID), cpuSeconds(os.Getpid())
	dt := max(now.Sub(s.lastT).Seconds(), 1e-9)
	dNode := node - s.lastNode
	d := func(k string) int { return counts[k] - s.last[k] }
	per := func(cpu float64, n int) string {
		if n <= 0 {
			return ""
		}
		return f3(cpu * 1000 / float64(n))
	}
	load := loadAvg()
	a, dl := summarize(ack), summarize(deliv)
	heap := m["go_memstats_heap_alloc_bytes"] / (1 << 20)
	itoa := strconv.Itoa
	rec := []string{
		now.Format(time.RFC3339), f3(now.Sub(s.start).Seconds()), load[0], load[1], load[2], lockHeld(s.cfg.LockFile),
		f3(m["rss_mib"]), f3(m["swap_mib"]), f3(heap), f3(m["go_sys_mib"]),
		f3(m["go_goroutines"]), f3(m["process_open_fds"]), f3(m["aether_ws_connections"]),
		f3(node), f3(tool), f3(dNode / dt), f3((tool - s.lastTool) / dt),
		itoa(counts["commits"]), itoa(counts["acked"]), itoa(counts["nacked"]), itoa(unacked),
		itoa(counts["events"]), itoa(counts["eph_sent"]), itoa(counts["eph_received"]), itoa(counts["reconnects"]), itoa(counts["errors"]),
		itoa(d("commits")), itoa(d("events")), itoa(d("eph_received")),
		per(dNode, d("commits")), per(dNode, d("events")+d("eph_received")),
		itoa(a.N), f3(a.P50), f3(a.P95), f3(a.P99), f3(a.Max),
		itoa(dl.N), f3(dl.P50), f3(dl.P95), f3(dl.P99), f3(dl.Max),
	}
	_ = s.out.Write(rec)
	s.out.Flush()
	if s.cfg.PID > 0 {
		s.mem = append(s.mem, memPoint{now.Sub(s.start).Hours(), m["rss_mib"] + m["swap_mib"], heap})
	}
	s.lastT, s.lastNode, s.lastTool, s.last = now, node, tool, counts
}

// growth fits memory against time by least squares over the samples after warm-up: the slope of
// the whole stretch, and of its first and second halves, so a reader can tell growth that
// flattens from growth that keeps going. MiB per hour.
func growth(mem []memPoint, warmup time.Duration) map[string]float64 {
	var pts []memPoint
	for _, p := range mem {
		if p.hours >= warmup.Hours() {
			pts = append(pts, p)
		}
	}
	out := map[string]float64{"growth_samples": float64(len(pts))}
	// Over less than ten minutes the slope per hour is mostly the garbage collector's.
	if len(pts) < 4 || pts[len(pts)-1].hours-pts[0].hours < 1.0/6 {
		return out
	}
	half := len(pts) / 2
	for name, get := range map[string]func(memPoint) float64{
		"rss": func(p memPoint) float64 { return p.rssMiB }, "heap": func(p memPoint) float64 { return p.heapMiB },
	} {
		out[name+"_mib_per_h"] = slope(pts, get)
		out[name+"_mib_per_h_first_half"] = slope(pts[:half], get)
		out[name+"_mib_per_h_second_half"] = slope(pts[half:], get)
		out[name+"_mib_after_warmup"], out[name+"_mib_at_end"] = get(pts[0]), get(pts[len(pts)-1])
	}
	out["growth_hours"] = pts[len(pts)-1].hours - pts[0].hours
	return out
}

func slope(pts []memPoint, y func(memPoint) float64) float64 {
	var sx, sy, sxx, sxy float64
	n := float64(len(pts))
	for _, p := range pts {
		sx, sy, sxx, sxy = sx+p.hours, sy+y(p), sxx+p.hours*p.hours, sxy+p.hours*y(p)
	}
	if den := n*sxx - sx*sx; den != 0 {
		return (n*sxy - sx*sy) / den
	}
	return 0
}

func f3(v float64) string { return strconv.FormatFloat(v, 'f', 3, 64) }

func loadAvg() [3]string {
	b, _ := os.ReadFile("/proc/loadavg")
	f := strings.Fields(string(b))
	var out [3]string
	copy(out[:], f)
	return out
}

// lockHeld reports whether some process holds a lock on path, read from /proc/locks so the probe
// never takes the lock itself: "1", "0", or "" when path is unset or /proc/locks is unreadable.
func lockHeld(path string) string {
	if path == "" {
		return ""
	}
	fi, err := os.Stat(path)
	if err != nil {
		return "0" // no lock file: nobody has taken it yet
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	b, err := os.ReadFile("/proc/locks")
	if !ok || err != nil {
		return ""
	}
	return lockHeldIn(string(b), st.Ino)
}

// lockHeldIn scans /proc/locks text for a granted lock (not a "->" waiter) on inode ino. Each line
// names the file as major:minor:inode.
func lockHeldIn(locks string, ino uint64) string {
	want := ":" + strconv.FormatUint(ino, 10)
	for line := range strings.Lines(locks) {
		if strings.Contains(line, "->") {
			continue
		}
		for _, f := range strings.Fields(line) {
			if strings.Count(f, ":") == 2 && strings.HasSuffix(f, want) {
				return "1"
			}
		}
	}
	return "0"
}

// window returns the latency samples of kind k recorded since the previous call. Caller holds c.mu.
func (c *client) window(k string) []int64 {
	if c.marks == nil {
		c.marks = map[string]int{}
	}
	from := c.marks[k]
	c.marks[k] = len(c.lat[k])
	return c.lat[k][from:]
}
