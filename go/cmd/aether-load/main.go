// Command aether-load is a capacity probe for an Aether gateway. It opens N WebSocket clients over
// R rooms; each joins its room, commits kv_set events at a set rate and may send cursor
// ephemerals. It reports commit→ack latency (fan-out is the ack, matched by origin_client_seq),
// delivery latency to the rest of the room, throughput, Nacks and errors, reconnects, and a gap
// check: every client must see its room's room_seq gap-free, with no duplicate and no reordering.
// With -pid and -metrics it also samples the node. A failed gap check exits 1, a breached limit 2.
//
// For a long run (a soak), -sample-every and -csv write one row per interval: the node's RSS, Go
// heap and CPU, the load average, counters, and that interval's latency percentiles; the report
// then fits memory growth after -warmup. -audit-rpc reads every room's log from the owner along
// with the run and checks it against what the clients saw (see Audit); a failed audit exits 1 too.
//
// A burst is a short window at one commit per window: -commits-per-min 60 -duration 1s makes every
// client commit exactly once within the same second.
//
// The load is open-loop: a client commits on its schedule whatever is still in flight, and a Nack
// settles that commit (it is counted, never retried). The SDK is closed-loop: one commit in flight,
// and it retries UNAVAILABLE and NOT_JOINED. So under overload this tool queues more than real
// clients would, and its Nack count is what a client would have had to retry. It refuses a
// non-loopback -url unless -allow-remote is given.
//
// With -token-url it loads the token address instead (see tokenLoad):
//
//	aether-load -token-url http://127.0.0.1:9092/v1/token -token-secret-file secret.txt -tokens-per-sec 2000
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
)

// Config is one run.
type Config struct {
	URL                      string // without a query; the tool appends ?principal=
	Clients, Rooms, BodySize int
	Duration, Drain, MaxP99  time.Duration
	CommitsPerMin, EphPerSec float64
	RoomPrefix, MetricsURL   string
	Seed                     uint64
	PID                      int
	MaxErrorRate, MaxMemMiB  float64
	PresenceEvery            time.Duration // presence beat per client; 0 = off
	SampleEvery, Warmup      time.Duration // series interval (0 = off); growth fit skips the warm-up
	CSV, LockFile, AuditRPC  string        // series file; lock to report as held; owner RPC base URL
	AuditIdle                time.Duration

	commitEvery, ephEvery time.Duration // derived; 0 = off
}

func main() {
	var c Config
	jsonOut := flag.Bool("json", false, "print the report as JSON")
	jsonFile := flag.String("json-out", "", "also write the report as JSON to this file")
	flag.StringVar(&c.URL, "url", "", "gateway WebSocket URL, e.g. ws://127.0.0.1:8080/v1/ws (required)")
	flag.IntVar(&c.Clients, "clients", 100, "WebSocket clients")
	flag.IntVar(&c.Rooms, "rooms", 0, "rooms, filled round-robin (0 = one per 30 clients)")
	flag.IntVar(&c.BodySize, "body", 256, "kv_set value bytes (min 8)")
	flag.DurationVar(&c.Duration, "duration", 30*time.Second, "load window")
	flag.DurationVar(&c.Drain, "drain", 10*time.Second, "after the window, the longest wait for acks and catch-up")
	flag.Float64Var(&c.CommitsPerMin, "commits-per-min", 2, "durable commits per client per minute")
	flag.Float64Var(&c.EphPerSec, "eph-per-sec", 0, "cursor ephemerals per client per second")
	flag.StringVar(&c.RoomPrefix, "room-prefix", fmt.Sprintf("load-%d", time.Now().UnixNano()), "room id and session nonce prefix; unique per run")
	flag.Uint64Var(&c.Seed, "seed", 1, "seed for the send phases")
	flag.IntVar(&c.PID, "pid", 0, "node pid: sample RSS and CPU from /proc (0 = off)")
	flag.StringVar(&c.MetricsURL, "metrics", "", "node /metrics URL: sample goroutines, fds, sockets")
	flag.DurationVar(&c.MaxP99, "max-p99", time.Second, "limit: p99 commit→ack")
	flag.Float64Var(&c.MaxErrorRate, "max-error-rate", 0.01, "limit: nacked / commits (any unacked commit is a breach)")
	flag.Float64Var(&c.MaxMemMiB, "max-mem-mib", 2048, "limit: node peak RSS + swap")
	flag.DurationVar(&c.PresenceEvery, "presence-every", 0, "presence beat per client (0 = off)")
	flag.DurationVar(&c.SampleEvery, "sample-every", 0, "write a series row this often (0 = off; needs -csv)")
	flag.StringVar(&c.CSV, "csv", "", "series CSV path")
	flag.DurationVar(&c.Warmup, "warmup", 10*time.Minute, "memory growth fit ignores samples before this")
	flag.StringVar(&c.LockFile, "lock-file", "", "report in the series whether some process holds a lock on this file (/proc/locks)")
	flag.StringVar(&c.AuditRPC, "audit-rpc", "", "owner RPC base URL, e.g. http://127.0.0.1:9090: read every room's log along with the run, and check it at the end")
	flag.DurationVar(&c.AuditIdle, "audit-idle", 2*time.Second, "audit: quiet time after the last seen room_seq before a room's log counts as read")
	var tokens tokenLoad
	flag.StringVar(&tokens.URL, "token-url", "", "ask this token address for tokens instead, e.g. http://127.0.0.1:9092/v1/token")
	flag.BoolVar(&tokens.Calls, "calls", false, "write one-off events instead: -token-url is then the node's /v1/service-token, and its secret may ask for an admin")
	flag.StringVar(&tokens.SecretFile, "token-secret-file", "", "file with a secret that may sign in students for an hour, in any room")
	flag.StringVar(&tokens.BaselineURL, "baseline-url", "", "ask this address first, at the same rate, to see what the machine itself adds, e.g. the node's /healthz")
	flag.Float64Var(&tokens.PerSec, "tokens-per-sec", 2000, "tokens to ask for per second")
	flag.DurationVar(&tokens.MaxP95, "max-token-p95", 10*time.Millisecond, "limit: p95 of a token")
	allowRemote := flag.Bool("allow-remote", false, "allow a -url or -metrics host that is not loopback")
	flag.Parse()
	tokens.Duration = c.Duration
	if (c.URL == "") == (tokens.URL == "") || c.Clients <= 0 || c.Duration <= 0 || tokens.PerSec <= 0 || (c.SampleEvery > 0) != (c.CSV != "") {
		flag.Usage()
		os.Exit(64)
	}
	if tokens.URL != "" && (c.CSV != "" || c.AuditRPC != "" || *jsonFile != "") {
		fmt.Fprintln(os.Stderr, "aether-load: -csv, -audit-rpc and -json-out are for a run with -url")
		os.Exit(64)
	}
	for _, raw := range []string{c.URL, c.MetricsURL, c.AuditRPC, tokens.URL, tokens.BaselineURL} {
		if u, err := url.Parse(raw); raw != "" && !*allowRemote && (err != nil || !isLoopback(u.Hostname())) {
			fmt.Fprintf(os.Stderr, "aether-load: %q is not a loopback address; pass -allow-remote to load it\n", raw)
			os.Exit(64)
		}
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	if tokens.URL != "" {
		code := tokensMain(ctx, tokens, *jsonOut, os.Stdout)
		stop()
		os.Exit(code)
	}
	r := run(ctx, c)
	stop()
	if *jsonFile != "" {
		if b, err := json.MarshalIndent(r, "", "  "); err != nil || os.WriteFile(*jsonFile, append(b, '\n'), 0o644) != nil {
			fmt.Fprintf(os.Stderr, "aether-load: could not write %s\n", *jsonFile)
		}
	}
	if *jsonOut {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(r)
	} else {
		fmt.Print(r)
	}
	switch {
	case !r.GapCheckOK || (r.Audit != nil && !r.Audit.OK):
		os.Exit(1)
	case len(r.Breaches) > 0:
		os.Exit(2)
	}
}

// Report is the result of one run. Counts holds commits, acked, unacked, events, eph_sent,
// eph_received, reconnects, join_errors (failed attempts), join_failures (clients that never
// joined in 5 attempts), nack:<reason>, error:<code> and room_status:<status>.
type Report struct {
	Config                      Config
	Counts                      map[string]int
	Latency                     map[string]summary // commit_ack, delivery, join (dial to Joined)
	Rates                       map[string]float64
	ErrorRate                   float64            // nacked / commits; an unacked commit is its own breach
	Gaps, Duplicates, Reordered int                // holes, repeats and late arrivals, summed over clients
	Corrupt                     int                // double_applied + divergent + snapshot_rollback + bad_settle
	GapCheckOK                  bool               // all four are zero
	Behind                      int                // seqs clients had not reached when the drain ended: a breach
	Node                        map[string]float64 `json:",omitempty"` // filled at the end of run
	Growth                      map[string]float64 `json:",omitempty"` // memory slope after warm-up, MiB/h
	Audit                       *Audit             `json:",omitempty"` // the log audit, with -audit-rpc
	Breaches                    []string
}

func run(ctx context.Context, cfg Config) *Report {
	if cfg.Rooms <= 0 {
		cfg.Rooms = (cfg.Clients + 29) / 30
	}
	if cfg.CommitsPerMin > 0 {
		cfg.commitEvery = time.Duration(float64(time.Minute) / cfg.CommitsPerMin)
	}
	if cfg.EphPerSec > 0 {
		cfg.ephEvery = time.Duration(float64(time.Second) / cfg.EphPerSec)
	}
	ctx, abort := context.WithCancel(ctx)
	defer abort()
	smp := &sampler{pid: cfg.PID, url: cfg.MetricsURL, peak: map[string]float64{}}
	base, smpDone := smp.sample(ctx), make(chan struct{})
	go func() {
		defer close(smpDone)
		for ctx.Err() == nil {
			sleepUntil(ctx, time.Now().Add(time.Second))
			smp.sample(ctx)
		}
	}()

	var aud *auditor
	if cfg.AuditRPC != "" {
		rooms := make([]string, min(cfg.Rooms, cfg.Clients)) // the others stay empty
		for i := range rooms {
			rooms[i] = fmt.Sprintf("%s-%d", cfg.RoomPrefix, i)
		}
		aud = startAudit(ctx, cfg.AuditRPC, rooms)
	}

	// Connect everyone first, so the load window measures steady state rather than the join storm.
	clients, links := make([]*client, cfg.Clients), make([]*link, cfg.Clients)
	ledgers := map[string]*ledger{}
	var wg sync.WaitGroup
	sem := make(chan struct{}, 64)
	for i := range clients {
		room := fmt.Sprintf("%s-%d", cfg.RoomPrefix, i%cfg.Rooms)
		if ledgers[room] == nil {
			ledgers[room] = newLedger()
		}
		c := &client{
			cfg: &cfg, room: room, ledger: ledgers[room], principal: fmt.Sprintf("load-%d", i),
			nonce: fmt.Sprintf("%s-%d", cfg.RoomPrefix, i), key: fmt.Sprintf("c%d", i), rng: rand.New(rand.NewPCG(cfg.Seed, uint64(i))),
			pending: map[uint64]*aetherv1.EventBody{}, n: map[string]int{}, lat: map[string][]int64{},
		}
		clients[i] = c
		wg.Go(func() {
			sem <- struct{}{}
			defer func() { <-sem }()
			for attempt := range 5 {
				var err error
				if links[i], err = c.dial(ctx); err == nil || ctx.Err() != nil {
					break
				}
				c.count("join_errors")
				sleepUntil(ctx, time.Now().Add(time.Duration(100<<attempt)*time.Millisecond))
			}
			if links[i] == nil {
				c.count("join_failures")
			}
		})
	}
	wg.Wait()
	joined := smp.sample(ctx)

	start := time.Now().Add(100 * time.Millisecond)
	var ser *series
	serDone := make(chan struct{})
	if cfg.SampleEvery > 0 {
		var err error
		if ser, err = newSeries(&cfg, clients, smp); err != nil {
			fmt.Fprintf(os.Stderr, "aether-load: series: %v\n", err)
		}
	}
	if ser != nil {
		go func() { defer close(serDone); ser.loop(ctx, start) }()
	} else {
		close(serDone)
	}
	var drivers, sending sync.WaitGroup
	for i, c := range clients {
		if links[i] != nil {
			sending.Add(1)
			drivers.Go(func() { c.drive(ctx, links[i], start, start.Add(cfg.Duration), sending.Done) })
		}
	}
	sent := make(chan struct{})
	go func() { sending.Wait(); close(sent) }()
	sleepUntil(ctx, start)
	cpu0, tool0 := cpuSeconds(cfg.PID), cpuSeconds(os.Getpid())
	sleepUntil(ctx, start.Add(cfg.Duration))
	loadWall := time.Since(start)
	// Drain: once every scheduled send is out (a slow machine fires timers late), wait until every
	// commit is acked and every client has caught up with its room, or the drain runs out.
drain:
	for deadline := time.Now().Add(cfg.Drain); ctx.Err() == nil && time.Now().Before(deadline); {
		select {
		case <-sent:
			if _, settled := roomMax(clients, links); settled {
				break drain
			}
		default:
		}
		sleepUntil(ctx, time.Now().Add(50*time.Millisecond))
	}
	cpu1, active := cpuSeconds(cfg.PID), time.Since(start)
	tool1 := cpuSeconds(os.Getpid())
	abort()
	drivers.Wait() // each driver returns once its connection's reader has stopped
	<-smpDone
	<-serDone

	r := report(cfg, clients, links, loadWall, active)
	if ser != nil {
		r.Growth = growth(ser.mem, cfg.Warmup)
	}
	if aud != nil {
		// The run's context is done by now; the audit gets its own.
		actx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Minute)
		r.Audit = aud.finish(actx, cfg.AuditIdle, clients, ledgers)
		cancel()
	}
	if cfg.PID > 0 || cfg.MetricsURL != "" {
		// Memory is RSS + swap (a loaded box swaps the node out) and, separately, what the Go runtime
		// got from the OS, which swapping does not change.
		n, conns := smp.peak, float64(max(cfg.Clients-r.Counts["join_failures"], 1))
		n["mem_base_mib"], n["mem_joined_mib"] = base["rss_mib"]+base["swap_mib"], joined["rss_mib"]+joined["swap_mib"]
		n["kib_per_conn"] = (n["mem_joined_mib"] - n["mem_base_mib"]) * 1024 / conns
		n["go_sys_kib_per_conn"] = (joined["go_sys_mib"] - base["go_sys_mib"]) * 1024 / conns
		// CPU is taken over the load window plus the drain, so a burst's backlog is counted. Per 1k
		// commits/s it is CPU-seconds per 1,000 commits, fan-out and ephemerals included; per message
		// it is per Event or Ephemeral delivered to a client.
		n["cpu_cores"] = (cpu1 - cpu0) / active.Seconds()
		if c := r.Counts["commits"]; c > 0 {
			n["cores_per_1k_commits_per_s"] = (cpu1 - cpu0) * 1000 / float64(c)
			n["cpu_ms_per_commit"] = (cpu1 - cpu0) * 1000 / float64(c)
		}
		n["tool_cpu_cores"] = (tool1 - tool0) / active.Seconds()
		if m := r.Counts["events"] + r.Counts["eph_received"]; m > 0 {
			n["cpu_ms_per_message"] = (cpu1 - cpu0) * 1000 / float64(m)
		}
		r.Node = n
		if mem := n["rss_mib"] + n["swap_mib"]; cfg.PID > 0 && mem > cfg.MaxMemMiB {
			r.Breaches = append(r.Breaches, fmt.Sprintf("node RSS + swap %.0f MiB > %.0f MiB", mem, cfg.MaxMemMiB))
		}
	}
	return r
}

func isLoopback(host string) bool {
	ip := net.ParseIP(host)
	return host == "localhost" || (ip != nil && ip.IsLoopback())
}

func sleepUntil(ctx context.Context, t time.Time) {
	timer := time.NewTimer(time.Until(t))
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}

// roomMax returns the highest room_seq any joined client of each room has seen, and whether the
// run has settled: no commit in flight, and every joined client caught up with its room.
func roomMax(clients []*client, links []*link) (top map[string]uint64, settled bool) {
	top, settled = map[string]uint64{}, true
	for pass := range 2 {
		for i, c := range clients {
			if links[i] == nil {
				continue
			}
			c.mu.Lock()
			if pass == 0 {
				top[c.room] = max(top[c.room], c.check.last)
				settled = settled && len(c.pending) == 0
			} else {
				settled = settled && c.check.last >= top[c.room]
			}
			c.mu.Unlock()
		}
	}
	return top, settled
}

func report(cfg Config, clients []*client, links []*link, loadWall, active time.Duration) *Report {
	r := &Report{Config: cfg, Counts: map[string]int{}, Latency: map[string]summary{}, Breaches: []string{}}
	lat := map[string][]int64{}
	top, _ := roomMax(clients, links)
	for i, c := range clients {
		c.mu.Lock()
		for k, v := range c.n {
			r.Counts[k] += v
		}
		for k, v := range c.lat {
			lat[k] = append(lat[k], v...)
		}
		r.Counts["unacked"] += len(c.pending)
		if links[i] != nil {
			r.Gaps += c.check.gaps()
			r.Behind += c.check.behind(top[c.room])
			r.Duplicates += c.check.dups
			r.Reordered += c.check.reorders
		}
		c.mu.Unlock()
	}
	for k, v := range lat {
		r.Latency[k] = summarize(v)
	}
	r.Rates = map[string]float64{
		"commits_per_s":      float64(r.Counts["commits"]) / loadWall.Seconds(),
		"events_per_s":       float64(r.Counts["events"]) / active.Seconds(),
		"eph_received_per_s": float64(r.Counts["eph_received"]) / active.Seconds(),
	}
	failed := 0
	for k, v := range r.Counts {
		if strings.HasPrefix(k, "nack:") {
			failed += v
		}
	}
	r.ErrorRate = float64(failed) / float64(max(r.Counts["commits"], 1))
	r.Corrupt = r.Counts["double_applied"] + r.Counts["divergent"] + r.Counts["snapshot_rollback"] + r.Counts["bad_settle"]
	r.GapCheckOK = r.Gaps+r.Duplicates+r.Reordered+r.Corrupt == 0
	breach := func(ok bool, format string, a ...any) {
		if !ok {
			r.Breaches = append(r.Breaches, fmt.Sprintf(format, a...))
		}
	}
	breach(r.ErrorRate <= cfg.MaxErrorRate, "Nack rate %.2f%% > %.2f%%", 100*r.ErrorRate, 100*cfg.MaxErrorRate)
	breach(r.Counts["unacked"] == 0, "%d commits neither acked nor Nacked by the end of the drain (lost or late)", r.Counts["unacked"])
	p99 := r.Latency["commit_ack"].P99
	breach(p99 <= float64(cfg.MaxP99)/1e6, "p99 commit→ack %.0f ms > %v", p99, cfg.MaxP99)
	breach(r.Counts["join_failures"] == 0, "%d clients never joined", r.Counts["join_failures"])
	// Behind is slowness or a lost last event; at a finite deadline the two look the same, and a
	// longer -drain tells them apart.
	breach(r.Behind == 0, "%d events not delivered by the end of the drain", r.Behind)
	return r
}

// String is the human-readable report.
func (r *Report) String() string {
	c, n, w := r.Config, r.Node, &strings.Builder{}
	fmt.Fprintf(w, "aether-load: %d clients, %d rooms, %g commits/min/client, %g eph/s/client, %v window, %d B values\n",
		c.Clients, c.Rooms, c.CommitsPerMin, c.EphPerSec, c.Duration, c.BodySize)
	fmt.Fprintf(w, "%-11s %7s %8s %8s %8s %8s\n", "latency ms", "n", "p50", "p95", "p99", "max")
	for _, k := range []string{"commit_ack", "delivery", "join"} {
		s := r.Latency[k]
		fmt.Fprintf(w, "%-11s %7d %8.1f %8.1f %8.1f %8.1f\n", k, s.N, s.P50, s.P95, s.P99, s.Max)
	}
	fmt.Fprintf(w, "rates       %.1f commits/s, %.1f events delivered/s, %.1f ephemerals received/s\n",
		r.Rates["commits_per_s"], r.Rates["events_per_s"], r.Rates["eph_received_per_s"])
	fmt.Fprintf(w, "counts      %v\nerror rate  %.2f%%\n", r.Counts, 100*r.ErrorRate)
	fmt.Fprintf(w, "gap check   %s (gaps %d, duplicates %d, reordered %d, double-applied/divergent/rollback/bad settle %d); behind at the end %d\n",
		map[bool]string{true: "PASS", false: "FAIL"}[r.GapCheckOK], r.Gaps, r.Duplicates, r.Reordered, r.Corrupt, r.Behind)
	if n != nil {
		fmt.Fprintf(w, "node        RSS+swap %.0f MiB idle, %.0f joined (%.1f KiB/conn; Go runtime %.1f KiB/conn), peak RSS %.0f + swap %.0f MiB\n",
			n["mem_base_mib"], n["mem_joined_mib"], n["kib_per_conn"], n["go_sys_kib_per_conn"], n["rss_mib"], n["swap_mib"])
		fmt.Fprintf(w, "            CPU %.2f cores, %.2f per 1k commits/s, %.3f ms per message; peak goroutines %.0f, fds %.0f, ws %.0f\n",
			n["cpu_cores"], n["cores_per_1k_commits_per_s"], n["cpu_ms_per_message"], n["go_goroutines"], n["process_open_fds"], n["aether_ws_connections"])
		fmt.Fprintf(w, "            %.3f ms CPU per commit (all traffic included); load tool %.2f cores\n", n["cpu_ms_per_commit"], n["tool_cpu_cores"])
	}
	if g := r.Growth; g != nil && g["growth_hours"] == 0 {
		fmt.Fprintf(w, "growth      %.0f samples after warm-up: too short for a slope\n", g["growth_samples"])
	} else if g != nil {
		fmt.Fprintf(w, "growth      %.0f samples over %.2f h after warm-up: RSS+swap %.1f -> %.1f MiB, %.2f MiB/h (halves %.2f, %.2f); heap %.2f MiB/h (halves %.2f, %.2f)\n",
			g["growth_samples"], g["growth_hours"], g["rss_mib_after_warmup"], g["rss_mib_at_end"], g["rss_mib_per_h"],
			g["rss_mib_per_h_first_half"], g["rss_mib_per_h_second_half"], g["heap_mib_per_h"], g["heap_mib_per_h_first_half"], g["heap_mib_per_h_second_half"])
	}
	if a := r.Audit; a != nil {
		fmt.Fprintf(w, "log audit   %s: %d rooms, %d events in the log, %d acked commits; missing %d, log holes %d, mismatch %d, duplicate in log %d, acked not in log %d; unseen %d, nacked in log %d %v\n",
			map[bool]string{true: "PASS", false: "FAIL"}[a.OK], a.Rooms, a.LogEvents, a.Acked, a.Missing, a.LogHoles, a.Mismatch,
			a.DuplicateInLog, a.AckedNotInLog, a.Unseen, a.NackedInLog, a.Errors)
	}
	limits := "PASS"
	if len(r.Breaches) > 0 {
		limits = "BREACHED: " + strings.Join(r.Breaches, "; ")
	}
	fmt.Fprintf(w, "limits      %s\n", limits)
	return w.String()
}

// sampler polls the node process: peak RSS and swap (/proc/<pid>/status), and peak Go memory,
// goroutines, fds and open WebSockets (its /metrics). Either source may be off (pid 0, empty URL).
type sampler struct {
	pid  int
	url  string
	mu   sync.Mutex
	peak map[string]float64
}

var metricsClient = &http.Client{Timeout: 2 * time.Second}

// sample takes one reading.
func (s *sampler) sample(ctx context.Context) map[string]float64 {
	m := map[string]float64{}
	if b, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", s.pid)); s.pid > 0 && err == nil {
		for line := range strings.Lines(string(b)) {
			if k, v, ok := strings.Cut(line, ":"); ok && (k == "VmRSS" || k == "VmSwap") {
				kib, _ := strconv.ParseFloat(strings.TrimSuffix(strings.TrimSpace(v), " kB"), 64)
				m[map[string]string{"VmRSS": "rss_mib", "VmSwap": "swap_mib"}[k]] = kib / 1024
			}
		}
	}
	if req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.url, nil); err == nil && s.url != "" {
		if resp, err := metricsClient.Do(req); err == nil {
			for sc := bufio.NewScanner(resp.Body); sc.Scan(); {
				if k, v, ok := strings.Cut(sc.Text(), " "); ok && !strings.ContainsAny(k, "#{") {
					m[k], _ = strconv.ParseFloat(v, 64)
				}
			}
			_ = resp.Body.Close()
		}
	}
	m["go_sys_mib"] = m["go_memstats_sys_bytes"] / (1 << 20)
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, k := range []string{"rss_mib", "swap_mib", "go_sys_mib", "go_goroutines", "process_open_fds", "aether_ws_connections"} {
		s.peak[k] = max(s.peak[k], m[k])
	}
	return m
}

// cpuSeconds is the node's utime+stime from /proc/<pid>/stat, counted in USER_HZ (100) ticks.
func cpuSeconds(pid int) float64 {
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if pid <= 0 || err != nil {
		return 0
	}
	s := string(b)
	f := strings.Fields(s[strings.LastIndexByte(s, ')')+1:]) // the comm before it may hold spaces
	if len(f) < 13 {
		return 0
	}
	ut, _ := strconv.ParseFloat(f[11], 64)
	st, _ := strconv.ParseFloat(f[12], 64)
	return (ut + st) / 100
}
