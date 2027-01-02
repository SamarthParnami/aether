// Command classes runs live classes through a load balancer while something disruptive happens
// (a rolling update), then checks the result against the durable log with the chaos checker.
//
// Each of -rooms rooms gets -clients Go chaos clients (test/chaos/clients/goclient) that
// commit a key/value set every -interval, reconnect and resume on any drop. When $out/stop appears
// (or on SIGTERM) they stop committing; the driver waits until every commit is confirmed and every
// client sits at its room's head, reads the log from DynamoDB Local and runs check.Check (I1-I5:
// no acked loss, nothing applied twice, one order, one writing owner, everyone caught up without a
// reload). It writes $out/report.json, $out/latency.tsv and $out/histories.json, and exits 0 only
// when the checker finds nothing and every commit was confirmed.
//
// $out/window-start and $out/window-end (unix nanoseconds, written by run.sh around the rollout)
// mark the window whose commits are reported separately.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/test/chaos/check"
	"github.com/SamarthParnami/aether/test/chaos/clients/goclient"
	"github.com/SamarthParnami/aether/test/chaos/history"
)

type commit struct {
	client    int
	seq       uint64
	sent      time.Time
	confirmed time.Time
	err       error
}

type driver struct {
	mu      sync.Mutex
	commits []*commit
	stopped bool // the run is over: what is not confirmed by now stays so
	wg      sync.WaitGroup
	// skipped counts ticks where a client already had maxOutstanding commits unconfirmed: a
	// student whose app shows "saving…" does not keep typing forever. Without the cap the offered
	// rate outruns the served one and the queue, not the rollout, sets the latency.
	skipped        int
	maxOutstanding int
}

func main() {
	url := flag.String("url", "", "gateway WebSocket URL through the LB, e.g. ws://127.0.0.1:PORT/v1/ws")
	rooms := flag.Int("rooms", 20, "rooms")
	perRoom := flag.Int("clients", 5, "clients per room")
	interval := flag.Duration("interval", time.Second, "commit interval per client")
	maxOutstanding := flag.Int("max-outstanding", 3, "skip a client's tick while it has this many commits unconfirmed (0 = no cap)")
	ddb := flag.String("ddb", "", "DynamoDB Local endpoint (truth)")
	table := flag.String("table", "aether-log", "log table")
	out := flag.String("out", "", "output dir")
	prefix := flag.String("prefix", "", "room id prefix (default k8s-<unix>)")
	seed := flag.Uint64("seed", 1, "seed")
	settle := flag.Duration("settle", 120*time.Second, "bound on confirming every commit and catching up")
	nodeLogs := flag.String("node-logs", "", "glob of node log files for the checker's crash scan")
	allowMissingEpoch := flag.Bool("allow-missing-epoch", false, "accept log rows without an epoch")
	flag.Parse()
	if *url == "" || *ddb == "" || *out == "" {
		fmt.Fprintln(os.Stderr, "classes: -url, -ddb and -out are required")
		os.Exit(2)
	}
	if *prefix == "" {
		*prefix = fmt.Sprintf("k8s-%d", time.Now().Unix())
	}
	code, err := run(*url, *rooms, *perRoom, *interval, *ddb, *table, *out, *prefix, *seed, *settle, *nodeLogs, *allowMissingEpoch, *maxOutstanding)
	if err != nil {
		fmt.Fprintln(os.Stderr, "classes:", err)
	}
	os.Exit(code)
}

func run(url string, rooms, perRoom int, interval time.Duration, ddb, table, out, prefix string, seed uint64,
	settle time.Duration, nodeLogs string, allowMissingEpoch bool, maxOutstanding int,
) (int, error) {
	if err := os.MkdirAll(out, 0o755); err != nil {
		return 1, err
	}
	sig, stopSig := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stopSig()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var clients []*goclient.Client
	roomOf := map[int]string{}
	expect := map[string][]string{}
	for r := range rooms {
		room := fmt.Sprintf("%s-r%02d", prefix, r)
		for i := range perRoom {
			name := fmt.Sprintf("s%02d-%d", r, i)
			c := goclient.New(goclient.Config{
				URLs: []string{url + "?principal=" + name},
				Room: room,
				Name: name,
				Rand: rand.New(rand.NewPCG(seed, uint64(r*1000+i))),
				// CommitRetry left at the driver's default (2 s, the SDK's). 500 ms made every
				// client resend its head 2x/s: 200 resends/s for 100 clients, each one a lease
				// claim + dedup on the owner (06:39 run: 36 resends per confirmed commit).
			})
			roomOf[len(clients)] = room
			expect[name] = []string{room}
			clients = append(clients, c)
			c.Start(ctx)
		}
	}
	logf("started %d clients in %d rooms through %s", len(clients), rooms, url)
	if err := waitAll(ctx, clients, 90*time.Second, func(c *goclient.Client) bool { return c.ClientID() != "" }); err != nil {
		return 1, fmt.Errorf("join: %w", err)
	}
	logf("all joined")
	_ = os.WriteFile(filepath.Join(out, "ready"), []byte(time.Now().Format(time.RFC3339Nano)+"\n"), 0o644)

	d := &driver{maxOutstanding: maxOutstanding}
	var cwg sync.WaitGroup
	stopCommits := make(chan struct{})
	for i, c := range clients {
		cwg.Add(1)
		go func() {
			defer cwg.Done()
			// Spread the clients over the interval so the rate is steady, not bursty.
			jitter := time.Duration(uint64(i) * uint64(interval) / uint64(len(clients)))
			select {
			case <-time.After(jitter):
			case <-stopCommits:
				return
			}
			t := time.NewTicker(interval)
			defer t.Stop()
			n := 0
			for {
				if d.maxOutstanding > 0 && c.Outstanding() >= d.maxOutstanding {
					d.mu.Lock()
					d.skipped++
					d.mu.Unlock()
				} else {
					d.commit(ctx, i, c, n)
					n++
				}
				select {
				case <-t.C:
				case <-stopCommits:
					return
				}
			}
		}()
	}
	stopFile := filepath.Join(out, "stop")
	for {
		if _, err := os.Stat(stopFile); err == nil {
			break
		}
		if sig.Err() != nil {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	close(stopCommits)
	cwg.Wait()
	logf("stopped committing: %d commits sent; settling", len(d.commits))

	settled := make(chan struct{})
	go func() { d.wg.Wait(); close(settled) }()
	select {
	case <-settled:
	case <-time.After(settle):
		logf("NOT all commits confirmed within %s", settle)
	}

	reader, err := check.NewDynamoReader(ctx, ddb, check.WithTable(table))
	if err != nil {
		return 1, err
	}
	all, err := reader.All(ctx)
	if err != nil {
		return 1, fmt.Errorf("read log: %w", err)
	}
	logs := map[string][]check.LogEntry{}
	for room, entries := range all {
		if strings.HasPrefix(room, prefix+"-") {
			logs[room] = entries
		}
	}
	heads := map[string]uint64{}
	for room, entries := range logs {
		for _, e := range entries {
			heads[room] = max(heads[room], e.Seq)
		}
	}
	cctx, ccancel := context.WithTimeout(ctx, settle)
	var catchErr error
	for i, c := range clients {
		if err := c.WaitCursor(cctx, heads[roomOf[i]]); err != nil && catchErr == nil {
			catchErr = fmt.Errorf("%s: cursor %d, head %d: %w", c.History().Name, c.Cursor(), heads[roomOf[i]], err)
		}
	}
	ccancel()
	if catchErr != nil {
		logf("catch-up: %v", catchErr)
	}

	d.stop() // from here on a commit is unconfirmed for good, whatever closing its client makes of it
	var hists []history.Client
	reconnects, dialFailures := 0, 0
	for _, c := range clients {
		s := c.Stats()
		reconnects += s.Reconnects
		dialFailures += s.DialFailure
		hists = append(hists, c.Close())
	}
	cancel()
	nl := map[string][]byte{}
	if nodeLogs != "" {
		files, _ := filepath.Glob(nodeLogs)
		for _, f := range files {
			if b, err := os.ReadFile(f); err == nil {
				nl[filepath.Base(filepath.Dir(f))] = b
			}
		}
	}
	rep := check.Check(check.Input{Logs: logs, Clients: hists, NodeLogs: nl, Options: check.Options{
		AllowMissingEpoch: allowMissingEpoch,
		ExpectRooms:       expect,
		StrictAttribution: true,
	}})

	report := d.report(out, rep, reconnects, dialFailures, len(clients), rooms, catchErr)
	b, _ := json.MarshalIndent(report, "", "  ")
	if err := os.WriteFile(filepath.Join(out, "report.json"), append(b, '\n'), 0o644); err != nil {
		return 1, err
	}
	if hb, err := json.Marshal(hists); err == nil {
		_ = os.WriteFile(filepath.Join(out, "histories.json"), hb, 0o644)
	}
	fmt.Println(string(b))
	if report["ok"] != true {
		return 1, errors.New("violations or unconfirmed commits (report.json)")
	}
	return 0, nil
}

func (d *driver) stop() {
	d.mu.Lock()
	d.stopped = true
	d.mu.Unlock()
}

func (d *driver) commit(ctx context.Context, i int, c *goclient.Client, n int) {
	name := c.History().Name
	cm := &commit{client: i, sent: time.Now()}
	cm.seq = c.Commit(&aetherv1.EventBody{Kind: &aetherv1.EventBody_KvSet{KvSet: &aetherv1.KeyValueSet{
		Key: fmt.Sprintf("%s/%d", name, n), Value: []byte(strconv.Itoa(n)),
	}}})
	d.mu.Lock()
	d.commits = append(d.commits, cm)
	d.mu.Unlock()
	d.wg.Add(1)
	go func() {
		defer d.wg.Done()
		_, err := c.WaitConfirmed(ctx, cm.seq)
		d.mu.Lock()
		if !d.stopped {
			cm.confirmed, cm.err = time.Now(), err
		}
		d.mu.Unlock()
	}()
}

func readNanos(path string) time.Time {
	b, err := os.ReadFile(path)
	if err != nil {
		return time.Time{}
	}
	n, err := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
	if err != nil {
		return time.Time{}
	}
	return time.Unix(0, n)
}

type latencies []time.Duration

func (l latencies) summary() map[string]any {
	if len(l) == 0 {
		return map[string]any{"n": 0}
	}
	s := slices.Clone(l)
	slices.Sort(s)
	q := func(p float64) float64 { return float64(s[int(p*float64(len(s)-1))].Microseconds()) / 1000 }
	return map[string]any{"n": len(s), "p50_ms": q(0.5), "p99_ms": q(0.99), "max_ms": float64(s[len(s)-1].Microseconds()) / 1000}
}

func (d *driver) report(out string, rep check.Report, reconnects, dialFailures, nClients, rooms int, catchErr error) map[string]any {
	d.mu.Lock()
	defer d.mu.Unlock()
	ws, we := readNanos(filepath.Join(out, "window-start")), readNanos(filepath.Join(out, "window-end"))
	var all, window latencies
	unconfirmed, failed := 0, map[string]int{}
	perSec := map[int64][]time.Duration{}
	var first time.Time
	for _, c := range d.commits {
		if first.IsZero() || c.sent.Before(first) {
			first = c.sent
		}
	}
	for _, c := range d.commits {
		if c.confirmed.IsZero() {
			unconfirmed++
			continue
		}
		if c.err != nil {
			failed[c.err.Error()]++
			continue
		}
		lat := c.confirmed.Sub(c.sent)
		all = append(all, lat)
		if !ws.IsZero() && !c.sent.Before(ws) && (we.IsZero() || c.sent.Before(we)) {
			window = append(window, lat)
		}
		sec := int64(c.sent.Sub(first) / time.Second)
		perSec[sec] = append(perSec[sec], lat)
	}
	var tsv strings.Builder
	tsv.WriteString("second\tcommits\tmax_ms\n")
	secs := make([]int64, 0, len(perSec))
	for s := range perSec {
		secs = append(secs, s)
	}
	slices.Sort(secs)
	for _, s := range secs {
		fmt.Fprintf(&tsv, "%d\t%d\t%.1f\n", s, len(perSec[s]), float64(slices.Max(perSec[s]).Microseconds())/1000)
	}
	_ = os.WriteFile(filepath.Join(out, "latency.tsv"), []byte(tsv.String()), 0o644)
	var vs []string
	for _, v := range rep.Violations {
		vs = append(vs, v.String())
	}
	r := map[string]any{
		"rooms": rooms, "clients": nClients, "commits_sent": len(d.commits),
		"unconfirmed": unconfirmed, "failed": failed, "skipped_backpressure": d.skipped,
		"latency_all": all.summary(), "latency_window": window.summary(),
		"reconnects": reconnects, "dial_failures": dialFailures,
		"checker_stats": rep.Stats, "violations": vs,
		"ok": len(rep.Violations) == 0 && unconfirmed == 0 && len(failed) == 0 && catchErr == nil,
	}
	if !ws.IsZero() {
		r["window"] = map[string]string{"start": ws.Format(time.RFC3339Nano), "end": we.Format(time.RFC3339Nano)}
	}
	if catchErr != nil {
		r["catch_up_error"] = catchErr.Error()
	}
	return r
}

func waitAll(ctx context.Context, cs []*goclient.Client, bound time.Duration, ok func(*goclient.Client) bool) error {
	deadline := time.Now().Add(bound)
	for _, c := range cs {
		for !ok(c) {
			if time.Now().After(deadline) {
				if err := c.Err(); err != nil {
					return fmt.Errorf("%s: not there after %s: %w", c.History().Name, bound, err)
				}
				return fmt.Errorf("%s: not there after %s", c.History().Name, bound)
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	return nil
}

func logf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "%s classes: %s\n", time.Now().Format("15:04:05.000"), fmt.Sprintf(format, args...))
}
