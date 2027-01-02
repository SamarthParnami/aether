// Package nodeproc runs real aether-node processes for the chaos scenarios: it starts the binary
// on random loopback ports, learns its addresses from the "aether-node serving" log line, and gives
// a scenario the process-level faults — SIGKILL, SIGTERM (drain), SIGSTOP/SIGCONT (a process that
// freezes and wakes up) — and the chaos build's runtime clock skew.
//
// The binary must be built with -tags chaos (for /chaos/clock-skew). [Binary] finds or builds it.
//
// A node never inherits the test's environment beyond PATH, HOME and TMPDIR: no AWS_* or AETHER_*
// variable from the developer's shell can point a scenario at anything but what it configures.
// Every process is killed when the test ends (and, on Linux, when the test binary dies).
package nodeproc

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// Config is how to start one node.
type Config struct {
	// Binary is the aether-node executable (see [Binary]).
	Binary string
	// Name is the node id (AETHER_NODE_ID) and the label of its log lines.
	Name string
	// Env is added to the node's environment, over the defaults below. A value of "" unsets a
	// default.
	//
	// Defaults: every listener on 127.0.0.1:0, AETHER_LOG_FORMAT=json, AETHER_LOG_LEVEL=debug,
	// AETHER_STORE=memory, AETHER_AUTH_MODE=dev with AETHER_ALLOW_DEV_AUTH=1.
	Env map[string]string
	// Args are extra command-line arguments (e.g. "-dev").
	Args []string
	// Dir is the working directory. Default: a fresh t.TempDir().
	Dir string
}

// Node is one running (or exited) aether-node process. Its methods are safe for concurrent use.
type Node struct {
	cfg Config
	tb  testing.TB
	cmd *exec.Cmd

	// HTTP is the client listener (WebSocket /v1/ws, /healthz, /readyz); RPC the owner RPC
	// listener; MetricsAddr and Admin the metrics and admin listeners (empty if disabled).
	HTTP, RPC, MetricsAddr, Admin string

	mu    sync.Mutex
	lines []string // every output line, in order

	exited  chan struct{}
	exitErr error // valid once exited is closed
}

// startTimeout bounds the wait for "aether-node serving". A cold start on a loaded machine takes
// seconds; this is the bound on what must happen, not a wait.
const startTimeout = 60 * time.Second

// Start starts a node and waits until it logs that it is serving. The process is killed when the
// test ends.
func Start(tb testing.TB, cfg Config) (*Node, error) {
	tb.Helper()
	if cfg.Binary == "" {
		return nil, errors.New("nodeproc: Config.Binary is empty")
	}
	if cfg.Name == "" {
		cfg.Name = "n1"
	}
	if cfg.Dir == "" {
		cfg.Dir = tb.TempDir()
	}
	n := &Node{cfg: cfg, tb: tb, exited: make(chan struct{})}
	cmd := exec.Command(cfg.Binary, cfg.Args...)
	cmd.Dir = cfg.Dir
	cmd.Env = environ(cfg)
	dieWithParent(cmd)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	cmd.Stderr = cmd.Stdout // one ordered stream: slog writes to stderr, a panic too
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("nodeproc: start %s: %w", cfg.Binary, err)
	}
	n.cmd = cmd
	serving := make(chan map[string]any, 1)
	go n.read(stdout, serving)
	tb.Cleanup(func() { n.kill() })

	select {
	case rec := <-serving:
		n.HTTP, _ = rec["http"].(string)
		n.RPC, _ = rec["rpc"].(string)
		n.MetricsAddr, _ = rec["metrics"].(string)
		n.Admin, _ = rec["admin"].(string)
		if n.HTTP == "" || n.RPC == "" {
			n.kill()
			return nil, fmt.Errorf("nodeproc: %s: serving line without addresses: %v", cfg.Name, rec)
		}
		return n, nil
	case <-n.exited:
		return nil, fmt.Errorf("nodeproc: %s exited before serving (%w); output:\n%s", cfg.Name, n.exitErr, n.Output())
	case <-time.After(startTimeout):
		n.kill()
		return nil, fmt.Errorf("nodeproc: %s not serving after %s; output:\n%s", cfg.Name, startTimeout, n.Output())
	}
}

// environ builds the node's whole environment: a minimal base plus the defaults plus cfg.Env.
func environ(cfg Config) []string {
	env := map[string]string{
		"AETHER_NODE_ID":        cfg.Name,
		"AETHER_HTTP_ADDR":      "127.0.0.1:0",
		"AETHER_RPC_ADDR":       "127.0.0.1:0",
		"AETHER_METRICS_ADDR":   "127.0.0.1:0",
		"AETHER_ADMIN_ADDR":     "127.0.0.1:0",
		"AETHER_LOG_FORMAT":     "json",
		"AETHER_LOG_LEVEL":      "debug",
		"AETHER_STORE":          "memory",
		"AETHER_AUTH_MODE":      "dev",
		"AETHER_ALLOW_DEV_AUTH": "1",
	}
	for _, k := range []string{"PATH", "HOME", "TMPDIR"} {
		if v, ok := os.LookupEnv(k); ok {
			env[k] = v
		}
	}
	for k, v := range cfg.Env {
		if v == "" {
			delete(env, k)
			continue
		}
		env[k] = v
	}
	out := make([]string, 0, len(env))
	for k, v := range env {
		out = append(out, k+"="+v)
	}
	sort.Strings(out)
	return out
}

func (n *Node) read(r io.Reader, serving chan<- map[string]any) {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64<<10), 4<<20)
	sent := false
	for sc.Scan() {
		line := sc.Text()
		n.mu.Lock()
		n.lines = append(n.lines, line)
		n.mu.Unlock()
		if !sent && strings.Contains(line, `"aether-node serving"`) {
			var rec map[string]any
			if json.Unmarshal([]byte(line), &rec) == nil && rec["msg"] == "aether-node serving" {
				serving <- rec
				sent = true
			}
		}
	}
	_, _ = io.Copy(io.Discard, r)
	n.exitErr = n.cmd.Wait()
	close(n.exited)
}

// Name is the node's id.
func (n *Node) Name() string { return n.cfg.Name }

// Config returns the configuration the node was started with (to restart it the same way).
func (n *Node) Config() Config { return n.cfg }

// Pid is the node's process id.
func (n *Node) Pid() int { return n.cmd.Process.Pid }

// WSURL is the node's client WebSocket URL.
func (n *Node) WSURL() string { return "ws://" + n.HTTP + "/v1/ws" }

// Exited is closed once the process has exited.
func (n *Node) Exited() <-chan struct{} { return n.exited }

// Kill sends SIGKILL (a crash: no drain, no lease release) and waits for the process to exit.
func (n *Node) Kill() {
	n.kill()
}

func (n *Node) kill() {
	_ = n.cmd.Process.Signal(syscall.SIGCONT) // a frozen process cannot die until it runs
	_ = n.cmd.Process.Kill()
	<-n.exited
}

// Term sends SIGTERM (the drain a rolling deploy does) and waits up to within for the exit. It
// returns the exit code: 0 for a clean drain, 1 for a failed or timed-out one.
func (n *Node) Term(within time.Duration) (int, error) {
	if err := n.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		return -1, err
	}
	return n.Wait(within)
}

// Wait waits up to within for the process to exit and returns its exit code.
func (n *Node) Wait(within time.Duration) (int, error) {
	select {
	case <-n.exited:
	case <-time.After(within):
		return -1, fmt.Errorf("nodeproc: %s still running after %s", n.cfg.Name, within)
	}
	var ee *exec.ExitError
	switch {
	case n.exitErr == nil:
		return 0, nil
	case errors.As(n.exitErr, &ee):
		return ee.ExitCode(), nil // -1 when killed by a signal
	default:
		return -1, n.exitErr
	}
}

// Freeze stops the process (SIGSTOP): it keeps its sockets and leases but does nothing — the GC
// pause, VM migration or swap storm a node never notices itself. It returns once the process stands still:
// the kernel stops the threads one by one, a moment after the signal, and until then they go on answering.
func (n *Node) Freeze() error {
	if err := n.cmd.Process.Signal(syscall.SIGSTOP); err != nil {
		return err
	}
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(100 * time.Microsecond) {
		still, err := standsStill(n.Pid())
		if still || err != nil {
			return err
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("nodeproc: %s still runs 10 s after SIGSTOP", n.Name())
		}
	}
}

// Thaw resumes a frozen process (SIGCONT). It wakes up believing no time has passed.
func (n *Node) Thaw() error { return n.cmd.Process.Signal(syscall.SIGCONT) }

// SetClockSkew moves the node's lease and membership clock by d (chaos build only).
func (n *Node) SetClockSkew(d time.Duration) error {
	if n.Admin == "" {
		return errors.New("nodeproc: admin listener disabled")
	}
	req, _ := http.NewRequest(http.MethodPut, "http://"+n.Admin+"/chaos/clock-skew?d="+d.String(), nil)
	resp, err := httpClient.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("nodeproc: clock skew %s: %d %s (is the binary built with -tags chaos?)", d, resp.StatusCode, body)
	}
	return nil
}

var httpClient = &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{Proxy: nil}}

// ID is the node's full process id as the lease table and membership know it ("<name>-<8 hex>",
// new at every start), read from the admin listener's GET /node.
func (n *Node) ID() (string, error) {
	if n.Admin == "" {
		return "", errors.New("nodeproc: admin listener disabled")
	}
	resp, err := httpClient.Get("http://" + n.Admin + "/node")
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()
	var info struct {
		NodeID string `json:"node_id"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(&info); err != nil {
		return "", fmt.Errorf("nodeproc: GET /node: %w", err)
	}
	if info.NodeID == "" {
		return "", errors.New("nodeproc: GET /node has no node_id")
	}
	return info.NodeID, nil
}

// Ready reports whether /readyz answers 200.
func (n *Node) Ready() bool {
	resp, err := httpClient.Get("http://" + n.HTTP + "/readyz")
	if err != nil {
		return false
	}
	_ = resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

// Metrics scrapes the node's metrics listener into "name{labels}" → value.
func (n *Node) Metrics() (map[string]float64, error) {
	if n.MetricsAddr == "" {
		return nil, errors.New("nodeproc: metrics listener disabled")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+n.MetricsAddr+"/metrics", nil)
	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	return ParseMetrics(resp.Body)
}

// ParseMetrics reads the Prometheus text format: one "name{labels} value" sample per line.
func ParseMetrics(r io.Reader) (map[string]float64, error) {
	out := map[string]float64{}
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64<<10), 1<<20)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || line[0] == '#' {
			continue
		}
		// "name value [ts]" or "name{labels} value [ts]"; a label value may hold spaces.
		key, rest := line, ""
		if j := strings.IndexByte(line, '}'); j > 0 {
			key, rest = line[:j+1], line[j+1:]
		} else if j := strings.IndexByte(line, ' '); j > 0 {
			key, rest = line[:j], line[j:]
		}
		f := strings.Fields(rest)
		if len(f) == 0 {
			return nil, fmt.Errorf("nodeproc: metrics line %q has no value", line)
		}
		v, err := strconv.ParseFloat(f[0], 64)
		if err != nil {
			return nil, fmt.Errorf("nodeproc: metrics line %q: %w", line, err)
		}
		out[key] = v
	}
	return out, sc.Err()
}

// Output is everything the node has printed so far.
func (n *Node) Output() string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return strings.Join(n.lines, "\n")
}

// crashMarkers are output that means the process failed in a way a scenario must never pass with.
var crashMarkers = []string{"panic:", "fatal error:", "WARNING: DATA RACE", "concurrent map"}

// Crashes returns the output lines that show a panic, a Go runtime fatal error or a data race
// (when the binary is built with -race).
func (n *Node) Crashes() []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	var out []string
	for _, l := range n.lines {
		for _, m := range crashMarkers {
			if strings.Contains(l, m) {
				out = append(out, l)
				break
			}
		}
	}
	return out
}

// Restart starts a new process with the node's configuration (new ports: point proxies at it).
// The old process must have exited.
func (n *Node) Restart() (*Node, error) {
	select {
	case <-n.exited:
	default:
		return nil, fmt.Errorf("nodeproc: %s is still running", n.cfg.Name)
	}
	return Start(n.tb, n.cfg)
}

// Binary returns the path of an aether-node built with -tags chaos: $AETHER_NODE_BIN if set, else
// one built once per test binary from the repository's go/cmd/aether-node. When neither is
// possible the test is skipped — or fails, when AETHER_REQUIRE_NODE=1.
func Binary(tb testing.TB) string {
	tb.Helper()
	if p := os.Getenv("AETHER_NODE_BIN"); p != "" {
		if _, err := os.Stat(p); err != nil {
			tb.Fatalf("nodeproc: AETHER_NODE_BIN=%s: %v", p, err)
		}
		return p
	}
	buildOnce.Do(build)
	if buildErr != nil {
		if os.Getenv("AETHER_REQUIRE_NODE") == "1" {
			tb.Fatalf("nodeproc: aether-node required (AETHER_REQUIRE_NODE=1) but: %v", buildErr)
		}
		tb.Skipf("nodeproc: no aether-node to run: %v", buildErr)
	}
	return builtPath
}

// RemoveBuilt deletes the binary [Binary] built, if it built one. Call it from TestMain after
// m.Run in every package that uses Binary.
func RemoveBuilt() {
	if builtPath != "" {
		_ = os.RemoveAll(filepath.Dir(builtPath))
	}
}

var (
	buildOnce sync.Once
	builtPath string
	buildErr  error
)

func build() {
	src, err := repoGoDir()
	if err != nil {
		buildErr = err
		return
	}
	if _, err := os.Stat(filepath.Join(src, "cmd", "aether-node", "main.go")); err != nil {
		buildErr = fmt.Errorf("no go/cmd/aether-node in this checkout (set AETHER_NODE_BIN): %w", err)
		return
	}
	dir, err := os.MkdirTemp("", "aether-node-chaos-")
	if err != nil {
		buildErr = err
		return
	}
	out := filepath.Join(dir, "aether-node-chaos")
	args := []string{"build", "-tags", "chaos", "-o", out, "./cmd/aether-node"}
	if os.Getenv("AETHER_CHAOS_NODE_RACE") == "1" { // the checker finds a report in the node's output
		args = slices.Insert(args, 1, "-race")
	}
	cmd := exec.Command("go", args...)
	cmd.Dir = src
	if b, err := cmd.CombinedOutput(); err != nil {
		buildErr = fmt.Errorf("go build -tags chaos ./cmd/aether-node: %w\n%s", err, b)
		return
	}
	builtPath = out
}

// repoGoDir finds the repository's go/ directory from the working directory (a package directory
// under test/chaos).
func repoGoDir() (string, error) {
	wd, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for d := wd; ; d = filepath.Dir(d) {
		if _, err := os.Stat(filepath.Join(d, "go", "go.mod")); err == nil {
			return filepath.Join(d, "go"), nil
		}
		if filepath.Dir(d) == d {
			return "", errors.New("no go/go.mod above the working directory")
		}
	}
}
