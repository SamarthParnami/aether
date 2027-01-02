// Package testenv finds or starts the real services the chaos harness's own tests need: DynamoDB
// Local and redis-server.
//
// The rule matches go/internal/testinfra: an explicitly configured service wins
// (AETHER_TEST_DYNAMODB_ENDPOINT, AETHER_TEST_REDIS_ADDR — CI's service containers); otherwise the
// service is started locally on a free port, from DynamoDB Local's jar (AETHER_DYNAMODB_LOCAL_DIR,
// default ~/sdk/dynamodb-local, run with the java on PATH) or the redis-server on PATH, and killed
// when the test ends. When neither is possible the test is skipped — unless
// AETHER_REQUIRE_INTEGRATION=1, which turns the skip into a failure so a broken CI service can never
// make a real-services test vacuously green.
//
// Only processes this package started are ever stopped.
package testenv

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

const (
	envDynamoDB    = "AETHER_TEST_DYNAMODB_ENDPOINT"
	envRedis       = "AETHER_TEST_REDIS_ADDR"
	envRequire     = "AETHER_REQUIRE_INTEGRATION"
	envDynamoDBDir = "AETHER_DYNAMODB_LOCAL_DIR"

	// startTimeout bounds one start attempt, to serving. DynamoDB Local's JVM takes 15s to serve
	// on an idle machine and was measured at 104s at a load average of 134 on 8 cores; a shorter
	// bound turned slow starts into spurious failures. Only a lost port race is retried, so this
	// is also the worst case of a start that never comes up.
	startTimeout = 180 * time.Second
)

// Required reports whether real services are mandatory (CI) rather than optional.
func Required() bool { return os.Getenv(envRequire) == "1" }

// DynamoDB returns the endpoint URL of a DynamoDB Local the test may use (configured, or started
// for this test with -inMemory -sharedDb), or skips/fails the test when there is none.
//
// A started instance runs with -sharedDb, so every client sees the same tables whatever
// credentials or region it signs with. A configured one (CI's container) may not: there, use the
// same access key and region for every client of one scenario.
func DynamoDB(tb testing.TB) string {
	tb.Helper()
	if ep := os.Getenv(envDynamoDB); ep != "" {
		u, err := url.Parse(ep)
		if err != nil || u.Host == "" {
			tb.Fatalf("testenv: %s=%q is not a URL with a host", envDynamoDB, ep)
		}
		if err := waitTCP(u.Host, 2*time.Second); err != nil {
			unavailable(tb, fmt.Sprintf("%s=%s is not reachable: %v", envDynamoDB, ep, err))
		}
		if err := retryFor(configuredServeTimeout, func() error { return dynamoServes(u.Host) }); err != nil {
			unavailable(tb, fmt.Sprintf("%s=%s does not serve DynamoDB calls: %v", envDynamoDB, ep, err))
		}
		return ep
	}
	dir := os.Getenv(envDynamoDBDir)
	if dir == "" {
		home, _ := os.UserHomeDir()
		dir = filepath.Join(home, "sdk", "dynamodb-local")
	}
	jar := filepath.Join(dir, "DynamoDBLocal.jar")
	if _, err := os.Stat(jar); err != nil {
		unavailable(tb, fmt.Sprintf("%s is not set and no DynamoDB Local jar at %s", envDynamoDB, jar))
	}
	java, err := exec.LookPath("java")
	if err != nil {
		unavailable(tb, envDynamoDB+" is not set and java is not on PATH")
	}
	work := tb.TempDir()
	addr := startOnFreePort(tb, "dynamodb-local", dynamoServes, func(port int) *exec.Cmd {
		cmd := DynamoDBLocalCommand(java, dir, work, port)
		if err := checkOffline(cmd); err != nil {
			// Never start a DynamoDB Local that could phone home, whatever edited the builder.
			tb.Fatalf("testenv: refusing to start DynamoDB Local: %v", err)
		}
		return cmd
	})
	return "http://" + addr
}

// checkOffline verifies a DynamoDB Local command carries both telemetry guards. It fails closed: the
// environment must be explicit (a nil Env inherits the parent's) and hold exactly one
// DDB_LOCAL_TELEMETRY entry, equal to 0 — os/exec passes the last of duplicate entries, so a later
// =1 would otherwise win.
func checkOffline(cmd *exec.Cmd) error {
	if !slices.Contains(cmd.Args, "-disableTelemetry") {
		return errors.New("command line lacks -disableTelemetry")
	}
	if cmd.Env == nil {
		return errors.New("environment is inherited, not set: DDB_LOCAL_TELEMETRY=0 cannot be guaranteed")
	}
	var guards []string
	for _, kv := range cmd.Env {
		if strings.HasPrefix(kv, "DDB_LOCAL_TELEMETRY=") {
			guards = append(guards, kv)
		}
	}
	if len(guards) != 1 || guards[0] != "DDB_LOCAL_TELEMETRY=0" {
		return fmt.Errorf("environment must set DDB_LOCAL_TELEMETRY=0 exactly once, has %q", guards)
	}
	return nil
}

// DynamoDBLocalCommand is the one way the harness starts DynamoDB Local (java at javaPath, jar in
// dir, listening on 127.0.0.1-reachable port, working directory workDir):
//
//   - -inMemory: nothing survives the process; every scenario starts from empty tables.
//   - -sharedDb: one database whatever access key or region a client signs with, so nodes and the
//     checker cannot silently end up in different databases.
//   - -disableTelemetry plus DDB_LOCAL_TELEMETRY=0: DynamoDB Local otherwise reports usage to
//     AWS, and nothing in this harness may talk to anything outside the machine.
//   - workDir: it writes dynamodb-local-metadata.json into its working directory; a scratch dir
//     keeps that out of the repo and out of the shared SDK directory.
//
// DynamoDB Local has no listen-address flag: it binds every interface (*:port), so while a test
// runs its empty in-memory database is reachable from the local network too. Redis, which can,
// binds 127.0.0.1 only.
func DynamoDBLocalCommand(javaPath, dir, workDir string, port int) *exec.Cmd {
	cmd := exec.Command(javaPath, "-Djava.library.path="+filepath.Join(dir, "DynamoDBLocal_lib"),
		"-jar", filepath.Join(dir, "DynamoDBLocal.jar"),
		"-inMemory", "-sharedDb", "-disableTelemetry", "-port", strconv.Itoa(port))
	cmd.Dir = workDir
	// An inherited DDB_LOCAL_TELEMETRY never overrides the guard: drop it, then set the guard.
	cmd.Env = slices.DeleteFunc(os.Environ(), func(kv string) bool { return strings.HasPrefix(kv, "DDB_LOCAL_TELEMETRY=") })
	cmd.Env = append(cmd.Env, "DDB_LOCAL_TELEMETRY=0")
	return cmd
}

// Redis returns the host:port of a redis-server the test may use (configured, or started for this
// test with persistence off), or skips/fails the test when there is none.
func Redis(tb testing.TB) string {
	tb.Helper()
	if addr := os.Getenv(envRedis); addr != "" {
		if err := waitTCP(addr, 2*time.Second); err != nil {
			unavailable(tb, fmt.Sprintf("%s=%s is not reachable: %v", envRedis, addr, err))
		}
		if err := retryFor(configuredServeTimeout, func() error { return redisServes(addr) }); err != nil {
			unavailable(tb, fmt.Sprintf("%s=%s does not answer PING: %v", envRedis, addr, err))
		}
		return addr
	}
	bin, err := exec.LookPath("redis-server")
	if err != nil {
		unavailable(tb, envRedis+" is not set and redis-server is not on PATH")
	}
	work := tb.TempDir()
	return startOnFreePort(tb, "redis-server", redisServes, func(port int) *exec.Cmd {
		return redisCommand(bin, work, port)
	})
}

func redisCommand(bin, dir string, port int) *exec.Cmd {
	cmd := exec.Command(bin, "--port", strconv.Itoa(port), "--bind", "127.0.0.1",
		"--save", "", "--appendonly", "no", "--protected-mode", "no")
	cmd.Dir = dir
	return cmd
}

// reap waits for a started process. Its channel has the result once and is then closed, so that any number of
// receivers learn of the exit.
func reap(cmd *exec.Cmd) chan error {
	exited := make(chan error, 1)
	go func() {
		exited <- cmd.Wait()
		close(exited)
	}()
	return exited
}

// FreePort returns a TCP port that was free a moment ago on 127.0.0.1. Another process can still
// take it before the caller binds, so callers that start a server on it retry on failure.
func FreePort(tb testing.TB) int {
	tb.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatalf("testenv: free port: %v", err)
	}
	defer func() { _ = ln.Close() }()
	return ln.Addr().(*net.TCPAddr).Port
}

// startOnFreePort starts the command build(port) makes and waits until it accepts TCP on port and
// serves (serves(addr) succeeds), retrying on a fresh port if another process won the race for it. The process is killed (and
// reaped) when the test ends.
func startOnFreePort(tb testing.TB, name string, serves func(addr string) error, build func(port int) *exec.Cmd) string {
	tb.Helper()
	// Only a lost port race is retried (someone else bound the port first, or our process died
	// failing to bind it); a start that times out does not get three more minutes.
	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		port := FreePort(tb)
		addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
		cmd := build(port)
		dieWithParent(cmd)
		var out lockedBuffer
		cmd.Stdout, cmd.Stderr = &out, &out
		if err := cmd.Start(); err != nil {
			unavailable(tb, fmt.Sprintf("start %s: %v", name, err))
		}
		exited := reap(cmd)
		stop := func() {
			_ = cmd.Process.Kill()
			<-exited
		}
		if err := waitReady(addr, cmd.Process.Pid, port, exited, serves); err != nil {
			stop()
			lastErr = fmt.Errorf("%w; output: %s", err, out.String())
			if errors.Is(err, errPortTaken) || errors.Is(err, errExitedEarly) {
				continue
			}
			break
		}
		tb.Cleanup(stop)
		return addr
	}
	unavailable(tb, fmt.Sprintf("%s did not come up: %v", name, lastErr))
	return ""
}

// errPortTaken means another process is listening on the port picked for a service we started.
var errPortTaken = errors.New("port taken by another process")

// errExitedEarly means the started process died before listening (e.g. it lost the bind).
var errExitedEarly = errors.New("exited before listening")

// waitReady waits until process pid accepts connections on addr (port). A connect that succeeds
// while pid is not the listener means someone else took the port between FreePort and our bind:
// that is reported as errPortTaken (the caller retries on a new port), never as ready — or the
// test would talk to a stranger's server.
//
// Then it waits until the service serves: an open port is not a ready service. DynamoDB Local's
// Jetty accepts connections well before the DynamoDB handler answers, and a first call in that
// window hangs or is reset — which, on a loaded machine, failed tests that had just been told the
// service was up.
func waitReady(addr string, pid, port int, exited <-chan error, serves func(addr string) error) error {
	deadline := time.Now().Add(startTimeout)
	listening := false
	var lastErr error
	for time.Now().Before(deadline) {
		select {
		case err := <-exited:
			return fmt.Errorf("%w: %w", errExitedEarly, err)
		default:
		}
		if !listening {
			if waitTCP(addr, 200*time.Millisecond) != nil {
				time.Sleep(50 * time.Millisecond)
				continue
			}
			ours, err := listensOn(pid, port)
			switch {
			case err != nil:
				return fmt.Errorf("checking who listens on %s: %w", addr, err)
			case !ours:
				return fmt.Errorf("%s: %w", addr, errPortTaken)
			}
			listening = true
		}
		if lastErr = serves(addr); lastErr == nil {
			return nil
		}
		time.Sleep(200 * time.Millisecond)
	}
	if listening {
		return fmt.Errorf("listening on %s but not serving after %s: %w", addr, startTimeout, lastErr)
	}
	return fmt.Errorf("not accepting connections on %s after %s", addr, startTimeout)
}

// configuredServeTimeout bounds the wait for a configured (already running) service to serve.
const configuredServeTimeout = 60 * time.Second

// retryFor calls f until it succeeds or d has passed, returning its last error.
func retryFor(d time.Duration, f func() error) error {
	deadline := time.Now().Add(d)
	for {
		err := f()
		if err == nil || time.Now().After(deadline) {
			return err
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// dynamoServes makes one ListTables call to the DynamoDB (Local) at addr and requires a 200.
// DynamoDB Local takes the access key from the credential scope and does not check the
// signature, so a fixed Authorization header is enough; with -sharedDb the key does not matter
// either, and against a configured instance this lists the tables of key "testenv" — a read.
func dynamoServes(addr string) error {
	req, err := http.NewRequest(http.MethodPost, "http://"+addr+"/", strings.NewReader("{}"))
	if err != nil {
		return err
	}
	req.Header.Set("X-Amz-Target", "DynamoDB_20120810.ListTables")
	req.Header.Set("Content-Type", "application/x-amz-json-1.0")
	req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=testenv/20260101/ap-south-1/dynamodb/aws4_request, SignedHeaders=host, Signature=00")
	tr := &http.Transport{Proxy: nil, DisableKeepAlives: true}
	defer tr.CloseIdleConnections()
	resp, err := (&http.Client{Transport: tr, Timeout: 10 * time.Second}).Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("ListTables answered %d: %s", resp.StatusCode, body)
	}
	return nil
}

func redisServes(addr string) error { return redisDo(addr, "PING", "+PONG") }

// redisDo sends one inline command to the redis at addr and requires the reply want.
func redisDo(addr, cmd, want string) error {
	c, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return err
	}
	defer func() { _ = c.Close() }()
	_ = c.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := c.Write([]byte(cmd + "\r\n")); err != nil {
		return err
	}
	line, err := bufio.NewReader(c).ReadString('\n')
	if err != nil {
		return err
	}
	if strings.TrimSpace(line) != want {
		return fmt.Errorf("%s answered %q", cmd, strings.TrimSpace(line))
	}
	return nil
}

func waitTCP(addr string, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	var d net.Dialer
	c, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return err
	}
	return c.Close()
}

func unavailable(tb testing.TB, why string) {
	tb.Helper()
	if Required() {
		tb.Fatalf("testenv: real services required (%s=1) but %s", envRequire, why)
	}
	tb.Skipf("testenv: skipping real-services test: %s", why)
}

// lockedBuffer collects a child's output; the child's writers and a failure report may race.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}
