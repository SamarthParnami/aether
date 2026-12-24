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
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"
)

const (
	envDynamoDB    = "AETHER_TEST_DYNAMODB_ENDPOINT"
	envRedis       = "AETHER_TEST_REDIS_ADDR"
	envRequire     = "AETHER_REQUIRE_INTEGRATION"
	envDynamoDBDir = "AETHER_DYNAMODB_LOCAL_DIR"

	// startTimeout bounds one start attempt. DynamoDB Local's JVM takes 12–60s to listen on a
	// loaded machine; a shorter bound turned slow starts into spurious failures.
	startTimeout = 120 * time.Second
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
	addr := startOnFreePort(tb, "dynamodb-local", func(port int) *exec.Cmd {
		return DynamoDBLocalCommand(java, dir, work, port)
	})
	return "http://" + addr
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
func DynamoDBLocalCommand(javaPath, dir, workDir string, port int) *exec.Cmd {
	cmd := exec.Command(javaPath, "-Djava.library.path="+filepath.Join(dir, "DynamoDBLocal_lib"),
		"-jar", filepath.Join(dir, "DynamoDBLocal.jar"),
		"-inMemory", "-sharedDb", "-disableTelemetry", "-port", strconv.Itoa(port))
	cmd.Dir = workDir
	cmd.Env = append(os.Environ(), "DDB_LOCAL_TELEMETRY=0")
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
		return addr
	}
	bin, err := exec.LookPath("redis-server")
	if err != nil {
		unavailable(tb, envRedis+" is not set and redis-server is not on PATH")
	}
	work := tb.TempDir()
	return startOnFreePort(tb, "redis-server", func(port int) *exec.Cmd {
		cmd := exec.Command(bin, "--port", strconv.Itoa(port), "--bind", "127.0.0.1",
			"--save", "", "--appendonly", "no", "--protected-mode", "no")
		cmd.Dir = work
		return cmd
	})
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

// startOnFreePort starts the command build(port) makes and waits until it accepts TCP on port,
// retrying on a fresh port if another process won the race for it. The process is killed (and
// reaped) when the test ends.
func startOnFreePort(tb testing.TB, name string, build func(port int) *exec.Cmd) string {
	tb.Helper()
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
		exited := make(chan error, 1)
		go func() { exited <- cmd.Wait() }()
		stop := func() {
			_ = cmd.Process.Kill()
			<-exited
		}
		if err := waitReady(addr, cmd.Process.Pid, port, exited); err != nil {
			stop()
			lastErr = fmt.Errorf("%w; output: %s", err, out.String())
			continue
		}
		tb.Cleanup(stop)
		return addr
	}
	unavailable(tb, fmt.Sprintf("%s did not come up: %v", name, lastErr))
	return ""
}

// errPortTaken means another process is listening on the port picked for a service we started.
var errPortTaken = errors.New("port taken by another process")

// waitReady waits until process pid accepts connections on addr (port). A connect that succeeds
// while pid is not the listener means someone else took the port between FreePort and our bind:
// that is reported as errPortTaken (the caller retries on a new port), never as ready — or the
// test would talk to a stranger's server.
func waitReady(addr string, pid, port int, exited <-chan error) error {
	deadline := time.Now().Add(startTimeout)
	for time.Now().Before(deadline) {
		select {
		case err := <-exited:
			return fmt.Errorf("exited early: %w", err)
		default:
		}
		if waitTCP(addr, 200*time.Millisecond) == nil {
			ours, err := listensOn(pid, port)
			switch {
			case err != nil:
				return fmt.Errorf("checking who listens on %s: %w", addr, err)
			case !ours:
				return fmt.Errorf("%s: %w", addr, errPortTaken)
			}
			return nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	return fmt.Errorf("not accepting connections on %s after %s", addr, startTimeout)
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
