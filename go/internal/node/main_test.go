package node

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"
)

// execEnv makes the test binary act as aether-node: TestMain sees it and runs Main instead of the
// tests. That exercises the real process boundary — real signals, real exit codes — without a
// separate `go build` step.
const execEnv = "AETHER_NODE_TEST_EXEC"

func TestMain(m *testing.M) {
	// No test may reach AWS. Every DynamoDB test names a loopback AETHER_DYNAMODB_ENDPOINT; on top of
	// that, this process and every node it spawns find no shared AWS config or credentials and never
	// ask the instance metadata service, so a test that forgot the endpoint fails instead of signing
	// a request to a real account with a developer's profile. And should credentials appear anyway,
	// every SDK client without an explicit endpoint dials a closed loopback port, not AWS (the
	// node's own AETHER_DYNAMODB_ENDPOINT override is applied last, so it still wins).
	for k, v := range map[string]string{
		"AWS_ENDPOINT_URL":                       "http://127.0.0.1:1",
		"AWS_ENDPOINT_URL_DYNAMODB":              "http://127.0.0.1:1",
		"AWS_IGNORE_CONFIGURED_ENDPOINT_URLS":    "",
		"AWS_CONFIG_FILE":                        os.DevNull,
		"AWS_SHARED_CREDENTIALS_FILE":            os.DevNull,
		"AWS_EC2_METADATA_DISABLED":              "true",
		"AWS_PROFILE":                            "",
		"AWS_ACCESS_KEY_ID":                      "",
		"AWS_SECRET_ACCESS_KEY":                  "",
		"AWS_SESSION_TOKEN":                      "",
		"AWS_WEB_IDENTITY_TOKEN_FILE":            "",
		"AWS_CONTAINER_CREDENTIALS_FULL_URI":     "",
		"AWS_CONTAINER_CREDENTIALS_RELATIVE_URI": "",
	} {
		if v == "" {
			_ = os.Unsetenv(k)
		} else {
			_ = os.Setenv(k, v)
		}
	}
	if os.Getenv(execEnv) == "1" {
		os.Exit(Main(os.Args[1:], os.LookupEnv, os.Stdout, os.Stderr))
	}
	os.Exit(m.Run())
}

// startWait bounds how long spawn waits for "aether-node serving": well past the startup probe's own
// bound (probeTimeout), which a cold or loaded DynamoDB Local is allowed to use up by design.
const startWait = probeTimeout + 20*time.Second

type child struct {
	cmd    *exec.Cmd
	addrs  map[string]string // from the "aether-node serving" log line
	logs   chan map[string]any
	exited chan error
}

// spawn starts the test binary as a dev-mode aether-node on random ports and waits until it serves.
func spawn(t *testing.T, extra map[string]string, args ...string) *child {
	t.Helper()
	cmd := exec.Command(os.Args[0], args...)
	env := append(os.Environ(), execEnv+"=1", "AETHER_LOG_FORMAT=json")
	for k, v := range testEnv("exec-node", extra) {
		env = append(env, k+"="+v)
	}
	cmd.Env = env
	stderr, err := cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	c := &child{cmd: cmd, logs: make(chan map[string]any, 256), exited: make(chan error, 1)}
	t.Cleanup(func() { _ = cmd.Process.Kill(); <-c.exited })

	ready := make(chan map[string]any, 1)
	go func() {
		sc := bufio.NewScanner(stderr)
		for sc.Scan() {
			var rec map[string]any
			if json.Unmarshal(sc.Bytes(), &rec) != nil {
				continue // the gateway's stdlib-log warning predates the JSON handler
			}
			if rec["msg"] == "aether-node serving" {
				ready <- rec
			}
			select {
			case c.logs <- rec:
			default:
			}
		}
		c.exited <- cmd.Wait()
	}()
	select {
	case rec := <-ready:
		c.addrs = map[string]string{}
		for _, k := range []string{"http", "rpc", "admin", "metrics", "tokens"} {
			c.addrs[k], _ = rec[k].(string)
		}
	case err := <-c.exited:
		c.exited <- err
		t.Fatalf("aether-node exited before serving: %v", err)
	case <-time.After(startWait):
		t.Fatalf("aether-node did not report serving within %v", startWait)
	}
	return c
}

func (c *child) signal(t *testing.T, sig os.Signal) {
	t.Helper()
	if err := c.cmd.Process.Signal(sig); err != nil {
		t.Fatal(err)
	}
}

// wait returns the exit code, failing the test if the process outlives d.
func (c *child) wait(t *testing.T, d time.Duration) int {
	t.Helper()
	select {
	case err := <-c.exited:
		c.exited <- err // for Cleanup
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			return ee.ExitCode()
		}
		if err != nil {
			t.Fatalf("wait: %v", err)
		}
		return 0
	case <-time.After(d):
		t.Fatalf("aether-node still running %v after the signal", d)
		return -1
	}
}

// Every log line of the process carries node_id — also the ones from code that logs through the std
// log package, like the gateway's DEV client_id secret warning, which Start triggers. (Main used to
// make its logger the process default before Start had attached node_id; #74 review S3.)
func TestProcessLogLinesCarryTheNodeID(t *testing.T) {
	c := spawn(t, nil, "-dev")
	deadline := time.After(10 * time.Second)
	sawGateway := false
	for !sawGateway {
		select {
		case rec := <-c.logs:
			id, _ := rec["node_id"].(string)
			if !strings.HasPrefix(id, "exec-node-") {
				t.Fatalf("log line without this process's node_id (got %q): %v", rec["node_id"], rec)
			}
			msg, _ := rec["msg"].(string)
			sawGateway = strings.HasPrefix(msg, "gateway: WARNING using the DEV client_id secret")
		case <-deadline:
			t.Fatal("no gateway DEV-secret warning among the JSON log lines within 10s")
		}
	}
}

// The real binary, a real client, a real SIGTERM: serve a commit, drain, exit 0.
func TestProcessServesAndDrainsOnSIGTERM(t *testing.T) {
	c := spawn(t, nil, "-dev")
	if got := httpStatus(t, "http://"+c.addrs["http"]+PathReadyz); got != 200 {
		t.Fatalf("/readyz = %d", got)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ws := dialAddr(ctx, t, c.addrs["http"], "alice")
	ws.join(ctx, "room", "nonce", 0)
	ws.mustRecv(ctx)
	ws.commit(ctx, "room", 1, "k", "v")
	if ev := ws.mustRecv(ctx).GetEvent(); ev.GetRoomSeq() != 1 {
		t.Fatalf("echo = %v", ev)
	}

	c.signal(t, syscall.SIGTERM)
	if code := c.wait(t, 10*time.Second); code != 0 {
		t.Fatalf("exit code after SIGTERM = %d, want 0", code)
	}
	for { // buffered frames may still arrive; the socket itself must end
		if _, err := ws.recv(ctx); err != nil {
			if ctx.Err() != nil {
				t.Fatal("client socket survived the process")
			}
			break
		}
	}
	sawComplete := false
	for len(c.logs) > 0 {
		if rec := <-c.logs; rec["msg"] == "drain complete" {
			sawComplete = true
		}
	}
	if !sawComplete {
		t.Fatal(`no "drain complete" log line`)
	}
}

// A second signal while draining exits at once, non-zero.
func TestProcessSecondSignalExitsNonZero(t *testing.T) {
	c := spawn(t, map[string]string{"AETHER_VIEW_REFRESH": "1h", "AETHER_DRAIN_TIMEOUT": "4h"}, "-dev")
	c.signal(t, syscall.SIGTERM)
	time.Sleep(200 * time.Millisecond)
	c.signal(t, syscall.SIGINT)
	if code := c.wait(t, 5*time.Second); code != 1 {
		t.Fatalf("exit code after a second signal = %d, want 1", code)
	}
}

// A configuration error exits 2 before binding anything, naming every bad variable.
func TestProcessRejectsBadConfig(t *testing.T) {
	cmd := exec.Command(os.Args[0])
	cmd.Env = append(os.Environ(), execEnv+"=1", "AETHER_LEASE_TTL=forever", "AETHER_AUTH_MODE=dev")
	out, err := cmd.CombinedOutput()
	var ee *exec.ExitError
	if !errors.As(err, &ee) || ee.ExitCode() != 2 {
		t.Fatalf("exit = %v, want code 2; output:\n%s", err, out)
	}
	for _, want := range []string{"AETHER_LEASE_TTL", "AETHER_ALLOW_DEV_AUTH"} {
		if !strings.Contains(string(out), want) {
			t.Errorf("output does not name %s:\n%s", want, out)
		}
	}
}
