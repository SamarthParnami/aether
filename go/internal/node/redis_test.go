package node

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/testinfra"
)

// AETHER_REDIS_ADDR through the real process (the test binary re-executed as node.Main) against a
// real Redis. Two kinds of server:
//
//   - the shared one at AETHER_TEST_REDIS_ADDR (skipped when unset, failed under
//     AETHER_REQUIRE_INTEGRATION=1): only reads and publishes on channels no other test uses;
//   - a PRIVATE redis-server this test starts on a random port with requirepass, so it can SIGKILL
//     it, restart it and FLUSHALL it. It needs a redis-server binary from AETHER_TEST_REDIS_SERVER
//     or PATH and skips without one, like redisfanout's private-server tests (CI gets the binary
//     with #88); a path set there that does not run fails the test.

const envRedisServer = "AETHER_TEST_REDIS_SERVER"

type redisProc struct {
	t    *testing.T
	bin  string
	port int
	pw   string
	dir  string
	cmd  *exec.Cmd
	done chan struct{}
}

func (r *redisProc) addr() string { return net.JoinHostPort("127.0.0.1", strconv.Itoa(r.port)) }

func startRedis(t *testing.T, pw string) *redisProc {
	t.Helper()
	bin := os.Getenv(envRedisServer)
	if bin == "" {
		var err error
		if bin, err = exec.LookPath("redis-server"); err != nil {
			t.Skipf("no redis-server binary (set %s or put it on PATH): %v", envRedisServer, err)
		}
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	r := &redisProc{t: t, bin: bin, port: l.Addr().(*net.TCPAddr).Port, pw: pw, dir: t.TempDir()}
	_ = l.Close()
	r.start()
	t.Cleanup(r.kill)
	return r
}

// start runs redis-server on r.port and waits until it answers as THIS process (INFO process_id):
// on a restart the port may meanwhile belong to another Redis, which this test must never touch.
func (r *redisProc) start() {
	r.t.Helper()
	r.cmd = exec.Command(r.bin, "--port", strconv.Itoa(r.port), "--bind", "127.0.0.1", "--save", "",
		"--appendonly", "no", "--dir", r.dir, "--requirepass", r.pw)
	r.cmd.Dir = r.dir
	r.cmd.Stdout, r.cmd.Stderr = io.Discard, io.Discard
	if err := r.cmd.Start(); err != nil {
		r.t.Fatalf("%s: %v", r.bin, err)
	}
	r.done = make(chan struct{})
	go func(cmd *exec.Cmd, done chan struct{}) { _ = cmd.Wait(); close(done) }(r.cmd, r.done)
	rdb := r.client()
	defer func() { _ = rdb.Close() }()
	deadline := time.Now().Add(10 * time.Second)
	for {
		info, err := rdb.Info(context.Background(), "server").Result()
		if err == nil {
			if pid := infoField(info, "process_id"); pid != strconv.Itoa(r.cmd.Process.Pid) {
				r.kill()
				r.t.Fatalf("127.0.0.1:%d answers as pid %s, not our redis-server %d", r.port, pid, r.cmd.Process.Pid)
			}
			return
		}
		select {
		case <-r.done:
			r.t.Fatalf("redis-server on :%d exited at start (port taken?): %v", r.port, err)
		default:
		}
		if time.Now().After(deadline) {
			r.kill()
			r.t.Fatalf("redis-server on :%d not answering: %v", r.port, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (r *redisProc) kill() {
	if r.cmd == nil || r.cmd.Process == nil {
		return
	}
	_ = r.cmd.Process.Kill()
	<-r.done
}

func (r *redisProc) client() *redis.Client {
	return redis.NewClient(&redis.Options{Addr: r.addr(), Password: r.pw, DisableIdentity: true, MaxRetries: -1})
}

func infoField(info, key string) string {
	sc := bufio.NewScanner(strings.NewReader(info))
	for sc.Scan() {
		if v, ok := strings.CutPrefix(strings.TrimSpace(sc.Text()), key+":"); ok {
			return v
		}
	}
	return ""
}

// wakeups subscribes to room's durable channel the way the node publishes on it (sharded pub/sub
// on Redis ≥ 7, classic below) and returns the room_seq of every wake-up frame that arrives.
func wakeups(ctx context.Context, t *testing.T, rdb *redis.Client, room string) <-chan uint64 {
	t.Helper()
	info, err := rdb.Info(ctx, "server").Result()
	if err != nil {
		t.Fatalf("INFO: %v", err)
	}
	major, _ := strconv.Atoi(strings.SplitN(infoField(info, "redis_version"), ".", 2)[0])
	channel := "aether:{" + room + "}:ev"
	var ps *redis.PubSub
	if major >= 7 {
		ps = rdb.SSubscribe(ctx, channel)
	} else {
		ps = rdb.Subscribe(ctx, channel)
	}
	if _, err := ps.Receive(ctx); err != nil { // the subscription confirmation
		t.Fatalf("subscribe %s: %v", channel, err)
	}
	t.Cleanup(func() { _ = ps.Close() })
	out := make(chan uint64, 64)
	go func() {
		for m := range ps.Channel() {
			// Frame: version byte 1, 8-byte origin id, then an aether.v1.Event carrying room_seq.
			p := []byte(m.Payload)
			var ev aetherv1.Event
			if len(p) < 9 || p[0] != 1 || proto.Unmarshal(p[9:], &ev) != nil {
				out <- 0 // malformed: the test fails on the 0
				continue
			}
			out <- ev.GetRoomSeq()
		}
	}()
	return out
}

func wantWakeup(t *testing.T, ch <-chan uint64, seq uint64, why string) {
	t.Helper()
	timeout := time.After(10 * time.Second)
	for {
		select {
		case got := <-ch:
			if got == seq {
				return
			}
			if got == 0 || got > seq {
				t.Fatalf("%s: wake-up for room_seq %d, want %d", why, got, seq)
			}
		case <-timeout:
			t.Fatalf("%s: no wake-up for room_seq %d on Redis within 10s", why, seq)
		}
	}
}

// metric returns the value of an unlabelled sample on the node's /metrics, or "" when absent.
func metric(t *testing.T, c *child, name string) string {
	t.Helper()
	resp, err := http.Get("http://" + c.addrs["metrics"] + PathMetrics)
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	for line := range strings.SplitSeq(string(body), "\n") {
		if v, ok := strings.CutPrefix(line, name+" "); ok {
			return v
		}
	}
	return ""
}

func waitMetric(t *testing.T, c *child, name, want string, within time.Duration) {
	t.Helper()
	deadline := time.Now().Add(within)
	for {
		got := metric(t, c, name)
		if got == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s = %q after %v, want %s", name, got, within, want)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// noSecret fails if s appears in anything the node printed, its command line or its environment
// (which holds the password FILE's path, not the password).
func noSecret(t *testing.T, c *child, secret string) {
	t.Helper()
	// Every raw stderr line, not only the JSON records: a plain line from go-redis's own logger or
	// the stdlib log would carry the password just as well.
	for _, line := range c.stderr() {
		if strings.Contains(line, secret) {
			t.Fatalf("the Redis password is on the node's stderr: %s", line)
		}
	}
	if runtime.GOOS != "linux" {
		return
	}
	for _, f := range []string{"cmdline", "environ"} {
		b, err := os.ReadFile(fmt.Sprintf("/proc/%d/%s", c.cmd.Process.Pid, f))
		if err == nil && strings.Contains(string(b), secret) {
			t.Fatalf("the Redis password is in the node's /proc/%s", f)
		}
	}
}

func redisPasswordFile(t *testing.T) (path, pw string) {
	t.Helper()
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	pw = "pw-" + hex.EncodeToString(b)
	path = filepath.Join(t.TempDir(), "redis-password")
	if err := os.WriteFile(path, []byte(pw+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return path, pw
}

// The node publishes every commit's wake-up on Redis, authenticating with the password from its
// file (S4: out of band, never in a URL or a log). Redis then dies mid-class (W-row "Redis
// down"): commits keep being confirmed by direct push, and aether_redis_up says so. Redis comes
// back EMPTY on the same port: the node reconnects by itself and wake-ups flow again. FLUSHALL
// (W-row "Redis wiped") changes nothing: Redis holds nothing that matters.
func TestProcessRedisFanoutSurvivesRedis(t *testing.T) {
	pwFile, pw := redisPasswordFile(t)
	srv := startRedis(t, pw)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	node := spawn(t, map[string]string{"AETHER_REDIS_ADDR": srv.addr(), "AETHER_REDIS_PASSWORD_FILE": pwFile}, "-dev")
	waitMetric(t, node, "aether_redis_up", "1", 10*time.Second)

	admin := srv.client()
	defer func() { _ = admin.Close() }()
	wake := wakeups(ctx, t, admin, "room")

	alice := dialAddr(ctx, t, node.addrs["http"], "alice")
	joinAndConfirm(ctx, t, alice, "room", "nonce", 0)
	commitAndConfirm(ctx, t, alice, "room", 1, "k", "1")
	wantWakeup(t, wake, 1, "Redis up")

	// Redis dies: the commit path never waits on it.
	srv.kill()
	for seq := uint64(2); seq <= 3; seq++ {
		start := time.Now()
		commitAndConfirm(ctx, t, alice, "room", seq, "k", strconv.FormatUint(seq, 10))
		if d := time.Since(start); d > 5*time.Second {
			t.Fatalf("commit %d with Redis down took %v; the commit path must not wait on Redis", seq, d)
		}
	}
	waitMetric(t, node, "aether_redis_up", "0", 10*time.Second)

	// Redis returns empty, same port and password: the node reconnects without help.
	srv.start()
	waitMetric(t, node, "aether_redis_up", "1", 15*time.Second)
	admin2 := srv.client()
	defer func() { _ = admin2.Close() }()
	wake = wakeups(ctx, t, admin2, "room")
	commitAndConfirm(ctx, t, alice, "room", 4, "k", "4")
	wantWakeup(t, wake, 4, "after Redis restarted empty")

	if err := admin2.FlushAll(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	commitAndConfirm(ctx, t, alice, "room", 5, "k", "5")
	wantWakeup(t, wake, 5, "after FLUSHALL")
	if v := metric(t, node, "aether_redis_sessions_total"); v == "" || v == "0" || v == "1" {
		t.Fatalf("aether_redis_sessions_total = %q, want ≥ 2 (the first session and the reconnect)", v)
	}
	noSecret(t, node, pw)
}

// A SIGTERM drain with Redis configured ends in exit 0 whether Redis is up or has died: closing the
// Redis client is one step of the drain, and a dead Redis must not turn a clean drain into exit 1
// or hang it past its budget.
func TestProcessRedisDrainExitsZero(t *testing.T) {
	for _, redisDown := range []bool{false, true} {
		name := "redis up"
		if redisDown {
			name = "redis killed first"
		}
		t.Run(name, func(t *testing.T) {
			pwFile, pw := redisPasswordFile(t)
			srv := startRedis(t, pw)
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()

			node := spawn(t, map[string]string{"AETHER_REDIS_ADDR": srv.addr(), "AETHER_REDIS_PASSWORD_FILE": pwFile}, "-dev")
			waitMetric(t, node, "aether_redis_up", "1", 10*time.Second)
			alice := dialAddr(ctx, t, node.addrs["http"], "alice")
			joinAndConfirm(ctx, t, alice, "room", "nonce", 0)
			commitAndConfirm(ctx, t, alice, "room", 1, "k", "v")
			if redisDown {
				srv.kill()
				waitMetric(t, node, "aether_redis_up", "0", 10*time.Second)
			}

			node.signal(t, syscall.SIGTERM)
			if code := node.wait(t, 20*time.Second); code != 0 {
				t.Fatalf("exit code after SIGTERM with %s = %d, want 0", name, code)
			}
			drained := false
			for _, line := range node.stderr() {
				if strings.Contains(line, "drain complete") {
					drained = true
				}
			}
			if !drained {
				t.Fatalf("no \"drain complete\" line on stderr with %s", name)
			}
			noSecret(t, node, pw)
		})
	}
}

// A wrong password costs only the Redis wake-ups: the node starts, serves and confirms commits by
// direct push, reports aether_redis_up 0, and never prints either password.
func TestProcessRedisWrongPasswordStillServes(t *testing.T) {
	_, pw := redisPasswordFile(t)
	srv := startRedis(t, pw)
	wrongFile, wrong := redisPasswordFile(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	node := spawn(t, map[string]string{"AETHER_REDIS_ADDR": srv.addr(), "AETHER_REDIS_PASSWORD_FILE": wrongFile}, "-dev")
	alice := dialAddr(ctx, t, node.addrs["http"], "alice")
	joinAndConfirm(ctx, t, alice, "room", "nonce", 0)
	commitAndConfirm(ctx, t, alice, "room", 1, "k", "v")
	time.Sleep(time.Second)
	if v := metric(t, node, "aether_redis_up"); v != "0" {
		t.Fatalf("aether_redis_up = %q with a wrong password, want 0", v)
	}
	noSecret(t, node, wrong)
	noSecret(t, node, pw)
}

// Against the shared Redis (CI's service): the wiring publishes each commit's wake-up there.
func TestProcessRedisFanoutPublishes(t *testing.T) {
	addr := testinfra.RedisAddr(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	room := "node-redis-" + hex.EncodeToString(b) // a channel no other test uses

	rdb := redis.NewClient(&redis.Options{Addr: addr, DisableIdentity: true})
	defer func() { _ = rdb.Close() }()
	wake := wakeups(ctx, t, rdb, room)

	node := spawn(t, map[string]string{"AETHER_REDIS_ADDR": addr}, "-dev")
	waitMetric(t, node, "aether_redis_up", "1", 10*time.Second)
	alice := dialAddr(ctx, t, node.addrs["http"], "alice")
	joinAndConfirm(ctx, t, alice, room, "nonce", 0)
	for seq := uint64(1); seq <= 3; seq++ {
		commitAndConfirm(ctx, t, alice, room, seq, "k", "v")
		wantWakeup(t, wake, seq, "shared Redis")
	}
	if v := metric(t, node, "aether_redis_published_total"); v == "" || v == "0" {
		t.Fatalf("aether_redis_published_total = %q after 3 commits", v)
	}
}

// #83 review: neither an error nor a log line may show the Redis password. A mistyped address with
// a password file exits 2 naming AETHER_REDIS_ADDR; a well-formed address where nothing answers
// starts and serves (Redis is an accelerator) and logs its dial failures — never the password.
func TestRedisAddressMistakesNeverShowThePassword(t *testing.T) {
	pwFile, pw := redisPasswordFile(t)
	for _, typo := range []string{"127.0.0.1:63791x", "127.0.0.1:99999", ":6379", "redis.internal"} {
		code, out := runToExit(t, testEnv("redis-typo", map[string]string{
			"AETHER_REDIS_ADDR": typo, "AETHER_REDIS_PASSWORD_FILE": pwFile,
		}), "-dev")
		if code != 2 || !strings.Contains(out, "AETHER_REDIS_ADDR") {
			t.Errorf("AETHER_REDIS_ADDR=%q: exit %d, want 2 naming it:\n%s", typo, code, out)
		}
		if strings.Contains(out, pw) {
			t.Fatalf("AETHER_REDIS_ADDR=%q: the password reached the output:\n%s", typo, out)
		}
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	closed := ln.Addr().String()
	_ = ln.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	node := spawn(t, map[string]string{"AETHER_REDIS_ADDR": closed, "AETHER_REDIS_PASSWORD_FILE": pwFile,
		"AETHER_LOG_LEVEL": "debug"}, "-dev")
	alice := dialAddr(ctx, t, node.addrs["http"], "alice")
	joinAndConfirm(ctx, t, alice, "room", "nonce", 0)
	commitAndConfirm(ctx, t, alice, "room", 1, "k", "v")
	time.Sleep(time.Second) // a few failed dials' worth of logs
	if v := metric(t, node, "aether_redis_up"); v != "0" {
		t.Fatalf("aether_redis_up = %q with nothing at %s, want 0", v, closed)
	}
	noSecret(t, node, pw)
}
