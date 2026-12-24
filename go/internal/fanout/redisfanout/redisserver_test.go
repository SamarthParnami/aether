package redisfanout

import (
	"context"
	"net"
	"os"
	"os/exec"
	"strconv"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// Tests in this file run against a PRIVATE redis-server process that the test owns, so it can do
// what must never be done to the shared one: SIGKILL it, restart it empty, FLUSHALL it, and shrink
// its pub/sub output buffer until it disconnects us. They need a redis-server binary — from
// AETHER_TEST_REDIS_SERVER or PATH — and skip without one (CI's Redis is a service container the
// job cannot kill; the proxy-based tests in degrade_test.go cover the same faults there).

const envRedisServer = "AETHER_TEST_REDIS_SERVER"

type redisServer struct {
	t    *testing.T
	bin  string
	port int
	dir  string
	cmd  *exec.Cmd
	done chan struct{}
}

func startRedisServer(t *testing.T) *redisServer {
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
	port := l.Addr().(*net.TCPAddr).Port
	_ = l.Close()
	s := &redisServer{t: t, bin: bin, port: port, dir: t.TempDir()}
	s.start()
	t.Cleanup(s.kill)
	return s
}

func (s *redisServer) addr() string { return "127.0.0.1:" + strconv.Itoa(s.port) }

// start runs redis-server with no persistence: a restart comes back EMPTY, like a replaced node.
func (s *redisServer) start() {
	s.t.Helper()
	var lastErr error
	for range 50 { // the port may still be in TIME_WAIT/held for a moment after a kill
		s.cmd = exec.Command(s.bin, "--port", strconv.Itoa(s.port), "--bind", "127.0.0.1",
			"--save", "", "--appendonly", "no", "--dir", s.dir, "--loglevel", "warning")
		if lastErr = s.cmd.Start(); lastErr != nil {
			s.t.Fatalf("start redis-server: %v", lastErr)
		}
		s.done = make(chan struct{})
		go func(cmd *exec.Cmd, done chan struct{}) { _ = cmd.Wait(); close(done) }(s.cmd, s.done)
		if lastErr = s.waitReady(); lastErr == nil {
			return
		}
		s.kill()
		time.Sleep(20 * time.Millisecond)
	}
	s.t.Fatalf("redis-server did not come up on %s: %v", s.addr(), lastErr)
}

func (s *redisServer) waitReady() error {
	rc := redis.NewClient(&redis.Options{Addr: s.addr(), MaxRetries: -1, DialTimeout: 200 * time.Millisecond})
	defer func() { _ = rc.Close() }()
	var err error
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		select {
		case <-s.done:
			return errExited
		default:
		}
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		err = rc.Ping(ctx).Err()
		cancel()
		if err == nil {
			return nil
		}
	}
	return err
}

var errExited = &exec.ExitError{}

// kill SIGKILLs the server: no shutdown, no goodbye to clients — a crash.
func (s *redisServer) kill() {
	if s.cmd == nil || s.cmd.Process == nil {
		return
	}
	_ = s.cmd.Process.Kill()
	<-s.done
	s.cmd = nil
}

func (s *redisServer) admin() *redis.Client { return adminClient(s.t, s.addr()) }

// W10: Redis crashes (SIGKILL) mid-class and comes back EMPTY (no persistence) on the same address.
// Nothing is lost, nothing is applied twice, every reader converges, and both nodes recover without
// a restart. Also the case of a Redis replaced by a fresh node.
func TestRedisServerKilledAndRestartedEmpty(t *testing.T) {
	srv := startRedisServer(t)
	runOutageScenario(t, srv.addr(), srv.addr(), fault{
		name: "sigkill-restart", wakesStop: true, noticed: bothDown,
		down: func(*testing.T, faultEnv) { srv.kill() },
		up:   func(*testing.T, faultEnv) { srv.start() },
	})
}

// W10: Redis wiped. FLUSHALL (sync and async) removes every key — and this design keeps none, so
// delivery carries on untouched: no reconnect, no breaker trip, and cross-node wakes keep flowing.
func TestRedisServerFlushAllIsHarmless(t *testing.T) {
	srv := startRedisServer(t)
	admin := srv.admin()
	runOutageScenario(t, srv.addr(), srv.addr(), fault{
		name: "flushall", wakesStop: false,
		down: func(t *testing.T, _ faultEnv) {
			ctx := context.Background()
			if err := admin.Set(ctx, "someone-elses-key", "v", 0).Err(); err != nil {
				t.Fatal(err)
			}
			if err := admin.FlushAll(ctx).Err(); err != nil {
				t.Fatal(err)
			}
			if err := admin.FlushAllAsync(ctx).Err(); err != nil {
				t.Fatal(err)
			}
			if n, err := admin.DBSize(ctx).Result(); err != nil || n != 0 {
				t.Fatalf("after FLUSHALL DBSIZE = %d, %v", n, err)
			}
		},
		up: func(*testing.T, faultEnv) {},
		check: func(t *testing.T, env faultEnv) {
			for name, c := range map[string]*Client{"A": env.a, "B": env.b} {
				if st := c.Stats(); st.Sessions != 1 || st.BreakerOpens != 0 {
					t.Fatalf("node %s after FLUSHALL: sessions=%d breakerOpens=%d; want 1 and 0 (nothing to recover from)",
						name, st.Sessions, st.BreakerOpens)
				}
			}
		},
	})
}
