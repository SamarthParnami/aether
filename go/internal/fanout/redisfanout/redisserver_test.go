package redisfanout

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
)

// Tests in this file run against a PRIVATE redis-server process that the test owns, so it can do
// what must never be done to the shared one: SIGKILL it, restart it empty, SIGSTOP it, FLUSHALL it.
// They need a redis-server binary, from AETHER_TEST_REDIS_SERVER or PATH, and skip without one.
// CI supplies it through AETHER_TEST_REDIS_SERVER, copied from the Redis service image (#88); a
// path set there that does not run fails the test, and CI's verbose test step fails on any SKIP,
// so in CI these tests cannot quietly not run. (They do not fail on AETHER_REQUIRE_INTEGRATION
// alone: that is also set in CI before #88, which has no binary to give them.)
//
// Every (re)start checks that the server answering on the port is the process this test started
// (INFO's process_id): the port is picked free and then handed to redis-server, and on a restart
// it may meanwhile have gone to another Redis — which these tests must never FLUSHALL or freeze.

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
		if errors.Is(lastErr, errForeign) {
			s.kill()
			s.t.Fatalf("redis-server on %s: %v", s.addr(), lastErr)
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
		var info string
		info, err = rc.Info(ctx, "server").Result()
		cancel()
		if err == nil {
			return s.isOurs(info)
		}
	}
	return err
}

// isOurs checks that the server that answered is the process this test started.
func (s *redisServer) isOurs(info string) error {
	want := strconv.Itoa(s.cmd.Process.Pid)
	for _, line := range strings.Split(info, "\n") {
		if v, ok := strings.CutPrefix(strings.TrimSpace(line), "process_id:"); ok {
			if v == want {
				return nil
			}
			return fmt.Errorf("%w: process_id %s, ours is %s", errForeign, v, want)
		}
	}
	return fmt.Errorf("%w: INFO has no process_id", errForeign)
}

var (
	errExited  = errors.New("redis-server exited")
	errForeign = errors.New("the port is held by a Redis this test did not start")
)

// stop freezes the server (SIGSTOP): sockets stay open and nothing answers — a hung Redis, or a
// GC/failover pause. cont resumes it.
func (s *redisServer) stop() {
	s.t.Helper()
	if err := s.cmd.Process.Signal(syscall.SIGSTOP); err != nil {
		s.t.Fatal(err)
	}
}

func (s *redisServer) cont() {
	s.t.Helper()
	if err := s.cmd.Process.Signal(syscall.SIGCONT); err != nil {
		s.t.Fatal(err)
	}
}

// kill SIGKILLs the server: no shutdown, no goodbye to clients — a crash.
func (s *redisServer) kill() {
	if s.cmd == nil || s.cmd.Process == nil {
		return
	}
	_ = s.cmd.Process.Signal(syscall.SIGCONT) // a stopped process cannot be reaped until resumed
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
//
// The check compares each node's counters with their values just before the FLUSHALL, so it
// counts only what happened from the wipe on, and the nodes get Redis timeouts far above anything
// a starved runner produces (longTimeouts): at a load average of 113–148 the 2 s test timeouts
// reconnected a node or tripped its breaker in 2 of 4 runs with no fault at all. A FLUSHALL that
// dropped a connection or failed a publish still shows up as a new session or a breaker open.
func TestRedisServerFlushAllIsHarmless(t *testing.T) {
	srv := startRedisServer(t)
	admin := srv.admin()
	var before map[string]Stats
	runOutageScenario(t, srv.addr(), srv.addr(), fault{
		name: "flushall", wakesStop: false,
		optsA: longTimeouts(), optsB: longTimeouts(),
		down: func(t *testing.T, env faultEnv) {
			before = map[string]Stats{"A": env.a.Stats(), "B": env.b.Stats()}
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
				st, was := c.Stats(), before[name]
				if was.Sessions == 0 {
					t.Fatalf("node %s had no session before FLUSHALL (%+v): the wipe hit nothing", name, was)
				}
				if st.Sessions != was.Sessions || st.BreakerOpens != was.BreakerOpens {
					t.Fatalf("node %s across FLUSHALL: sessions %d→%d, breakerOpens %d→%d; want both unchanged (nothing to recover from)",
						name, was.Sessions, st.Sessions, was.BreakerOpens, st.BreakerOpens)
				}
			}
		},
	})
}

// The #73 review's repro on a real process: Redis freezes (SIGSTOP) while the owner has a commit in
// flight, a cursor storm overflows the publish queue, and a second commit follows. Before the tiers
// had their own queues the storm took every slot and the commit was dropped (3 of 3 runs); now
// only ephemerals drop and the commit reaches the other node once Redis resumes.
func TestRedisServerFrozenDuringEphemeralFlood(t *testing.T) {
	srv := startRedisServer(t)
	a := newTestClient(t, srv.addr(), longTimeouts()...)
	b := newTestClient(t, srv.addr(), longTimeouts()...)
	room := uniqueRoom(t)
	var atB recorder[uint64]
	defer b.Events().Subscribe(room, func(e *aetherv1.Event) { atB.add(e.GetRoomSeq()) }).Cancel()
	defer b.Ephemerals().Subscribe(room, func(*aetherv1.Ephemeral) {}).Cancel()
	waitHealthy(t, a)
	waitSubscribed(t, b)
	a.Events().Publish(room, ev(room, 1))
	eventually(t, "B to get event 1 and A its reply", func() bool { return atB.len() == 1 && a.Stats().Published == 1 })

	srv.stop()
	a.Events().Publish(room, ev(room, 2))
	eventually(t, "A's publisher to be held in a pipeline on the frozen Redis", func() bool {
		return len(a.evq.pubQ) == 0
	})
	for j := range 5000 {
		a.Ephemerals().Publish(room, eph(room, fmt.Sprint(j)))
	}
	a.Events().Publish(room, ev(room, 3))
	st := a.Stats()
	if st.PublishDropped-st.EventPublishDropped == 0 || st.EventPublishDropped != 0 {
		t.Fatalf("stats %+v: want the flood to overflow and drop ephemerals only", st)
	}
	srv.cont()
	eventually(t, "B to get event 3", func() bool { return slices.Contains(atB.snapshot(), 3) })
}
