package testenv

import (
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strconv"
	"testing"
)

// envRedisServer names a redis-server binary where there is none on PATH: CI takes it out of the Redis
// image (ci.yml).
const envRedisServer = "AETHER_TEST_REDIS_SERVER"

// RedisServer is a redis-server of the test's own, which it may wipe, kill and start again. A shared one
// must not be. Persistence is off, so it comes back empty, as a replaced cache node does.
type RedisServer struct {
	bin, dir string
	port     int
	cmd      *exec.Cmd
	exited   chan error
}

// OwnRedis starts one, or skips/fails the test when there is no redis-server. It dies with the test.
func OwnRedis(tb testing.TB) *RedisServer {
	tb.Helper()
	bin := os.Getenv(envRedisServer)
	if bin == "" {
		var err error
		if bin, err = exec.LookPath("redis-server"); err != nil {
			unavailable(tb, envRedisServer+" is not set and redis-server is not on PATH")
		}
	}
	r := &RedisServer{bin: bin, dir: tb.TempDir()}
	tb.Cleanup(r.Kill)
	for attempt := 1; ; attempt++ {
		r.port = FreePort(tb)
		err := r.start()
		if err == nil {
			return r
		}
		if attempt == 3 || !errors.Is(err, errPortTaken) && !errors.Is(err, errExitedEarly) {
			tb.Fatalf("testenv: %v", err)
		}
	}
}

// Addr is where the server listens, across restarts.
func (r *RedisServer) Addr() string { return net.JoinHostPort("127.0.0.1", strconv.Itoa(r.port)) }

func (r *RedisServer) start() error {
	cmd := redisCommand(r.bin, r.dir, r.port)
	dieWithParent(cmd)
	var out lockedBuffer
	cmd.Stdout, cmd.Stderr = &out, &out
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start redis-server: %w", err)
	}
	r.cmd, r.exited = cmd, reap(cmd)
	if err := waitReady(r.Addr(), cmd.Process.Pid, r.port, r.exited, redisServes); err != nil {
		r.Kill()
		return fmt.Errorf("redis-server: %w; output: %s", err, out.String())
	}
	return nil
}

// Kill SIGKILLs the server, if it runs.
func (r *RedisServer) Kill() {
	if r.cmd == nil {
		return
	}
	_ = r.cmd.Process.Kill()
	<-r.exited
	r.cmd = nil
}

// Restart starts a new, empty server on the same port.
func (r *RedisServer) Restart() error {
	r.Kill()
	return r.start()
}

// FlushAll wipes every key. Subscriptions survive it.
func (r *RedisServer) FlushAll() error { return redisDo(r.Addr(), "FLUSHALL", "+OK") }
