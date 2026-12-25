package testenv

import (
	"bufio"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// Each service must come up and answer its own protocol, not merely accept TCP.

func TestRedisAnswersPing(t *testing.T) {
	addr := Redis(t)
	c, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	_ = c.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := c.Write([]byte("PING\r\n")); err != nil {
		t.Fatal(err)
	}
	line, err := bufio.NewReader(c).ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(line) != "+PONG" {
		t.Fatalf("redis replied %q, want +PONG", line)
	}
}

func TestDynamoDBAnswersHTTP(t *testing.T) {
	ep := DynamoDB(t)
	// An unsigned GET is refused by DynamoDB (Local) with a 400, which still proves it is the
	// DynamoDB HTTP front end listening there.
	resp, err := (&http.Client{Timeout: 30 * time.Second}).Get(ep) // a bound on what must happen
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("GET %s = %d, want 400 from DynamoDB Local", ep, resp.StatusCode)
	}
}

func TestFreePortIsBindable(t *testing.T) {
	p := FreePort(t)
	ln, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(p)))
	if err != nil {
		t.Fatalf("port %d not bindable: %v", p, err)
	}
	_ = ln.Close()
}

// DynamoDB Local must never report telemetry to AWS (nothing in the harness leaves the machine),
// and must not drop its metadata file into the repo or the shared SDK directory.
func TestDynamoDBLocalCommandIsOffline(t *testing.T) {
	cmd := DynamoDBLocalCommand("/usr/bin/java", "/opt/ddb", "/tmp/work", 8123)
	args := strings.Join(cmd.Args, " ")
	for _, want := range []string{"-disableTelemetry", "-inMemory", "-sharedDb", "-port 8123", "-jar /opt/ddb/DynamoDBLocal.jar"} {
		if !strings.Contains(args, want) {
			t.Errorf("command %q lacks %q", args, want)
		}
	}
	if !slices.Contains(cmd.Env, "DDB_LOCAL_TELEMETRY=0") {
		t.Error("command env lacks DDB_LOCAL_TELEMETRY=0")
	}
	if cmd.Dir != "/tmp/work" {
		t.Errorf("working dir = %q, want the scratch dir", cmd.Dir)
	}
}

// The bug this pins: a JVM takes tens of seconds to bind the port FreePort picked, and on a shared
// machine another process can take that port meanwhile. A bare TCP connect then "succeeds", and
// the test would run against a stranger's server. waitReady must say the port was taken instead.
func TestWaitReadyRefusesAPortAnotherProcessHolds(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("ownership of a listening socket is checked through /proc")
	}
	stranger, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer stranger.Close()
	port := stranger.Addr().(*net.TCPAddr).Port

	ours := exec.Command("sleep", "30") // started, alive, but never listening
	if err := ours.Start(); err != nil {
		t.Skip("no sleep binary:", err)
	}
	exited := make(chan error, 1)
	go func() { exited <- ours.Wait() }()
	defer func() { _ = ours.Process.Kill(); <-exited }()

	err = waitReady(stranger.Addr().String(), ours.Process.Pid, port, exited, func(string) error { return nil })
	if !errors.Is(err, errPortTaken) {
		t.Fatalf("waitReady = %v, want errPortTaken", err)
	}
	// …while the stranger itself is recognized as the listener.
	if ok, err := listensOn(os.Getpid(), port); err != nil || !ok {
		t.Fatalf("listensOn(self) = %v, %v; want true", ok, err)
	}
}

// A listening port is not a ready service: waitReady keeps asking until the service serves.
func TestWaitReadyWaitsUntilTheServiceServes(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("ownership of a listening socket is checked through /proc")
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0") // this process is the listener
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			_ = c.Close()
		}
	}()
	calls := 0
	serves := func(addr string) error {
		if addr != ln.Addr().String() {
			t.Errorf("probed %s, want %s", addr, ln.Addr())
		}
		if calls++; calls < 3 {
			return errors.New("not yet")
		}
		return nil
	}
	if err := waitReady(ln.Addr().String(), os.Getpid(), ln.Addr().(*net.TCPAddr).Port, make(chan error), serves); err != nil {
		t.Fatalf("waitReady = %v", err)
	}
	if calls != 3 {
		t.Fatalf("waitReady returned after %d probes, want it to wait for the first success (3)", calls)
	}
}

// The serving probes accept only the real answer: a 200 to ListTables from DynamoDB, +PONG from
// redis. Anything else (an HTTP error, a redis error, a wrong protocol) keeps waitReady waiting.
func TestServingProbesAcceptOnlyTheRealAnswer(t *testing.T) {
	status := http.StatusBadRequest
	ddb := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.Header.Get("X-Amz-Target") != "DynamoDB_20120810.ListTables" ||
			!strings.Contains(r.Header.Get("Authorization"), "Credential=") {
			w.WriteHeader(http.StatusTeapot)
			return
		}
		w.WriteHeader(status)
		_, _ = w.Write([]byte(`{"TableNames":[]}`))
	}))
	defer ddb.Close()
	host := strings.TrimPrefix(ddb.URL, "http://")
	if err := dynamoServes(host); err == nil {
		t.Fatal("dynamoServes accepted a 400")
	}
	status = http.StatusOK
	if err := dynamoServes(host); err != nil {
		t.Fatalf("dynamoServes refused a 200 to ListTables: %v", err)
	}

	answer := "-ERR loading\r\n"
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	answers := make(chan string, 1)
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			line, _ := bufio.NewReader(c).ReadString('\n')
			if line == "PING\r\n" {
				_, _ = c.Write([]byte(<-answers))
			}
			_ = c.Close()
		}
	}()
	answers <- answer
	if err := redisServes(ln.Addr().String()); err == nil {
		t.Fatal("redisServes accepted -ERR")
	}
	answers <- "+PONG\r\n"
	if err := redisServes(ln.Addr().String()); err != nil {
		t.Fatalf("redisServes refused +PONG: %v", err)
	}
}

// writeFake installs an executable called name in dir that records how it was started (argv, one
// per line; its environment; its working directory; its pid) under rec/<name>.*, then listens on
// the port its arguments name (-port N or --port N) and answers every connection with reply, so
// testenv's readiness checks pass. It execs python3 for the listener, so the listener keeps the
// recorded pid.
func writeFake(t *testing.T, dir, rec, name, reply string) {
	t.Helper()
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Fatal("python3 is needed to fake a service listener:", err)
	}
	base := filepath.Join(rec, name)
	script := `#!/bin/sh
printf '%s\n' "$@" > '` + base + `.argv'
env > '` + base + `.env'
pwd > '` + base + `.cwd'
echo $$ > '` + base + `.pid'
port=
prev=
for a in "$@"; do
  case "$prev" in -port|--port) port=$a ;; esac
  prev=$a
done
exec '` + python + `' -c 'import socket, sys
s = socket.socket()
s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
s.bind(("127.0.0.1", int(sys.argv[1])))
s.listen()
reply = sys.argv[2].encode()
while True:
    c, _ = s.accept()
    try:
        c.settimeout(5)
        if c.recv(65536):
            c.sendall(reply)
            c.shutdown(socket.SHUT_WR)
            while c.recv(65536):
                pass
    except OSError:
        pass
    c.close()' "$port" '` + reply + `'
`
	if err := os.WriteFile(filepath.Join(dir, name), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
}

func readRecord(t *testing.T, rec, name, kind string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(rec, name+"."+kind))
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimSpace(string(b))
}

// What DynamoDB(t) and Redis(t) actually start, observed from the started process itself — not
// from the builder's return value — and that the test's cleanup kills it.
//
// HARD RULE: any test or mutation of the DynamoDB Local telemetry guards runs a FAKE java (as
// here), never the real JVM. The real DynamoDB Local may only ever start with BOTH
// -disableTelemetry and DDB_LOCAL_TELEMETRY=0 (checkOffline enforces that at every start).
func TestStartedServicesAreOfflineLoopbackAndDieWithTheTest(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("the fake services are POSIX shell scripts")
	}
	fakes, rec, jarDir := t.TempDir(), t.TempDir(), t.TempDir()
	ddbReply := "HTTP/1.1 200 OK\r\nContent-Type: application/x-amz-json-1.0\r\nContent-Length: 17\r\nConnection: close\r\n\r\n{\"TableNames\":[]}"
	writeFake(t, fakes, rec, "java", ddbReply)
	writeFake(t, fakes, rec, "redis-server", "+PONG\r\n")
	if err := os.WriteFile(filepath.Join(jarDir, "DynamoDBLocal.jar"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", fakes+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv(envDynamoDB, "") // force a local start even where CI configures a service
	t.Setenv(envRedis, "")
	t.Setenv(envDynamoDBDir, jarDir)
	here, _ := os.Getwd()

	var pids []int
	t.Run("start", func(t *testing.T) {
		ep := DynamoDB(t)
		port := ep[strings.LastIndexByte(ep, ':')+1:]
		argv := strings.Split(readRecord(t, rec, "java", "argv"), "\n")
		for _, want := range []string{"-disableTelemetry", "-inMemory", "-sharedDb", "-jar", filepath.Join(jarDir, "DynamoDBLocal.jar")} {
			if !slices.Contains(argv, want) {
				t.Errorf("java argv %q lacks %q", argv, want)
			}
		}
		if i := slices.Index(argv, "-port"); i < 0 || i+1 >= len(argv) || argv[i+1] != port {
			t.Errorf("java argv %q does not listen on the returned endpoint's port %s", argv, port)
		}
		if env := strings.Split(readRecord(t, rec, "java", "env"), "\n"); !slices.Contains(env, "DDB_LOCAL_TELEMETRY=0") {
			t.Error("java started without DDB_LOCAL_TELEMETRY=0")
		}
		if cwd := readRecord(t, rec, "java", "cwd"); cwd == jarDir || cwd == here {
			t.Errorf("java ran in %s: it must run in a scratch dir (it writes dynamodb-local-metadata.json there)", cwd)
		}

		addr := Redis(t)
		rargv := strings.Join(strings.Split(readRecord(t, rec, "redis-server", "argv"), "\n"), " ")
		for _, want := range []string{"--bind 127.0.0.1", "--port " + addr[strings.LastIndexByte(addr, ':')+1:], "--save  --appendonly no"} {
			if !strings.Contains(rargv, want) {
				t.Errorf("redis-server argv %q lacks %q", rargv, want)
			}
		}
		for _, name := range []string{"java", "redis-server"} {
			pid, err := strconv.Atoi(readRecord(t, rec, name, "pid"))
			if err != nil {
				t.Fatal(err)
			}
			pids = append(pids, pid)
		}
	})
	if len(pids) != 2 {
		t.Fatal("the services did not start")
	}
	for _, pid := range pids {
		deadline := time.Now().Add(30 * time.Second)
		for syscall.Kill(pid, 0) == nil {
			if time.Now().After(deadline) {
				t.Fatalf("pid %d outlived the test that started it", pid)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
}
