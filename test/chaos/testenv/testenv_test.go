package testenv

import (
	"bufio"
	"errors"
	"net"
	"net/http"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strconv"
	"strings"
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
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Get(ep)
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

	err = waitReady(stranger.Addr().String(), ours.Process.Pid, port, exited)
	if !errors.Is(err, errPortTaken) {
		t.Fatalf("waitReady = %v, want errPortTaken", err)
	}
	// …while the stranger itself is recognized as the listener.
	if ok, err := listensOn(os.Getpid(), port); err != nil || !ok {
		t.Fatalf("listensOn(self) = %v, %v; want true", ok, err)
	}
}
