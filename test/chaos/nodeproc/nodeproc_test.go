package nodeproc

import (
	"context"
	"net/http"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// soon bounds what must happen (a node answering, exiting); it is not a wait.
const soon = 60 * time.Second

func start(t *testing.T, env map[string]string) *Node {
	t.Helper()
	n, err := Start(t, Config{Binary: Binary(t), Name: "np-" + strings.ReplaceAll(t.Name(), "/", "-"), Env: env})
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func TestNodeServesOnItsReportedAddresses(t *testing.T) {
	n := start(t, nil)
	if !n.Ready() {
		t.Fatalf("/readyz not 200; output:\n%s", n.Output())
	}
	m, err := n.Metrics()
	if err != nil {
		t.Fatal(err)
	}
	if m["go_goroutines"] <= 0 || m["aether_ready"] != 1 {
		t.Fatalf("metrics: go_goroutines=%v aether_ready=%v", m["go_goroutines"], m["aether_ready"])
	}
	ctx, cancel := context.WithTimeout(context.Background(), soon)
	defer cancel()
	c, resp, err := websocket.Dial(ctx, n.WSURL()+"?principal=alice", nil)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		t.Fatalf("WebSocket handshake with dev auth: %v", err)
	}
	_ = c.CloseNow()
	if cr := n.Crashes(); len(cr) > 0 {
		t.Fatalf("crash output: %q", cr)
	}
}

func TestNodeKillThenRestartServesOnNewPorts(t *testing.T) {
	n := start(t, nil)
	n.Kill()
	if code, err := n.Wait(soon); err != nil || code != -1 {
		t.Fatalf("after SIGKILL: code %d, %v; want -1 (killed by a signal)", code, err)
	}
	if n.Ready() {
		t.Fatal("a killed node still answers /readyz")
	}
	m, err := n.Restart()
	if err != nil {
		t.Fatal(err)
	}
	if !m.Ready() || m.Name() != n.Name() {
		t.Fatalf("restarted node: ready=%v name=%q", m.Ready(), m.Name())
	}
}

func TestNodeTermDrainsAndExitsZero(t *testing.T) {
	n := start(t, map[string]string{"AETHER_DRAIN_TIMEOUT": "10s", "AETHER_DRAIN_CLOSE_SPREAD": "100ms", "AETHER_VIEW_REFRESH": "100ms"})
	code, err := n.Term(soon)
	if err != nil || code != 0 {
		t.Fatalf("SIGTERM: exit %d, %v; want a clean drain (0); output:\n%s", code, err, n.Output())
	}
}

func TestNodeFreezeSilencesItUntilThaw(t *testing.T) {
	n := start(t, nil)
	c := &http.Client{Timeout: 50 * time.Millisecond}
	for range 50 {
		if err := n.Freeze(); err != nil {
			t.Fatal(err)
		}
		if resp, err := c.Get("http://" + n.HTTP + "/readyz"); err == nil {
			_ = resp.Body.Close()
			t.Fatal("a frozen node answered /readyz")
		}
		if err := n.Thaw(); err != nil {
			t.Fatal(err)
		}
	}
	deadline := time.Now().Add(soon)
	for !n.Ready() {
		if time.Now().After(deadline) {
			t.Fatal("a thawed node does not answer /readyz")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestNodeClockSkewMovesAtRuntime(t *testing.T) {
	n := start(t, map[string]string{"AETHER_CHAOS_CLOCK_SKEW": "2s"})
	get := func() string {
		resp, err := httpClient.Get("http://" + n.Admin + "/chaos/clock-skew")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		b := make([]byte, 64)
		k, _ := resp.Body.Read(b)
		return strings.TrimSpace(string(b[:k]))
	}
	if got := get(); got != "2s" {
		t.Fatalf("skew from env = %q, want 2s", got)
	}
	if err := n.SetClockSkew(-3 * time.Second); err != nil {
		t.Fatal(err)
	}
	if got := get(); got != "-3s" {
		t.Fatalf("skew after PUT = %q, want -3s", got)
	}
}

// A node is configured only by what the scenario passes: the developer's AWS_* and AETHER_*
// variables never leak in.
func TestEnvironIsOnlyWhatTheScenarioSets(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "AKIAEXAMPLE")
	t.Setenv("AETHER_STORE", "dynamodb")
	t.Setenv("AETHER_DYNAMODB_ENDPOINT", "https://dynamodb.example.com")
	env := environ(Config{Name: "n1", Env: map[string]string{"AETHER_LOG_LEVEL": "", "AETHER_LEASE_TTL": "3s"}})
	for _, kv := range env {
		k := kv[:strings.IndexByte(kv, '=')]
		if strings.HasPrefix(k, "AWS_") || k == "AETHER_DYNAMODB_ENDPOINT" || k == "AETHER_LOG_LEVEL" {
			t.Errorf("node environment has %s", kv)
		}
	}
	for _, want := range []string{"AETHER_STORE=memory", "AETHER_LEASE_TTL=3s", "AETHER_NODE_ID=n1", "AETHER_HTTP_ADDR=127.0.0.1:0"} {
		if !slices.Contains(env, want) {
			t.Errorf("node environment lacks %s: %q", want, env)
		}
	}
}

func TestParseMetrics(t *testing.T) {
	m, err := ParseMetrics(strings.NewReader(`# HELP go_goroutines Number of goroutines.
# TYPE go_goroutines gauge
go_goroutines 42
aether_rpc_handled_total{procedure="/aether.v1.RoomService/Commit",code="ok"} 7
weird{l="a b"} 1.5 1700000000000
`))
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]float64{
		"go_goroutines": 42,
		`aether_rpc_handled_total{procedure="/aether.v1.RoomService/Commit",code="ok"}`: 7,
		`weird{l="a b"}`: 1.5,
	}
	for k, v := range want {
		if m[k] != v {
			t.Errorf("%s = %v, want %v (all: %v)", k, m[k], v, m)
		}
	}
	if len(m) != len(want) {
		t.Errorf("parsed %d samples, want %d: %v", len(m), len(want), m)
	}
	if _, err := ParseMetrics(strings.NewReader("broken\n")); err == nil {
		t.Error("a sample without a value parsed")
	}
}

func TestCrashesFindsPanicsAndRaces(t *testing.T) {
	n := &Node{lines: []string{`{"msg":"aether-node serving"}`, "panic: boom", "goroutine 1 [running]:", "WARNING: DATA RACE", "fatal error: concurrent map writes"}}
	if got := n.Crashes(); len(got) != 3 {
		t.Fatalf("Crashes() = %q, want the panic, the race and the fatal error", got)
	}
	if (&Node{lines: []string{`{"level":"INFO","msg":"ok"}`}}).Crashes() != nil {
		t.Fatal("a clean log reported a crash")
	}
}

func TestMain(m *testing.M) {
	code := m.Run()
	RemoveBuilt()
	os.Exit(code)
}
