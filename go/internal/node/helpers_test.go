package node

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
)

// testEnv is a dev-mode environment on random loopback ports with timings shrunk so a full drain
// takes well under a second.
func testEnv(nodeID string, extra map[string]string) map[string]string {
	env := map[string]string{
		"AETHER_NODE_ID":            nodeID,
		"AETHER_HTTP_ADDR":          "127.0.0.1:0",
		"AETHER_RPC_ADDR":           "127.0.0.1:0",
		"AETHER_ADMIN_ADDR":         "127.0.0.1:0",
		"AETHER_METRICS_ADDR":       "127.0.0.1:0",
		"AETHER_HEARTBEAT_INTERVAL": "50ms",
		"AETHER_MEMBERSHIP_TTL":     "1s",
		"AETHER_VIEW_REFRESH":       "50ms",
		"AETHER_DRAIN_CLOSE_SPREAD": "100ms",
		"AETHER_DRAIN_TIMEOUT":      "10s",
		"AETHER_LOG_LEVEL":          "debug",
	}
	for k, v := range extra {
		env[k] = v
	}
	return env
}

func testConfig(t *testing.T, nodeID string, extra map[string]string) Config {
	t.Helper()
	cfg, err := Load(Flags{Dev: true}, MapEnv(testEnv(nodeID, extra)))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	return cfg
}

// withDrainCloseObserver calls f each time the drain closes a client socket, on the drain's own
// goroutine, with paced = whether that close waited its full gap (false once the drain's budget ran
// out and it closed the rest at once).
func withDrainCloseObserver(f func(paced bool)) Option {
	return func(o *options) { o.onDrainClose = f }
}

// startNode starts a node and closes it (abruptly) at cleanup, after any Drain the test ran.
func startNode(t *testing.T, cfg Config, opts ...Option) *Node {
	t.Helper()
	opts = append([]Option{WithLogger(testLogger(t))}, opts...)
	n, err := Start(context.Background(), cfg, opts...)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(n.Close)
	return n
}

// testLogger routes node logs through t.Log so they appear only for failing tests.
func testLogger(t *testing.T) *slog.Logger {
	w := &tWriter{t: t, name: t.Name()}
	t.Cleanup(w.close)
	return slog.New(slog.NewTextHandler(w, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

// tWriter is t.Log as an io.Writer. A write after the test's cleanup means a goroutine outlived its
// test; t.Log then races with the testing package (and panics once the test is done), so the line
// goes to stderr, flagged, instead of being dropped — a leak stays visible.
type tWriter struct {
	t    *testing.T
	name string

	mu   sync.Mutex
	done bool
}

func (w *tWriter) close() {
	w.mu.Lock()
	w.done = true
	w.mu.Unlock()
}

func (w *tWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.done {
		_, _ = fmt.Fprintf(os.Stderr, "LATE LOG after %s ended (a goroutine outlived it): %s", w.name, p)
		return len(p), nil
	}
	w.t.Helper()
	w.t.Log(strings.TrimRight(string(p), "\n"))
	return len(p), nil
}

// wsClient is a minimal protocol client: the generated protobuf envelope over coder/websocket.
type wsClient struct {
	t  *testing.T
	ws *websocket.Conn
}

func dialNode(ctx context.Context, t *testing.T, n *Node, principal string) *wsClient {
	t.Helper()
	return dialAddr(ctx, t, n.HTTPAddr().String(), principal)
}

func dialAddr(ctx context.Context, t *testing.T, hostport, principal string) *wsClient {
	t.Helper()
	ws, err := dialWSAddr(ctx, hostport, principal)
	if err != nil {
		t.Fatalf("dial %s: %v", hostport, err)
	}
	c := &wsClient{t: t, ws: ws}
	t.Cleanup(func() { _ = ws.CloseNow() })
	return c
}

func dialWS(ctx context.Context, n *Node, principal string) (*websocket.Conn, error) {
	return dialWSAddr(ctx, n.HTTPAddr().String(), principal)
}

func dialWSAddr(ctx context.Context, hostport, principal string) (*websocket.Conn, error) {
	u := url.URL{
		Scheme: "ws", Host: hostport, Path: PathWS,
		RawQuery: url.Values{DevPrincipalQuery: {principal}}.Encode(),
	}
	ws, resp, err := websocket.Dial(ctx, u.String(), nil)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	return ws, err
}

func (c *wsClient) send(ctx context.Context, m *aetherv1.ClientMessage) {
	c.t.Helper()
	data, err := proto.Marshal(m)
	if err != nil {
		c.t.Fatal(err)
	}
	if err := c.ws.Write(ctx, websocket.MessageBinary, data); err != nil {
		c.t.Fatalf("write: %v", err)
	}
}

// recv reads one ServerMessage, or returns the read error (a closed connection).
func (c *wsClient) recv(ctx context.Context) (*aetherv1.ServerMessage, error) {
	typ, data, err := c.ws.Read(ctx)
	if err != nil {
		return nil, err
	}
	if typ != websocket.MessageBinary {
		c.t.Fatalf("frame type %v, want binary", typ)
	}
	var m aetherv1.ServerMessage
	if err := proto.Unmarshal(data, &m); err != nil {
		c.t.Fatal(err)
	}
	return &m, nil
}

// pump reads frames on a goroutine until the socket ends (then closes the channel), so a test can
// wait on frames and a timer at once. Per-read timeouts are not an option: cancelling a
// coder/websocket read ctx closes the socket. After pump, read only from its channel.
func (c *wsClient) pump(ctx context.Context) <-chan *aetherv1.ServerMessage {
	out := make(chan *aetherv1.ServerMessage, 64)
	go func() {
		defer close(out)
		for {
			_, data, err := c.ws.Read(ctx)
			if err != nil {
				return
			}
			m := new(aetherv1.ServerMessage)
			if proto.Unmarshal(data, m) != nil {
				return
			}
			select {
			case out <- m:
			case <-ctx.Done():
				return
			}
		}
	}()
	return out
}

func (c *wsClient) mustRecv(ctx context.Context) *aetherv1.ServerMessage {
	c.t.Helper()
	m, err := c.recv(ctx)
	if err != nil {
		c.t.Fatalf("read: %v", err)
	}
	return m
}

func (c *wsClient) join(ctx context.Context, room, nonce string, fromSeq uint64) {
	c.send(ctx, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Join{Join: &aetherv1.Join{
		RoomId: room, SessionNonce: nonce, FromSeq: fromSeq,
	}}})
}

func (c *wsClient) commit(ctx context.Context, room string, clientSeq uint64, key, val string) {
	c.send(ctx, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Commit{Commit: &aetherv1.Commit{
		RoomId: room, ClientSeq: clientSeq,
		Body: &aetherv1.EventBody{Kind: &aetherv1.EventBody_KvSet{KvSet: &aetherv1.KeyValueSet{Key: key, Value: []byte(val)}}},
	}}})
}

// scrape returns /metrics as name{labels} → value.
func scrape(t *testing.T, n *Node) map[string]float64 {
	t.Helper()
	resp, err := http.Get("http://" + n.MetricsAddr().String() + PathMetrics)
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/plain; version=0.0.4") {
		t.Fatalf("Content-Type = %q, want the Prometheus text format", ct)
	}
	return parseExposition(t, resp.Body)
}

func parseExposition(t *testing.T, r io.Reader) map[string]float64 {
	t.Helper()
	out := map[string]float64{}
	sc := bufio.NewScanner(r)
	for sc.Scan() {
		line := sc.Text()
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		i := strings.LastIndexByte(line, ' ')
		if i < 0 {
			t.Fatalf("malformed sample line %q", line)
		}
		v, err := strconv.ParseFloat(line[i+1:], 64)
		if err != nil {
			t.Fatalf("sample %q: %v", line, err)
		}
		out[line[:i]] = v
	}
	return out
}

func httpStatus(t *testing.T, rawURL string) int {
	t.Helper()
	resp, err := http.Get(rawURL)
	if err != nil {
		return 0
	}
	_ = resp.Body.Close()
	return resp.StatusCode
}

// eventually polls cond until it holds or the deadline passes.
func eventually(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for %s", d, what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}
