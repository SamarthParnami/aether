package main

import (
	"context"
	"encoding/csv"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/coder/websocket"
	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/gen/aether/v1/aetherv1connect"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/fanout"
	"github.com/SamarthParnami/aether/go/internal/gateway"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/ownerrpc"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

// startStack runs a gateway and an owner in-process, wired the way the gateway tests wire them
// (an owner RPC server on a loopback listener, a gateway over the shared coordinator). It returns
// the gateway's WebSocket URL and the owner's RPC base URL.
func startStack(t *testing.T, snapshotEvery uint64, rooms ...string) (wsURL, rpcURL string) {
	t.Helper()
	co := coord.NewMemory()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	// The bare gateway has no placement, so a lapsed lease would leave a room ownerless: claim each
	// room once with a lease that outlives the test, even on a slow -race run.
	rt := roomruntime.New(logstore.NewMemory(), fanout.NewMemory(), roomruntime.WithNodeID("owner"),
		roomruntime.WithAddr(ln.Addr().String()), roomruntime.WithCoordinator(co), roomruntime.WithLeaseTTL(time.Hour),
		roomruntime.WithSnapshotEvery(snapshotEvery))
	mux := http.NewServeMux()
	mux.Handle(aetherv1connect.NewRoomServiceHandler(ownerrpc.NewServer(rt)))
	rpc := &http.Server{Handler: mux, ReadHeaderTimeout: time.Minute} // generous: a -race run on a loaded box stalls for seconds
	go func() { _ = rpc.Serve(ln) }()
	t.Cleanup(func() { _ = rpc.Close() })
	for _, room := range rooms {
		if _, err := rt.Join(t.Context(), room); err != nil {
			t.Fatalf("claim %s: %v", room, err)
		}
	}
	// Unbounded owner calls too: these tests check the tool's accounting, not the gateway's timeouts.
	gw := httptest.NewServer(gateway.NewServer(gateway.DevAuthenticator{Header: "X-Aether-Principal"},
		gateway.NewOwnerLocator(co, gateway.WithOwnerCallTimeout(0))))
	t.Cleanup(gw.Close)
	return "ws" + strings.TrimPrefix(gw.URL, "http"), "http://" + ln.Addr().String()
}

// faultProxy relays WebSockets to the gateway and breaks the server→client stream of one client
// (principal load-1) once, at the Event with room_seq == at: it drops it, sends it twice, holds it
// back until after at+1 (reorder), or cuts the connection right after it. snapcut instead swallows
// every Event before the client's own and cuts the connection there; owncut swallows the client's
// own Event for client_seq 2 and cuts, so it resumes from its cursor and resends an applied commit.
type faultProxy struct {
	upstream string
	mode     string // "", drop, dup, reorder, cut, snapcut, owncut
	at       uint64
	fired    atomic.Bool
}

type proxyConn struct {
	held []byte // reorder: the Event held back
	self string // the client_id from Joined
}

func (p *faultProxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	principal := r.URL.Query().Get("principal")
	up, resp, err := websocket.Dial(r.Context(), p.upstream+"?"+r.URL.RawQuery,
		&websocket.DialOptions{HTTPHeader: http.Header{"X-Aether-Principal": {principal}}})
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	defer func() { _ = up.CloseNow() }()
	down, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer func() { _ = down.CloseNow() }()
	up.SetReadLimit(64 << 20)
	down.SetReadLimit(64 << 20)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		defer cancel()
		for {
			typ, b, err := down.Read(ctx)
			if err != nil || up.Write(ctx, typ, b) != nil {
				return
			}
		}
	}()
	var st proxyConn
	for {
		typ, b, err := up.Read(ctx)
		if err != nil {
			return
		}
		out, cut := [][]byte{b}, false
		if principal == "load-1" {
			out, cut = p.apply(b, &st)
		}
		for _, f := range out {
			if down.Write(ctx, typ, f) != nil {
				return
			}
		}
		if cut {
			return
		}
	}
}

func (p *faultProxy) apply(b []byte, st *proxyConn) (out [][]byte, cut bool) {
	var m aetherv1.ServerMessage
	if p.mode == "" || proto.Unmarshal(b, &m) != nil {
		return [][]byte{b}, false
	}
	if j := m.GetJoined(); j != nil {
		st.self = j.GetClientId()
	}
	if m.GetEvent() == nil {
		return [][]byte{b}, false
	}
	if own := m.GetEvent().GetOriginClientId() == st.self; p.mode == "owncut" && own && m.GetEvent().GetOriginClientSeq() == 2 &&
		p.fired.CompareAndSwap(false, true) {
		return nil, true
	}
	if p.mode == "snapcut" && !p.fired.Load() {
		// Swallow every Event up to the client's own, then cut: having seen none, it re-joins
		// fresh, and the snapshot already holds its commit.
		if m.GetEvent().GetOriginClientId() == st.self {
			p.fired.Store(true)
			return nil, true
		}
		return nil, false
	}
	seq := m.GetEvent().GetRoomSeq()
	if st.held != nil && seq == p.at+1 {
		out, st.held = [][]byte{b, st.held}, nil
		return out, false
	}
	if seq != p.at || !p.fired.CompareAndSwap(false, true) {
		return [][]byte{b}, false
	}
	switch p.mode {
	case "drop":
		return nil, false
	case "dup":
		return [][]byte{b, b}, false
	case "reorder":
		st.held = b
		return nil, false
	}
	return [][]byte{b}, true // cut
}

// A clean run stops draining the moment it settles, so its drain only has to outlast the
// multi-second stalls a -race run sees on a loaded machine. A run whose fault leaves a client short
// for good (a dropped last event) always waits its drain out, so that one is short.
const (
	settleDrain = time.Minute
	faultDrain  = 5 * time.Second
)

// runVia runs the tool through a fault proxy in front of a fresh in-process stack.
func runVia(t *testing.T, mode string, at uint64, cfg Config) *Report {
	t.Helper()
	return runOn(t, 100, mode, at, cfg)
}

// runOn is runVia with a node that makes a snapshot of a room every snapshotEvery events.
func runOn(t *testing.T, snapshotEvery uint64, mode string, at uint64, cfg Config) *Report {
	t.Helper()
	cfg.RoomPrefix = "t"
	rooms := make([]string, max(cfg.Rooms, 1))
	for i := range rooms {
		rooms[i] = fmt.Sprintf("t-%d", i)
	}
	ws, rpc := startStack(t, snapshotEvery, rooms...)
	proxy := httptest.NewServer(&faultProxy{upstream: ws, mode: mode, at: at})
	t.Cleanup(proxy.Close)
	cfg.URL = "ws" + strings.TrimPrefix(proxy.URL, "http")
	// Every run ends with the log audit: the faults are on the client's side of the gateway, so
	// the log must check out whatever the gap check says.
	cfg.AuditRPC, cfg.AuditIdle = rpc, 300*time.Millisecond
	cfg.MaxP99, cfg.MaxErrorRate = time.Hour, 1
	ctx, cancel := context.WithTimeout(t.Context(), 2*settleDrain)
	defer cancel()
	t0 := time.Now()
	r := run(ctx, cfg)
	t.Logf("run took %v\n%s", time.Since(t0), r)
	return r
}

// An owner shortens a room's log once it has a few snapshots, so at the end of a run the first events are
// gone. The audit has read them by then. (At 30 events a snapshot, it may be a second behind.)
func TestAuditOfAShortenedLog(t *testing.T) {
	r := runOn(t, 30, "", 0, Config{Clients: 6, Rooms: 1, Duration: 2 * time.Second, Drain: settleDrain, CommitsPerMin: 600, BodySize: 64})
	c := r.Counts
	if a := r.Audit; c["commits"] < 60 || a == nil || !a.OK || a.LogEvents != c["commits"] || a.Acked != c["commits"] {
		t.Fatalf("log audit %+v, want OK over all %d commits (60 or more)", a, c["commits"])
	}
	stream, err := aetherv1connect.NewRoomServiceClient(http.DefaultClient, r.Config.AuditRPC).Subscribe(t.Context(),
		connect.NewRequest(&aetherv1.SubscribeRequest{RoomId: "t-0", FromSeq: 0}))
	if err == nil {
		defer func() { _ = stream.Close() }()
		stream.Receive()
		err = stream.Err()
	}
	if connect.CodeOf(err) != connect.CodeOutOfRange {
		t.Fatalf("reading the log from its start: %v, want OUT_OF_RANGE: it was not shortened, and this proves nothing", err)
	}
}

// A clean run over several rooms with ephemerals: every commit is acked, every other member of
// the room receives it exactly once, and the gap check passes.
func TestRunClean(t *testing.T) {
	csvPath := filepath.Join(t.TempDir(), "series.csv")
	r := runVia(t, "", 0, Config{
		Clients: 8, Rooms: 2, Duration: time.Second, Drain: settleDrain, CommitsPerMin: 120, EphPerSec: 2, BodySize: 64,
		PresenceEvery: 400 * time.Millisecond, SampleEvery: 200 * time.Millisecond, CSV: csvPath,
	})
	c := r.Counts
	if !r.GapCheckOK || r.Behind != 0 || len(r.Breaches) != 0 {
		t.Fatalf("gap check %v, breaches %v", r.GapCheckOK, r.Breaches)
	}
	if a := r.Audit; a == nil || !a.OK || a.Rooms != 2 || a.LogEvents != c["commits"] || a.Acked != c["commits"] || a.Unseen != 0 {
		t.Fatalf("log audit %+v, want OK over 2 rooms holding all %d commits", a, c["commits"])
	}
	if c["presence_sent"] < 8*2 { // two beats per client in a 1 s window at 400 ms, the first at a random phase
		t.Fatalf("presence beats = %d, want >= 16", c["presence_sent"])
	}
	f, err := os.Open(csvPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	rows, err := csv.NewReader(f).ReadAll()
	if err != nil || len(rows) < 3 || !slices.Equal(rows[0], seriesColumns) {
		t.Fatalf("series: %d rows, err %v, header %v", len(rows), err, rows[:min(len(rows), 1)])
	}
	last := rows[len(rows)-1]
	if got, _ := strconv.Atoi(last[slices.Index(seriesColumns, "commits")]); got == 0 || got > c["commits"] {
		t.Fatalf("series commits column = %d, want 1..%d", got, c["commits"])
	}
	if c["commits"] != 8*2 || c["acked"] != c["commits"] || c["unacked"] != 0 || c["eph_received"] == 0 {
		t.Fatalf("counts %v", c)
	}
	if got, want := r.Latency["delivery"].N, 3*c["commits"]; got != want { // 4 clients per room
		t.Fatalf("deliveries = %d, want %d (3 other members per commit)", got, want)
	}
	if r.Latency["commit_ack"].N != c["commits"] || r.Latency["join"].N != 8 {
		t.Fatalf("latency samples %+v", r.Latency)
	}
}

// The mutation proof for the checker: a gateway that drops, duplicates or reorders one Event for
// one client fails the gap check, classified as what it is; one that drops the last Event leaves
// the client behind, a breached limit; a cut connection is recovered gap-free. Six clients in one
// room each commit once (a burst), so the room's log is room_seq 1..6. A stall can also leave
// clients behind when a fault run's short drain ends, so behind is checked only where it is the
// fault.
func TestRunDetectsBrokenDelivery(t *testing.T) {
	burst := Config{Clients: 6, Rooms: 1, Duration: time.Second, Drain: faultDrain, CommitsPerMin: 60, BodySize: 64}
	cases := []struct {
		mode                string
		at                  uint64
		gaps, dups, reorder int
		behind              bool
	}{
		{mode: "drop", at: 3, gaps: 1},
		{mode: "drop", at: 6, behind: true}, // the tail: only the catch-up check can see it
		{mode: "dup", at: 3, dups: 1},
		{mode: "reorder", at: 3, reorder: 1},
	}
	for _, tc := range cases {
		t.Run(fmt.Sprintf("%s@%d", tc.mode, tc.at), func(t *testing.T) {
			r := runVia(t, tc.mode, tc.at, burst)
			if r.Counts["commits"] != 6 {
				t.Fatalf("commits = %d, want 6", r.Counts["commits"])
			}
			wantOK := tc.gaps+tc.dups+tc.reorder == 0
			if r.GapCheckOK != wantOK || r.Gaps != tc.gaps || r.Duplicates != tc.dups || r.Reordered != tc.reorder ||
				(tc.behind && (r.Behind == 0 || len(r.Breaches) == 0)) || r.Audit == nil || !r.Audit.OK {
				t.Fatalf("gap check ok=%v gaps %d dups %d reordered %d, behind %d, breaches %v, audit %+v; want ok=%v %d %d %d, behind %v, audit OK",
					r.GapCheckOK, r.Gaps, r.Duplicates, r.Reordered, r.Behind, r.Breaches, r.Audit, wantOK, tc.gaps, tc.dups, tc.reorder, tc.behind)
			}
		})
	}
	// A cut after an Event resumes from the cursor; a cut before the client has seen any Event
	// re-joins from a snapshot that already holds its commit, which only last_client_seq can ack. A
	// cut that hides the client's own Event makes it resend a commit the room already applied: with
	// dedup off in roomcore (go test -overlay), the ledger fails that run as double_applied.
	for _, tc := range []struct {
		mode     string
		at       uint64
		snapAcks int
		window   time.Duration
	}{{mode: "cut", at: 3}, {mode: "snapcut", snapAcks: 1}, {mode: "owncut", window: 2 * time.Second}} {
		t.Run(fmt.Sprintf("%s@%d", tc.mode, tc.at), func(t *testing.T) {
			cfg := burst
			cfg.Drain = settleDrain
			cfg.Duration = max(cfg.Duration, tc.window)
			commits := 6 * int(cfg.Duration/time.Second)
			r := runVia(t, tc.mode, tc.at, cfg)
			if c := r.Counts; !r.GapCheckOK || r.Behind != 0 || c["reconnects"] == 0 || c["acked"] != commits || c["unacked"] != 0 ||
				c["acked_by_snapshot"] != tc.snapAcks || (tc.snapAcks == 0 && c["events"] != 6*commits) ||
				r.Audit == nil || !r.Audit.OK || r.Audit.LogEvents != commits {
				t.Fatalf("gap check %v, behind %d, counts %v, audit %+v: a re-joined connection must recover every event and ack, and the log hold each commit once",
					r.GapCheckOK, r.Behind, c, r.Audit)
			}
		})
	}
}
