package node

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SamarthParnami/aether/go/gen/aether/v1/aetherv1connect"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/coord/coordtest"
	"github.com/SamarthParnami/aether/go/internal/membership"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

// holdOpen serves a request until its context is cancelled, like a WebSocket connection.
func holdOpen(record func()) http.Handler {
	return http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
		if record != nil {
			record()
		}
	})
}

func openConns(t *testing.T, url string, n int) *sync.WaitGroup {
	t.Helper()
	var wg sync.WaitGroup
	for range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if resp, err := http.Get(url); err == nil {
				_ = resp.Body.Close()
			}
		}()
	}
	return &wg
}

// The drain closes sockets one at a time across the spread, not all at once — the herd a drain
// exists to avoid — and every handler has returned when it does.
func TestWSTrackerSpreadsCloses(t *testing.T) {
	m := newMetrics("n", time.Now)
	var mu sync.Mutex
	var closedAt []time.Time
	tr := newWSTracker(holdOpen(func() {
		mu.Lock()
		closedAt = append(closedAt, time.Now())
		mu.Unlock()
	}), m)
	srv := httptest.NewServer(tr)
	defer srv.Close()

	const conns = 5
	wg := openConns(t, srv.URL, conns)
	eventually(t, 2*time.Second, "all connections tracked", func() bool { return tr.open() == conns })

	const spread = 400 * time.Millisecond
	start := time.Now()
	if err := tr.drain(context.Background(), spread); err != nil {
		t.Fatalf("drain: %v", err)
	}
	if tr.open() != 0 {
		t.Fatalf("drain returned with %d handlers still running", tr.open())
	}
	mu.Lock()
	first, last := closedAt[0], closedAt[0]
	for _, at := range closedAt {
		if at.Before(first) {
			first = at
		}
		if at.After(last) {
			last = at
		}
	}
	mu.Unlock()
	if span := last.Sub(first); span < spread*3/4 {
		t.Fatalf("closes spanned %v, want ≈%v (spread evenly, not a burst)", span, spread)
	}
	if took := time.Since(start); took > spread+time.Second {
		t.Fatalf("drain took %v for a %v spread", took, spread)
	}
	if got := m.wsDrainClosed.Load(); got != conns {
		t.Fatalf("aether_ws_drain_closed_total = %d, want %d", got, conns)
	}

	resp, err := http.Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("Retry-After") == "" {
		t.Fatalf("handshake after drain = %d (Retry-After %q), want 503 with Retry-After",
			resp.StatusCode, resp.Header.Get("Retry-After"))
	}
	// At least one: net/http may transparently retry a GET whose pooled connection the drain closed,
	// and each attempt is a real refusal.
	if m.wsRejectedDraining.Load() < 1 {
		t.Fatalf("aether_ws_rejected_draining_total = %d, want the refusal counted", m.wsRejectedDraining.Load())
	}
	wg.Wait()
}

// When the budget ends mid-spread the rest are closed at once rather than overrunning.
func TestWSTrackerClosesTheRestWhenTheBudgetEnds(t *testing.T) {
	tr := newWSTracker(holdOpen(nil), newMetrics("n", time.Now))
	srv := httptest.NewServer(tr)
	defer srv.Close()
	wg := openConns(t, srv.URL, 3)
	eventually(t, 2*time.Second, "connections tracked", func() bool { return tr.open() == 3 })

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	if err := tr.drain(ctx, time.Hour); err == nil && tr.open() != 0 {
		t.Fatal("drain reported success with handlers still running")
	}
	eventually(t, 2*time.Second, "every handler to exit", func() bool { return tr.open() == 0 })
	if took := time.Since(start); took > 2*time.Second {
		t.Fatalf("drain overran its budget: %v", took)
	}
	wg.Wait()
}

// slowRegistry blocks each Heartbeat until released, so a test can hold one in flight.
type slowRegistry struct {
	membership.Registry
	inFlight atomic.Int32
	gate     chan struct{}
	beats    atomic.Int32
}

func (s *slowRegistry) Heartbeat(ctx context.Context, n membership.Node, now time.Time, ttl time.Duration) error {
	s.inFlight.Add(1)
	defer s.inFlight.Add(-1)
	<-s.gate // ignores ctx on purpose: membership.Memory does, and so may a slow store
	s.beats.Add(1)
	return s.Registry.Heartbeat(ctx, n, now, ttl)
}

// stop returns only once no heartbeat is in flight — so a Deregister issued after it can never be
// overtaken by a beat that was already on the wire.
func TestHeartbeatStopWaitsForTheBeatInFlight(t *testing.T) {
	reg := &slowRegistry{Registry: membership.NewMemory(), gate: make(chan struct{})}
	h := startHeartbeat(reg, membership.Node{ID: "n", Addr: "127.0.0.1:1"}, 10*time.Millisecond, time.Second,
		time.Now, slog.New(slog.NewTextHandler(io.Discard, nil)), newMetrics("n", time.Now))
	eventually(t, 2*time.Second, "a heartbeat in flight", func() bool { return reg.inFlight.Load() == 1 })

	stopped := make(chan struct{})
	go func() { h.stop(); close(stopped) }()
	select {
	case <-stopped:
		t.Fatal("stop returned while a heartbeat was still in flight")
	case <-time.After(100 * time.Millisecond):
	}
	close(reg.gate)
	<-stopped
	after := reg.beats.Load()
	time.Sleep(50 * time.Millisecond) // several intervals
	if reg.beats.Load() != after {
		t.Fatal("a heartbeat was sent after stop returned")
	}
	h.stop() // idempotent
}

// localPlacement places a room only on a DEFINITE "no live lease"; a directory read error freezes
// (returns the error) and never claims — #51's rule, which keeps a coord brownout from becoming a
// claim storm.
func TestLocalPlacementNeverPlacesOnADirectoryError(t *testing.T) {
	ctx := context.Background()
	faulty := coordtest.New(coord.NewMemory())
	claims := 0
	p := localPlacement{
		Coordinator: faulty, now: time.Now,
		claim: func(context.Context, string) error { claims++; return nil },
	}
	faulty.FailCurrent(errors.New("throttled"))
	if _, ok, err := p.Current(ctx, "r", time.Now()); err == nil || ok {
		t.Fatalf("Current on a failing directory = ok %v err %v, want the error", ok, err)
	}
	if claims != 0 {
		t.Fatal("placed a room on a directory read error")
	}
}

func TestLocalPlacementPlacesHereAndYieldsToAnExistingOwner(t *testing.T) {
	ctx := context.Background()
	co := coord.NewMemory()
	claimed := 0
	p := localPlacement{Coordinator: co, now: time.Now, claim: func(ctx context.Context, room string) error {
		claimed++
		// The runtime's acquire, without materializing a room (no log in this test).
		_, ok, err := co.Claim(ctx, room, "me", "10.0.0.1:9090", time.Now(), time.Minute)
		if err == nil && !ok {
			return roomruntime.ErrNotOwner
		}
		return err
	}}
	l, ok, err := p.Current(ctx, "free", time.Now())
	if err != nil || !ok || l.Owner != "me" {
		t.Fatalf("free room: %+v ok=%v err=%v, want placed on this node", l, ok, err)
	}

	// A room another node already owns is routed to it, not claimed.
	if _, ok, _ := co.Claim(ctx, "theirs", "them", "10.0.0.2:9090", time.Now(), time.Minute); !ok {
		t.Fatal("seed claim")
	}
	before := claimed
	l, ok, err = p.Current(ctx, "theirs", time.Now())
	if err != nil || !ok || l.Owner != "them" || claimed != before {
		t.Fatalf("owned room: %+v ok=%v err=%v claims=%d, want the existing owner and no claim", l, ok, err, claimed-before)
	}

	// A claim whose outcome is unknown freezes instead of reporting "unowned".
	pf := localPlacement{Coordinator: co, now: time.Now, claim: func(context.Context, string) error {
		return roomruntime.ErrCoordUnavailable
	}}
	if _, _, err := pf.Current(ctx, "other", time.Now()); !errors.Is(err, roomruntime.ErrCoordUnavailable) {
		t.Fatalf("unknown claim outcome: err = %v, want ErrCoordUnavailable", err)
	}
	// A refusal (draining, at capacity) is a definite answer: no owner, no error.
	pr := localPlacement{Coordinator: co, now: time.Now, claim: func(context.Context, string) error {
		return roomruntime.ErrDraining
	}}
	if _, ok, err := pr.Current(ctx, "other", time.Now()); ok || err != nil {
		t.Fatalf("refused claim: ok=%v err=%v, want no owner and no error", ok, err)
	}
}

// countingCoord tracks the rooms this node holds the way the runtime does: a won claim records the
// expiry, a lost claim or a release forgets it, an unanswered call changes nothing, and a lapsed
// lease stops counting.
func TestRoomsOwnedGauge(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1000, 0)
	m := newMetrics("me", func() time.Time { return now })
	faulty := coordtest.New(coord.NewMemory())
	c := countingCoord{Coordinator: faulty, self: "me", m: m}

	mustOwn := func(want int) {
		t.Helper()
		if got := m.roomsOwned(); got != want {
			t.Fatalf("rooms owned = %d, want %d", got, want)
		}
	}
	_, _, _ = c.Claim(ctx, "a", "me", "x", now, 10*time.Second)
	_, _, _ = c.Claim(ctx, "b", "me", "x", now, 10*time.Second)
	mustOwn(2)
	_, _, _ = faulty.Claim(ctx, "c", "them", "y", now, 10*time.Second)
	_, _, _ = c.Claim(ctx, "c", "me", "x", now, 10*time.Second) // lost
	mustOwn(2)
	faulty.FailClaim(errors.New("timeout"))
	_, _, _ = c.Claim(ctx, "a", "me", "x", now, 10*time.Second) // unknown: still owned
	mustOwn(2)
	faulty.FailClaim(nil)
	_ = c.Release(ctx, "b", "me")
	mustOwn(1)
	now = now.Add(11 * time.Second) // a's lease lapses
	mustOwn(0)
	if m.claimsWon.Load() != 2 || m.claimsLost.Load() != 1 || m.claimErrors.Load() != 1 || m.releases.Load() != 1 {
		t.Fatalf("counters won=%d lost=%d err=%d rel=%d", m.claimsWon.Load(), m.claimsLost.Load(),
			m.claimErrors.Load(), m.releases.Load())
	}
}

// Unary owner RPCs are bounded; streams are not (a Subscribe lives for the whole class).
func TestUnaryDeadlineSparesStreams(t *testing.T) {
	var sawDeadline sync.Map
	inner := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		_, has := r.Context().Deadline()
		sawDeadline.Store(r.URL.Path, has)
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("")), Request: r}, nil
	})
	rt := unaryDeadline{next: inner, timeout: time.Second}
	want := map[string]bool{
		aetherv1connect.RoomServiceCommitProcedure:             true,
		aetherv1connect.RoomServiceGetSnapshotProcedure:        true,
		aetherv1connect.RoomServiceBroadcastProcedure:          true,
		aetherv1connect.RoomServiceSubscribeProcedure:          false,
		aetherv1connect.RoomServiceSubscribeEphemeralProcedure: false,
	}
	for path := range want {
		resp, err := rt.RoundTrip(httptest.NewRequest(http.MethodPost, "http://owner"+path, nil))
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
	}
	for path, w := range want {
		if got, _ := sawDeadline.Load(path); got != w {
			t.Errorf("%s: deadline=%v, want %v", path, got, w)
		}
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// The exposition parses as Prometheus text and carries every series the soak and chaos suites
// sample.
func TestMetricsExposition(t *testing.T) {
	m := newMetrics("node-x", time.Now)
	rec := httptest.NewRecorder()
	m.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, PathMetrics, nil))
	got := parseExposition(t, rec.Body)
	for _, name := range []string{
		"go_goroutines", "go_memstats_heap_alloc_bytes", "aether_ws_connections", "aether_rooms_owned",
		"aether_commits_total", "aether_relay_frozen_total", "aether_ready", "aether_draining",
		"aether_lease_claims_won_total", "aether_rpc_streams_active", "aether_ws_slow_disconnects_total",
		`aether_build_info{version="0.0.0-dev",node_id="node-x",go_version="` + runtime.Version() + `"}`,
	} {
		if _, ok := got[name]; !ok {
			t.Errorf("exposition is missing %s", name)
		}
	}
}
