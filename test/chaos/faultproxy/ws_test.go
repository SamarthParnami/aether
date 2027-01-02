package faultproxy

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// wsUpstream is a stand-in gateway: it records each session's handshake and messages and echoes
// every message back (except "no-echo").
type wsUpstream struct {
	srv *httptest.Server

	mu       sync.Mutex
	sessions []*upSession
	refuse   int // non-zero: answer the upgrade with this status
	wg       sync.WaitGroup
}

type upSession struct {
	conn    *websocket.Conn
	header  http.Header
	query   string
	mu      sync.Mutex
	got     []string
	readErr error
	done    chan struct{}
}

func newWSUpstream(t *testing.T) *wsUpstream {
	t.Helper()
	u := &wsUpstream{}
	u.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u.mu.Lock()
		refuse := u.refuse
		u.mu.Unlock()
		if refuse != 0 {
			http.Error(w, "nope", refuse)
			return
		}
		c, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"aether.v1"}})
		if err != nil {
			return
		}
		c.SetReadLimit(32 << 20)
		s := &upSession{conn: c, header: r.Header.Clone(), query: r.URL.RawQuery, done: make(chan struct{})}
		u.mu.Lock()
		u.sessions = append(u.sessions, s)
		u.wg.Add(1)
		u.mu.Unlock()
		defer u.wg.Done()
		defer close(s.done)
		for {
			typ, data, err := c.Read(context.Background())
			if err != nil {
				s.mu.Lock()
				s.readErr = err
				s.mu.Unlock()
				_ = c.CloseNow()
				return
			}
			s.mu.Lock()
			s.got = append(s.got, string(data))
			s.mu.Unlock()
			if string(data) == "no-echo" {
				continue
			}
			if err := c.Write(context.Background(), typ, data); err != nil {
				return
			}
		}
	}))
	t.Cleanup(func() {
		u.mu.Lock()
		for _, s := range u.sessions {
			_ = s.conn.CloseNow()
		}
		u.mu.Unlock()
		u.wg.Wait()
		u.srv.Close()
	})
	return u
}

func (u *wsUpstream) url() string { return "ws" + u.srv.URL[len("http"):] }

func (u *wsUpstream) setRefuse(code int) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.refuse = code
}

func (u *wsUpstream) count() int {
	u.mu.Lock()
	defer u.mu.Unlock()
	return len(u.sessions)
}

func (u *wsUpstream) session(t *testing.T, i int) *upSession {
	t.Helper()
	eventually(t, soon, "upstream session "+strconv.Itoa(i), func() bool { return u.count() > i })
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.sessions[i]
}

func (s *upSession) received() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.got)
}

func (s *upSession) err() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.readErr
}

func newWSProxy(t *testing.T, upstream string, seed uint64) *WSProxy {
	t.Helper()
	p, err := NewWS(t.Name(), "127.0.0.1:0", upstream, NewRand(seed))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	return p
}

func wsDial(t *testing.T, url string, hdr http.Header) *websocket.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), soon)
	defer cancel()
	c, resp, err := websocket.Dial(ctx, url, &websocket.DialOptions{HTTPHeader: hdr, Subprotocols: []string{"aether.v1"}})
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		t.Fatal(err)
	}
	c.SetReadLimit(32 << 20)
	t.Cleanup(func() { _ = c.CloseNow() })
	return c
}

func send(t *testing.T, c *websocket.Conn, msgs ...string) {
	t.Helper()
	for _, m := range msgs {
		if err := c.Write(context.Background(), websocket.MessageBinary, []byte(m)); err != nil {
			t.Fatal(err)
		}
	}
}

// recvN reads n messages (or fails after timeout).
func recvN(t *testing.T, c *websocket.Conn, n int, timeout time.Duration) []string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	var out []string
	for len(out) < n {
		_, data, err := c.Read(ctx)
		if err != nil {
			t.Fatalf("after %d/%d messages: %v", len(out), n, err)
		}
		out = append(out, string(data))
	}
	return out
}

// quiet asserts nothing arrives within d. A Read whose context expires closes a coder/websocket
// conn, so this must be the last read on c.
func quiet(t *testing.T, c *websocket.Conn, d time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	if _, data, err := c.Read(ctx); err == nil {
		t.Fatalf("unexpected message %q", data)
	}
}

func seq(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = strconv.Itoa(i)
	}
	return out
}

func TestWSRelaysMessagesHeadersAndSubprotocol(t *testing.T) {
	noLeak(t)
	up := newWSUpstream(t)
	p := newWSProxy(t, up.url(), 1)

	hdr := http.Header{"Authorization": {"Bearer t0k3n"}, "X-Aether-Principal": {"alice"}}
	c := wsDial(t, p.URL()+"/v1/ws?room=r1", hdr)
	if c.Subprotocol() != "aether.v1" {
		t.Fatalf("subprotocol = %q", c.Subprotocol())
	}
	send(t, c, "a", "b")
	if err := c.Write(context.Background(), websocket.MessageText, []byte("text")); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), soon)
	defer cancel()
	var got []string
	for range 3 {
		typ, data, err := c.Read(ctx)
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, fmt.Sprintf("%v:%s", typ, data))
	}
	want := []string{"MessageBinary:a", "MessageBinary:b", "MessageText:text"}
	if !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	s := up.session(t, 0)
	if s.header.Get("Authorization") != "Bearer t0k3n" || s.header.Get("X-Aether-Principal") != "alice" || s.query != "room=r1" {
		t.Fatalf("upstream handshake: header=%v query=%q", s.header, s.query)
	}
	// A delivery is counted after its Write returns, which can be just after the peer read it.
	eventually(t, soon, "delivery counters", func() bool {
		st := p.Stats()
		return st.Sessions == 1 && st.Dir[ClientToServer].Delivered == 3 && st.Dir[ServerToClient].Delivered == 3
	})
}

// Sign-in scenarios run through the proxy, so the gateway's refusal must reach the client as is.
func TestWSRelaysUpstreamRefusal(t *testing.T) {
	noLeak(t)
	up := newWSUpstream(t)
	up.setRefuse(http.StatusUnauthorized)
	p := newWSProxy(t, up.url(), 1)
	ctx, cancel := context.WithTimeout(context.Background(), soon)
	defer cancel()
	_, resp, err := websocket.Dial(ctx, p.URL()+"/v1/ws", nil)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err == nil || resp == nil || resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("dial: resp=%v err=%v, want the gateway's 401", resp, err)
	}
	p.RefuseNew(true)
	_, resp, err = websocket.Dial(ctx, p.URL()+"/v1/ws", nil)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err == nil || resp == nil || resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("RefuseNew: resp=%v err=%v, want 503", resp, err)
	}
	if st := p.Stats(); st.Refused != 2 || st.Sessions != 0 {
		t.Fatalf("stats = %+v", st)
	}
}

func TestWSDropOneDirection(t *testing.T) {
	noLeak(t)
	up := newWSUpstream(t)
	p := newWSProxy(t, up.url(), 1)
	p.SetFaults(ServerToClient, FrameFaults{Drop: 1})
	c := wsDial(t, p.URL(), nil)
	send(t, c, seq(10)...)
	s := up.session(t, 0)
	eventually(t, soon, "all 10 frames upstream", func() bool { return len(s.received()) == 10 })
	eventually(t, soon, "10 echoes dropped", func() bool { return p.Stats().Dir[ServerToClient].Dropped == 10 })
	quiet(t, c, 100*time.Millisecond)
	if d := p.Stats().Dir[ClientToServer].Dropped; d != 0 {
		t.Fatalf("dropped %d client frames, want 0", d)
	}
}

// DropCuts: a lost frame takes its connection with it, as on a real network. The client reads an
// abnormal close (not a clean one) and the frame never arrives.
func TestWSDropCutsEndsTheSession(t *testing.T) {
	noLeak(t)
	up := newWSUpstream(t)
	p := newWSProxy(t, up.url(), 1)
	p.SetFaults(ServerToClient, FrameFaults{Drop: 1, DropCuts: true})
	c := wsDial(t, p.URL(), nil)
	send(t, c, "x")
	ctx, cancel := context.WithTimeout(context.Background(), soon)
	defer cancel()
	_, data, err := c.Read(ctx)
	if err == nil {
		t.Fatalf("read %q through a dropping, cutting proxy", data)
	}
	if st := websocket.CloseStatus(err); st != -1 {
		t.Fatalf("client saw close status %d, want an abnormal end (no close frame): %v", st, err)
	}
	eventually(t, soon, "the session to end", func() bool { return p.Stats().Live == 0 })
	if st := p.Stats(); st.Cut != 1 || st.Dir[ServerToClient].Dropped != 1 || st.Dir[ServerToClient].Delivered != 0 {
		t.Fatalf("stats %+v, want 1 cut, 1 dropped, 0 delivered", st)
	}
}

func TestWSDuplicate(t *testing.T) {
	noLeak(t)
	up := newWSUpstream(t)
	p := newWSProxy(t, up.url(), 1)
	p.SetFaults(ClientToServer, FrameFaults{Duplicate: 1})
	c := wsDial(t, p.URL(), nil)
	send(t, c, "x", "y")
	got := recvN(t, c, 4, soon)
	if want := []string{"x", "x", "y", "y"}; !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestWSReorderSwapsNeighbours(t *testing.T) {
	noLeak(t)
	up := newWSUpstream(t)
	p := newWSProxy(t, up.url(), 1)
	p.SetFaults(ClientToServer, FrameFaults{Reorder: 1, ReorderWindow: 5 * time.Second})
	c := wsDial(t, p.URL(), nil)
	send(t, c, "1", "2", "3", "4")
	s := up.session(t, 0)
	eventually(t, soon, "4 frames upstream", func() bool { return len(s.received()) == 4 })
	if got, want := s.received(), []string{"2", "1", "4", "3"}; !slices.Equal(got, want) {
		t.Fatalf("upstream got %v, want %v", got, want)
	}
	// A held frame with no successor is flushed after the window.
	p.SetFaults(ClientToServer, FrameFaults{Reorder: 1, ReorderWindow: 30 * time.Millisecond})
	send(t, c, "lonely")
	eventually(t, soon, "the lonely frame", func() bool { return len(s.received()) == 5 })
}

func TestWSDelayReordersButLosesNothing(t *testing.T) {
	noLeak(t)
	up := newWSUpstream(t)
	p := newWSProxy(t, up.url(), 3)
	p.SetFaults(ClientToServer, FrameFaults{Delay: 0.5, MinDelay: 20 * time.Millisecond, MaxDelay: 60 * time.Millisecond})
	c := wsDial(t, p.URL(), nil)
	msgs := seq(60)
	send(t, c, msgs...)
	s := up.session(t, 0)
	eventually(t, soon, "all delayed frames", func() bool { return len(s.received()) == len(msgs) })
	got := s.received()
	if slices.Equal(got, msgs) {
		t.Fatal("delays reordered nothing")
	}
	sorted := slices.Clone(got)
	slices.SortFunc(sorted, func(a, b string) int { x, _ := strconv.Atoi(a); y, _ := strconv.Atoi(b); return x - y })
	if !slices.Equal(sorted, msgs) {
		t.Fatalf("delay lost or invented frames: %v", got)
	}
	if p.Stats().Dir[ClientToServer].Delayed == 0 {
		t.Fatal("no frame was delayed")
	}
}

// The same seed and the same frames give the same faults: a scenario replays from its seed.
func TestWSDecisionsReplayFromSeed(t *testing.T) {
	noLeak(t)
	up := newWSUpstream(t)
	run := func(seed uint64) []string {
		p, err := NewWS("replay", "127.0.0.1:0", up.url(), NewRand(seed))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = p.Close() }()
		p.SetFaults(ClientToServer, FrameFaults{Drop: 0.2, Duplicate: 0.2, Reorder: 0.2, ReorderWindow: 5 * time.Second})
		n := up.count()
		c := wsDial(t, p.URL(), nil)
		defer func() { _ = c.CloseNow() }()
		send(t, c, seq(100)...)
		// Every frame must have drawn its faults before they are switched off.
		eventually(t, soon, "100 frames through the reader", func() bool {
			return p.Stats().Dir[ClientToServer].Frames == 100
		})
		p.SetFaults(ClientToServer, FrameFaults{}) // the marker passes untouched
		send(t, c, "end")
		s := up.session(t, n)
		eventually(t, soon, "the end marker", func() bool { return slices.Contains(s.received(), "end") })
		got := s.received()
		return got[:slices.Index(got, "end")]
	}
	a, b, c := run(11), run(11), run(12)
	if !slices.Equal(a, b) {
		t.Fatalf("same seed, different faults:\n%v\n%v", a, b)
	}
	if slices.Equal(a, c) {
		t.Fatal("different seeds, identical faults")
	}
	if len(a) == 100 {
		t.Fatal("faults never fired")
	}
}

func TestWSCutSeversBothSidesAbruptly(t *testing.T) {
	noLeak(t)
	up := newWSUpstream(t)
	p := newWSProxy(t, up.url(), 1)
	c := wsDial(t, p.URL(), nil)
	send(t, c, "hi")
	recvN(t, c, 1, soon)
	if n := p.Cut(); n != 1 {
		t.Fatalf("Cut cut %d sessions", n)
	}
	ctx, cancel := context.WithTimeout(context.Background(), soon)
	defer cancel()
	_, _, err := c.Read(ctx)
	if err == nil || websocket.CloseStatus(err) != -1 {
		t.Fatalf("client after Cut: %v, want an abrupt close (no close frame)", err)
	}
	s := up.session(t, 0)
	<-s.done
	if websocket.CloseStatus(s.err()) != -1 {
		t.Fatalf("upstream after Cut: %v, want an abrupt close", s.err())
	}
	eventually(t, soon, "no live sessions", func() bool { return p.Stats().Live == 0 })
}

// Close codes are protocol: e.g. 4401 "token expired" must reach the client from the gateway.
func TestWSRelaysCloseCodes(t *testing.T) {
	noLeak(t)
	up := newWSUpstream(t)
	p := newWSProxy(t, up.url(), 1)

	c := wsDial(t, p.URL(), nil)
	send(t, c, "x")
	recvN(t, c, 1, soon)
	_ = c.Close(websocket.StatusCode(4001), "bye")
	s := up.session(t, 0)
	<-s.done
	if code := websocket.CloseStatus(s.err()); code != 4001 {
		t.Fatalf("upstream saw close %v (%v), want 4001", code, s.err())
	}

	c2 := wsDial(t, p.URL(), nil)
	send(t, c2, "x")
	recvN(t, c2, 1, soon)
	s2 := up.session(t, 1)
	closed := make(chan struct{})
	go func() { defer close(closed); _ = s2.conn.Close(websocket.StatusCode(4401), "token expired") }()
	ctx, cancel := context.WithTimeout(context.Background(), soon)
	defer cancel()
	_, _, err := c2.Read(ctx)
	var ce websocket.CloseError
	if !errors.As(err, &ce) || ce.Code != 4401 || ce.Reason != "token expired" {
		t.Fatalf("client saw %v, want the gateway's 4401 \"token expired\"", err)
	}
	<-closed
}

// A close frame with no status code (what browser and Node ws.close() send) is a clean close, not a
// vanished peer: it must arrive as the same status-less close (1005), in both directions.
func TestWSRelaysStatuslessClose(t *testing.T) {
	noLeak(t)
	up := newWSUpstream(t)
	p := newWSProxy(t, up.url(), 1)

	c := wsDial(t, p.URL(), nil)
	send(t, c, "x")
	recvN(t, c, 1, soon)
	_ = c.Close(websocket.StatusNoStatusRcvd, "") // an empty close payload on the wire
	s := up.session(t, 0)
	<-s.done
	if code := websocket.CloseStatus(s.err()); code != websocket.StatusNoStatusRcvd {
		t.Fatalf("upstream saw %v (%v), want a status-less close (1005), not an abort", code, s.err())
	}

	c2 := wsDial(t, p.URL(), nil)
	send(t, c2, "x")
	recvN(t, c2, 1, soon)
	s2 := up.session(t, 1)
	closed := make(chan struct{})
	go func() { defer close(closed); _ = s2.conn.Close(websocket.StatusNoStatusRcvd, "") }()
	ctx, cancel := context.WithTimeout(context.Background(), soon)
	defer cancel()
	if _, _, err := c2.Read(ctx); websocket.CloseStatus(err) != websocket.StatusNoStatusRcvd {
		t.Fatalf("client saw %v, want a status-less close (1005)", err)
	}
	<-closed
}

// An oversized message must reach the gateway so the gateway's own limit is what is tested.
func TestWSPassesLargeMessages(t *testing.T) {
	noLeak(t)
	up := newWSUpstream(t)
	p := newWSProxy(t, up.url(), 1)
	c := wsDial(t, p.URL(), nil)
	big := make([]byte, 3<<20)
	if err := c.Write(context.Background(), websocket.MessageBinary, big); err != nil {
		t.Fatal(err)
	}
	// The property is size, not speed: four masking passes over 3 MiB take ~1s plain but 7–9s
	// under -race on a loaded machine, so a 5s bound failed there without any proxy fault.
	got := recvN(t, c, 1, 60*time.Second)
	if len(got[0]) != len(big) {
		t.Fatalf("echoed %d bytes, want %d", len(got[0]), len(big))
	}
}

func TestWSPartitionStallsSessionsAndHandshakes(t *testing.T) {
	noLeak(t)
	up := newWSUpstream(t)
	p := newWSProxy(t, up.url(), 1)
	c := wsDial(t, p.URL(), nil)
	send(t, c, "before")
	recvN(t, c, 1, soon)
	s := up.session(t, 0)

	p.Partition()
	send(t, c, "during")
	time.Sleep(50 * time.Millisecond)
	if got := s.received(); len(got) != 1 {
		t.Fatalf("upstream got %v during the partition", got)
	}

	// A handshake during the partition stalls instead of failing fast.
	type dialResult struct {
		c   *websocket.Conn
		err error
	}
	res := make(chan dialResult, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), soon)
		defer cancel()
		c, resp, err := websocket.Dial(ctx, p.URL(), nil)
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
		res <- dialResult{c, err}
	}()
	select {
	case r := <-res:
		t.Fatalf("handshake completed during a partition: %v", r.err)
	case <-time.After(100 * time.Millisecond):
	}

	p.Heal()
	r := <-res
	if r.err != nil {
		t.Fatalf("held handshake after Heal: %v", r.err)
	}
	_ = r.c.CloseNow()
	eventually(t, soon, "the held frame upstream", func() bool { return len(s.received()) == 2 })
	if got := recvN(t, c, 1, soon); got[0] != "during" {
		t.Fatalf("after Heal got %v", got)
	}
}

// Across a partition nobody answers WebSocket pings — this is how a gateway's keepalive notices
// a dead client (and a client notices a dead gateway) instead of the proxy hiding it.
func TestWSPartitionLeavesPingsUnanswered(t *testing.T) {
	noLeak(t)
	up := newWSUpstream(t)
	p := newWSProxy(t, up.url(), 1)
	c := wsDial(t, p.URL(), nil)
	// coder/websocket only answers pongs while a Read is in progress; keep one running.
	readDone := make(chan struct{})
	go func() { defer close(readDone); _, _, _ = c.Read(context.Background()) }()
	ctx, cancel := context.WithTimeout(context.Background(), soon)
	if err := c.Ping(ctx); err != nil {
		t.Fatalf("ping before the partition: %v", err)
	}
	cancel()
	p.Partition()
	ctx, cancel = context.WithTimeout(context.Background(), 150*time.Millisecond)
	if err := c.Ping(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("ping across a partition: %v, want a timeout", err)
	}
	cancel()
	p.Heal()
	_ = c.CloseNow()
	<-readDone
}

func TestWSSetUpstreamRedirectsNewSessions(t *testing.T) {
	noLeak(t)
	a, b := newWSUpstream(t), newWSUpstream(t)
	p := newWSProxy(t, a.url(), 1)
	c1 := wsDial(t, p.URL(), nil)
	send(t, c1, "1")
	recvN(t, c1, 1, soon)
	p.SetUpstream(b.url())
	c2 := wsDial(t, p.URL(), nil)
	send(t, c2, "2")
	recvN(t, c2, 1, soon)
	if got := a.session(t, 0).received(); !slices.Equal(got, []string{"1"}) {
		t.Fatalf("a got %v", got)
	}
	if got := b.session(t, 0).received(); !slices.Equal(got, []string{"2"}) {
		t.Fatalf("b got %v", got)
	}
}

func TestWSCloseSeversSessions(t *testing.T) {
	noLeak(t)
	up := newWSUpstream(t)
	p, err := NewWS("close", "127.0.0.1:0", up.url(), NewRand(1))
	if err != nil {
		t.Fatal(err)
	}
	c := wsDial(t, p.URL(), nil)
	send(t, c, "x")
	recvN(t, c, 1, soon)
	p.Partition() // a session stuck in a partition must not block Close
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), soon)
	defer cancel()
	if _, _, err := c.Read(ctx); err == nil {
		t.Fatal("session survived Close")
	}
}

// Frames + Duplicated == Delivered + Dropped also when the Delay and Reorder timers fire around
// the moment the session ends: a frame whose timer fires as the session closes must be counted
// once, as delivered or dropped.
func TestWSAccountingHoldsWhenTimersFireAsTheSessionEnds(t *testing.T) {
	noLeak(t)
	up := newWSUpstream(t)
	p := newWSProxy(t, up.url(), 1)
	p.SetFaults(ServerToClient, FrameFaults{
		Delay: 0.5, MinDelay: 0, MaxDelay: 3 * time.Millisecond,
		Duplicate: 0.3, Reorder: 0.5, ReorderWindow: 2 * time.Millisecond,
	})
	msgs := make([]string, 40)
	for i := range msgs {
		msgs[i] = fmt.Sprintf("m%d", i)
	}
	for i := range 40 {
		c := wsDial(t, p.URL(), nil)
		send(t, c, msgs...)
		// The client's handshake is over a moment before the proxy has the session: a Cut then would miss it.
		eventually(t, soon, "the session", func() bool { return p.Stats().Live == 1 })
		time.Sleep(time.Duration(i%8) * 500 * time.Microsecond) // cut at a spread of moments
		p.Cut()
		eventually(t, soon, "the session to end", func() bool { return p.Stats().Live == 0 })
		_ = c.CloseNow()
		if st := p.Stats().Dir[ServerToClient]; st.Frames+st.Duplicated != st.Delivered+st.Dropped {
			t.Fatalf("after session %d: server→client stats %+v: frames+duplicated != delivered+dropped", i, st)
		}
	}
}

func TestWSFramesLostAtCloseCountAsDropped(t *testing.T) {
	noLeak(t)
	up := newWSUpstream(t)
	p := newWSProxy(t, up.url(), 1)
	p.SetFaults(ServerToClient, FrameFaults{Delay: 1, MinDelay: time.Hour, MaxDelay: time.Hour})
	c := wsDial(t, p.URL(), nil)
	send(t, c, "a", "b", "c")
	s := up.session(t, 0)
	eventually(t, soon, "3 frames upstream", func() bool { return len(s.received()) == 3 })
	eventually(t, soon, "3 echoes held in their delay", func() bool { return p.Stats().Dir[ServerToClient].Delayed == 3 })
	p.Cut()
	eventually(t, soon, "the session to end", func() bool { return p.Stats().Live == 0 })
	st := p.Stats().Dir[ServerToClient]
	if st.Delivered != 0 || st.Dropped != 3 || st.Frames+st.Duplicated != st.Delivered+st.Dropped {
		t.Fatalf("server→client stats %+v, want 3 frames, 0 delivered, 3 dropped", st)
	}
}

// With a StreamHeader, a client's faults follow the client, not the order clients happened to
// connect in, so a multi-client seed replays. Without one, sessions are named by accept order.
func TestWSKeyedStreamsReplayWhateverTheConnectOrder(t *testing.T) {
	noLeak(t)
	up := newWSUpstream(t)
	// run connects the named clients in order and returns what the upstream received from each.
	run := func(keyed bool, order ...string) map[string][]string {
		p, err := NewWS("keyed", "127.0.0.1:0", up.url(), NewRand(5))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = p.Close() }()
		p.SetFaults(ClientToServer, FrameFaults{Drop: 0.3})
		out := map[string][]string{}
		for _, who := range order {
			var hdr http.Header
			if keyed {
				hdr = http.Header{StreamHeader: {who}}
			}
			n, f0 := up.count(), p.Stats().Dir[ClientToServer].Frames
			c := wsDial(t, p.URL()+"/v1/ws?who="+who, hdr)
			send(t, c, seq(60)...)
			eventually(t, soon, who+"'s 60 frames through the reader", func() bool {
				return p.Stats().Dir[ClientToServer].Frames == f0+60
			})
			p.SetFaults(ClientToServer, FrameFaults{})
			send(t, c, "end")
			s := up.session(t, n)
			if s.query != "who="+who || s.header.Get(StreamHeader) != "" {
				t.Fatalf("upstream session: query %q, stream header %q (must not be forwarded)", s.query, s.header.Get(StreamHeader))
			}
			eventually(t, soon, who+"'s end marker", func() bool { return slices.Contains(s.received(), "end") })
			got := s.received()
			out[who] = got[:slices.Index(got, "end")]
			_ = c.CloseNow()
			p.SetFaults(ClientToServer, FrameFaults{Drop: 0.3})
		}
		return out
	}
	ab, ba := run(true, "alice", "bob"), run(true, "bob", "alice")
	for _, who := range []string{"alice", "bob"} {
		if !slices.Equal(ab[who], ba[who]) {
			t.Fatalf("%s's faults changed with the connect order:\n%v\n%v", who, ab[who], ba[who])
		}
		if len(ab[who]) == 60 {
			t.Fatalf("no faults fired for %s", who)
		}
	}
	if slices.Equal(ab["alice"], ab["bob"]) {
		t.Fatal("two keys drew the same faults")
	}
	// Unkeyed sessions are named by accept order: swapping the order swaps the faults.
	if u1, u2 := run(false, "alice", "bob"), run(false, "bob", "alice"); slices.Equal(u1["alice"], u2["alice"]) {
		t.Fatal("unkeyed sessions should follow accept order (this test would not notice keys being ignored)")
	}
}
