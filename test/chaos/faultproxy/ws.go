package faultproxy

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
)

// Direction is one way through a WSProxy.
type Direction int

const (
	// ClientToServer is client → gateway (ClientMessage frames).
	ClientToServer Direction = iota
	// ServerToClient is gateway → client (ServerMessage frames).
	ServerToClient
)

func (d Direction) String() string {
	if d == ClientToServer {
		return "c2s"
	}
	return "s2c"
}

// FrameFaults are per-frame fault probabilities for one direction of a WSProxy. Each frame draws
// its decisions, in this order, from its direction's seeded stream: Drop, then Duplicate, then
// Delay, then Reorder.
type FrameFaults struct {
	Drop      float64 // the frame is never delivered
	Duplicate float64 // the frame is delivered twice
	Delay     float64 // the frame is delivered after a uniform [MinDelay, MaxDelay] (later frames overtake it)
	Reorder   float64 // the frame is held and delivered right after the next frame (or after ReorderWindow)

	MinDelay, MaxDelay time.Duration
	// ReorderWindow bounds how long a frame held for reordering waits for a successor. Default 20ms.
	ReorderWindow time.Duration
}

func (f FrameFaults) any() bool { return f.Drop > 0 || f.Duplicate > 0 || f.Delay > 0 || f.Reorder > 0 }

// WSDirStats counts frame outcomes in one direction.
type WSDirStats struct {
	Frames, Delivered, Dropped, Duplicated, Delayed, Reordered int64
}

// WSStats counts what a WSProxy has done.
type WSStats struct {
	Sessions int64 // sessions established
	Live     int   // sessions currently open
	Refused  int64 // handshakes refused (RefuseNew or upstream unreachable/refusing)
	Cut      int64 // sessions cut (Cut)
	Dir      [2]WSDirStats
}

// WSProxy is a WebSocket frame proxy between clients and a gateway. It terminates each client's
// WebSocket, dials the gateway with the same path, query, auth headers and subprotocols, and
// forwards each message (binary or text) as one frame, so faults hit individual protocol messages:
// drop, duplicate, delay and reorder per direction with seeded probabilities ([WSProxy.SetFaults]),
// plus [WSProxy.Cut] (sever every session abruptly) and [WSProxy.Partition] (stop reading and
// writing both sides, so frames stall and WebSocket pings go unanswered; new handshakes stall too)
// until [WSProxy.Heal].
//
// A gateway's refusal of the upgrade (e.g. 401 for a bad token) is passed back to the client
// with its status, so sign-in scenarios behave the same through the proxy.
type WSProxy struct {
	name      string
	ln        net.Listener
	srv       *http.Server
	dialer    *http.Client
	rng       *Rand
	hole      *gate
	readLimit int64
	done      chan struct{}

	mu       sync.Mutex
	upstream string // ws://host:port
	faults   [2]FrameFaults
	refuse   bool
	sessions map[*wsSession]struct{}
	nextID   uint64
	closed   bool

	nSessions, nRefused, nCut atomic.Int64
	dir                       [2]dirCounters

	wg sync.WaitGroup // live sessions
}

type dirCounters struct{ frames, delivered, dropped, duplicated, delayed, reordered atomic.Int64 }

// DefaultWSReadLimit is the largest message a WSProxy relays. It is far above the gateway's own
// cap so that oversized-message scenarios are judged by the gateway, not by the proxy.
const DefaultWSReadLimit = 16 << 20

const (
	wsQueue        = 32 // frames buffered per direction: keeps slow-client backpressure reaching the gateway
	wsDialTimeout  = 10 * time.Second
	wsCloseTimeout = 5 * time.Second
	defaultWindow  = 20 * time.Millisecond
)

// NewWS starts a WebSocket proxy on listen (e.g. "127.0.0.1:0") in front of the gateway at
// upstream (e.g. "ws://127.0.0.1:8080"; the client's request path and query are appended).
func NewWS(name, listen, upstream string, rng *Rand) (*WSProxy, error) {
	ln, err := net.Listen("tcp", listen)
	if err != nil {
		return nil, fmt.Errorf("faultproxy %s: listen: %w", name, err)
	}
	p := &WSProxy{
		name:      name,
		ln:        ln,
		rng:       rng.Derive("ws/" + name),
		hole:      newGate(),
		readLimit: DefaultWSReadLimit,
		done:      make(chan struct{}),
		upstream:  strings.TrimSuffix(upstream, "/"),
		sessions:  map[*wsSession]struct{}{},
	}
	p.srv = &http.Server{Handler: p, ReadHeaderTimeout: 10 * time.Second}
	p.dialer = &http.Client{Transport: &http.Transport{
		Proxy: nil,
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			var d net.Dialer
			c, err := d.DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			return newGatedConn(c, p.hole), nil
		},
	}}
	// Both legs run over gated connections, so a Partition stops WebSocket control frames
	// (pings, pongs, closes) as well as messages.
	go func() { _ = p.srv.Serve(gatedListener{Listener: ln, g: p.hole}) }()
	return p, nil
}

// URL is the ws:// base URL clients should use instead of the gateway's.
func (p *WSProxy) URL() string { return "ws://" + p.ln.Addr().String() }

// SetUpstream points sessions established from now on at another gateway.
func (p *WSProxy) SetUpstream(upstream string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.upstream = strings.TrimSuffix(upstream, "/")
}

// SetFaults sets the frame faults for one direction, for live and future sessions.
func (p *WSProxy) SetFaults(d Direction, f FrameFaults) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.faults[d] = f
}

// RefuseNew makes new handshakes fail with 503 (a gateway that is down or draining).
func (p *WSProxy) RefuseNew(on bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.refuse = on
}

// Partition stalls every session and every new handshake until Heal.
func (p *WSProxy) Partition() { p.hole.Close() }

// Heal ends a Partition and a RefuseNew. Frame faults stay.
func (p *WSProxy) Heal() {
	p.RefuseNew(false)
	p.hole.Open()
}

// Clear returns the proxy to plain pass-through.
func (p *WSProxy) Clear() {
	p.SetFaults(ClientToServer, FrameFaults{})
	p.SetFaults(ServerToClient, FrameFaults{})
	p.Heal()
}

// Cut severs every live session on both sides without a close handshake (as a dropped TCP
// connection would) and reports how many it cut.
func (p *WSProxy) Cut() int {
	p.mu.Lock()
	live := make([]*wsSession, 0, len(p.sessions))
	for s := range p.sessions {
		live = append(live, s)
	}
	p.mu.Unlock()
	for _, s := range live {
		s.abort()
	}
	p.nCut.Add(int64(len(live)))
	return len(live)
}

// Stats returns the proxy's counters.
func (p *WSProxy) Stats() WSStats {
	p.mu.Lock()
	live := len(p.sessions)
	p.mu.Unlock()
	st := WSStats{Sessions: p.nSessions.Load(), Live: live, Refused: p.nRefused.Load(), Cut: p.nCut.Load()}
	for d := range p.dir {
		c := &p.dir[d]
		st.Dir[d] = WSDirStats{
			Frames: c.frames.Load(), Delivered: c.delivered.Load(), Dropped: c.dropped.Load(),
			Duplicated: c.duplicated.Load(), Delayed: c.delayed.Load(), Reordered: c.reordered.Load(),
		}
	}
	return st
}

// Close stops the proxy and severs every session.
func (p *WSProxy) Close() error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	p.mu.Unlock()
	close(p.done)
	err := p.srv.Close()
	p.Cut()
	p.wg.Wait()
	p.dialer.CloseIdleConnections()
	return err
}

// handshake headers coder/websocket sets itself; everything else (auth, cookies, X-*) is relayed.
var wsOwnHeaders = map[string]bool{
	"Host": true, "Connection": true, "Upgrade": true, "Sec-Websocket-Key": true,
	"Sec-Websocket-Version": true, "Sec-Websocket-Extensions": true, "Sec-Websocket-Protocol": true,
	"Content-Length": true, "Te": true, "Trailer": true, "Transfer-Encoding": true, "Keep-Alive": true,
}

// ServeHTTP implements http.Handler: one call per client session, returning when it ends.
func (p *WSProxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	ctx, stop := mergeDone(r.Context(), p.done)
	defer stop()
	if !p.hole.Wait(ctx.Done()) { // a partition swallows the handshake
		return
	}
	p.mu.Lock()
	refuse, upstream, closed := p.refuse, p.upstream, p.closed
	p.mu.Unlock()
	if refuse || closed {
		p.nRefused.Add(1)
		http.Error(w, "faultproxy: refusing new sessions", http.StatusServiceUnavailable)
		return
	}

	hdr := http.Header{}
	for k, vs := range r.Header {
		if !wsOwnHeaders[http.CanonicalHeaderKey(k)] {
			hdr[k] = vs
		}
	}
	dctx, cancel := context.WithTimeout(ctx, wsDialTimeout)
	up, resp, err := websocket.Dial(dctx, upstream+r.URL.RequestURI(), &websocket.DialOptions{
		HTTPClient:   p.dialer,
		HTTPHeader:   hdr,
		Subprotocols: subprotocols(r),
	})
	cancel()
	if resp != nil && resp.Body != nil { // a copy of at most 1 KiB (coder/websocket), safe to read after close
		defer func() { _ = resp.Body.Close() }()
	}
	if err != nil {
		p.nRefused.Add(1)
		if resp != nil && resp.StatusCode != http.StatusSwitchingProtocols {
			relayRefusal(w, resp)
			return
		}
		http.Error(w, "faultproxy: upstream unreachable: "+err.Error(), http.StatusBadGateway)
		return
	}
	var acceptProtos []string
	if sp := up.Subprotocol(); sp != "" {
		acceptProtos = []string{sp}
	}
	client, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true, Subprotocols: acceptProtos})
	if err != nil {
		_ = up.CloseNow()
		return
	}
	client.SetReadLimit(p.readLimit)
	up.SetReadLimit(p.readLimit)

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		_ = client.CloseNow()
		_ = up.CloseNow()
		return
	}
	p.nextID++
	sctx, scancel := context.WithCancel(context.Background())
	s := &wsSession{p: p, id: p.nextID, client: client, up: up, ctx: sctx, cancel: scancel}
	p.sessions[s] = struct{}{}
	p.wg.Add(1)
	p.mu.Unlock()
	p.nSessions.Add(1)
	s.run()
}

func subprotocols(r *http.Request) []string {
	var out []string
	for _, v := range r.Header.Values("Sec-WebSocket-Protocol") {
		for _, sp := range strings.Split(v, ",") {
			if sp = strings.TrimSpace(sp); sp != "" {
				out = append(out, sp)
			}
		}
	}
	return out
}

func relayRefusal(w http.ResponseWriter, resp *http.Response) {
	for _, k := range []string{"Content-Type", "Www-Authenticate"} {
		if v := resp.Header.Get(k); v != "" {
			w.Header().Set(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	if resp.Body != nil {
		_, _ = io.Copy(w, io.LimitReader(resp.Body, 1024))
	}
}

// wsSession is one proxied client session: the accepted client conn and the gateway conn.
type wsSession struct {
	p          *WSProxy
	id         uint64
	client, up *websocket.Conn
	ctx        context.Context
	cancel     context.CancelFunc
	once       sync.Once
}

type wsFrame struct {
	typ   websocket.MessageType
	data  []byte
	close *websocket.CloseError // non-nil: relay this close instead of a message
}

func (s *wsSession) run() {
	defer s.p.wg.Done()
	defer func() {
		s.p.mu.Lock()
		delete(s.p.sessions, s)
		s.p.mu.Unlock()
	}()
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); s.pump(ClientToServer, s.client, s.up) }()
	go func() { defer wg.Done(); s.pump(ServerToClient, s.up, s.client) }()
	wg.Wait()
	s.abort()
}

// abort severs both sides at once, without a close handshake.
func (s *wsSession) abort() {
	s.once.Do(func() {
		s.cancel()
		_ = s.client.CloseNow()
		_ = s.up.CloseNow()
	})
}

func (s *wsSession) faults(d Direction) FrameFaults {
	s.p.mu.Lock()
	defer s.p.mu.Unlock()
	return s.p.faults[d]
}

// pump relays src → dst for direction d: a reader that applies the frame faults and a writer that
// delivers in queue order. Partitions act beneath both, on the gated connections.
func (s *wsSession) pump(d Direction, src, dst *websocket.Conn) {
	rng := s.p.rng.Derive(fmt.Sprintf("s%d/%s", s.id, d))
	cnt := &s.p.dir[d]
	out := make(chan wsFrame, wsQueue)
	enqueue := func(f wsFrame) {
		select {
		case out <- f:
		case <-s.ctx.Done():
		}
	}

	var writer sync.WaitGroup
	writer.Add(1)
	go func() {
		defer writer.Done()
		for {
			var f wsFrame
			select {
			case f = <-out:
			case <-s.ctx.Done():
				return
			}
			if f.close != nil {
				// Relay the peer's close handshake, then end the session.
				cctx, cancel := context.WithTimeout(context.Background(), wsCloseTimeout)
				go func() { <-cctx.Done(); s.abort() }()
				_ = dst.Close(f.close.Code, f.close.Reason)
				cancel()
				s.abort()
				return
			}
			if err := dst.Write(s.ctx, f.typ, f.data); err != nil {
				s.abort()
				return
			}
			cnt.delivered.Add(1)
		}
	}()
	defer writer.Wait()

	// held is the frame waiting to be overtaken (Reorder); its timer flushes it if no successor
	// comes. mu orders the reader's and the timer's enqueues.
	var (
		mu    sync.Mutex
		held  *wsFrame
		timer *time.Timer
	)
	flushHeld := func() {
		mu.Lock()
		defer mu.Unlock()
		if held != nil {
			enqueue(*held)
			held = nil
		}
	}
	defer func() {
		mu.Lock()
		if timer != nil {
			timer.Stop()
		}
		mu.Unlock()
	}()

	for {
		typ, data, err := src.Read(s.ctx)
		if err != nil {
			var ce websocket.CloseError
			if errors.As(err, &ce) && ce.Code != websocket.StatusNoStatusRcvd {
				flushHeld()
				enqueue(wsFrame{close: &ce})
			} else {
				s.abort() // the peer vanished without a close frame: so does the other side
			}
			return
		}
		cnt.frames.Add(1)
		f := wsFrame{typ: typ, data: data}
		ff := s.faults(d)
		if !ff.any() {
			mu.Lock()
			if held != nil { // a frame still waiting to be overtaken: this one goes first
				timer.Stop()
				enqueue(f)
				enqueue(*held)
				held = nil
			} else {
				enqueue(f)
			}
			mu.Unlock()
			continue
		}
		if rng.Chance(ff.Drop) {
			cnt.dropped.Add(1)
			continue
		}
		copies := 1
		if rng.Chance(ff.Duplicate) {
			cnt.duplicated.Add(1)
			copies = 2
		}
		if rng.Chance(ff.Delay) {
			cnt.delayed.Add(int64(copies))
			delay := rng.Between(ff.MinDelay, ff.MaxDelay)
			for range copies {
				time.AfterFunc(delay, func() { enqueue(f) })
			}
			continue
		}
		reorder := rng.Chance(ff.Reorder)
		mu.Lock()
		if held != nil {
			timer.Stop()
			for range copies {
				enqueue(f)
			}
			enqueue(*held)
			held = nil
			mu.Unlock()
			continue
		}
		if reorder {
			cnt.reordered.Add(1)
			h := f
			held = &h
			for range copies - 1 { // a duplicate goes out now; the original is the one overtaken
				enqueue(f)
			}
			window := ff.ReorderWindow
			if window <= 0 {
				window = defaultWindow
			}
			timer = time.AfterFunc(window, flushHeld)
			mu.Unlock()
			continue
		}
		for range copies {
			enqueue(f)
		}
		mu.Unlock()
	}
}
