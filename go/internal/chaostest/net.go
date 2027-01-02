package chaostest

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
)

// NetStats counts what the network did.
type NetStats struct {
	Calls, Refused, Partitioned, DroppedReq, DroppedResp, Duplicated, Delayed, StreamsCut, KilledCalls int
	FrozenWaits, GatewayKilledMidWrite, GatewayKillLanded, DuplicateReplies                            int
	OneWayLost                                                                                         int // replies black-holed by a one-way partition
}

// Committed is one Commit RPC the owner answered "committed" — an acknowledgement that left the
// owner, whether or not it then reached the gateway. Every one must be in the log at RoomSeq.
type Committed struct {
	From      string
	Host      string
	RoomID    string
	RoomSeq   uint64
	ClientID  string
	ClientSeq uint64
	Body      *aetherv1.EventBody
}

// Net is an in-memory HTTP transport for Connect RPCs between named endpoints, built to run inside a
// testing/synctest bubble: every blocking point is a channel or a timer. Requests are delivered
// straight to the host's http.Handler (no sockets, no HTTP parsing, no connection pool), which is
// both what makes thousands of seeds affordable and what lets the transport fault each RPC
// individually — a TCP byte stream has no per-message analogue of drop/dup/reorder, but an RPC does.
//
// Faults, all drawn from the seeded Rand: drop a request, lose a reply (the call RAN), run a request
// twice, delay a request or a reply (concurrent calls then reorder), reset a stream at a random
// point, partition two endpoints (existing calls on the link are reset), kill a host (its calls are
// reset, new dials are refused), freeze a host (new calls and stream bytes wait for the thaw), and
// kill a CALLER at its next Commit (a gateway dying mid-write).
type Net struct {
	rng  *Rand
	prof *Profile

	mu          sync.Mutex
	hosts       map[string]*netHost
	blocked     map[[2]string]bool
	oneWay      map[[2]string]chan struct{} // (caller, host) whose replies are black-holed; closed on heal
	exempt      map[string]bool
	calls       map[*netCall]struct{}
	armed       map[string]netKill
	stats       NetStats
	committed   []Committed
	onCommitted func(Committed)
	served      map[[2]string]int // (caller, room) → Subscribe calls the host actually served
}

type netHost struct {
	h      http.Handler
	ctx    context.Context
	cancel context.CancelFunc
	gate   *Gate
}

type netKill struct {
	landProb float64
	fn       func()
}

type netCall struct {
	from, host string
	pw         *io.PipeWriter
	cancel     context.CancelFunc
	cut        chan struct{}
	once       sync.Once

	tmu   sync.Mutex
	timer *time.Timer
}

func (c *netCall) setTimer(t *time.Timer) { c.tmu.Lock(); c.timer = t; c.tmu.Unlock() }

func (c *netCall) stopTimer() {
	c.tmu.Lock()
	defer c.tmu.Unlock()
	if c.timer != nil {
		c.timer.Stop()
	}
}

func (c *netCall) reset() {
	c.once.Do(func() {
		close(c.cut)
		_ = c.pw.CloseWithError(errConnReset)
		c.cancel()
	})
}

// NewNet returns an empty network drawing faults from prof with rng.
func NewNet(rng *Rand, prof *Profile) *Net {
	return &Net{
		rng: rng, prof: prof,
		hosts:   map[string]*netHost{},
		blocked: map[[2]string]bool{},
		oneWay:  map[[2]string]chan struct{}{},
		exempt:  map[string]bool{},
		calls:   map[*netCall]struct{}{},
		armed:   map[string]netKill{},
		served:  map[[2]string]int{},
	}
}

// Serve makes h reachable at addr, replacing (and killing) any earlier incarnation there. gate may
// be nil. The returned kill func is Kill(addr) for this incarnation only.
func (n *Net) Serve(addr string, h http.Handler, gate *Gate) (kill func()) {
	if gate == nil {
		gate = NewGate()
	}
	ctx, cancel := context.WithCancel(context.Background())
	host := &netHost{h: h, ctx: ctx, cancel: cancel, gate: gate}
	n.mu.Lock()
	old := n.hosts[addr]
	n.hosts[addr] = host
	n.mu.Unlock()
	if old != nil {
		n.killHost(addr, old)
	}
	return func() { n.killHost(addr, host) }
}

// Kill takes the host at addr down: in-flight calls are reset, new calls refused.
func (n *Net) Kill(addr string) {
	n.mu.Lock()
	h := n.hosts[addr]
	n.mu.Unlock()
	if h != nil {
		n.killHost(addr, h)
	}
}

func (n *Net) killHost(addr string, h *netHost) {
	n.mu.Lock()
	if n.hosts[addr] == h {
		delete(n.hosts, addr)
	}
	var cut []*netCall
	for c := range n.calls {
		if c.host == addr {
			cut = append(cut, c)
		}
	}
	n.stats.KilledCalls += len(cut)
	n.mu.Unlock()
	h.cancel()
	for _, c := range cut {
		c.reset()
	}
}

// Exempt excludes endpoint `from` from the random per-call faults (it still sees partitions, kills
// and freezes). The harness's own control plane uses it.
func (n *Net) Exempt(from string) { n.mu.Lock(); n.exempt[from] = true; n.mu.Unlock() }

func canonLink(a, b string) [2]string {
	if a > b {
		a, b = b, a
	}
	return [2]string{a, b}
}

// Partition blocks a<->b; calls in flight on the link are reset.
func (n *Net) Partition(a, b string) {
	n.mu.Lock()
	n.blocked[canonLink(a, b)] = true
	var cut []*netCall
	for c := range n.calls {
		if canonLink(c.from, c.host) == canonLink(a, b) {
			cut = append(cut, c)
		}
	}
	n.mu.Unlock()
	for _, c := range cut {
		c.reset()
	}
}

// PartitionOneWay is an asymmetric partition: `from`'s requests still reach `host` and RUN there,
// but nothing comes back — a unary reply is lost and the caller hears nothing until its own deadline
// (or the heal, which resets the dead connection); a stream's bytes stop arriving, on streams already
// open as well as new ones. The gray failure a symmetric partition does not model: the owner acts on
// a commit whose caller never learns it landed.
func (n *Net) PartitionOneWay(from, host string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if _, ok := n.oneWay[[2]string{from, host}]; !ok {
		n.oneWay[[2]string{from, host}] = make(chan struct{})
	}
}

// blackhole returns the heal channel of a one-way partition on from→host's replies, or nil.
func (n *Net) blackhole(from, host string) <-chan struct{} {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.oneWay[[2]string{from, host}]
}

// Heal unblocks a<->b, both ways, including any one-way partition between them.
func (n *Net) Heal(a, b string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.blocked, canonLink(a, b))
	for _, k := range [][2]string{{a, b}, {b, a}} {
		if ch, ok := n.oneWay[k]; ok {
			close(ch)
			delete(n.oneWay, k)
		}
	}
}

// HealAll removes every partition.
func (n *Net) HealAll() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.blocked = map[[2]string]bool{}
	for k, ch := range n.oneWay {
		close(ch)
		delete(n.oneWay, k)
	}
}

// Partitioned reports whether a<->b is blocked.
func (n *Net) Partitioned(a, b string) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.blocked[canonLink(a, b)]
}

// CutFrom resets every call endpoint `from` has in flight — its process died.
func (n *Net) CutFrom(from string) {
	n.mu.Lock()
	var cut []*netCall
	for c := range n.calls {
		if c.from == from {
			cut = append(cut, c)
		}
	}
	n.mu.Unlock()
	for _, c := range cut {
		c.reset()
	}
}

// ArmKillCaller runs kill at `from`'s next Commit call: with probability landProb the commit reaches
// the owner first, otherwise it is lost with the caller. kill must not block.
func (n *Net) ArmKillCaller(from string, landProb float64, kill func()) {
	n.mu.Lock()
	n.armed[from] = netKill{landProb: landProb, fn: kill}
	n.mu.Unlock()
}

// DisarmAll clears every armed caller kill.
func (n *Net) DisarmAll() { n.mu.Lock(); n.armed = map[string]netKill{}; n.mu.Unlock() }

// OnCommitted registers a callback for every "committed" Commit reply that left an owner.
func (n *Net) OnCommitted(fn func(Committed)) { n.mu.Lock(); n.onCommitted = fn; n.mu.Unlock() }

// CommittedReplies returns every "committed" Commit reply that left an owner.
func (n *Net) CommittedReplies() []Committed {
	n.mu.Lock()
	defer n.mu.Unlock()
	return append([]Committed(nil), n.committed...)
}

// Stats returns the counters.
func (n *Net) Stats() NetStats { n.mu.Lock(); defer n.mu.Unlock(); return n.stats }

func (n *Net) count(fn func(*NetStats)) { n.mu.Lock(); fn(&n.stats); n.mu.Unlock() }

// ServedSubscribes is how many of from's Subscribe calls for room the host actually SERVED — its
// handler wrote at least one stream message (an event or a ready marker), as opposed to a refused
// dial, a partition, or an error-only reply such as FAILED_PRECONDITION not-owner. A relay may only
// report a room LIVE after a served subscribe, so a gateway's LIVE frames for a room can never
// outnumber this.
func (n *Net) ServedSubscribes(from, room string) int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.served[[2]string{from, room}]
}

// Client returns the connect.HTTPClient endpoint `from` dials through. Its faults are drawn from
// its own stream of the Net's seed ("net/<from>"), so one caller's draws never shift another's.
func (n *Net) Client(from string) *Endpoint {
	return &Endpoint{n: n, from: from, rng: n.rng.Derive("net/" + from)}
}

// Endpoint is one named caller on a Net. It implements connect.HTTPClient.
type Endpoint struct {
	n    *Net
	from string
	rng  *Rand
}

func isStream(path string) bool {
	return strings.HasSuffix(path, "/Subscribe") || strings.HasSuffix(path, "/SubscribeEphemeral")
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// Do implements connect.HTTPClient.
func (e *Endpoint) Do(req *http.Request) (*http.Response, error) {
	n := e.n
	ctx := req.Context()
	host := req.URL.Host
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	var body []byte
	if req.Body != nil {
		b, err := io.ReadAll(req.Body)
		_ = req.Body.Close()
		if err != nil {
			return nil, err
		}
		body = b
	}
	path := req.URL.Path
	stream := isStream(path)
	commit := strings.HasSuffix(path, "/Commit")

	n.mu.Lock()
	n.stats.Calls++
	exempt := n.exempt[e.from]
	kill, armed := n.armed[e.from]
	if armed && commit {
		delete(n.armed, e.from)
	}
	n.mu.Unlock()
	f := n.prof.Net()
	if exempt {
		f = NetFaults{}
	}

	if armed && commit {
		n.count(func(s *NetStats) { s.GatewayKilledMidWrite++ })
		if e.rng.Chance(kill.landProb) {
			if resp, err := n.roundTrip(ctx, e.from, host, req, body); err == nil {
				_, _ = io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				n.count(func(s *NetStats) { s.GatewayKillLanded++ })
			}
		}
		kill.fn()
		return nil, errConnReset
	}

	if e.rng.Chance(f.Delay) {
		n.count(func(s *NetStats) { s.Delayed++ })
		if err := sleepCtx(ctx, e.rng.Dur(f.MaxDelay)); err != nil {
			return nil, err
		}
	}
	if e.rng.Chance(f.DropRequest) {
		n.count(func(s *NetStats) { s.DroppedReq++ })
		return nil, errDropped
	}
	if !stream && e.rng.Chance(f.Duplicate) {
		// A retried request: the server runs it twice; the caller sees whichever reply came back.
		n.count(func(s *NetStats) { s.Duplicated++ })
		if first, err := n.roundTrip(ctx, e.from, host, req, body); err == nil {
			if data, rerr := io.ReadAll(first.Body); rerr == nil && commit {
				n.recordCommit(e.from, host, first, data)
			}
			_ = first.Body.Close()
		}
	}

	resp, err := n.roundTrip(ctx, e.from, host, req, body)
	if err != nil {
		return nil, err
	}
	if stream {
		if nb, ok := resp.Body.(*netBody); ok {
			nb.n, nb.from, nb.host = n, e.from, host
		}
		if e.rng.Chance(f.CutStream) {
			if c, ok := resp.Body.(*netBody); ok {
				c.call.setTimer(time.AfterFunc(e.rng.Dur(f.StreamLife), func() {
					if n.prof.Net().CutStream == 0 {
						return // healed meanwhile: a cut that was planned before must not come after
					}
					n.count(func(s *NetStats) { s.StreamsCut++ })
					c.call.reset()
				}))
			}
		}
		return resp, nil
	}

	data, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		return nil, err
	}
	if commit {
		n.recordCommit(e.from, host, resp, data)
	}
	if hole := n.blackhole(e.from, host); hole != nil {
		// The call ran; its reply is lost on the way back. Nothing arrives until the caller gives up
		// or the partition heals (and the dead connection is reset).
		n.count(func(s *NetStats) { s.OneWayLost++ })
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-hole:
			return nil, errConnReset
		}
	}
	if e.rng.Chance(f.DropResponse) {
		n.count(func(s *NetStats) { s.DroppedResp++ })
		return nil, errResponseLost
	}
	if e.rng.Chance(f.Delay) {
		n.count(func(s *NetStats) { s.Delayed++ })
		if err := sleepCtx(ctx, e.rng.Dur(f.MaxDelay)); err != nil {
			return nil, err
		}
	}
	resp.Body = io.NopCloser(bytes.NewReader(data))
	resp.ContentLength = int64(len(data))
	return resp, nil
}

// recordCommit decodes a unary Commit reply (Connect protocol, binary proto) and records it if it
// says "committed".
func (n *Net) recordCommit(from, host string, resp *http.Response, data []byte) {
	if resp.StatusCode != http.StatusOK {
		return
	}
	var cr aetherv1.CommitResponse
	if proto.Unmarshal(data, &cr) != nil {
		return
	}
	if cr.GetDuplicate() != nil {
		n.count(func(s *NetStats) { s.DuplicateReplies++ })
	}
	ev := cr.GetCommitted()
	if ev == nil {
		return
	}
	c := Committed{
		From: from, Host: host, RoomID: ev.GetRoomId(), RoomSeq: ev.GetRoomSeq(),
		ClientID: ev.GetOriginClientId(), ClientSeq: ev.GetOriginClientSeq(), Body: ev.GetBody(),
	}
	n.mu.Lock()
	n.committed = append(n.committed, c)
	fn := n.onCommitted
	n.mu.Unlock()
	if fn != nil {
		fn(c)
	}
}

// roundTrip delivers one request to the host's handler and returns once the response headers are
// committed (as net/http does), streaming the body through a pipe.
func (n *Net) roundTrip(
	ctx context.Context, from, addr string, req *http.Request, body []byte,
) (*http.Response, error) {
	n.mu.Lock()
	h := n.hosts[addr]
	blocked := n.blocked[canonLink(from, addr)]
	switch {
	case h == nil:
		n.stats.Refused++
	case blocked:
		n.stats.Partitioned++
	}
	n.mu.Unlock()
	if h == nil {
		return nil, errRefusedDial
	}
	if blocked {
		return nil, errUnreachable
	}

	// A frozen host accepts nothing until it wakes (a killed one fails its waiters).
	if h.gate.Frozen() {
		n.count(func(s *NetStats) { s.FrozenWaits++ })
	}
	if err := h.gate.Wait(ctx, h.ctx.Done()); err != nil {
		return nil, err
	}

	hctx, hcancel := context.WithCancel(h.ctx)
	stop := context.AfterFunc(ctx, hcancel)
	pr, pw := io.Pipe()
	call := &netCall{from: from, host: addr, pw: pw, cancel: hcancel, cut: make(chan struct{})}

	n.mu.Lock()
	alive := n.hosts[addr] == h && !n.blocked[canonLink(from, addr)]
	if alive {
		n.calls[call] = struct{}{}
	}
	n.mu.Unlock()
	if !alive {
		stop()
		hcancel()
		return nil, errConnReset
	}

	sreq := (&http.Request{
		Method:        req.Method,
		URL:           req.URL,
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
		Header:        req.Header.Clone(),
		Body:          io.NopCloser(bytes.NewReader(body)),
		ContentLength: int64(len(body)),
		Host:          req.Host,
		RemoteAddr:    from + ":0",
		RequestURI:    req.URL.RequestURI(),
	}).WithContext(hctx)
	// No compression: it is CPU the suite does not need, and correctness does not depend on it.
	for _, k := range []string{"Accept-Encoding", "Connect-Accept-Encoding", "Grpc-Accept-Encoding"} {
		sreq.Header.Del(k)
	}

	rw := &netRW{header: http.Header{}, pw: pw, ready: make(chan struct{})}
	if strings.HasSuffix(req.URL.Path, "/Subscribe") {
		if room, ok := subscribeRoom(body); ok {
			key := [2]string{from, room}
			rw.onServed = func() { n.mu.Lock(); n.served[key]++; n.mu.Unlock() }
		}
	}
	go func() {
		h.h.ServeHTTP(rw, sreq)
		rw.finish()
	}()

	release := func() {
		stop()
		hcancel()
		n.mu.Lock()
		delete(n.calls, call)
		n.mu.Unlock()
	}
	select {
	case <-rw.ready:
	case <-call.cut:
		release()
		return nil, errConnReset
	case <-ctx.Done():
		call.reset()
		release()
		return nil, ctx.Err()
	}
	// The reply leaves a frozen host only once it wakes.
	if err := h.gate.Wait(ctx, call.cut); err != nil {
		call.reset()
		release()
		return nil, err
	}
	return &http.Response{
		Status:        http.StatusText(rw.status),
		StatusCode:    rw.status,
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
		Header:        rw.snap,
		Body:          &netBody{pr: pr, call: call, gate: h.gate, ctx: ctx, release: release},
		ContentLength: -1,
		Request:       req,
	}, nil
}

// netRW is the server side of one call: headers are committed on the first WriteHeader/Write/Flush,
// and the body streams through an unbuffered pipe (a write parks until the client reads it — the
// backpressure a real stream has, and durably blocking under synctest).
type netRW struct {
	header http.Header
	pw     *io.PipeWriter
	once   sync.Once
	ready  chan struct{}
	status int
	snap   http.Header

	// Stream-envelope scan (Subscribe only): onServed fires once, at the first data envelope.
	onServed func()
	hdr      [5]byte
	hn       int
	skip     uint32
}

func (w *netRW) Header() http.Header { return w.header }

func (w *netRW) WriteHeader(code int) {
	w.once.Do(func() {
		w.status = code
		w.snap = w.header.Clone()
		close(w.ready)
	})
}

func (w *netRW) Write(b []byte) (int, error) {
	w.WriteHeader(http.StatusOK)
	if w.onServed != nil {
		w.scan(b)
	}
	return w.pw.Write(b)
}

// scan walks Connect stream envelopes (1 flag byte, 4 length bytes, payload) and fires onServed at
// the first one that is not the end-of-stream envelope (flag 0x02).
func (w *netRW) scan(b []byte) {
	for len(b) > 0 && w.onServed != nil {
		if w.skip > 0 {
			k := min(uint32(len(b)), w.skip)
			w.skip -= k
			b = b[k:]
			continue
		}
		k := copy(w.hdr[w.hn:], b)
		w.hn += k
		b = b[k:]
		if w.hn < len(w.hdr) {
			return
		}
		w.hn = 0
		w.skip = binary.BigEndian.Uint32(w.hdr[1:])
		if w.hdr[0]&0x02 == 0 {
			w.onServed()
			w.onServed = nil
		}
	}
}

// subscribeRoom decodes the room of an enveloped (Connect streaming) SubscribeRequest body.
func subscribeRoom(body []byte) (string, bool) {
	if len(body) < 5 {
		return "", false
	}
	size := binary.BigEndian.Uint32(body[1:5])
	if uint64(len(body)-5) < uint64(size) {
		return "", false
	}
	var m aetherv1.SubscribeRequest
	if proto.Unmarshal(body[5:5+size], &m) != nil {
		return "", false
	}
	return m.GetRoomId(), true
}

func (w *netRW) Flush() { w.WriteHeader(http.StatusOK) }

func (w *netRW) finish() {
	w.WriteHeader(http.StatusOK)
	_ = w.pw.Close()
}

// netBody is the client side of a call's body. Reads from a frozen host park until it wakes.
type netBody struct {
	pr      *io.PipeReader
	call    *netCall
	gate    *Gate
	ctx     context.Context
	release func()
	once    sync.Once

	n          *Net // set for streams: a one-way partition darkens them
	from, host string
}

func (b *netBody) Read(p []byte) (int, error) {
	if err := b.gate.Wait(b.ctx, b.call.cut); err != nil {
		return 0, errConnReset
	}
	if b.n != nil {
		if hole := b.n.blackhole(b.from, b.host); hole != nil {
			b.n.count(func(s *NetStats) { s.OneWayLost++ })
			select {
			case <-b.ctx.Done():
			case <-b.call.cut:
			case <-hole:
			}
			return 0, errConnReset // the stream went dark; whatever ends the wait, it is dead
		}
	}
	return b.pr.Read(p)
}

func (b *netBody) Close() error {
	b.once.Do(func() {
		b.call.stopTimer()
		_ = b.pr.Close()
		b.release()
	})
	return nil
}
