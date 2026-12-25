package faultproxy

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

const (
	tcpChunk     = 32 << 10 // read size per chunk
	tcpQueue     = 64       // chunks buffered per direction before the reader backpressures
	tcpDialLimit = 5 * time.Second
)

// TCPProxy forwards every TCP connection accepted on its listener to a target address. It is
// protocol-agnostic, so it fronts Redis, an owner's h2c RPC listener, or any other byte stream.
//
// Faults:
//   - [TCPProxy.SetLatency]: each chunk is delivered base+jitter after it was read, never
//     overtaking an earlier chunk of the same direction (TCP stays ordered).
//   - [TCPProxy.RefuseNew]: new connections are reset as soon as they are accepted.
//   - [TCPProxy.ResetAll]: every live connection is reset (RST) on both sides.
//   - [TCPProxy.Blackhole]: a partition. Bytes already in flight and bytes sent from now on are
//     held, not delivered, and so is the end of a stream: a FIN (half-close) or an abort (RST) from
//     one side does not reach the other until Heal, exactly like bytes. New connections are
//     accepted but not connected upstream: connect() itself SUCCEEDS during a blackhole (the
//     proxy's kernel completes the handshake), then nothing flows — a client sees a hung
//     connection, not a refused one. The proxy keeps reading only until its per-direction buffer
//     is full, then the sender sees TCP backpressure, as it would on a real partition.
//   - [TCPProxy.Heal] ends a blackhole and a refusal: held bytes are delivered in order and
//     waiting connections are dialled upstream. Latency is a separate knob ([TCPProxy.Clear]
//     resets everything).
type TCPProxy struct {
	name string
	ln   net.Listener
	rng  *Rand
	hole *gate

	mu      sync.Mutex
	target  string
	latency time.Duration
	jitter  time.Duration
	refuse  bool
	conns   map[*tcpConn]struct{}
	nextID  uint64
	closed  bool

	accepted, refused, resets atomic.Int64
	bytesUp, bytesDown        atomic.Int64

	wg sync.WaitGroup
}

// TCPStats counts what a TCPProxy has done.
type TCPStats struct {
	Accepted  int64 // connections accepted and kept
	Refused   int64 // connections reset on accept (RefuseNew)
	Resets    int64 // live connections reset (ResetAll)
	Live      int   // connections currently open
	BytesUp   int64 // bytes delivered client → target
	BytesDown int64 // bytes delivered target → client
}

// NewTCP starts a proxy listening on listen (e.g. "127.0.0.1:0") that forwards to target.
// name labels its fault decisions and must be unique within a scenario.
//
// Replay caveat: a connection's decision streams are named by accept order (a byte stream carries
// no client identity to key them by), so a seed replays a connection's faults only when its
// clients connect in the same order. Give each (client process, target) link its own TCPProxy:
// then accept order is that one process's dial order, which is usually deterministic.
func NewTCP(name, listen, target string, rng *Rand) (*TCPProxy, error) {
	ln, err := net.Listen("tcp", listen)
	if err != nil {
		return nil, fmt.Errorf("faultproxy %s: listen: %w", name, err)
	}
	p := &TCPProxy{
		name:   name,
		ln:     ln,
		rng:    rng.Derive("tcp/" + name),
		hole:   newGate(),
		target: target,
		conns:  map[*tcpConn]struct{}{},
	}
	p.wg.Add(1)
	go p.acceptLoop()
	return p, nil
}

// Addr is the host:port clients should dial instead of the target.
func (p *TCPProxy) Addr() string { return p.ln.Addr().String() }

// SetTarget redirects connections accepted from now on (e.g. to a restarted service on a new
// port). Live connections keep their upstream.
func (p *TCPProxy) SetTarget(target string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.target = target
}

// SetLatency delays every chunk by base plus a uniform [0, jitter] drawn per chunk.
func (p *TCPProxy) SetLatency(base, jitter time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.latency, p.jitter = base, jitter
}

// RefuseNew makes newly accepted connections be reset immediately (a dead or overloaded peer).
func (p *TCPProxy) RefuseNew(on bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.refuse = on
}

// Blackhole partitions the link: nothing is delivered in either direction until Heal — no bytes,
// no half-close and no reset. New connections still complete connect() (see [TCPProxy]).
func (p *TCPProxy) Blackhole() { p.hole.Close() }

// Heal ends a Blackhole and a RefuseNew.
func (p *TCPProxy) Heal() {
	p.RefuseNew(false)
	p.hole.Open()
}

// Clear returns the proxy to plain pass-through: no latency, no refusal, no partition.
func (p *TCPProxy) Clear() {
	p.SetLatency(0, 0)
	p.Heal()
}

// ResetAll resets every live connection on both sides and reports how many it reset.
func (p *TCPProxy) ResetAll() int {
	p.mu.Lock()
	live := make([]*tcpConn, 0, len(p.conns))
	for c := range p.conns {
		live = append(live, c)
	}
	p.mu.Unlock()
	for _, c := range live {
		c.reset()
	}
	p.resets.Add(int64(len(live)))
	return len(live)
}

// Stats returns the proxy's counters.
func (p *TCPProxy) Stats() TCPStats {
	p.mu.Lock()
	live := len(p.conns)
	p.mu.Unlock()
	return TCPStats{
		Accepted:  p.accepted.Load(),
		Refused:   p.refused.Load(),
		Resets:    p.resets.Load(),
		Live:      live,
		BytesUp:   p.bytesUp.Load(),
		BytesDown: p.bytesDown.Load(),
	}
}

// Close stops listening, resets every live connection and waits for all proxy goroutines.
func (p *TCPProxy) Close() error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	p.mu.Unlock()
	err := p.ln.Close()
	p.ResetAll()
	p.wg.Wait()
	return err
}

func (p *TCPProxy) acceptLoop() {
	defer p.wg.Done()
	for {
		nc, err := p.ln.Accept()
		if err != nil {
			return // listener closed
		}
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			resetConn(nc)
			return
		}
		if p.refuse {
			p.mu.Unlock()
			p.refused.Add(1)
			resetConn(nc)
			continue
		}
		p.nextID++
		ctx, cancel := context.WithCancel(context.Background())
		c := &tcpConn{p: p, id: p.nextID, client: nc, ctx: ctx, cancel: cancel}
		p.conns[c] = struct{}{}
		p.wg.Add(1)
		p.mu.Unlock()
		p.accepted.Add(1)
		go c.serve()
	}
}

func (p *TCPProxy) delay(r *Rand) time.Duration {
	p.mu.Lock()
	base, jitter := p.latency, p.jitter
	p.mu.Unlock()
	if base <= 0 && jitter <= 0 {
		return 0
	}
	return base + r.Between(0, jitter)
}

// tcpConn is one proxied connection: the accepted client side and, once dialled, the upstream.
type tcpConn struct {
	p      *TCPProxy
	id     uint64
	client net.Conn
	ctx    context.Context
	cancel context.CancelFunc

	mu       sync.Mutex
	upstream net.Conn
}

func (c *tcpConn) serve() {
	defer c.p.wg.Done()
	defer func() {
		c.p.mu.Lock()
		delete(c.p.conns, c)
		c.p.mu.Unlock()
		c.cancel()
		_ = c.client.Close()
		c.mu.Lock()
		if c.upstream != nil {
			_ = c.upstream.Close()
		}
		c.mu.Unlock()
	}()

	// A partition holds new connections before they reach the target, like a SYN lost in flight.
	if !c.p.hole.Wait(c.ctx.Done()) {
		return
	}
	c.p.mu.Lock()
	target := c.p.target
	c.p.mu.Unlock()
	d := net.Dialer{Timeout: tcpDialLimit}
	up, err := d.DialContext(c.ctx, "tcp", target)
	if err != nil {
		resetConn(c.client)
		return
	}
	c.mu.Lock()
	c.upstream = up
	c.mu.Unlock()
	if c.ctx.Err() != nil { // reset while dialling
		resetConn(up)
		return
	}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		c.pipe(c.client, up, &c.p.bytesUp, c.p.rng.Derive(fmt.Sprintf("c%d/up", c.id)))
	}()
	go func() {
		defer wg.Done()
		c.pipe(up, c.client, &c.p.bytesDown, c.p.rng.Derive(fmt.Sprintf("c%d/down", c.id)))
	}()
	wg.Wait()
}

// reset aborts both sides with RST and stops the pipes.
func (c *tcpConn) reset() {
	c.cancel()
	resetConn(c.client)
	c.mu.Lock()
	if c.upstream != nil {
		resetConn(c.upstream)
	}
	c.mu.Unlock()
}

type chunk struct {
	data []byte
	at   time.Time // when it was read
	// err, when non-nil, marks the end of the stream (io.EOF = orderly half-close, anything else
	// an abort). It travels through the delay line and the partition gate like data, so a peer
	// never learns of a close sooner than it would learn of a byte sent at the same moment.
	err error
}

// pipe copies src → dst through a delay line. A reader goroutine timestamps chunks into a bounded
// queue; this goroutine delivers each one no earlier than its read time plus the drawn delay, and
// only while the partition gate is open.
func (c *tcpConn) pipe(src, dst net.Conn, counter *atomic.Int64, r *Rand) {
	q := make(chan chunk, tcpQueue)
	go func() {
		defer close(q)
		for {
			buf := make([]byte, tcpChunk)
			n, err := src.Read(buf)
			if n > 0 {
				select {
				case q <- chunk{data: buf[:n], at: time.Now()}:
				case <-c.ctx.Done():
					return
				}
			}
			if err != nil {
				select {
				case q <- chunk{err: err, at: time.Now()}:
				case <-c.ctx.Done():
				}
				return
			}
		}
	}()

	// One goroutine writes the chunks in queue order, so a short delay drawn for a later chunk can
	// never deliver it before an earlier one: jitter changes timing, never order.
	for ch := range q {
		due := ch.at.Add(c.p.delay(r))
		if !sleepCtx(c.ctx, time.Until(due)) || !c.p.hole.Wait(c.ctx.Done()) {
			drain(q)
			return
		}
		if ch.err != nil {
			if errors.Is(ch.err, io.EOF) {
				// Orderly close: pass the half-close on and let the other direction finish.
				if tc, ok := dst.(*net.TCPConn); ok {
					_ = tc.CloseWrite()
				}
				drain(q)
				return
			}
			c.reset() // the source failed abruptly: fail the other side the same way
			drain(q)
			return
		}
		if _, err := dst.Write(ch.data); err != nil {
			c.reset()
			drain(q)
			return
		}
		counter.Add(int64(len(ch.data)))
	}
}

// drain discards the rest of q so its reader goroutine can exit.
func drain(q <-chan chunk) {
	for range q { //nolint:revive // intentionally empty: drain until the reader closes q
	}
}

// resetConn closes a TCP connection with SO_LINGER 0, so the peer sees a reset, not a FIN.
func resetConn(nc net.Conn) {
	if tc, ok := nc.(*net.TCPConn); ok {
		_ = tc.SetLinger(0)
	}
	_ = nc.Close()
}
