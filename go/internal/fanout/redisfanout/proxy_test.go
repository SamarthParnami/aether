package redisfanout

import (
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// chaosProxy is a TCP proxy in front of a real Redis that a test controls, so "Redis is down" can
// be produced identically on a laptop and in CI (where the Redis is a shared service container the
// test cannot kill). Each node gets its own proxy, so one node can be cut off from Redis while
// another keeps it — the owner↔Redis partition.
//
//   - Kill: close every proxied connection and stop listening, so new dials are refused — what a
//     crashed or restarting Redis looks like to a client.
//   - Freeze: keep every connection open but stop moving bytes (and accept new connections that
//     never get an answer) — a hung Redis or a silent network partition, the case where nothing
//     errors and only timeouts can tell.
//   - Heal / Thaw undo them.
type chaosProxy struct {
	t      *testing.T
	target string
	addr   string // fixed: Heal re-listens on the same port so clients reconnect to the same address

	mu     sync.Mutex
	ln     net.Listener
	conns  map[net.Conn]struct{}
	frozen bool
	thaw   chan struct{} // closed on Thaw; replaced on Freeze
	wg     sync.WaitGroup

	accepted atomic.Int64 // connections clients have opened through the proxy
}

func newChaosProxy(t *testing.T, target string) *chaosProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &chaosProxy{t: t, target: target, addr: ln.Addr().String(), conns: map[net.Conn]struct{}{}, thaw: make(chan struct{})}
	close(p.thaw)
	p.serve(ln)
	t.Cleanup(func() {
		p.Kill()
		p.wg.Wait()
	})
	return p
}

func (p *chaosProxy) serve(ln net.Listener) {
	p.mu.Lock()
	p.ln = ln
	p.mu.Unlock()
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			p.accepted.Add(1)
			p.wg.Add(1)
			go func() {
				defer p.wg.Done()
				p.pipe(c)
			}()
		}
	}()
}

func (p *chaosProxy) pipe(client net.Conn) {
	upstream, err := net.Dial("tcp", p.target)
	if err != nil {
		_ = client.Close()
		return
	}
	if !p.track(client, upstream) {
		return
	}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); p.copy(upstream, client) }()
	go func() { defer wg.Done(); p.copy(client, upstream) }()
	wg.Wait()
	p.untrack(client, upstream)
}

// copy moves bytes src→dst, holding each chunk while the proxy is frozen.
func (p *chaosProxy) copy(dst, src net.Conn) {
	defer func() { _ = dst.Close(); _ = src.Close() }()
	buf := make([]byte, 32<<10)
	for {
		n, err := src.Read(buf)
		if n > 0 {
			p.mu.Lock()
			thaw := p.thaw
			p.mu.Unlock()
			<-thaw
			if _, werr := dst.Write(buf[:n]); werr != nil {
				return
			}
		}
		if err != nil {
			if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
				_ = err // connection reset etc.: just tear the pair down
			}
			return
		}
	}
}

func (p *chaosProxy) track(cs ...net.Conn) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.ln == nil { // killed between accept and now
		for _, c := range cs {
			_ = c.Close()
		}
		return false
	}
	for _, c := range cs {
		p.conns[c] = struct{}{}
	}
	return true
}

func (p *chaosProxy) untrack(cs ...net.Conn) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, c := range cs {
		delete(p.conns, c)
	}
}

// Kill drops every connection and refuses new ones until Heal.
func (p *chaosProxy) Kill() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.ln != nil {
		_ = p.ln.Close()
		p.ln = nil
	}
	for c := range p.conns {
		_ = c.Close()
	}
	if p.frozen { // a killed proxy holds nothing; release blocked copiers so they can exit
		p.frozen = false
		close(p.thaw)
	}
}

// Heal starts accepting again on the same address.
func (p *chaosProxy) Heal() {
	p.t.Helper()
	var ln net.Listener
	var err error
	for range 100 { // the port was ours a moment ago; rebinding can race the kernel briefly
		if ln, err = net.Listen("tcp", p.addr); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err != nil {
		p.t.Fatalf("chaosProxy: re-listen on %s: %v", p.addr, err)
	}
	p.serve(ln)
}

// Freeze stops all traffic without closing anything.
func (p *chaosProxy) Freeze() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.frozen {
		p.frozen = true
		p.thaw = make(chan struct{})
	}
}

// Thaw lets held traffic flow again.
func (p *chaosProxy) Thaw() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.frozen {
		p.frozen = false
		close(p.thaw)
	}
}
