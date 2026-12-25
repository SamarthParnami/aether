package faultproxy

import (
	"context"
	"net"
	"sync"
	"time"
)

// gate is the partition switch shared by a proxy's connections: while closed, traffic waits at
// it; Open releases every waiter at once.
type gate struct {
	mu     sync.Mutex
	closed bool
	opened chan struct{} // closed when the gate opens; replaced each time it closes
}

func newGate() *gate {
	ch := make(chan struct{})
	close(ch)
	return &gate{opened: ch}
}

// Close makes traffic wait. Idempotent.
func (g *gate) Close() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.closed {
		g.closed = true
		g.opened = make(chan struct{})
	}
}

// Open releases traffic. Idempotent.
func (g *gate) Open() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		g.closed = false
		close(g.opened)
	}
}

// IsClosed reports whether traffic is currently held.
func (g *gate) IsClosed() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.closed
}

// Wait blocks while the gate is closed. It returns false if done fires first.
func (g *gate) Wait(done <-chan struct{}) bool {
	g.mu.Lock()
	ch := g.opened
	g.mu.Unlock()
	select {
	case <-ch:
		return true
	case <-done:
		return false
	}
}

// sleepCtx sleeps for d, returning false early if ctx ends first.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// gatedConn is a net.Conn that a gate can partition: while the gate is closed, Read hands over
// no bytes (bytes that arrive are held until it opens) and Write blocks. Applied beneath a
// WebSocket library, this stops control frames too, so pings go unanswered across a partition
// exactly as they would on a severed link.
type gatedConn struct {
	net.Conn
	g      *gate
	closed chan struct{}
	once   sync.Once
}

func newGatedConn(c net.Conn, g *gate) *gatedConn {
	return &gatedConn{Conn: c, g: g, closed: make(chan struct{})}
}

func (c *gatedConn) Read(b []byte) (int, error) {
	if !c.g.Wait(c.closed) {
		return 0, net.ErrClosed
	}
	n, err := c.Conn.Read(b)
	if n > 0 && !c.g.Wait(c.closed) { // arrived as the partition began: hold it
		return 0, net.ErrClosed
	}
	return n, err
}

func (c *gatedConn) Write(b []byte) (int, error) {
	if !c.g.Wait(c.closed) {
		return 0, net.ErrClosed
	}
	return c.Conn.Write(b)
}

func (c *gatedConn) Close() error {
	c.once.Do(func() { close(c.closed) })
	return c.Conn.Close()
}

// gatedListener hands out gatedConns.
type gatedListener struct {
	net.Listener
	g *gate
}

func (l gatedListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return newGatedConn(c, l.g), nil
}
