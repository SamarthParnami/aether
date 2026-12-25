package faultproxy

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/SamarthParnami/aether/test/chaos/testenv"
)

func newTCP(t *testing.T, target string) *TCPProxy {
	t.Helper()
	p, err := NewTCP(t.Name(), "127.0.0.1:0", target, NewRand(1))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	return p
}

func TestTCPForwardsBothWays(t *testing.T) {
	noLeak(t)
	echo := newEchoServer(t)
	p := newTCP(t, echo.addr())

	c := dial(t, p.Addr())
	msg := make([]byte, 200<<10) // spans many chunks
	_, _ = rand.Read(msg)
	got, err := roundTrip(c, msg, soon)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, msg) {
		t.Fatal("echo through the proxy corrupted the stream")
	}
	// Bytes are counted after their write returns, which can be just after the peer read them.
	want := TCPStats{Accepted: 1, Live: 1, BytesUp: int64(len(msg)), BytesDown: int64(len(msg))}
	eventually(t, soon, fmt.Sprintf("stats %+v", want), func() bool { return p.Stats() == want })
}

func TestTCPLatencyDelaysEachDirection(t *testing.T) {
	noLeak(t)
	echo := newEchoServer(t)
	p := newTCP(t, echo.addr())
	p.SetLatency(80*time.Millisecond, 0)

	c := dial(t, p.Addr())
	start := time.Now()
	if _, err := roundTrip(c, []byte("ping"), soon); err != nil {
		t.Fatal(err)
	}
	// One delay up, one delay down.
	if rtt := time.Since(start); rtt < 160*time.Millisecond {
		t.Fatalf("round trip took %s, want ≥ 160ms with 80ms each way", rtt)
	}

	// After Clear, the fastest of a few round trips must be under one injected delay pair. Taking
	// the best of five keeps a scheduler stall on a loaded machine from passing for leftover delay;
	// a Clear that left the latency in place makes every round trip ≥ 160ms.
	p.Clear()
	best := time.Hour
	for range 5 {
		start = time.Now()
		if _, err := roundTrip(c, []byte("ping"), soon); err != nil {
			t.Fatal(err)
		}
		best = min(best, time.Since(start))
	}
	if best > 150*time.Millisecond {
		t.Fatalf("fastest round trip after Clear took %s, want no injected delay", best)
	}
}

// Jitter must never reorder bytes: TCP is a stream, and a proxy that reorders chunks would
// corrupt Redis or HTTP/2 framing instead of merely slowing it.
func TestTCPJitterKeepsOrder(t *testing.T) {
	noLeak(t)
	echo := newEchoServer(t)
	p := newTCP(t, echo.addr())
	p.SetLatency(0, 15*time.Millisecond)

	c := dial(t, p.Addr())
	var want bytes.Buffer
	done := make(chan error, 1)
	go func() {
		for i := range 300 {
			if _, err := fmt.Fprintf(c, "%05d;", i); err != nil {
				done <- err
				return
			}
			if i%20 == 0 {
				time.Sleep(time.Millisecond) // separate chunks so they draw separate delays
			}
		}
		done <- nil
	}()
	for i := range 300 {
		fmt.Fprintf(&want, "%05d;", i)
	}
	_ = c.SetReadDeadline(time.Now().Add(soon))
	got := make([]byte, want.Len())
	if _, err := io.ReadFull(c, got); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want.Bytes()) {
		t.Fatalf("stream reordered under jitter:\n got %q\nwant %q", got[:60], want.Bytes()[:60])
	}
}

func TestTCPRefuseNewResetsOnlyNewConnections(t *testing.T) {
	noLeak(t)
	echo := newEchoServer(t)
	p := newTCP(t, echo.addr())

	old := dial(t, p.Addr())
	if _, err := roundTrip(old, []byte("a"), soon); err != nil {
		t.Fatal(err)
	}
	p.RefuseNew(true)
	// The kernel completes the handshake and the proxy then resets it — so fast on loopback that
	// the reset can beat connect() returning. Either way the client must see a reset, never a
	// working connection or a hang.
	if fresh, err := net.DialTimeout("tcp", p.Addr(), soon); err == nil {
		_, err = roundTrip(fresh, []byte("b"), soon)
		_ = fresh.Close()
		if err == nil || isTimeout(err) {
			t.Fatalf("refused connection: err = %v, want a reset/EOF", err)
		}
	} else if !isReset(err) {
		t.Fatalf("refused connection: dial err = %v, want a reset", err)
	}
	if _, err := roundTrip(old, []byte("c"), soon); err != nil {
		t.Fatalf("existing connection broken by RefuseNew: %v", err)
	}
	if got := echo.accepted.Load(); got != 1 {
		t.Fatalf("target saw %d connections, want 1 (the refused one must never reach it)", got)
	}
	p.Heal()
	again := dial(t, p.Addr())
	if _, err := roundTrip(again, []byte("d"), soon); err != nil {
		t.Fatalf("after Heal: %v", err)
	}
	if st := p.Stats(); st.Refused != 1 {
		t.Fatalf("Refused = %d, want 1", st.Refused)
	}
}

func TestTCPResetAllResetsBothSides(t *testing.T) {
	noLeak(t)
	echo := newEchoServer(t)
	p := newTCP(t, echo.addr())

	c := dial(t, p.Addr())
	if _, err := roundTrip(c, []byte("x"), soon); err != nil {
		t.Fatal(err)
	}
	if n := p.ResetAll(); n != 1 {
		t.Fatalf("ResetAll reset %d connections, want 1", n)
	}
	_, err := roundTrip(c, []byte("y"), soon)
	if err == nil || isTimeout(err) {
		t.Fatalf("client after reset: err = %v, want a reset", err)
	}
	eventually(t, soon, "the target to see the reset", func() bool {
		return len(echo.serverErrors()) == 1 && isReset(echo.serverErrors()[0])
	})
	eventually(t, soon, "the proxy to forget the connection", func() bool { return p.Stats().Live == 0 })
	// The proxy itself keeps working.
	if _, err := roundTrip(dial(t, p.Addr()), []byte("z"), soon); err != nil {
		t.Fatalf("new connection after ResetAll: %v", err)
	}
}

func TestTCPBlackholeHoldsTrafficUntilHeal(t *testing.T) {
	noLeak(t)
	echo := newEchoServer(t)
	p := newTCP(t, echo.addr())

	live := dial(t, p.Addr())
	if _, err := roundTrip(live, []byte("before"), soon); err != nil {
		t.Fatal(err)
	}
	p.Blackhole()

	// A live connection: bytes vanish into the partition.
	if _, err := live.Write([]byte("held")); err != nil {
		t.Fatal(err)
	}
	_ = live.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	if _, err := live.Read(make([]byte, 4)); !isTimeout(err) {
		t.Fatalf("read across a partition: err = %v, want a timeout", err)
	}

	// A new connection: accepted (the dial succeeds) but never connected through.
	fresh := dial(t, p.Addr())
	if _, err := fresh.Write([]byte("late")); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	if got := echo.accepted.Load(); got != 1 {
		t.Fatalf("target saw %d connections during the partition, want 1", got)
	}

	p.Heal()
	for _, tc := range []struct {
		c    net.Conn
		want string
	}{{live, "held"}, {fresh, "late"}} {
		_ = tc.c.SetReadDeadline(time.Now().Add(soon))
		got := make([]byte, len(tc.want))
		if _, err := io.ReadFull(tc.c, got); err != nil {
			t.Fatalf("after Heal: %v", err)
		}
		if string(got) != tc.want {
			t.Fatalf("after Heal got %q, want the held %q", got, tc.want)
		}
	}
}

// A partition must not let the proxy buffer without bound: once its queue is full the sender
// blocks, exactly as TCP backpressure would block it on a real partition.
func TestTCPBlackholeBackpressures(t *testing.T) {
	noLeak(t)
	echo := newEchoServer(t)
	p := newTCP(t, echo.addr())
	c := dial(t, p.Addr())
	if _, err := roundTrip(c, []byte("x"), soon); err != nil {
		t.Fatal(err)
	}
	p.Blackhole()

	// Write until a write stays blocked for a while. With a bounded queue that happens after the
	// proxy's queue plus the kernel's socket buffers fill — a few MiB; an unbounded proxy would
	// swallow everything.
	const limit = 128 << 20
	buf := make([]byte, 256<<10)
	sent := 0
	for sent < limit {
		_ = c.SetWriteDeadline(time.Now().Add(300 * time.Millisecond))
		n, err := c.Write(buf)
		sent += n
		if err != nil {
			if !isTimeout(err) {
				t.Fatal(err)
			}
			break
		}
	}
	_ = c.SetWriteDeadline(time.Time{})
	if sent >= limit {
		t.Fatalf("wrote %d MiB into a partition without ever blocking", sent>>20)
	}
	if st := p.Stats(); st.BytesUp > 1 {
		t.Fatalf("delivered %d bytes across a partition", st.BytesUp-1)
	}
	t.Logf("sender blocked after %.1f MiB", float64(sent)/(1<<20))
	p.Heal()
	_ = c.Close()
}

func TestTCPHalfCloseIsForwarded(t *testing.T) {
	noLeak(t)
	echo := newEchoServer(t)
	p := newTCP(t, echo.addr())

	c := dial(t, p.Addr())
	if _, err := c.Write([]byte("last words")); err != nil {
		t.Fatal(err)
	}
	if err := c.(*net.TCPConn).CloseWrite(); err != nil {
		t.Fatal(err)
	}
	_ = c.SetReadDeadline(time.Now().Add(soon))
	got, err := io.ReadAll(c) // the echo server sees EOF, echoes, closes; we read to EOF
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "last words" {
		t.Fatalf("got %q", got)
	}
}

func TestTCPSetTargetRedirectsNewConnections(t *testing.T) {
	noLeak(t)
	a, b := newEchoServer(t), newEchoServer(t)
	p := newTCP(t, a.addr())
	if _, err := roundTrip(dial(t, p.Addr()), []byte("1"), soon); err != nil {
		t.Fatal(err)
	}
	p.SetTarget(b.addr())
	if _, err := roundTrip(dial(t, p.Addr()), []byte("2"), soon); err != nil {
		t.Fatal(err)
	}
	if a.accepted.Load() != 1 || b.accepted.Load() != 1 {
		t.Fatalf("accepted a=%d b=%d, want 1 each", a.accepted.Load(), b.accepted.Load())
	}
}

// The owner RPC is Connect over h2c. A byte-level proxy is transparent to it; this proves the
// faults still bite HTTP/2 the way the chaos scenarios rely on.
func TestTCPProxiesH2C(t *testing.T) {
	noLeak(t)
	var protos http.Protocols
	protos.SetUnencryptedHTTP2(true)
	mux := http.NewServeMux()
	mux.HandleFunc("/unary", func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprintf(w, "proto=%d", r.ProtoMajor)
	})
	mux.HandleFunc("/stream", func(w http.ResponseWriter, r *http.Request) {
		fl := w.(http.Flusher)
		for i := 0; ; i++ {
			if _, err := fmt.Fprintf(w, "tick %d\n", i); err != nil {
				return
			}
			fl.Flush()
			select {
			case <-r.Context().Done():
				return
			case <-time.After(10 * time.Millisecond):
			}
		}
	})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: mux, Protocols: &protos, ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })

	p := newTCP(t, ln.Addr().String())
	tr := &http.Transport{Protocols: &protos}
	t.Cleanup(tr.CloseIdleConnections)
	client := &http.Client{Transport: tr}
	base := "http://" + p.Addr()

	get := func(timeout time.Duration) (string, error) {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, base+"/unary", nil)
		resp, err := client.Do(req)
		if err != nil {
			return "", err
		}
		defer func() { _ = resp.Body.Close() }()
		b, err := io.ReadAll(resp.Body)
		return string(b), err
	}
	if body, err := get(soon); err != nil || body != "proto=2" {
		t.Fatalf("h2c through the proxy: %q, %v", body, err)
	}

	// A server stream dies when its connection is reset mid-flight.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, base+"/stream", nil)
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	br := bufio.NewReader(resp.Body)
	if line, err := br.ReadString('\n'); err != nil || !strings.HasPrefix(line, "tick") {
		t.Fatalf("stream: %q, %v", line, err)
	}
	p.ResetAll()
	errc := make(chan error, 1)
	go func() {
		for {
			if _, err := br.ReadString('\n'); err != nil {
				errc <- err
				return
			}
		}
	}()
	select {
	case <-errc:
	case <-time.After(soon):
		t.Fatal("stream survived a connection reset")
	}
	_ = resp.Body.Close()

	// A partition stalls new calls until they time out; Heal brings them back.
	p.Blackhole()
	if _, err := get(200 * time.Millisecond); err == nil {
		t.Fatal("call across a partition succeeded")
	}
	p.Heal()
	if body, err := get(soon); err != nil || body != "proto=2" {
		t.Fatalf("after Heal: %q, %v", body, err)
	}
}

// Against a real redis-server: what Redis clients see through each fault.
func TestTCPFrontsRealRedis(t *testing.T) {
	addr := testenv.Redis(t)
	noLeak(t)
	p := newTCP(t, addr)
	c := dial(t, p.Addr())
	r := bufio.NewReader(c)
	ping := func(timeout time.Duration) (string, error) {
		_ = c.SetDeadline(time.Now().Add(timeout))
		if _, err := c.Write([]byte("PING\r\n")); err != nil {
			return "", err
		}
		line, err := r.ReadString('\n')
		return strings.TrimSpace(line), err
	}
	if got, err := ping(soon); err != nil || got != "+PONG" {
		t.Fatalf("PING = %q, %v", got, err)
	}
	p.Blackhole()
	if _, err := ping(150 * time.Millisecond); !isTimeout(err) {
		t.Fatalf("PING across a partition: %v, want timeout", err)
	}
	p.Heal() // the held PING is delivered and answered
	_ = c.SetDeadline(time.Now().Add(soon))
	if line, err := r.ReadString('\n'); err != nil || strings.TrimSpace(line) != "+PONG" {
		t.Fatalf("held PING after Heal = %q, %v", line, err)
	}
	p.ResetAll()
	if _, err := ping(soon); err == nil || isTimeout(err) {
		t.Fatalf("PING after reset: %v, want a reset", err)
	}
}

// endpoint is a target that accepts one connection and reports what its reads return: the bytes
// that arrive, then how the stream ended (io.EOF for a FIN, ECONNRESET for an abort).
type endpoint struct {
	ln    net.Listener
	conn  chan net.Conn
	data  chan []byte
	ended chan error
}

func newEndpoint(t *testing.T) *endpoint {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	e := &endpoint{ln: ln, conn: make(chan net.Conn, 1), data: make(chan []byte, 1024), ended: make(chan error, 1)}
	done := make(chan struct{})
	go func() {
		defer close(done)
		c, err := ln.Accept()
		if err != nil {
			return
		}
		e.conn <- c
		for {
			buf := make([]byte, 64<<10)
			n, err := c.Read(buf)
			if n > 0 {
				e.data <- buf[:n]
			}
			if err != nil {
				e.ended <- err
				return
			}
		}
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		select {
		case c := <-e.conn:
			_ = c.Close()
		default:
		}
		<-done
	})
	return e
}

func (e *endpoint) addr() string { return e.ln.Addr().String() }

// read returns the next n bytes the endpoint received.
func (e *endpoint) read(t *testing.T, n int) []byte {
	t.Helper()
	var got []byte
	for len(got) < n {
		select {
		case b := <-e.data:
			got = append(got, b...)
		case <-time.After(soon):
			t.Fatalf("endpoint got %d of %d bytes", len(got), n)
		}
	}
	return got
}

// Under a partition the end of a stream is held like its bytes: a peer that learned of a FIN or a
// reset at once would find dead peers far more easily than it can across a real partition.
func TestTCPBlackholeHoldsCloseAndAbortUntilHeal(t *testing.T) {
	for _, tc := range []struct {
		name  string
		end   func(c *net.TCPConn) error
		check func(err error) bool
	}{
		{
			"half-close", func(c *net.TCPConn) error { return c.CloseWrite() },
			func(err error) bool { return errors.Is(err, io.EOF) },
		},
		{
			"abort", func(c *net.TCPConn) error { _ = c.SetLinger(0); return c.Close() },
			func(err error) bool { return errors.Is(err, syscall.ECONNRESET) },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			noLeak(t)
			up := newEndpoint(t)
			p := newTCP(t, up.addr())
			c := dial(t, p.Addr()).(*net.TCPConn)
			if _, err := c.Write([]byte("hi")); err != nil {
				t.Fatal(err)
			}
			if got := up.read(t, 2); string(got) != "hi" {
				t.Fatalf("upstream got %q", got)
			}

			p.Blackhole()
			if err := tc.end(c); err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-up.ended:
				t.Fatalf("upstream learned of the %s across a partition: %v", tc.name, err)
			case <-time.After(300 * time.Millisecond):
			}

			p.Heal()
			select {
			case err := <-up.ended:
				if !tc.check(err) {
					t.Fatalf("after Heal the upstream saw %v, want the %s", err, tc.name)
				}
			case <-time.After(soon):
				t.Fatalf("the %s never reached the upstream after Heal", tc.name)
			}
		})
	}
}

// The other direction: the target's abort is held from the client the same way.
func TestTCPBlackholeHoldsTargetAbortUntilHeal(t *testing.T) {
	noLeak(t)
	up := newEndpoint(t)
	p := newTCP(t, up.addr())
	c := dial(t, p.Addr())
	if _, err := c.Write([]byte("hi")); err != nil {
		t.Fatal(err)
	}
	up.read(t, 2)
	target := (<-up.conn).(*net.TCPConn)

	p.Blackhole()
	_ = target.SetLinger(0)
	_ = target.Close()
	_ = c.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
	if _, err := c.Read(make([]byte, 1)); !isTimeout(err) {
		t.Fatalf("client learned of the target's abort across a partition: %v", err)
	}

	p.Heal()
	_ = c.SetReadDeadline(time.Now().Add(soon))
	if _, err := c.Read(make([]byte, 1)); err == nil || isTimeout(err) {
		t.Fatalf("after Heal the client read %v, want the abort", err)
	}
}

// Heal delivers everything a partition held, in the order it was sent, however many chunks it was.
func TestTCPHealDeliversHeldChunksInOrder(t *testing.T) {
	noLeak(t)
	up := newEndpoint(t)
	p := newTCP(t, up.addr())
	p.SetLatency(0, 3*time.Millisecond) // per-chunk delays, so order cannot come from timing alone
	c := dial(t, p.Addr())
	if _, err := c.Write([]byte("<")); err != nil {
		t.Fatal(err)
	}
	up.read(t, 1)

	p.Blackhole()
	var want []byte
	for i := range 40 { // separate writes with gaps, so the proxy reads them as separate chunks
		b := bytes.Repeat([]byte{byte('A' + i%26)}, 512+i)
		want = append(want, b...)
		if _, err := c.Write(b); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond)
	select {
	case b := <-up.data:
		t.Fatalf("%d bytes crossed the partition", len(b))
	default:
	}
	p.Heal()
	if got := up.read(t, len(want)); !bytes.Equal(got, want) {
		t.Fatal("held chunks were delivered out of order")
	}
}
