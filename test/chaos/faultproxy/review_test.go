package faultproxy

// Regression tests from the #87 delta review (b0c08e5..b55938b), adopted as written.

import (
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// B1: the client half-closes during a blackhole. The target must not see the FIN before Heal, and
// must see it (after the held bytes, in order) after Heal. Variants: with latency on, and with the
// connection itself opened during the blackhole.
func TestTCPClientHalfCloseHeldUntilHeal(t *testing.T) {
	for _, tc := range []struct {
		name      string
		latency   time.Duration
		dialInto  bool // open the connection only after the blackhole began
		heldBytes string
	}{
		{"plain", 0, false, ""},
		{"with-held-bytes", 0, false, "tail"},
		{"with-latency", 40 * time.Millisecond, false, "tail"},
		{"dialled-into-hole", 0, true, "x"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			noLeak(t)
			up := newEndpoint(t)
			p := newTCP(t, up.addr())
			p.SetLatency(tc.latency, 0)
			var c *net.TCPConn
			if !tc.dialInto {
				c = dial(t, p.Addr()).(*net.TCPConn)
				if _, err := c.Write([]byte("hi")); err != nil {
					t.Fatal(err)
				}
				if got := up.read(t, 2); string(got) != "hi" {
					t.Fatalf("upstream got %q", got)
				}
			}
			p.Blackhole()
			if tc.dialInto {
				c = dial(t, p.Addr()).(*net.TCPConn)
			}
			if tc.heldBytes != "" {
				if _, err := c.Write([]byte(tc.heldBytes)); err != nil {
					t.Fatal(err)
				}
			}
			if err := c.CloseWrite(); err != nil {
				t.Fatal(err)
			}
			// Must-not-happen window: neither bytes nor the FIN (nor, when dialled into the hole,
			// the connection itself) reach the target.
			select {
			case err := <-up.ended:
				t.Fatalf("target saw the end of stream across a blackhole: %v", err)
			case b := <-up.data:
				t.Fatalf("target got %q across a blackhole", b)
			case <-time.After(400 * time.Millisecond):
			}
			if tc.dialInto {
				select {
				case <-up.conn:
					t.Fatal("target accepted a connection opened during a blackhole")
				default:
				}
			}
			p.Heal()
			if tc.heldBytes != "" {
				if got := up.read(t, len(tc.heldBytes)); string(got) != tc.heldBytes {
					t.Fatalf("after Heal the target got %q, want %q", got, tc.heldBytes)
				}
			}
			select {
			case err := <-up.ended:
				if !errors.Is(err, io.EOF) {
					t.Fatalf("after Heal the target saw %v, want EOF (FIN)", err)
				}
			case <-time.After(soon):
				t.Fatal("the FIN never reached the target after Heal")
			}
		})
	}
}

// B1, other direction: the target half-closes during a blackhole; the client must not read EOF
// before Heal, and must read it after.
func TestTCPTargetHalfCloseHeldUntilHeal(t *testing.T) {
	noLeak(t)
	up := newEndpoint(t)
	p := newTCP(t, up.addr())
	c := dial(t, p.Addr())
	if _, err := c.Write([]byte("hi")); err != nil {
		t.Fatal(err)
	}
	up.read(t, 2)
	target := (<-up.conn).(*net.TCPConn)
	defer func() { _ = target.Close() }()

	p.Blackhole()
	if _, err := target.Write([]byte("bye")); err != nil {
		t.Fatal(err)
	}
	if err := target.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	_ = c.SetReadDeadline(time.Now().Add(400 * time.Millisecond))
	if n, err := c.Read(make([]byte, 8)); !isTimeout(err) {
		t.Fatalf("client read %d bytes, %v across a blackhole; want a timeout", n, err)
	}
	p.Heal()
	_ = c.SetReadDeadline(time.Now().Add(soon))
	got, err := io.ReadAll(c)
	if err != nil {
		t.Fatalf("after Heal: %v (want bytes then a clean EOF)", err)
	}
	if string(got) != "bye" {
		t.Fatalf("after Heal client got %q, want %q then EOF", got, "bye")
	}
}

// N7: a frame held for Reorder is flushed by the close path; the reorder timer is still pending
// when the reader returns. The frame must be counted once (Delivered), not also as Dropped.
func TestWSCloseWithHeldReorderFrameCountsOnce(t *testing.T) {
	noLeak(t)
	up := newWSUpstream(t)
	p := newWSProxy(t, up.url(), 1)
	p.SetFaults(ClientToServer, FrameFaults{Reorder: 1, ReorderWindow: time.Hour})
	c := wsDial(t, p.URL(), nil)
	send(t, c, "held")
	eventually(t, soon, "the frame to be held", func() bool { return p.Stats().Dir[ClientToServer].Reordered == 1 })
	_ = c.Close(websocket.StatusNormalClosure, "bye")
	s := up.session(t, 0)
	<-s.done
	eventually(t, soon, "the session to end", func() bool { return p.Stats().Live == 0 })
	st := p.Stats().Dir[ClientToServer]
	if got := s.received(); len(got) != 1 || got[0] != "held" {
		t.Fatalf("upstream got %v, want the held frame flushed before the close", got)
	}
	if st.Frames+st.Duplicated != st.Delivered+st.Dropped {
		t.Fatalf("client→server stats %+v: frames+duplicated (%d) != delivered+dropped (%d)", st,
			st.Frames+st.Duplicated, st.Delivered+st.Dropped)
	}
}

// S1 from a raw client: a close frame with an empty payload (as browsers send) reaches the
// upstream as 1005, and the client gets a clean close back, not an abort.
func TestWSStatuslessCloseRoundTrip(t *testing.T) {
	noLeak(t)
	up := newWSUpstream(t)
	p := newWSProxy(t, up.url(), 1)
	c := wsDial(t, p.URL(), nil)
	send(t, c, "x")
	recvN(t, c, 1, soon)
	done := make(chan error, 1)
	go func() { done <- c.Close(websocket.StatusNoStatusRcvd, "") }()
	s := up.session(t, 0)
	<-s.done
	if code := websocket.CloseStatus(s.err()); code != websocket.StatusNoStatusRcvd {
		t.Fatalf("upstream saw %v (%v), want 1005", code, s.err())
	}
	select {
	case err := <-done:
		// coder/websocket's Close returns nil once the peer's close frame came back.
		var ce websocket.CloseError
		if err != nil && !errors.As(err, &ce) {
			t.Fatalf("client close handshake: %v", err)
		}
	case <-time.After(soon):
		t.Fatal("client close never completed")
	}
}

// B1 latency half of the claim: with latency L and nothing else queued, a FIN reaches the target no
// sooner than L after the client sent it. A lower bound only, so load can only make it pass later.
func TestTCPFinWaitsOutLatency(t *testing.T) {
	noLeak(t)
	up := newEndpoint(t)
	p := newTCP(t, up.addr())
	c := dial(t, p.Addr()).(*net.TCPConn)
	if _, err := c.Write([]byte("hi")); err != nil {
		t.Fatal(err)
	}
	up.read(t, 2)
	const lat = 400 * time.Millisecond
	p.SetLatency(lat, 0)
	start := time.Now()
	if err := c.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-up.ended:
		if !errors.Is(err, io.EOF) {
			t.Fatalf("target saw %v, want EOF", err)
		}
		if d := time.Since(start); d < lat-20*time.Millisecond {
			t.Fatalf("FIN reached the target after %s, before the %s latency", d, lat)
		}
	case <-time.After(soon):
		t.Fatal("FIN never arrived")
	}
}
