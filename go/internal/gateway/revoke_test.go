package gateway

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/coder/websocket"

	"github.com/SamarthParnami/aether/go/internal/coord"
)

// closePipe records when and why the server closed the connection with a status.
type closePipe struct {
	*framePipe
	closed chan closeSeen
}

type closeSeen struct {
	code   websocket.StatusCode
	reason string
	after  time.Duration // since the connection began
}

func (p *closePipe) closeWithStatus(code websocket.StatusCode, reason string) error {
	p.closed <- closeSeen{code: code, reason: reason}
	return p.Close()
}

// revocable serves n connections whose credential is revoked when the channel is closed, and returns
// what ended each of them. life is how long their token lasts (0: for ever).
func revocable(t *testing.T, n int, life time.Duration, revoked <-chan struct{}, opts ...ServerOption) <-chan closeSeen {
	t.Helper()
	srv := NewServer(DevAuthenticator{Header: "X"}, NewOwnerLocator(coord.NewMemory()), opts...)
	seen := make(chan closeSeen, n)
	start := time.Now()
	for range n {
		_, server := newFramePipe()
		p := &closePipe{framePipe: server, closed: make(chan closeSeen, 1)}
		principal := Principal{ID: "u", Rooms: []string{AllRooms}, Revoked: revoked}
		if life > 0 {
			principal.ExpiresAt = start.Add(life)
		}
		go func() {
			newConn(srv, principal, p).run(context.Background())
			s := <-p.closed
			s.after = time.Since(start)
			seen <- s
		}()
	}
	return seen
}

// When a secret leaks, every connection behind it goes, with the code that makes the SDK ask for a new
// token, and not all at once: a whole school would be back in the same second.
func TestRevokedConnectionsCloseSpreadOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const conns, spread = 600, time.Minute
		revoked := make(chan struct{})
		seen := revocable(t, conns, 0, revoked)
		time.Sleep(time.Hour)
		synctest.Wait()
		if n := len(seen); n != 0 {
			t.Fatalf("%d connections closed before anything was revoked", n)
		}
		close(revoked)
		var tenths [10]int
		for range conns {
			s := <-seen
			if s.code != 4401 || s.reason != "token revoked" {
				t.Fatalf("closed with %d %q, want 4401 token revoked", s.code, s.reason)
			}
			late := s.after - time.Hour
			if late < 0 || late > spread {
				t.Fatalf("closed %v after the leak, want within %v", late, spread)
			}
			tenths[min(int(late*10/spread), 9)]++
		}
		for i, n := range tenths {
			// 60 expected, with a standard deviation of 7.3: 5 of them either way.
			if n < 23 || n > 97 {
				t.Errorf("%d of %d connections closed in tenth %d of the minute: %v", n, conns, i, tenths)
			}
		}
	})
}

func TestRevokedClosesAtOnceWithoutASpread(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		revoked := make(chan struct{})
		close(revoked) // before the connection is up: it must not be missed
		if s := <-revocable(t, 1, time.Hour, revoked, WithRevokeSpread(0)); s.after != 0 || s.reason != CloseTokenRevokedReason {
			t.Fatalf("closed %v after the start, with %q", s.after, s.reason)
		}
	})
}

// The token's own end still counts while a connection waits for its turn, and when nothing is revoked.
func TestATokenThatEndsBeforeItsTurnCloses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		revoked := make(chan struct{})
		seen := revocable(t, 20, time.Minute, revoked, WithRevokeSpread(100*time.Hour))
		time.Sleep(30 * time.Second)
		close(revoked)
		for range 20 {
			if s := <-seen; s.after != time.Minute || s.reason != CloseTokenExpiredReason {
				t.Fatalf("closed %v after the start, with %q; want the token's end", s.after, s.reason)
			}
		}
		if s := <-revocable(t, 1, time.Minute, make(chan struct{})); s.after != time.Minute || s.reason != CloseTokenExpiredReason {
			t.Fatalf("with nothing revoked: closed after %v, with %q", s.after, s.reason)
		}
	})
}
