package node

import (
	"context"
	"math/rand/v2"
	"net/http"
	"sync"
	"time"
)

// wsTracker wraps the gateway's WebSocket handler so the drain can refuse new handshakes and close
// the established connections it is serving.
//
// A WebSocket outlives http.Server.Shutdown — the connection is hijacked, so the server stops
// tracking it — which means nothing in net/http will ever end one. The gateway runs each connection
// under the request context, so cancelling a per-request context derived from it tears the
// connection down through the gateway's own cleanup path (relays cancelled, goroutines joined,
// socket closed) without the gateway needing a drain API of its own.
type wsTracker struct {
	next http.Handler
	m    *metrics

	mu       sync.Mutex
	draining bool
	seq      uint64
	conns    map[uint64]context.CancelFunc
	wg       sync.WaitGroup

	onDrainClose func(paced bool) // nil outside tests; paced = closed after its full gap
}

func newWSTracker(next http.Handler, m *metrics) *wsTracker {
	return &wsTracker{next: next, m: m, conns: map[uint64]context.CancelFunc{}}
}

func (t *wsTracker) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	t.mu.Lock()
	if t.draining {
		t.mu.Unlock()
		t.m.wsRejectedDraining.Add(1)
		// 503 + Retry-After: the client's reconnect backoff lands it on another node, which the load
		// balancer is already preferring because /readyz went false before this point.
		w.Header().Set("Retry-After", "1")
		http.Error(w, "node is draining", http.StatusServiceUnavailable)
		return
	}
	id := t.seq
	t.seq++
	ctx, cancel := context.WithCancel(r.Context())
	t.conns[id] = cancel
	t.wg.Add(1) // under mu, and only while !draining, so it can never race close's Wait
	t.mu.Unlock()

	t.m.wsAccepted.Add(1)
	t.m.wsOpen.Add(1)
	defer func() {
		t.mu.Lock()
		delete(t.conns, id)
		t.mu.Unlock()
		cancel()
		t.m.wsOpen.Add(-1)
		t.wg.Done()
	}()
	t.next.ServeHTTP(w, r.WithContext(ctx))
}

// open reports how many connections are being served.
func (t *wsTracker) open() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.conns)
}

// drain refuses every new handshake, then closes the established connections one at a time, evenly
// spaced across spread in random order, and waits for their handlers to return.
//
// Spreading is the point. Closing every socket at once hands the rest of the fleet a synchronised
// reconnect storm at the moment it is also absorbing this node's rooms; spacing them turns it into a
// trickle each survivor can take. Random order keeps any one room's clients from all landing in the
// same instant. If ctx ends first the remainder are closed at once — a late burst beats a drain
// that overruns its budget and is SIGKILLed with sockets still open.
func (t *wsTracker) drain(ctx context.Context, spread time.Duration) error {
	t.mu.Lock()
	t.draining = true
	cancels := make([]context.CancelFunc, 0, len(t.conns))
	for _, c := range t.conns {
		cancels = append(cancels, c)
	}
	t.mu.Unlock()

	rand.Shuffle(len(cancels), func(i, j int) { cancels[i], cancels[j] = cancels[j], cancels[i] })

	var gap time.Duration
	if n := len(cancels); n > 1 {
		gap = spread / time.Duration(n-1)
	}
	// Once ctx ends the rest are closed at once ("hurried"): the budget is gone, and a socket left
	// open past the drain is cut by the process exit anyway, with no close frame.
	hurried := false
	for i, cancel := range cancels {
		if i > 0 && gap > 0 && !hurried {
			timer := time.NewTimer(gap)
			select {
			case <-ctx.Done():
				hurried = true
			case <-timer.C:
			}
			timer.Stop()
		}
		cancel()
		t.m.wsDrainClosed.Add(1)
		if hurried {
			t.m.wsDrainHurried.Add(1)
		}
		if t.onDrainClose != nil {
			t.onDrainClose(!hurried)
		}
	}

	done := make(chan struct{})
	go func() { t.wg.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
