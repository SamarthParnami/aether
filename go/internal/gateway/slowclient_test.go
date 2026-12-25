package gateway

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/fanout"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

// devPrincipal is the principal DevAuthenticator yields for id, so these tests get whatever access
// a dev principal has (every room, once per-room authorization lands) instead of hand-building a
// Principal that a room check would refuse.
func devPrincipal(t *testing.T, id string) Principal {
	t.Helper()
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	r.Header.Set("X-Aether-Principal", id)
	p, err := DevAuthenticator{Header: "X-Aether-Principal"}.Authenticate(context.Background(), r)
	if err != nil {
		t.Fatalf("dev principal %q: %v", id, err)
	}
	return p
}

// readCountingLog counts the events the owner reads back out of the log: each one is a paid item
// read once the log is DynamoDB.
type readCountingLog struct {
	logstore.LogStore
	read atomic.Int64
}

func (l *readCountingLog) Read(ctx context.Context, room string, from uint64) ([]*aetherv1.Event, error) {
	evs, err := l.LogStore.Read(ctx, room, from)
	l.read.Add(int64(len(evs)))
	return evs, err
}

// sockBuf models a socket's send buffer between the gateway's writer and a slow reader: it accepts
// up to cap(buf) frames without waiting for the reader, and a graceful Close still delivers what it
// already accepted. cap 0 is a direct handoff (the bare framePipe).
type sockBuf struct {
	*framePipe
	buf    chan []byte
	closed chan struct{}
	once   sync.Once
	pumped chan struct{}
}

func newSockBuf(p *framePipe, frames int) *sockBuf {
	s := &sockBuf{framePipe: p, buf: make(chan []byte, frames), closed: make(chan struct{}), pumped: make(chan struct{})}
	go func() {
		defer close(s.pumped)
		for {
			select {
			case b := <-s.buf:
				if s.framePipe.WriteFrame(context.Background(), b) != nil {
					return
				}
			case <-s.closed:
				for {
					select {
					case b := <-s.buf:
						if s.framePipe.WriteFrame(context.Background(), b) != nil {
							return
						}
					default:
						return
					}
				}
			}
		}
	}()
	return s
}

func (s *sockBuf) WriteFrame(ctx context.Context, b []byte) error {
	if cap(s.buf) == 0 {
		return s.framePipe.WriteFrame(ctx, b)
	}
	select {
	case s.buf <- b:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-s.closed:
		return net.ErrClosed
	}
}

func (s *sockBuf) Close() error {
	s.once.Do(func() {
		close(s.closed)
		go func() { <-s.pumped; _ = s.framePipe.Close() }()
	})
	return nil
}

// A resumed slow client catches up by being PACED, not cut (W19, "a very slow client").
//
// Before the relay waited for queue space, a resume streamed the backlog into the 64-frame outbound
// queue at memory speed, the queue overflowed, and send() disconnected the client; it resumed from
// the same cursor and the owner re-read the whole remaining backlog. Measured on that code: with no
// socket buffer the client never progressed (1177 cuts in 2 min, cursor stuck, 1.18M events re-read
// for a 1000-event backlog); with 128 frames of buffer, 7 cuts and 4.5x reads; a 5000-event backlog
// plus 50 commits/s live, 22 cuts and 12.6x reads.
//
// Every row must now catch up with at most one cut and read the log at most 1.1x the events it
// delivered.
func TestSlowClientResumeCatchesUp(t *testing.T) {
	for _, tc := range []struct {
		backlog int
		sockBuf int           // frames the socket takes before the writer waits
		perRead time.Duration // the client's read cost per frame (a slow link)
		liveHz  int           // commits per second landing while it catches up
	}{
		{1000, 0, 2 * time.Millisecond, 0},
		{1000, 128, 2 * time.Millisecond, 0},
		{1000, 512, 2 * time.Millisecond, 0},
		{1000, 128, 2 * time.Millisecond, 20},
		{2500, 256, 2 * time.Millisecond, 50},
		{1000, 0, 20 * time.Millisecond, 10},
	} {
		name := fmt.Sprintf("backlog=%d/sockbuf=%d/read=%s/live=%dHz", tc.backlog, tc.sockBuf, tc.perRead, tc.liveHz)
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				bg, stopAll := context.WithCancel(context.Background())
				defer stopAll()
				co := coord.NewMemory()
				lg := &readCountingLog{LogStore: logstore.NewMemory()}
				rt := roomruntime.New(lg, fanout.NewMemory(),
					roomruntime.WithNodeID("owner"), roomruntime.WithAddr("owner"), roomruntime.WithCoordinator(co))
				httpClient, stop := serveInMemOwner(rt)
				defer stop()
				for i := 1; i <= tc.backlog; i++ {
					if _, _, err := rt.Commit(bg, "room", "presenter", uint64(i), eventBody("k", fmt.Sprint(i))); err != nil {
						t.Fatal(err)
					}
				}
				var produced atomic.Int64
				produced.Store(int64(tc.backlog))
				var pwg sync.WaitGroup
				if tc.liveHz > 0 {
					pwg.Add(1)
					go func() {
						defer pwg.Done()
						tick := time.NewTicker(time.Second / time.Duration(tc.liveHz))
						defer tick.Stop()
						for seq := uint64(tc.backlog + 1); ; seq++ {
							select {
							case <-bg.Done():
								return
							case <-tick.C:
							}
							if _, _, err := rt.Commit(bg, "room", "presenter", seq, eventBody("k", fmt.Sprint(seq))); err == nil {
								produced.Add(1)
							}
						}
					}()
				}
				srv := NewServer(DevAuthenticator{Header: "X-Aether-Principal"},
					NewOwnerLocator(co, WithLocatorHTTPClient(httpClient)))

				readsBefore := lg.read.Load()
				const startCursor = 1
				cursor, cuts := uint64(startCursor), 0
				deadline := time.Now().Add(2 * time.Minute)
				slow := devPrincipal(t, "slow")
				caughtUp := false
				for !caughtUp && time.Now().Before(deadline) {
					client, server := newFramePipe()
					ctx, cancel := context.WithCancel(bg)
					done := make(chan struct{})
					go func() {
						defer close(done)
						newConn(srv, slow, newSockBuf(server, tc.sockBuf)).run(ctx)
					}()
					writePipe(ctx, t, client, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Join{Join: &aetherv1.Join{
						RoomId: "room", SessionNonce: "n", FromSeq: cursor,
					}}})
					rctx, rcancel := context.WithDeadline(ctx, deadline) // a wedged relay fails the row, never hangs it
					for {
						data, err := client.ReadFrame(rctx)
						if err != nil {
							break // the gateway cut us (or the deadline passed)
						}
						time.Sleep(tc.perRead)
						var m aetherv1.ServerMessage
						if proto.Unmarshal(data, &m) != nil {
							continue
						}
						if ev := m.GetEvent(); ev != nil {
							if ev.GetRoomSeq() != cursor+1 {
								t.Fatalf("event @%d after cursor %d: delivery must stay gap-free", ev.GetRoomSeq(), cursor)
							}
							cursor++
						}
						if int64(cursor) >= produced.Load() {
							caughtUp = true
							break
						}
					}
					rcancel()
					cancel()
					_ = client.Close()
					<-done
					if !caughtUp {
						cuts++
						time.Sleep(100 * time.Millisecond) // the SDK's first reconnect backoff
					}
				}
				stopAll()
				pwg.Wait()

				delivered := int64(cursor - startCursor)
				reads := lg.read.Load() - readsBefore
				t.Logf("delivered=%d cuts=%d events-read-from-log=%d (%.2fx)", delivered, cuts, reads,
					float64(reads)/float64(max(delivered, 1)))
				if !caughtUp {
					t.Fatalf("never caught up: cursor %d of %d after 2m (%d cuts)", cursor, produced.Load(), cuts)
				}
				if cuts > 1 {
					t.Errorf("cut %d times while catching up; a slow client must be paced, not disconnected", cuts)
				}
				if float64(reads) > 1.1*float64(delivered) {
					t.Errorf("owner read %d events from the log to deliver %d (> 1.1x): catch-up is re-reading the backlog",
						reads, delivered)
				}
			})
		})
	}
}

// stuckConn is a client socket that has stopped draining: writes wait (until a deadline) once
// accepted frames reach its buffer size, and pings never return a pong unless pong is set.
type stuckConn struct {
	*framePipe
	accept int // frames accepted before WriteFrame blocks; -1 = every write succeeds after delay
	delay  time.Duration
	pong   bool

	mu    sync.Mutex
	wrote int
}

func (s *stuckConn) WriteFrame(ctx context.Context, _ []byte) error {
	s.mu.Lock()
	ok := s.accept < 0 || s.wrote < s.accept
	if ok {
		s.wrote++
	}
	s.mu.Unlock()
	if ok {
		if s.delay > 0 {
			t := time.NewTimer(s.delay)
			defer t.Stop()
			select {
			case <-t.C:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}
	<-ctx.Done() // a socket that never drains again
	return ctx.Err()
}

func (s *stuckConn) Ping(ctx context.Context) error {
	if s.pong {
		return nil
	}
	<-ctx.Done()
	return ctx.Err()
}

func (s *stuckConn) Close() error { return s.framePipe.Close() }

// Pacing must not keep a dead client: with the relay waiting for queue space instead of cutting, a
// client that stops draining is still torn down by the writer's writeTimeout (a frame it cannot get
// out) or by the ping loop (a socket that trickles writes but never answers a ping), and the relay
// waiting on it exits with the connection.
func TestStuckClientIsStillCut(t *testing.T) {
	for _, tc := range []struct {
		name     string
		conn     func(p *framePipe) frameConn
		min, max time.Duration
	}{
		{
			name: "socket-full/writeTimeout",
			conn: func(p *framePipe) frameConn { return &stuckConn{framePipe: p, accept: 100, pong: true} },
			min:  writeTimeout, max: writeTimeout + time.Second,
		},
		{
			name: "trickling-writes-no-pong/pingTimeout",
			conn: func(p *framePipe) frameConn {
				return &stuckConn{framePipe: p, accept: -1, delay: writeTimeout / 2}
			},
			min: pingInterval + pingTimeout, max: pingInterval + pingTimeout + time.Second,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				bg, stopAll := context.WithCancel(context.Background())
				defer stopAll()
				co := coord.NewMemory()
				rt := roomruntime.New(logstore.NewMemory(), fanout.NewMemory(),
					roomruntime.WithNodeID("owner"), roomruntime.WithAddr("owner"), roomruntime.WithCoordinator(co))
				httpClient, stop := serveInMemOwner(rt)
				defer stop()
				for i := 1; i <= 2000; i++ { // a backlog far past the queue, so the relay waits
					if _, _, err := rt.Commit(bg, "room", "presenter", uint64(i), eventBody("k", fmt.Sprint(i))); err != nil {
						t.Fatal(err)
					}
				}
				srv := NewServer(DevAuthenticator{Header: "X-Aether-Principal"},
					NewOwnerLocator(co, WithLocatorHTTPClient(httpClient)))

				client, server := newFramePipe()
				done := make(chan struct{})
				start := time.Now()
				stuck := devPrincipal(t, "stuck")
				go func() { defer close(done); newConn(srv, stuck, tc.conn(server)).run(bg) }()
				writePipe(bg, t, client, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Join{Join: &aetherv1.Join{
					RoomId: "room", SessionNonce: "n", FromSeq: 1,
				}}})

				select {
				case <-done:
				case <-time.After(tc.max):
					t.Fatalf("a client that stopped draining is still connected after %s", tc.max)
				}
				if took := time.Since(start); took < tc.min {
					t.Fatalf("cut after %s, before %s: the client was cut for overflow, not for being stuck", took, tc.min)
				}
			})
		})
	}
}

// The controlReserve: while a relay is parked waiting for queue space (the client has stopped
// reading for now), control frames — here a Pong — still enqueue without tripping the overflow
// cut, and once the client reads again it gets every event in order plus its Pong.
func TestControlFramesPassAWaitingRelay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		bg, stopAll := context.WithCancel(context.Background())
		defer stopAll()
		co := coord.NewMemory()
		rt := roomruntime.New(logstore.NewMemory(), fanout.NewMemory(),
			roomruntime.WithNodeID("owner"), roomruntime.WithAddr("owner"), roomruntime.WithCoordinator(co))
		httpClient, stop := serveInMemOwner(rt)
		defer stop()
		const backlog = 500
		for i := 1; i <= backlog; i++ {
			if _, _, err := rt.Commit(bg, "room", "presenter", uint64(i), eventBody("k", fmt.Sprint(i))); err != nil {
				t.Fatal(err)
			}
		}
		srv := NewServer(DevAuthenticator{Header: "X-Aether-Principal"},
			NewOwnerLocator(co, WithLocatorHTTPClient(httpClient)))
		client, server := newFramePipe()
		done := make(chan struct{})
		paused := devPrincipal(t, "paused")
		go func() { defer close(done); newConn(srv, paused, server).run(bg) }()
		writePipe(bg, t, client, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Join{Join: &aetherv1.Join{
			RoomId: "room", SessionNonce: "n", FromSeq: 1,
		}}})

		synctest.Wait() // the relay has filled the queue and is parked waiting for a slot
		const pings = 4 // fewer than controlReserve, more than zero headroom would allow
		for i := range pings {
			writePipe(bg, t, client, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Ping{Ping: &aetherv1.Ping{Id: fmt.Sprint(i)}}})
		}
		synctest.Wait()

		cursor, pongs := uint64(1), 0
		rctx, rcancel := context.WithTimeout(bg, time.Minute)
		defer rcancel()
		for cursor < backlog || pongs < pings {
			m := readPipe(rctx, t, client) // fails the test if the conn was cut or delivery wedged
			switch {
			case m.GetEvent() != nil:
				if m.GetEvent().GetRoomSeq() != cursor+1 {
					t.Fatalf("event @%d after %d", m.GetEvent().GetRoomSeq(), cursor)
				}
				cursor++
			case m.GetPong() != nil:
				pongs++
			}
		}
		select {
		case <-done:
			t.Fatal("the connection ended; control frames must fit beside a waiting relay")
		default:
		}
		stopAll()
		_ = client.Close()
		<-done
	})
}
