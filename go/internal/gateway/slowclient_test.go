package gateway

import (
	"context"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/fanout"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/ownerrpc"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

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
					roomruntime.WithNodeID("owner"), roomruntime.WithAddr("owner"), roomruntime.WithCoordinator(co),
					roomruntime.WithSnapshotEvery(0)) // the whole backlog stays to be resumed from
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
				if cuts != 0 {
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
					roomruntime.WithNodeID("owner"), roomruntime.WithAddr("owner"), roomruntime.WithCoordinator(co),
					roomruntime.WithSnapshotEvery(0)) // the whole backlog stays to be resumed from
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
// reading for now), control frames (here Pongs) still enqueue without tripping the overflow cut, and
// once the client reads again it gets every event in order plus its Pongs. The reserve is exactly
// controlReserve frames: the writer holds the Joined it is trying to hand over, streamOutLimit
// events fill their slots, and the controlReserve Pongs fill the rest of the queue. One Pong more
// overflows it, and that client (which is not reading at all) is cut, as before this change.
func TestControlFramesPassAWaitingRelay(t *testing.T) {
	for _, tc := range []struct {
		pings int
		cut   bool
	}{
		{pings: 4},
		{pings: controlReserve},
		{pings: controlReserve + 1, cut: true},
	} {
		t.Run(fmt.Sprintf("pings=%d", tc.pings), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				bg, stopAll := context.WithCancel(context.Background())
				defer stopAll()
				co := coord.NewMemory()
				rt := roomruntime.New(logstore.NewMemory(), fanout.NewMemory(),
					roomruntime.WithNodeID("owner"), roomruntime.WithAddr("owner"), roomruntime.WithCoordinator(co),
					roomruntime.WithSnapshotEvery(0)) // the whole backlog stays to be resumed from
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
				for i := range tc.pings {
					writePipe(bg, t, client, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Ping{Ping: &aetherv1.Ping{Id: fmt.Sprint(i)}}})
				}
				synctest.Wait()
				select {
				case <-done:
					if !tc.cut {
						t.Fatalf("%d control frames beside a waiting relay cut the connection; the reserve is %d",
							tc.pings, controlReserve)
					}
					return
				default:
					if tc.cut {
						t.Fatalf("%d control frames beside a waiting relay did not overflow a %d-frame reserve: "+
							"the stream is not held to streamOutLimit, or the reserve is bigger than it says", tc.pings, controlReserve)
					}
				}

				cursor, pongs := uint64(1), 0
				rctx, rcancel := context.WithTimeout(bg, time.Minute)
				defer rcancel()
				for cursor < backlog || pongs < tc.pings {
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
		})
	}
}

// markerFloodOwner is a real owner whose every Subscribe stream leads with n event-less responses:
// ready markers, and empty responses like the one TestRelaySkipsAnEventlessNonMarkerResponse sends.
// The real stream (its own marker, then the events) follows.
type markerFloodOwner struct {
	*ownerrpc.Server
	n int
}

func (o *markerFloodOwner) Subscribe(
	ctx context.Context, req *connect.Request[aetherv1.SubscribeRequest],
	stream *connect.ServerStream[aetherv1.SubscribeResponse],
) error {
	for i := range o.n {
		if err := stream.Send(&aetherv1.SubscribeResponse{Ready: i%2 == 0}); err != nil {
			return err
		}
	}
	return o.Server.Subscribe(ctx, req, stream)
}

// An event-less response (the ready marker, or an empty one) is never forwarded, so it never takes a
// stream slot. The writer gives a slot back only for a frame that carries an Event or an Ephemeral,
// so a marker forwarded as an empty Event would hold its slot for good; streamOutLimit of them would
// leave the relay waiting forever for a slot, with every later event stuck behind it. Here every
// subscription leads with 3×streamOutLimit of them, and the client must still get every event, with
// no slot held once it has read them.
func TestRelayEventlessResponsesTakeNoStreamSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		co := coord.NewMemory()
		rt := roomruntime.New(logstore.NewMemory(), fanout.NewMemory(), roomruntime.WithNodeID("owner"),
			roomruntime.WithAddr("owner"), roomruntime.WithCoordinator(co), roomruntime.WithLeaseTTL(time.Hour))
		if _, applied, err := rt.Commit(ctx, "room", "A", 1, eventBody("k", "1")); err != nil || !applied {
			t.Fatalf("seed commit: applied=%v err=%v", applied, err)
		}
		httpClient, stop := serveHandler(&markerFloodOwner{Server: ownerrpc.NewServer(rt), n: 3 * streamOutLimit})
		defer stop()
		srv := NewServer(DevAuthenticator{Header: "X"}, NewOwnerLocator(co, WithLocatorHTTPClient(httpClient)))

		client, server := newFramePipe()
		cn := newConn(srv, devPrincipal(t, "watcher"), server)
		go cn.run(ctx)
		writePipe(ctx, t, client, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Join{Join: &aetherv1.Join{
			RoomId: "room", SessionNonce: "n",
		}}})
		if j := readPipe(ctx, t, client).GetJoined(); j == nil || j.GetCurrentSeq() != 1 {
			t.Fatalf("joined = %v, want current_seq 1", j)
		}
		w := &wire{}
		go w.read(ctx, client)

		const events = 2 * streamOutLimit
		for i := 2; i <= events+1; i++ {
			if _, applied, err := rt.Commit(ctx, "room", "A", uint64(i), eventBody("k", fmt.Sprint(i))); err != nil || !applied {
				t.Fatalf("commit %d: applied=%v err=%v", i, applied, err)
			}
		}
		// Events only: a room status is not what this test is about.
		evs := func() []string {
			var out []string
			for _, s := range w.seen() {
				if strings.HasPrefix(s, "ev ") {
					out = append(out, s)
				}
			}
			return out
		}
		advanceUntil(t, time.Minute, "the events never all arrived", func() bool {
			got := evs()
			return len(got) > 0 && got[len(got)-1] == fmt.Sprintf("ev %d", events+1)
		})
		for i, s := range evs() {
			if want := fmt.Sprintf("ev %d", i+2); s != want {
				t.Fatalf("event frame %d = %q, want %q (a forwarded marker shows as \"ev 0\"): %q", i, s, want, evs())
			}
		}
		synctest.Wait()
		if held := len(cn.slots); held != 0 {
			t.Fatalf("%d stream slots still held after the client read every event: each leaked one stays held", held)
		}
		cancel()
	})
}
