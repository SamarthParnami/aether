package gateway

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/gen/aether/v1/aetherv1connect"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/fanout"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/ownerrpc"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

// LIVE means "the owner is serving this room", so the relay may only signal it once the owner has
// CONFIRMED the subscription — its ready marker, or (from an owner too old to send one) the first
// event. A Connect server stream reports a refusal on the first Receive, not when Subscribe
// returns, so signalling LIVE on return flapped FROZEN→LIVE→FROZEN on every refused attempt of a
// re-home, and the SDK re-sends its pending commits on each LIVE (worst-case rows W1/W3, W21).

// gatedOwner is a real owner (ownerrpc over a Runtime) whose Subscribe can be made to refuse with a
// chosen code, or to behave like an owner from before the ready marker (it drops want_ready).
type gatedOwner struct {
	*ownerrpc.Server

	mu         sync.Mutex
	refuse     connect.Code // 0 = serve
	old        bool
	junk       bool // lead a served stream with an empty SubscribeResponse (neither event nor marker)
	subscribes int
	refused    int
}

func (g *gatedOwner) Subscribe(
	ctx context.Context, req *connect.Request[aetherv1.SubscribeRequest],
	stream *connect.ServerStream[aetherv1.SubscribeResponse],
) error {
	g.mu.Lock()
	g.subscribes++
	code, old, junk := g.refuse, g.old, g.junk
	if code != 0 {
		g.refused++
	}
	g.mu.Unlock()
	if code != 0 {
		return connect.NewError(code, errors.New("gatedOwner: refused"))
	}
	if old {
		req.Msg.WantReady = false // an owner that predates the field never sees it
	}
	if junk {
		if err := stream.Send(&aetherv1.SubscribeResponse{}); err != nil {
			return err
		}
	}
	return g.Server.Subscribe(ctx, req, stream)
}

func (g *gatedOwner) set(refuse connect.Code) {
	g.mu.Lock()
	g.refuse = refuse
	g.mu.Unlock()
}

func (g *gatedOwner) counts() (subscribes, refused int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.subscribes, g.refused
}

// serveHandler serves h over in-memory pipes; every dial reaches it whatever the addr.
func serveHandler(h aetherv1connect.RoomServiceHandler) (*http.Client, func()) {
	ln := newMemListener()
	mux := http.NewServeMux()
	mux.Handle(aetherv1connect.NewRoomServiceHandler(h))
	srv := &http.Server{Handler: mux}
	go func() { _ = srv.Serve(ln) }()
	return &http.Client{Transport: &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) { return ln.dial(ctx) },
	}}, func() { _ = srv.Close(); _ = ln.Close() }
}

// wire records, in order, what a client receives after its Joined: "FROZEN", "LIVE", "ev N".
type wire struct {
	mu  sync.Mutex
	got []string
	at  []time.Time // fake time each entry arrived
}

func (w *wire) read(ctx context.Context, pipe *framePipe) {
	for {
		data, err := pipe.ReadFrame(ctx)
		if err != nil {
			return
		}
		var m aetherv1.ServerMessage
		if proto.Unmarshal(data, &m) != nil {
			continue
		}
		var s string
		switch b := m.GetBody().(type) {
		case *aetherv1.ServerMessage_RoomStatus:
			s = map[aetherv1.RoomStatus_Status]string{
				aetherv1.RoomStatus_STATUS_FROZEN: "FROZEN", aetherv1.RoomStatus_STATUS_LIVE: "LIVE",
			}[b.RoomStatus.GetStatus()]
		case *aetherv1.ServerMessage_Event:
			s = fmt.Sprintf("ev %d", b.Event.GetRoomSeq()) // a forwarded marker would show as "ev 0"
		default:
			continue
		}
		w.mu.Lock()
		w.got = append(w.got, s)
		w.at = append(w.at, time.Now())
		w.mu.Unlock()
	}
}

func (w *wire) arrived(i int) time.Time {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.at[i]
}

func (w *wire) seen() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.got)
}

// advanceUntil steps fake time until cond holds, failing after budget.
func advanceUntil(t *testing.T, budget time.Duration, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(budget); ; {
		synctest.Wait()
		if cond() {
			return
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("after %v of fake time: %s", budget, what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// devPrincipal is the principal a dev handshake for id gets: built by DevAuthenticator rather than
// by hand, so it carries whatever room access DevAuthenticator grants (every room, once principals
// are scoped to rooms) and the Join is not refused for want of it.
func devPrincipal(t *testing.T, id string) Principal {
	t.Helper()
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	r.Header.Set("X-Aether-Principal", id)
	p, err := DevAuthenticator{Header: "X-Aether-Principal"}.Authenticate(context.Background(), r)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// joinThrough connects a client to srv, Joins room (expecting current_seq want), and starts
// recording everything after the Joined.
func joinThrough(ctx context.Context, t *testing.T, srv *Server, room string, want uint64) *wire {
	t.Helper()
	client, server := newFramePipe()
	go newConn(srv, devPrincipal(t, "watcher"), server).run(ctx)
	writePipe(ctx, t, client, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Join{Join: &aetherv1.Join{
		RoomId: room, SessionNonce: "n",
	}}})
	if j := readPipe(ctx, t, client).GetJoined(); j == nil || j.GetCurrentSeq() != want {
		t.Fatalf("joined = %v, want current_seq %d", j, want)
	}
	w := &wire{}
	go w.read(ctx, client)
	return w
}

// While the resolved node refuses the subscription — not the owner (FAILED_PRECONDITION) or
// draining (RESOURCE_EXHAUSTED) — the client sees one FROZEN and never a LIVE, however many attempts
// are refused. When the node does serve, exactly one LIVE: from the marker for a new owner (with no
// commit needed), from the first event for an owner too old to send one.
func TestRelayRefusedSubscribeNeverSignalsLive(t *testing.T) {
	for _, code := range []connect.Code{connect.CodeFailedPrecondition, connect.CodeResourceExhausted} {
		for _, old := range []bool{false, true} {
			owner := "marker owner"
			if old {
				owner = "pre-marker owner"
			}
			t.Run(fmt.Sprintf("%v/%s", code, owner), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					ctx, cancel := context.WithCancel(context.Background())
					defer cancel()
					co := coord.NewMemory()
					rt := roomruntime.New(logstore.NewMemory(), fanout.NewMemory(), roomruntime.WithNodeID("owner"),
						roomruntime.WithAddr("owner"), roomruntime.WithCoordinator(co), roomruntime.WithLeaseTTL(time.Hour))
					if _, applied, err := rt.Commit(ctx, "room", "A", 1, eventBody("k", "1")); err != nil || !applied {
						t.Fatalf("seed commit: applied=%v err=%v", applied, err)
					}
					g := &gatedOwner{Server: ownerrpc.NewServer(rt), refuse: code, old: old}
					httpClient, stop := serveHandler(g)
					defer stop()
					srv := NewServer(DevAuthenticator{Header: "X"},
						NewOwnerLocator(co, WithLocatorHTTPClient(httpClient)), WithRand(newLockedRand(7)))
					w := joinThrough(ctx, t, srv, "room", 1)

					advanceUntil(t, time.Minute, "the node was not asked 5 times", func() bool {
						_, refused := g.counts()
						return refused >= 5
					})
					if got := w.seen(); !slices.Equal(got, []string{"FROZEN"}) {
						t.Fatalf("while every subscribe is refused the client saw %q, want just [FROZEN]", got)
					}

					g.set(0)
					if !old {
						// A quiet room: no commit, yet the marker alone must bring LIVE.
						advanceUntil(t, 30*time.Second, "no LIVE from the ready marker", func() bool {
							return len(w.seen()) >= 2
						})
						if got, want := w.seen(), []string{"FROZEN", "LIVE"}; !slices.Equal(got, want) {
							t.Fatalf("once the node served a quiet room the client saw %q, want %q", got, want)
						}
					} else {
						// A pre-marker owner serving a quiet room says nothing until the first commit, so
						// the room stays FROZEN — exactly as before this change (the SDK's own retry timer
						// is what moves its commits meanwhile). Pinned so the limitation stays visible.
						advanceUntil(t, 30*time.Second, "the pre-marker owner never served", func() bool {
							n, refused := g.counts()
							return n > refused
						})
						time.Sleep(30 * time.Second)
						synctest.Wait()
						if got := w.seen(); !slices.Equal(got, []string{"FROZEN"}) {
							t.Fatalf("a pre-marker owner serving a quiet room: the client saw %q, want it to stay [FROZEN]", got)
						}
					}
					if _, applied, err := rt.Commit(ctx, "room", "A", 2, eventBody("k", "2")); err != nil || !applied {
						t.Fatalf("commit: applied=%v err=%v", applied, err)
					}
					advanceUntil(t, 30*time.Second, "event 2 never arrived", func() bool { return len(w.seen()) >= 3 })
					if got, want := w.seen(), []string{"FROZEN", "LIVE", "ev 2"}; !slices.Equal(got, want) {
						t.Fatalf("client saw %q, want %q", got, want)
					}
					cancel()
				})
			})
		}
	}
}

// A refused subscribe is not a connection: the relay keeps backing off while the node refuses,
// instead of resetting to the 200ms floor each time and hammering a draining node (and coord).
func TestRelayKeepsBackingOffWhileTheNodeRefuses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		co := coord.NewMemory()
		rt := roomruntime.New(logstore.NewMemory(), fanout.NewMemory(), roomruntime.WithNodeID("owner"),
			roomruntime.WithAddr("owner"), roomruntime.WithCoordinator(co), roomruntime.WithLeaseTTL(time.Hour))
		if _, applied, err := rt.Commit(ctx, "room", "A", 1, eventBody("k", "1")); err != nil || !applied {
			t.Fatalf("seed commit: applied=%v err=%v", applied, err)
		}
		g := &gatedOwner{Server: ownerrpc.NewServer(rt), refuse: connect.CodeResourceExhausted}
		httpClient, stop := serveHandler(g)
		defer stop()
		srv := NewServer(DevAuthenticator{Header: "X"},
			NewOwnerLocator(co, WithLocatorHTTPClient(httpClient)), WithRand(newLockedRand(3)))
		w := joinThrough(ctx, t, srv, "room", 1)

		time.Sleep(30 * time.Second)
		synctest.Wait()
		// Backoff 200ms doubling to a 5s cap, half-jittered: at most ~16 attempts in 30s. Resetting
		// on each refused attempt would make it ~150-300.
		if n, _ := g.counts(); n > 20 {
			t.Fatalf("%d subscribe attempts in 30s against a refusing node, want <= 20 (backoff reset on a refusal)", n)
		}
		if got := w.seen(); !slices.Equal(got, []string{"FROZEN"}) {
			t.Fatalf("client saw %q, want just [FROZEN]", got)
		}
		cancel()
	})
}

// A quiet room re-homed twice with nobody committing (W1, W2): each takeover's ready marker brings
// LIVE with no event behind it, within the resubscribe's own round trip (the same fake instant as
// the relay's first dial to the new owner — the in-memory network takes no fake time, so any wait for
// an event or a retry would show), and the cursor survives the marker — the second re-subscribe
// resumes from room_seq 1, so nothing is replayed twice and the next commit arrives exactly once.
func TestRelayQuietRoomGoesLiveOnTheMarkerAcrossTwoTakeovers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		cl, _ := newDSTCluster(11, 3, 0)
		defer cl.stopAll()
		if _, applied, err := cl.owners[0].Commit(ctx, "room", "A", 1, eventBody("k", "1")); err != nil || !applied {
			t.Fatalf("seed commit: applied=%v err=%v", applied, err)
		}
		// The gateway dials through a transport that stamps each owner's first dial.
		var dmu sync.Mutex
		firstDial := map[string]time.Time{}
		base := cl.net.httpClient().Transport.(*http.Transport)
		stamped := &http.Client{Transport: &http.Transport{
			DialContext: func(ctx context.Context, network, hostport string) (net.Conn, error) {
				host, _, _ := net.SplitHostPort(hostport)
				dmu.Lock()
				if _, ok := firstDial[host]; !ok {
					firstDial[host] = time.Now()
				}
				dmu.Unlock()
				return base.DialContext(ctx, network, hostport)
			},
		}}
		gw := NewServer(DevAuthenticator{Header: "X"},
			NewOwnerLocator(cl.co, WithLocatorHTTPClient(stamped)), WithRand(newLockedRand(11)))
		w := joinThrough(ctx, t, gw, "room", 1)
		synctest.Wait()

		want := []string{}
		for _, next := range []int{1, 2} {
			prev := next - 1
			if err := cl.owners[prev].Release(ctx, "room"); err != nil {
				t.Fatal(err)
			}
			cl.killOwner(prev)
			advanceUntil(t, 10*time.Second, "no FROZEN after the owner died", func() bool {
				return len(w.seen()) > len(want)
			})
			// The survivor takes the room over WITHOUT a commit (a snapshot read claims it).
			if _, err := cl.owners[next].Join(ctx, "room"); err != nil {
				t.Fatalf("owner-%d takeover: %v", next, err)
			}
			want = append(want, "FROZEN", "LIVE")
			advanceUntil(t, 30*time.Second, fmt.Sprintf("no LIVE after owner-%d took over a quiet room", next), func() bool {
				return len(w.seen()) >= len(want)
			})
			if got := w.seen(); !slices.Equal(got, want) {
				t.Fatalf("after takeover %d the client saw %q, want %q", next, got, want)
			}
			dmu.Lock()
			resubscribed, ok := firstDial[fmt.Sprintf("owner-%d", next)]
			dmu.Unlock()
			if live := w.arrived(len(want) - 1); !ok || !live.Equal(resubscribed) {
				t.Fatalf("LIVE from owner-%d at %v, its resubscribe dialled at %v (ok=%v): want the same instant",
					next, live, resubscribed, ok)
			}
		}

		if _, applied, err := cl.owners[2].Commit(ctx, "room", "A", 2, eventBody("k", "2")); err != nil || !applied {
			t.Fatalf("commit: applied=%v err=%v", applied, err)
		}
		want = append(want, "ev 2")
		advanceUntil(t, 30*time.Second, "event 2 never arrived", func() bool { return len(w.seen()) >= len(want) })
		time.Sleep(5 * time.Second) // anything replayed twice would land in this window
		synctest.Wait()
		if got := w.seen(); !slices.Equal(got, want) {
			t.Fatalf("client saw %q, want %q", got, want)
		}
		cancel()
	})
}

// A dead owner whose lease is still live (crashed, not released): the directory keeps naming it, and
// every Subscribe "returns" with the dial failure surfacing only on the first Receive. The relay must
// show zero LIVE frames and keep backing off across those attempts. Signalling LIVE (and resetting
// the backoff) on Subscribe's return made it flap FROZEN→LIVE every 100-200ms, and the SDK re-sent
// its pending commit on each LIVE until it gave up (W1/W2/W3, I5).
func TestRelayDeadOwnerWithALiveLeaseNeverSignalsLiveAndBacksOff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		co := coord.NewMemory()
		rt := roomruntime.New(logstore.NewMemory(), fanout.NewMemory(), roomruntime.WithNodeID("owner"),
			roomruntime.WithAddr("owner"), roomruntime.WithCoordinator(co), roomruntime.WithLeaseTTL(time.Hour))
		if _, applied, err := rt.Commit(ctx, "room", "A", 1, eventBody("k", "1")); err != nil || !applied {
			t.Fatalf("seed commit: applied=%v err=%v", applied, err)
		}
		ln := newMemListener()
		mux := http.NewServeMux()
		mux.Handle(aetherv1connect.NewRoomServiceHandler(ownerrpc.NewServer(rt)))
		httpSrv := &http.Server{Handler: mux}
		go func() { _ = httpSrv.Serve(ln) }()
		// Count the relay's Subscribe calls at the client (a dead owner never sees them). Not dials:
		// the paired ephemeral relay dials too, or not, depending on how far it got before its
		// attempt was torn down, so dials per attempt are not fixed.
		subs := &subscribeCounter{base: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) { return ln.dial(ctx) },
		}}
		httpClient := &http.Client{Transport: subs}
		srv := NewServer(DevAuthenticator{Header: "X"},
			NewOwnerLocator(co, WithLocatorHTTPClient(httpClient)), WithRand(newLockedRand(5)))
		w := joinThrough(ctx, t, srv, "room", 1)
		synctest.Wait()

		// Crash: the server and listener go, the lease stays (an hour of TTL left).
		_ = httpSrv.Close()
		_ = ln.Close()
		before := subs.count()
		time.Sleep(30 * time.Second)
		synctest.Wait()
		attempts := subs.count() - before
		if got := w.seen(); !slices.Equal(got, []string{"FROZEN"}) {
			t.Fatalf("with the owner dead and its lease live the client saw %q, want just [FROZEN]", got)
		}
		if l, ok, _ := co.Current(ctx, "room", time.Now()); !ok || l.Owner != "owner" {
			t.Fatalf("lease = %+v ok=%v — the test needs the dead owner's lease still live", l, ok)
		}
		// Backoff 200ms doubling to a 5s cap, half-jittered: at most ~16 attempts in 30s.
		if attempts < 3 || attempts > 20 {
			t.Fatalf("%d Subscribe attempts to a dead owner in 30s, want 3..20 (still retrying, but backing off)", attempts)
		}
		cancel()
	})
}

// A SubscribeResponse with neither an event nor the marker (from some future or broken owner) is
// skipped: it is not forwarded as an empty Event (cursor 0 at the client), and it confirms nothing,
// so it brings no LIVE. Only the first real event does, here from an owner that sends no marker.
func TestRelaySkipsAnEventlessNonMarkerResponse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		co := coord.NewMemory()
		rt := roomruntime.New(logstore.NewMemory(), fanout.NewMemory(), roomruntime.WithNodeID("owner"),
			roomruntime.WithAddr("owner"), roomruntime.WithCoordinator(co), roomruntime.WithLeaseTTL(time.Hour))
		if _, applied, err := rt.Commit(ctx, "room", "A", 1, eventBody("k", "1")); err != nil || !applied {
			t.Fatalf("seed commit: applied=%v err=%v", applied, err)
		}
		g := &gatedOwner{Server: ownerrpc.NewServer(rt), refuse: connect.CodeFailedPrecondition, old: true, junk: true}
		httpClient, stop := serveHandler(g)
		defer stop()
		srv := NewServer(DevAuthenticator{Header: "X"},
			NewOwnerLocator(co, WithLocatorHTTPClient(httpClient)), WithRand(newLockedRand(9)))
		w := joinThrough(ctx, t, srv, "room", 1)
		advanceUntil(t, 10*time.Second, "never froze", func() bool { return len(w.seen()) >= 1 })

		g.set(0)
		served := func() bool { n, refused := g.counts(); return n > refused }
		advanceUntil(t, 30*time.Second, "the node never served", served)
		time.Sleep(time.Second)
		synctest.Wait()
		if got := w.seen(); !slices.Equal(got, []string{"FROZEN"}) {
			t.Fatalf("after an event-less, marker-less response the client saw %q, want just [FROZEN]", got)
		}
		if _, applied, err := rt.Commit(ctx, "room", "A", 2, eventBody("k", "2")); err != nil || !applied {
			t.Fatalf("commit: applied=%v err=%v", applied, err)
		}
		advanceUntil(t, 30*time.Second, "event 2 never arrived", func() bool { return len(w.seen()) >= 3 })
		if got, want := w.seen(), []string{"FROZEN", "LIVE", "ev 2"}; !slices.Equal(got, want) {
			t.Fatalf("client saw %q, want %q", got, want)
		}
		cancel()
	})
}

// subscribeCounter counts the event-stream Subscribe requests sent through it.
type subscribeCounter struct {
	base http.RoundTripper
	mu   sync.Mutex
	n    int
}

func (c *subscribeCounter) RoundTrip(req *http.Request) (*http.Response, error) {
	if strings.HasSuffix(req.URL.Path, "/Subscribe") {
		c.mu.Lock()
		c.n++
		c.mu.Unlock()
	}
	return c.base.RoundTrip(req)
}

func (c *subscribeCounter) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.n
}

// readFailingLog is a log whose Reads can be made to fail while appends and the coordinator stay
// healthy — a throttled store (W11-W13).
type readFailingLog struct {
	logstore.LogStore
	mu   sync.Mutex
	fail bool
}

func (l *readFailingLog) Read(ctx context.Context, roomID string, fromSeq uint64) ([]*aetherv1.Event, error) {
	l.mu.Lock()
	fail := l.fail
	l.mu.Unlock()
	if fail {
		return nil, errors.New("readFailingLog: read throttled")
	}
	return l.LogStore.Read(ctx, roomID, fromSeq)
}

// An owner that still holds the lease but cannot read its log (W11-W13: the store throttling reads,
// coord healthy) is not serving the room. Every resubscribe acquires fine and then fails its first
// read, so the client must see zero LIVE frames and the relay must keep backing off — a marker sent
// before that read flapped LIVE→FROZEN every 100-200ms with the backoff reset each time.
func TestRelayOwnerThatCannotReadItsLogNeverSignalsLive(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		co := coord.NewMemory()
		log := &readFailingLog{LogStore: logstore.NewMemory()}
		rt := roomruntime.New(log, fanout.NewMemory(), roomruntime.WithNodeID("owner"),
			roomruntime.WithAddr("owner"), roomruntime.WithCoordinator(co), roomruntime.WithLeaseTTL(time.Hour))
		if _, applied, err := rt.Commit(ctx, "room", "A", 1, eventBody("k", "1")); err != nil || !applied {
			t.Fatalf("seed commit: applied=%v err=%v", applied, err)
		}
		g := &gatedOwner{Server: ownerrpc.NewServer(rt)}
		httpClient, stop := serveHandler(g)
		defer stop()
		srv := NewServer(DevAuthenticator{Header: "X"},
			NewOwnerLocator(co, WithLocatorHTTPClient(httpClient)), WithRand(newLockedRand(13)))
		w := joinThrough(ctx, t, srv, "room", 1)
		synctest.Wait()

		log.mu.Lock()
		log.fail = true // the established stream's next poll read fails and ends it
		log.mu.Unlock()
		before, _ := g.counts()
		time.Sleep(40 * time.Second)
		synctest.Wait()
		after, _ := g.counts()

		if got := w.seen(); !slices.Equal(got, []string{"FROZEN"}) {
			t.Fatalf("with the owner unable to read its log the client saw %q, want just [FROZEN]", got)
		}
		// The first read fails ~one tail poll in; then backoff 200ms doubling to the 5s cap, half
		// jittered: at most ~18 attempts in the rest of 40s. Resetting on each attempt makes it ~200.
		if n := after - before; n < 3 || n > 22 {
			t.Fatalf("%d Subscribe attempts in 40s against an owner that cannot read, want 3..22 (backing off)", n)
		}
		if l, ok, _ := co.Current(ctx, "room", time.Now()); !ok || l.Owner != "owner" {
			t.Fatalf("lease = %+v ok=%v — the test needs the owner to keep holding the room", l, ok)
		}

		// The store recovers: the next attempt reads, confirms, and the room goes LIVE.
		log.mu.Lock()
		log.fail = false
		log.mu.Unlock()
		advanceUntil(t, 30*time.Second, "no LIVE after reads recovered", func() bool { return len(w.seen()) >= 2 })
		if got, want := w.seen(), []string{"FROZEN", "LIVE"}; !slices.Equal(got, want) {
			t.Fatalf("after reads recovered the client saw %q, want %q", got, want)
		}
		cancel()
	})
}
