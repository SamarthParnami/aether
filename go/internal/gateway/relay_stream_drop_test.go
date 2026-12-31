package gateway_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	mathrand "math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/gen/aether/v1/aetherv1connect"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/fanout"
	"github.com/SamarthParnami/aether/go/internal/gateway"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/ownerrpc"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

// A Subscribe stream that drops mid-class must never end the relay (I5). connect-go reports such a
// drop with whatever code the cut happens to produce — INVALID_ARGUMENT "incomplete envelope" for a
// FIN or RST between messages, UNKNOWN for a cut mid-message, INTERNAL "unexpected EOF" for a body
// that ends with no end-stream message — and none of them is the owner talking. These tests put a
// real TCP proxy between the gateway and a real owner on loopback, cut the relay's Subscribe
// connection each of those ways, twice per run, and check that the relay re-subscribes from its
// cursor and the client gets every later event exactly once, in order, without a reload.

const (
	subscribePath          = "/aether.v1.RoomService/Subscribe"
	subscribeEphemeralPath = "/aether.v1.RoomService/SubscribeEphemeral"
)

type dropKind int

const (
	finIdle      dropKind = iota + 1 // FIN between messages
	rstIdle                          // RST between messages (SO_LINGER 0, then close)
	midMessage                       // half of the next envelope, then FIN
	cleanBodyEnd                     // the chunked body's last-chunk, with no end-stream message
)

func (k dropKind) String() string {
	return map[dropKind]string{
		finIdle: "fin-between-messages", rstIdle: "rst-between-messages",
		midMessage: "cut-mid-message", cleanBodyEnd: "clean-end-without-end-stream",
	}[k]
}

// dropProxy forwards gateway→owner connections on loopback. The gateway dials it with keep-alives
// off, so each connection carries one request: Subscribe ones are parsed (to record from_seq and
// re-chunk the response envelope by envelope, which is what lets a cut land between or inside
// envelopes); every other request is copied through byte for byte.
type dropProxy struct {
	t        *testing.T
	ln       net.Listener
	upstream string

	mu         sync.Mutex
	subs       []*proxiedStream // every Subscribe, in arrival order
	ephemerals []net.Conn       // client sides of SubscribeEphemeral connections
	armed      dropKind         // a midMessage cut waiting for the next envelope
	cutDone    chan struct{}
}

type proxiedStream struct {
	fromSeq uint64
	client  net.Conn
	up      net.Conn
	wmu     sync.Mutex // serializes writes to client with a cut
	cut     bool
}

func newDropProxy(t *testing.T) *dropProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &dropProxy{t: t, ln: ln}
	t.Cleanup(func() { _ = ln.Close() })
	return p
}

func (p *dropProxy) addr() string { return p.ln.Addr().String() }

func (p *dropProxy) serve(upstream string) {
	p.upstream = upstream
	go func() {
		for {
			c, err := p.ln.Accept()
			if err != nil {
				return
			}
			go p.handle(c)
		}
	}()
}

func (p *dropProxy) handle(client net.Conn) {
	defer func() { _ = client.Close() }()
	up, err := net.Dial("tcp", p.upstream)
	if err != nil {
		return
	}
	defer func() { _ = up.Close() }()
	br := bufio.NewReader(client)
	req, err := http.ReadRequest(br)
	if err != nil {
		return
	}
	body, err := io.ReadAll(req.Body)
	if err != nil {
		return
	}
	req.Body, req.ContentLength, req.TransferEncoding = io.NopCloser(bytes.NewReader(body)), int64(len(body)), nil

	switch req.URL.Path {
	case subscribePath:
		p.stream(client, up, req, body)
		return
	case subscribeEphemeralPath:
		p.mu.Lock()
		p.ephemerals = append(p.ephemerals, client)
		p.mu.Unlock()
	}
	if err := req.Write(up); err != nil {
		return
	}
	go func() { _, _ = io.Copy(up, br) }()
	_, _ = io.Copy(client, up)
}

// stream proxies one Subscribe: it forwards the response header, then the body one envelope per
// chunk, so a cut can be placed exactly.
func (p *dropProxy) stream(client, up net.Conn, req *http.Request, body []byte) {
	var sr aetherv1.SubscribeRequest
	if len(body) >= 5 {
		_ = proto.Unmarshal(body[5:], &sr)
	}
	s := &proxiedStream{fromSeq: sr.GetFromSeq(), client: client, up: up}
	p.mu.Lock()
	p.subs = append(p.subs, s)
	p.mu.Unlock()

	if err := req.Write(up); err != nil {
		return
	}
	resp, err := http.ReadResponse(bufio.NewReader(up), req)
	if err != nil {
		return
	}
	defer func() { _ = resp.Body.Close() }()
	var hdr strings.Builder
	fmt.Fprintf(&hdr, "HTTP/1.1 %s\r\n", resp.Status)
	for k, vs := range resp.Header {
		for _, v := range vs {
			fmt.Fprintf(&hdr, "%s: %s\r\n", k, v)
		}
	}
	hdr.WriteString("Transfer-Encoding: chunked\r\nConnection: close\r\n\r\n")
	if !s.write([]byte(hdr.String())) {
		return
	}
	for {
		prefix := make([]byte, 5)
		if _, err := io.ReadFull(resp.Body, prefix); err != nil {
			s.write([]byte("0\r\n\r\n"))
			return
		}
		env := make([]byte, 5+binary.BigEndian.Uint32(prefix[1:]))
		copy(env, prefix)
		if _, err := io.ReadFull(resp.Body, env[5:]); err != nil {
			return
		}
		p.mu.Lock()
		armed := p.armed
		if armed == midMessage {
			p.armed = 0
		}
		done := p.cutDone
		p.mu.Unlock()
		if armed == midMessage {
			s.wmu.Lock()
			_, _ = io.WriteString(client, chunk(env[:len(env)/2]))
			s.cut = true
			_ = client.Close()
			_ = up.Close()
			s.wmu.Unlock()
			close(done)
			return
		}
		if !s.write([]byte(chunk(env))) {
			return
		}
	}
}

func (s *proxiedStream) write(b []byte) bool {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	if s.cut {
		return false
	}
	_, err := s.client.Write(b)
	return err == nil
}

func chunk(b []byte) string { return fmt.Sprintf("%x\r\n%s\r\n", len(b), b) }

// live returns the newest Subscribe stream.
func (p *dropProxy) live() *proxiedStream {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.subs) == 0 {
		return nil
	}
	return p.subs[len(p.subs)-1]
}

func (p *dropProxy) subscribes() []uint64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]uint64, len(p.subs))
	for i, s := range p.subs {
		out[i] = s.fromSeq
	}
	return out
}

// cutIdle drops the live Subscribe stream now, between messages.
func (p *dropProxy) cutIdle(kind dropKind) {
	s := p.live()
	s.wmu.Lock()
	defer s.wmu.Unlock()
	switch kind {
	case rstIdle:
		if tc, ok := s.client.(*net.TCPConn); ok {
			_ = tc.SetLinger(0)
		}
	case cleanBodyEnd:
		_, _ = io.WriteString(s.client, "0\r\n\r\n")
	}
	s.cut = true
	_ = s.client.Close()
	_ = s.up.Close()
}

// armMidMessage makes the next envelope on the live stream arrive half-written, then the connection
// closes; the returned channel closes once that has happened.
func (p *dropProxy) armMidMessage() <-chan struct{} {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.armed = midMessage
	p.cutDone = make(chan struct{})
	return p.cutDone
}

// cutEphemeral drops every open SubscribeEphemeral connection (FIN).
func (p *dropProxy) cutEphemeral() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := len(p.ephemerals)
	for _, c := range p.ephemerals {
		_ = c.Close()
	}
	p.ephemerals = nil
	return n
}

// proxiedOwner is a real owner on loopback whose published address is the proxy's.
func proxiedOwner(t *testing.T, co coord.Coordinator) (*roomruntime.Runtime, *dropProxy) {
	t.Helper()
	p := newDropProxy(t)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	rt := roomruntime.New(logstore.NewMemory(), fanout.NewMemory(),
		roomruntime.WithNodeID("owner"), roomruntime.WithAddr(p.addr()), roomruntime.WithCoordinator(co))
	mux := http.NewServeMux()
	mux.Handle(aetherv1connect.NewRoomServiceHandler(ownerrpc.NewServer(rt)))
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })
	p.serve(ln.Addr().String())
	return rt, p
}

// gatewayVia starts a gateway whose owner client goes through the proxy, one request per connection.
func gatewayVia(t *testing.T, co coord.Coordinator, opts ...gateway.ServerOption) *httptest.Server {
	t.Helper()
	tr := &http.Transport{DisableKeepAlives: true}
	t.Cleanup(tr.CloseIdleConnections)
	gw := httptest.NewServer(gateway.NewServer(gateway.DevAuthenticator{Header: authHeader},
		gateway.NewOwnerLocator(co, gateway.WithLocatorHTTPClient(&http.Client{Transport: tr})), opts...))
	t.Cleanup(gw.Close)
	return gw
}

// countingRand is a gateway jitter source that counts its draws.
type countingRand struct{ n atomic.Int64 }

func (r *countingRand) Int64N(n int64) int64 { r.n.Add(1); return mathrand.Int64N(n) }

// feed reads the client's frames into "FROZEN" / "LIVE" / "ev N" / "eph V".
type feed struct {
	ch chan string
}

func readFeed(ctx context.Context, ws *websocket.Conn) *feed {
	f := &feed{ch: make(chan string, 256)}
	go func() {
		defer close(f.ch)
		for {
			typ, data, err := ws.Read(ctx)
			if err != nil || typ != websocket.MessageBinary {
				return
			}
			var m aetherv1.ServerMessage
			if proto.Unmarshal(data, &m) != nil {
				continue
			}
			switch b := m.GetBody().(type) {
			case *aetherv1.ServerMessage_RoomStatus:
				if b.RoomStatus.GetStatus() == aetherv1.RoomStatus_STATUS_FROZEN {
					f.ch <- "FROZEN"
				} else {
					f.ch <- "LIVE"
				}
			case *aetherv1.ServerMessage_Event:
				f.ch <- fmt.Sprintf("ev %d", b.Event.GetRoomSeq())
			case *aetherv1.ServerMessage_Ephemeral:
				f.ch <- "eph " + string(b.Ephemeral.GetBody().GetKvSet().GetValue())
			}
		}
	}()
	return f
}

// until collects frames until one equals want, failing after d.
func (f *feed) until(t *testing.T, want string, d time.Duration) []string {
	t.Helper()
	var got []string
	timeout := time.After(d)
	for {
		select {
		case s, ok := <-f.ch:
			if !ok {
				t.Fatalf("client connection ended waiting for %q; got %q", want, got)
			}
			got = append(got, s)
			if s == want {
				return got
			}
		case <-timeout:
			t.Fatalf("no %q within %v; got %q (the relay stopped?)", want, d, got)
		}
	}
}

func commitAt(t *testing.T, rt *roomruntime.Runtime, seq uint64) {
	t.Helper()
	if _, applied, err := rt.Commit(context.Background(), "room", "presenter", seq, kvBody("k", fmt.Sprint(seq))); err != nil || !applied {
		t.Fatalf("commit %d: applied=%v err=%v", seq, applied, err)
	}
}

func TestRelayResubscribesAfterTheSubscribeStreamDrops(t *testing.T) {
	for _, kind := range []dropKind{finIdle, rstIdle, midMessage, cleanBodyEnd} {
		t.Run(kind.String(), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			co := coord.NewMemory()
			rt, proxy := proxiedOwner(t, co)
			commitAt(t, rt, 1) // claims, publishing the proxy's address as the owner's
			gw := gatewayVia(t, co)
			ws := dial(ctx, t, gw, "watcher")
			defer func() { _ = ws.Close(websocket.StatusNormalClosure, "") }()
			writeFrame(ctx, t, ws, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Join{Join: &aetherv1.Join{
				RoomId: "room", SessionNonce: "n",
			}}})
			if j := readFrame(ctx, t, ws).GetJoined(); j == nil || j.GetCurrentSeq() != 1 {
				t.Fatalf("joined = %v, want current_seq 1", j)
			}
			f := readFeed(ctx, ws)
			commitAt(t, rt, 2) // the relay's stream is up and delivering
			if got := f.until(t, "ev 2", 10*time.Second); !slices.Equal(got, []string{"ev 2"}) {
				t.Fatalf("before any drop the client saw %q, want [ev 2]", got)
			}

			seq := uint64(2)
			for round := 1; round <= 2; round++ { // dropped, then dropped again on the re-subscribed stream
				cursor := seq
				before := len(proxy.subscribes())
				if kind == midMessage {
					done := proxy.armMidMessage()
					seq++
					commitAt(t, rt, seq) // this event's envelope is the one cut in half
					select {
					case <-done:
					case <-time.After(10 * time.Second):
						t.Fatal("the armed cut never happened")
					}
				} else {
					proxy.cutIdle(kind)
				}
				for range 3 {
					seq++
					commitAt(t, rt, seq)
				}

				got := f.until(t, fmt.Sprintf("ev %d", seq), 20*time.Second)
				var evs, statuses []string
				for _, s := range got {
					if strings.HasPrefix(s, "ev ") {
						evs = append(evs, s)
					} else {
						statuses = append(statuses, s)
					}
				}
				var want []string
				for s := cursor + 1; s <= seq; s++ {
					want = append(want, fmt.Sprintf("ev %d", s))
				}
				if !slices.Equal(evs, want) {
					t.Fatalf("round %d: events %q, want %q — a gap or a duplicate", round, evs, want)
				}
				if len(statuses) < 2 || statuses[0] != "FROZEN" || statuses[len(statuses)-1] != "LIVE" ||
					!slices.Contains(got[:slices.Index(got, want[0])], "LIVE") {
					t.Fatalf("round %d: client saw %q, want FROZEN then LIVE before the first replayed event", round, got)
				}
				subs := proxy.subscribes()[before:]
				if len(subs) == 0 || subs[0] != cursor {
					t.Fatalf("round %d: re-subscribes from %v, want the first from the cursor %d", round, subs, cursor)
				}
			}
		})
	}
}

// The paired ephemeral stream is its own connection, and it can drop while the event stream stays
// up. The ephemeral relay must re-subscribe on its own: before, it ended for good and cursors and
// presence stayed dark until the EVENT stream next failed, which in a healthy class is never. Its
// retries jitter from their own source, so they never shift the event relay's draws (invariant 7).
func TestEphemeralRelayResubscribesAfterItsStreamDrops(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	co := coord.NewMemory()
	rt, proxy := proxiedOwner(t, co)
	commitAt(t, rt, 1)
	jitter := &countingRand{}
	gw := gatewayVia(t, co, gateway.WithRand(jitter))
	ws := dial(ctx, t, gw, "watcher")
	defer func() { _ = ws.Close(websocket.StatusNormalClosure, "") }()
	writeFrame(ctx, t, ws, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Join{Join: &aetherv1.Join{
		RoomId: "room", SessionNonce: "n",
	}}})
	if j := readFrame(ctx, t, ws).GetJoined(); j == nil {
		t.Fatal("no Joined")
	}
	f := readFeed(ctx, ws)

	// broadcastUntilSeen re-broadcasts (ephemerals are live-only: one sent before the stream is up
	// is lost by design) until the client sees one, and returns what it saw.
	broadcastUntilSeen := func(tag string) []string {
		t.Helper()
		var got []string
		for i := 0; ; i++ {
			if i == 100 {
				t.Fatalf("no %s ephemeral reached the client in 10s; got %q", tag, got)
			}
			v := fmt.Sprintf("%s-%d", tag, i)
			if err := rt.Broadcast(ctx, "room", "presenter", &aetherv1.EphemeralBody{
				Kind: &aetherv1.EphemeralBody_KvSet{KvSet: &aetherv1.KeyValueSet{Key: "cursor", Value: []byte(v)}},
			}); err != nil {
				t.Fatal(err)
			}
			select {
			case s, ok := <-f.ch:
				if !ok {
					t.Fatalf("client connection ended; got %q", got)
				}
				got = append(got, s)
				if strings.HasPrefix(s, "eph "+tag) {
					return got
				}
			case <-time.After(100 * time.Millisecond):
			}
		}
	}
	broadcastUntilSeen("before")
	draws := jitter.n.Load()
	for round := 1; round <= 2; round++ {
		if n := proxy.cutEphemeral(); n == 0 {
			t.Fatalf("round %d: no ephemeral connection to cut", round)
		}
		got := broadcastUntilSeen(fmt.Sprintf("after%d", round))
		for _, s := range got {
			if s == "FROZEN" || s == "LIVE" {
				t.Fatalf("round %d: the event feed reacted to an ephemeral drop: %q", round, got)
			}
		}
		if n := jitter.n.Load(); n != draws {
			t.Fatalf("round %d: the ephemeral retry drew %d times from the server's jitter source; "+
				"it must use its own", round, n-draws)
		}
	}

	// The event feed was never disturbed.
	commitAt(t, rt, 2)
	if got := f.until(t, "ev 2", 10*time.Second); slices.Contains(got, "FROZEN") {
		t.Fatalf("event feed froze: %q", got)
	}
}

// claimCountingCoord counts one node's lease claims, and how many of them were refused.
type claimCountingCoord struct {
	coord.Coordinator
	node             string
	claims, refusals atomic.Int64
}

func (c *claimCountingCoord) Claim(
	ctx context.Context, roomID, owner, addr string, now time.Time, ttl time.Duration,
) (coord.Lease, bool, error) {
	l, ok, err := c.Coordinator.Claim(ctx, roomID, owner, addr, now, ttl)
	if owner == c.node {
		c.claims.Add(1)
		if !ok {
			c.refusals.Add(1)
		}
	}
	return l, ok, err
}

// serveOwner serves rt's ownerrpc handler on ln until the test ends.
func serveOwner(t *testing.T, rt *roomruntime.Runtime, ln net.Listener) {
	t.Helper()
	mux := http.NewServeMux()
	mux.Handle(aetherv1connect.NewRoomServiceHandler(ownerrpc.NewServer(rt)))
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })
}

// When a room moves on from an owner A that has not noticed (it froze past its lease, or is cut off
// from the coordinator, so no renewal pass has told it), A keeps serving the event stream from the
// shared log (roomruntime's TestTailPollSurvivesReHome), and the attempt does not end on its own. If the ephemeral stream to A then drops, re-dialing A can only be refused: A no longer holds
// the room. The ephemeral relay must take A's refusal as the end of the attempt, so the relay
// re-resolves to the new owner B, rather than re-dialing A (a refused, billed lease claim each
// time) for the rest of the class while the cursors stay dark. (Found in review of #115.)
//
// A refuses in one of two ways. It asks the store and hears that B holds the room; that also ends
// A's event stream, so the attempt would end by itself. Or it is draining, and refuses without asking
// anybody: its event stream stays up, and only the relay's own reading of the refusal ends the attempt.
func TestEphemeralRelayReResolvesWhenTheOldOwnerRefuses(t *testing.T) {
	t.Run("not the owner", func(t *testing.T) { ephemeralRelayAfterARefusal(t, false) })
	t.Run("draining", func(t *testing.T) { ephemeralRelayAfterARefusal(t, true) })
}

func ephemeralRelayAfterARefusal(t *testing.T, draining bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	co := &claimCountingCoord{Coordinator: coord.NewMemory(), node: "A"}
	log := logstore.NewMemory()

	p := newDropProxy(t) // A is reached through the proxy, so its ephemeral stream can be cut
	lnA, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	rtA := roomruntime.New(log, fanout.NewMemory(), roomruntime.WithNodeID("A"), roomruntime.WithAddr(p.addr()),
		roomruntime.WithCoordinator(co), roomruntime.WithTailPollInterval(200*time.Millisecond),
		roomruntime.WithLeaseTTL(3*time.Second)) // and no renewal loop: this is what lets A not notice
	serveOwner(t, rtA, lnA)
	p.serve(lnA.Addr().String())
	lnB, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	rtB := roomruntime.New(log, fanout.NewMemory(), roomruntime.WithNodeID("B"),
		roomruntime.WithAddr(lnB.Addr().String()), roomruntime.WithCoordinator(co), roomruntime.WithLeaseTTL(time.Hour))
	serveOwner(t, rtB, lnB)

	commitAt(t, rtA, 1) // A claims the room
	gw := gatewayVia(t, co)
	ws := dial(ctx, t, gw, "watcher")
	defer func() { _ = ws.Close(websocket.StatusNormalClosure, "") }()
	writeFrame(ctx, t, ws, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Join{Join: &aetherv1.Join{
		RoomId: "room", SessionNonce: "n",
	}}})
	if j := readFrame(ctx, t, ws).GetJoined(); j == nil {
		t.Fatal("no Joined")
	}
	f := readFeed(ctx, ws)
	broadcast := func(rt *roomruntime.Runtime, v string) {
		_ = rt.Broadcast(ctx, "room", "presenter", &aetherv1.EphemeralBody{
			Kind: &aetherv1.EphemeralBody_KvSet{KvSet: &aetherv1.KeyValueSet{Key: "cursor", Value: []byte(v)}},
		})
	}
	// awaitEphemeral re-broadcasts on rt until the client sees one tagged tag.
	awaitEphemeral := func(rt *roomruntime.Runtime, tag string, d time.Duration) []string {
		t.Helper()
		var got []string
		deadline := time.Now().Add(d)
		for time.Now().Before(deadline) {
			broadcast(rt, tag)
			select {
			case s, ok := <-f.ch:
				if !ok {
					t.Fatalf("client connection ended; got %q", got)
				}
				got = append(got, s)
				if s == "eph "+tag {
					return got
				}
			case <-time.After(100 * time.Millisecond):
			}
		}
		t.Fatalf("no %q ephemeral reached the client in %v; got %q", tag, d, got)
		return nil
	}
	awaitEphemeral(rtA, "a", 10*time.Second) // both streams are up on A

	// The re-home: A's lease runs out, and B takes the room by serving a commit. A does not know, so
	// the event stream stays on A. (A Release would end it: the owner then knows.)
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		_, applied, err := rtB.Commit(ctx, "room", "presenter", 2, kvBody("k", "2"))
		if err == nil && applied {
			break
		}
		if !errors.Is(err, roomruntime.ErrNotOwner) || time.Now().After(deadline) {
			t.Fatalf("commit on B: applied=%v err=%v", applied, err)
		}
	}
	if got := f.until(t, "ev 2", 20*time.Second); slices.Contains(got, "FROZEN") {
		t.Fatalf("the event stream reacted to the re-home before any drop: %q", got)
	}

	rtA.SetDraining(draining)

	// The now-silent ephemeral stream to A is cut (a middlebox idle timeout, say).
	refusedBefore := co.refusals.Load()
	if n := p.cutEphemeral(); n == 0 {
		t.Fatal("no ephemeral connection to cut")
	}
	awaitEphemeral(rtB, "b", 20*time.Second) // B's ephemerals reach the client: the relay re-resolved

	// And it stays on B: at most the one re-dial to A that learned of the refusal.
	time.Sleep(3 * time.Second)
	p.mu.Lock()
	redials := len(p.ephemerals)
	p.mu.Unlock()
	if refused := co.refusals.Load() - refusedBefore; redials > 1 || refused > 1 {
		t.Fatalf("after the cut A saw %d ephemeral re-dials and refused %d claims; want <= 1 of each",
			redials, refused)
	}
}
