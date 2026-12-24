package gateway

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/chaostest"
)

// mxClient is the fault-matrix model of a real client. It follows the TS SDK's recovery contract
// (packages/client/src/room.ts) rule for rule, because the guarantees under test are the
// SYSTEM's — gateway + owner + SDK together — and a model that recovered more eagerly than the SDK
// would hide exactly the bugs a real classroom would hit:
//
//   - one commit on the wire at a time (sendHead): the owner's dedup is a per-client high-water mark,
//     so letting N+1 overtake an un-acked N would burn a hole;
//   - fan-out is the ack: its own event coming back (live or replayed) resolves a commit, checked
//     BEFORE the cursor gate so a replayed ack still counts;
//   - re-drive the head commit on Joined, on RoomStatus LIVE, and on a retry timer armed by a Nack;
//   - reconnect with min(5s, 100ms·2^attempt) backoff, reset by a successful Joined; resume with
//     Join{from_seq: cursor} (0 only before the first Joined);
//   - a seq gap is surfaced, never applied out of order.
//
// It differs in two deliberate ways: it never gives up on a commit (the SDK rejects after 10
// attempts; here that is counted as sdkWouldGiveUp, because a commit the real SDK abandons is a
// liveness defect worth seeing), and on a gap it reconnects rather than waiting (so a gap cannot
// wedge the run; the gap itself is a violation either way).
type mxClient struct {
	cl        *mxCluster
	name      string
	principal string
	nonce     string
	room      string
	wantID    string // the derived client_id every commit must travel under
	presenter bool
	quota     int           // commits to mint during the chaos phase
	mintMin   time.Duration // spacing between minted commits
	mintMax   time.Duration
	slow      time.Duration // per-frame read delay: a very slow client
	ephemeral bool          // also broadcasts cursor ephemerals
	malformed bool          // occasionally sends broken frames (W26)
	gwPref    int

	mu         sync.Mutex
	joinedOnce bool
	baseSeq    uint64
	baseState  map[string][]byte
	cursor     uint64
	state      map[string][]byte
	applied    []*aetherv1.Event
	acked      map[uint64]uint64
	minted     []chaostest.Minted
	queue      []mxPending // outstanding commits, client_seq order
	nextSeq    uint64
	stopMint   bool
	reloads    int
	gaps       int
	protoErrs  []string
	st         mxClientStats
	attempts   map[uint64]int
	expectInv  int // INVALID errors we provoked on purpose and still expect
	connected  bool
	lastJoined time.Time
}

type mxPending struct {
	seq  uint64
	body *aetherv1.EventBody
}

type mxClientStats struct {
	dials, dialFails, joins, reconnects, resends, nacks, dupDeliveries, frozen, live int
	serverDrops, cutByLink, ephemerals, malformedSent, invalidSeen, sdkWouldGiveUp   int
	maxAttempts                                                                      int
}

// sdkCommitMaxAttempts is the TS SDK's commitMaxAttempts default (packages/client/src/room.ts).
const sdkCommitMaxAttempts = 10

func newMXClient(cl *mxCluster, name, room string, presenter bool) *mxClient {
	c := &mxClient{
		cl: cl, name: name, principal: "user-" + name, nonce: "nonce-" + name, room: room,
		presenter: presenter,
		state:     map[string][]byte{}, acked: map[uint64]uint64{}, attempts: map[uint64]int{},
		mintMin: 300 * time.Millisecond, mintMax: 3 * time.Second,
	}
	c.wantID = deriveClientID(cl.secret, c.principal, c.nonce)
	return c
}

// tagOf extracts a commit's unique tag ("<client>#<client_seq>") from an event.
func tagOf(ev *aetherv1.Event) (string, bool) {
	v := string(ev.GetBody().GetKvSet().GetValue())
	if i := strings.IndexByte(v, '|'); i >= 0 {
		v = v[:i] // padding after '|' (oversized-commit variant)
	}
	if !strings.Contains(v, "#") {
		return "", false
	}
	return v, true
}

func (c *mxClient) protoErr(format string, args ...any) {
	c.protoErrs = append(c.protoErrs, fmt.Sprintf("client %s: ", c.name)+fmt.Sprintf(format, args...))
}

// run drives the client until ctx is cancelled: dial, join, serve, and on any drop reconnect with
// the SDK's backoff.
func (c *mxClient) run(ctx context.Context) {
	attempt := 0
	for ctx.Err() == nil {
		pipe, stop, err := c.cl.dial(ctx, c)
		c.mu.Lock()
		c.st.dials++
		if err != nil {
			c.st.dialFails++
		}
		c.mu.Unlock()
		if err == nil {
			joined := c.session(ctx, pipe)
			stop()
			if joined {
				attempt = 0
			}
			c.mu.Lock()
			c.connected = false
			c.mu.Unlock()
			if ctx.Err() != nil {
				return
			}
			c.mu.Lock()
			c.st.reconnects++
			c.mu.Unlock()
		}
		d := min(5*time.Second, 100*time.Millisecond<<min(attempt, 6))
		if c.cl.stormSync.Load() {
			d = 50 * time.Millisecond // the herd: everyone retries on the same beat
		}
		attempt++
		if !sleepCtx(ctx, d) {
			return
		}
	}
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// session serves one connection. It returns whether a Joined arrived on it.
func (c *mxClient) session(ctx context.Context, pipe *mxLink) (joinedHere bool) {
	sctx, cancel := context.WithCancel(ctx)
	defer cancel()

	frames := make(chan *aetherv1.ServerMessage, 4096)
	readerDone := make(chan error, 1)
	go func() {
		for {
			data, err := pipe.ReadFrame(sctx)
			if err != nil {
				readerDone <- err
				return
			}
			var m aetherv1.ServerMessage
			if proto.Unmarshal(data, &m) != nil {
				continue
			}
			if c.slow > 0 && !sleepCtx(sctx, c.slow) {
				readerDone <- sctx.Err()
				return
			}
			select {
			case frames <- &m:
			case <-sctx.Done():
				readerDone <- sctx.Err()
				return
			}
		}
	}()

	c.mu.Lock()
	from := uint64(0)
	if c.joinedOnce {
		from = c.cursor
	}
	c.connected = true
	c.st.joins++
	c.mu.Unlock()

	inFlight := uint64(0)
	joinPending := true
	write := func(m *aetherv1.ClientMessage) {
		data, err := proto.Marshal(m)
		if err == nil {
			_ = pipe.WriteFrame(sctx, data)
		}
	}
	sendHead := func() {
		c.mu.Lock()
		if inFlight != 0 || len(c.queue) == 0 {
			c.mu.Unlock()
			return
		}
		head := c.queue[0]
		inFlight = head.seq
		c.attempts[head.seq]++
		if n := c.attempts[head.seq]; n > c.st.maxAttempts {
			c.st.maxAttempts = n
		}
		if c.attempts[head.seq] == sdkCommitMaxAttempts+1 {
			// main's SDK would reject the commit here (CommitUnconfirmedError) for a write the system
			// still delivers. Reported, not a violation: what counts as an attempt is the SDK's own
			// contract and is changing (#60 counts only sends the gateway demonstrably read while LIVE).
			c.st.sdkWouldGiveUp++
		}
		if c.attempts[head.seq] > 1 {
			c.st.resends++
		}
		c.mu.Unlock()
		write(&aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Commit{Commit: &aetherv1.Commit{
			RoomId: c.room, ClientSeq: head.seq, Body: head.body,
		}}})
	}
	resend := func() { inFlight = 0; sendHead() }

	write(&aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Join{Join: &aetherv1.Join{
		RoomId: c.room, FromSeq: from, SessionNonce: c.nonce,
	}}})

	mint := time.NewTimer(c.cl.rng.Between(c.mintMin, c.mintMax))
	defer mint.Stop()
	var retry *time.Timer
	retryC := func() <-chan time.Time {
		if retry == nil {
			return nil
		}
		return retry.C
	}
	armRetry := func() {
		if retry == nil {
			retry = time.NewTimer(5 * time.Second)
		}
	}
	defer func() {
		if retry != nil {
			retry.Stop()
		}
	}()
	var junk <-chan time.Time
	if c.malformed {
		jt := time.NewTicker(c.cl.rng.Between(2*time.Second, 6*time.Second))
		defer jt.Stop()
		junk = jt.C
	}

	for {
		select {
		case <-ctx.Done():
			return joinedHere
		case err := <-readerDone:
			gwKilled := c.cl.gatewayKilled(pipe)
			c.mu.Lock()
			switch {
			case pipe.cutByLink():
				c.st.cutByLink++
			case !errors.Is(err, context.Canceled) && !gwKilled:
				c.st.serverDrops++ // the gateway hung up on us (slow-client overflow, …)
			}
			c.mu.Unlock()
			return joinedHere
		case <-mint.C:
			c.mu.Lock()
			canMint := c.presenter && !c.stopMint && len(c.minted) < c.quota
			if canMint {
				c.nextSeq++
				seq := c.nextSeq
				tag := fmt.Sprintf("%s#%d", c.name, seq)
				val := tag
				if c.malformed && seq%7 == 0 {
					val = tag + "|" + strings.Repeat("x", 256<<10) // a big but legal commit
				}
				body := &aetherv1.EventBody{Kind: &aetherv1.EventBody_KvSet{KvSet: &aetherv1.KeyValueSet{
					Key: fmt.Sprintf("k%d", c.cl.rng.IntN(4)), Value: []byte(val),
				}}}
				c.queue = append(c.queue, mxPending{seq: seq, body: body})
				c.minted = append(c.minted, chaostest.Minted{Seq: seq, Tag: tag})
			}
			c.mu.Unlock()
			if canMint && !joinPending {
				sendHead()
			}
			if canMint && c.ephemeral {
				write(&aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Broadcast{Broadcast: &aetherv1.Broadcast{
					RoomId: c.room, Body: &aetherv1.EphemeralBody{Kind: &aetherv1.EphemeralBody_KvSet{KvSet: &aetherv1.KeyValueSet{
						Key: "cursor/" + c.name, Value: []byte("ephemeral"),
					}}},
				}}})
			}
			mint.Reset(c.cl.rng.Between(c.mintMin, c.mintMax))
		case <-retryC():
			retry = nil
			c.mu.Lock()
			pending := len(c.queue) > 0
			c.mu.Unlock()
			if pending {
				resend()
				armRetry()
			}
		case <-junk:
			c.sendJunk(sctx, pipe, write)
		case m := <-frames:
			switch b := m.GetBody().(type) {
			case *aetherv1.ServerMessage_Joined:
				if !joinPending {
					c.mu.Lock()
					c.protoErr("unsolicited Joined")
					c.mu.Unlock()
					continue
				}
				joinPending = false
				joinedHere = true
				if !c.onJoined(b.Joined) {
					return joinedHere
				}
				resend()
			case *aetherv1.ServerMessage_Event:
				ack, ok := c.onEvent(b.Event)
				if !ok {
					return joinedHere // a gap: resume from the cursor on a fresh connection
				}
				if ack != 0 && ack == inFlight {
					inFlight = 0
					sendHead()
				}
			case *aetherv1.ServerMessage_Nack:
				n := b.Nack
				c.mu.Lock()
				c.st.nacks++
				known := len(c.queue) > 0 && c.queue[0].seq == n.GetClientSeq()
				switch n.GetReason() {
				case aetherv1.NackReason_NACK_REASON_UNAVAILABLE, aetherv1.NackReason_NACK_REASON_NOT_JOINED:
				default:
					if n.GetRoomId() == c.room {
						c.protoErr("terminal nack %v for client_seq %d", n.GetReason(), n.GetClientSeq())
					}
				}
				c.mu.Unlock()
				if known && inFlight == n.GetClientSeq() {
					inFlight = 0
				}
				armRetry()
			case *aetherv1.ServerMessage_RoomStatus:
				c.mu.Lock()
				live := b.RoomStatus.GetStatus() == aetherv1.RoomStatus_STATUS_LIVE
				if live {
					c.st.live++
				} else {
					c.st.frozen++
				}
				c.mu.Unlock()
				if live {
					resend()
				}
			case *aetherv1.ServerMessage_Error:
				code := b.Error.GetCode()
				c.mu.Lock()
				switch {
				case code == "INVALID" && c.expectInv > 0:
					c.expectInv--
					c.st.invalidSeen++
					c.mu.Unlock()
				case joinPending && code == "UNAVAILABLE":
					c.mu.Unlock()
					return joinedHere // transient: drop and reconnect, as the SDK does
				default:
					c.protoErr("unexpected error frame %s: %s", code, b.Error.GetMessage())
					c.mu.Unlock()
				}
			case *aetherv1.ServerMessage_Ephemeral:
				c.mu.Lock()
				c.st.ephemerals++
				c.mu.Unlock()
			}
		}
	}
}

// onJoined adopts the snapshot on the first join only; a snapshot on any later join is a reload.
func (c *mxClient) onJoined(j *aetherv1.Joined) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lastJoined = time.Now()
	if j.GetClientId() != c.wantID {
		c.protoErr("joined as client_id %s, want the derived %s", short(j.GetClientId()), short(c.wantID))
	}
	if snap := j.GetSnapshot(); snap != nil {
		if c.joinedOnce {
			c.reloads++
		}
		st := map[string][]byte{}
		maps.Copy(st, snap.GetState().GetEntries())
		if !c.joinedOnce {
			c.baseSeq, c.baseState = snap.GetRoomSeq(), maps.Clone(st)
		}
		c.state, c.cursor = st, snap.GetRoomSeq()
	}
	c.joinedOnce = true
	return true
}

// onEvent applies an event under the cursor rules. It returns the client_seq it acked (0 if none),
// and false on a gap.
func (c *mxClient) onEvent(ev *aetherv1.Event) (uint64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var ack uint64
	if ev.GetOriginClientId() == c.wantID {
		cseq, rseq := ev.GetOriginClientSeq(), ev.GetRoomSeq()
		if prev, ok := c.acked[cseq]; ok && prev != rseq {
			c.protoErr("client_seq %d acked twice, @%d and @%d (applied twice)", cseq, prev, rseq)
		}
		if _, ok := c.acked[cseq]; !ok {
			c.acked[cseq] = rseq
		}
		if len(c.queue) > 0 && c.queue[0].seq == cseq {
			c.queue = c.queue[1:]
			ack = cseq
		}
	}
	switch want := c.cursor + 1; {
	case ev.GetRoomSeq() < want:
		c.st.dupDeliveries++
	case ev.GetRoomSeq() > want:
		c.gaps++
		return ack, false
	default:
		c.state = chaostest.Fold(c.state, []*aetherv1.Event{ev})
		c.applied = append(c.applied, ev)
		c.cursor = ev.GetRoomSeq()
	}
	return ack, true
}

// sendJunk sends one broken frame (W26): undecodable bytes, an empty envelope, a frame carrying only
// unknown fields, or a Join that switches session nonce mid-connection. Each must draw an INVALID
// error and leave the connection usable.
func (c *mxClient) sendJunk(ctx context.Context, pipe *mxLink, write func(*aetherv1.ClientMessage)) {
	c.mu.Lock()
	kind := c.cl.rng.IntN(4)
	c.st.malformedSent++
	c.expectInv++
	joined := c.joinedOnce
	c.mu.Unlock()
	switch kind {
	case 0:
		_ = pipe.WriteFrame(ctx, []byte{0xff, 0xff, 0xff, 0x0f, 0x01})
	case 1:
		write(&aetherv1.ClientMessage{})
	case 2:
		// field 99, varint: a frame from a newer client this server does not know.
		_ = pipe.WriteFrame(ctx, []byte{0x98, 0x06, 0x01})
	default:
		if !joined {
			_ = pipe.WriteFrame(ctx, []byte{0xff})
			return
		}
		write(&aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Join{Join: &aetherv1.Join{
			RoomId: c.room, FromSeq: 1, SessionNonce: "someone-else",
		}}})
	}
}

func (c *mxClient) settled(head uint64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.joinedOnce && c.connected && len(c.queue) == 0 && c.cursor == head && len(c.minted) >= c.quotaDone()
}

// quotaDone is how many commits the client must have minted before it can be called settled: none
// once minting has been stopped.
func (c *mxClient) quotaDone() int {
	if c.stopMint {
		return 0
	}
	return c.quota
}

func (c *mxClient) report() chaostest.ClientReport {
	c.mu.Lock()
	defer c.mu.Unlock()
	return chaostest.ClientReport{
		Name: c.name, ClientID: c.wantID,
		BaseSeq: c.baseSeq, BaseState: maps.Clone(c.baseState),
		Applied: append([]*aetherv1.Event(nil), c.applied...),
		State:   maps.Clone(c.state),
		Acked:   maps.Clone(c.acked),
		Minted:  append([]chaostest.Minted(nil), c.minted...),
		Reloads: c.reloads, Gaps: c.gaps, Cursor: c.cursor,
	}
}

func short(id string) string {
	if len(id) > 8 {
		return id[:8]
	}
	return id
}

// mxLink is the client end of one connection, with the client-side network faults: a delayed or
// duplicated outbound frame (a resend racing the original — on one WebSocket frames cannot reorder,
// but a delayed write and the next one can), a slow or duplicated inbound event, and a cut (a wifi
// blip: both directions die).
type mxLink struct {
	pipe *framePipe
	gw   int
	gen  int // the gateway's incarnation at dial time
	cl   *mxCluster
	cut  chanFlag

	amu   sync.Mutex
	again [][]byte // inbound frames to deliver a second time
}

type chanFlag struct {
	mu  sync.Mutex
	set bool
}

func (f *chanFlag) mark() { f.mu.Lock(); f.set = true; f.mu.Unlock() }
func (f *chanFlag) get() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.set
}

func (l *mxLink) cutByLink() bool { return l.cut.get() }

// Cut kills the connection from the client's side of the network.
func (l *mxLink) Cut() {
	l.cut.mark()
	_ = l.pipe.Close()
}

func (l *mxLink) ReadFrame(ctx context.Context) ([]byte, error) {
	l.amu.Lock()
	if len(l.again) > 0 {
		data := l.again[0]
		l.again = l.again[1:]
		l.amu.Unlock()
		return data, nil
	}
	l.amu.Unlock()
	data, err := l.pipe.ReadFrame(ctx)
	if err != nil {
		return nil, err
	}
	f := l.cl.link()
	if l.cl.rng.Chance(f.inDelay) {
		l.cl.count("link.inDelayed")
		if !sleepCtx(ctx, l.cl.rng.Dur(f.maxDelay)) {
			return nil, ctx.Err()
		}
	}
	if l.cl.rng.Chance(f.inDup) {
		var m aetherv1.ServerMessage
		if proto.Unmarshal(data, &m) == nil && m.GetEvent() != nil {
			// Deliver the event twice: the second copy arrives on the next read.
			l.cl.count("link.inDuplicated")
			l.amu.Lock()
			l.again = append(l.again, data)
			l.amu.Unlock()
		}
	}
	return data, nil
}

func (l *mxLink) WriteFrame(ctx context.Context, data []byte) error {
	f := l.cl.link()
	if f.outDup > 0 || f.outDelay > 0 {
		// Only commits (and broadcasts) are ever re-sent or raced by a real client — the SDK resends
		// its head commit; it never repeats a Join on the same socket.
		var m aetherv1.ClientMessage
		if proto.Unmarshal(data, &m) != nil || (m.GetCommit() == nil && m.GetBroadcast() == nil) {
			f.outDup, f.outDelay = 0, 0
		}
	}
	if l.cl.rng.Chance(f.outDup) {
		l.cl.count("link.outDuplicated")
		l.writeLater(ctx, data, l.cl.rng.Dur(f.maxDelay))
	}
	if l.cl.rng.Chance(f.outDelay) {
		l.cl.count("link.outDelayed")
		l.writeLater(ctx, data, l.cl.rng.Dur(f.maxDelay))
		return nil
	}
	return l.pipe.WriteFrame(ctx, data)
}

func (l *mxLink) writeLater(ctx context.Context, data []byte, d time.Duration) {
	l.cl.wg.Add(1)
	go func() {
		defer l.cl.wg.Done()
		if sleepCtx(ctx, d) {
			_ = l.pipe.WriteFrame(ctx, data)
		}
	}()
}

// mxSock models the gateway-side socket send buffer: the gateway's writer hands up to cap(buf)
// frames to the kernel without waiting for the client, and a graceful close still delivers what
// the kernel already accepted. Without it a slow reader is stricter than any real socket (every
// frame a synchronous handoff), which made a catch-up burst look like a livelock it is not.
type mxSock struct {
	*framePipe
	buf    chan []byte
	closed chan struct{}
	once   sync.Once
	pumped chan struct{}
}

func newMXSock(p *framePipe, frames int) *mxSock {
	s := &mxSock{framePipe: p, buf: make(chan []byte, frames), closed: make(chan struct{}), pumped: make(chan struct{})}
	go s.pump()
	return s
}

func (s *mxSock) pump() {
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
}

func (s *mxSock) WriteFrame(ctx context.Context, b []byte) error {
	select {
	case s.buf <- b:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-s.closed:
		return net.ErrClosed
	}
}

// Close flushes the kernel buffer to the client, then closes the pipe (a FIN after the data).
func (s *mxSock) Close() error {
	s.once.Do(func() {
		close(s.closed)
		go func() { <-s.pumped; _ = s.framePipe.Close() }()
	})
	return nil
}

// mxTap records, per connection, every Event the GATEWAY wrote (before any client-side network
// fault): the server's own delivery must be contiguous from the Joined cursor, whatever happened
// upstream — that is the in-order, gap-free half of the guarantee, checked at its source.
type mxTap struct {
	frameConn
	gw      string // the gateway's Net endpoint name
	room    string
	mu      sync.Mutex
	joined  bool
	from    uint64
	last    uint64
	broken  string
	events  int
	lives   int // RoomStatus LIVE frames written
	frozens int
}

func (t *mxTap) WriteFrame(ctx context.Context, data []byte) error {
	var m aetherv1.ServerMessage
	if proto.Unmarshal(data, &m) == nil {
		t.mu.Lock()
		switch {
		case m.GetJoined() != nil && !t.joined:
			t.joined, t.from, t.last = true, m.GetJoined().GetCurrentSeq(), m.GetJoined().GetCurrentSeq()
			t.room = m.GetJoined().GetRoomId()
		case m.GetRoomStatus() != nil:
			if m.GetRoomStatus().GetStatus() == aetherv1.RoomStatus_STATUS_LIVE {
				t.lives++
			} else {
				t.frozens++
			}
		case m.GetEvent() != nil && t.broken == "":
			seq := m.GetEvent().GetRoomSeq()
			t.events++
			if !t.joined {
				t.broken = fmt.Sprintf("event @%d written before Joined", seq)
			} else if seq != t.last+1 {
				t.broken = fmt.Sprintf("joined @%d, then wrote @%d after @%d", t.from, seq, t.last)
			}
			t.last = seq
		}
		t.mu.Unlock()
	}
	return t.frameConn.WriteFrame(ctx, data)
}

func (t *mxTap) violation() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.broken
}
