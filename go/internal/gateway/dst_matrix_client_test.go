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
//   - the app commits whenever it likes, connected or not (mintLoop); commits queue;
//   - one commit on the wire at a time (sendHead): the owner's dedup is a per-client high-water mark,
//     so letting N+1 overtake an un-acked N would burn a hole;
//   - fan-out is the ack: its own event coming back (live or replayed) resolves a commit, checked
//     BEFORE the cursor gate so a replayed ack still counts;
//   - re-drive the head commit on Joined, on RoomStatus LIVE, and on the retry timer (armed on a
//     commit and on a Nack, every commitRetryMs);
//   - count attempts as the SDK does (chaseHead): on a retry tick the head is re-sent only after a
//     Ping behind it came back (the gateway read the commit), and that counts as an attempt only if
//     no event arrived since the send; Nack UNAVAILABLE resets the count, NOT_JOINED adds one;
//   - reconnect with min(5s, 100ms·2^attempt) backoff, reset by a successful Joined; resume with
//     Join{from_seq: cursor} (0 only before the first Joined);
//   - a seq gap is surfaced, never applied out of order.
//
// It differs in two deliberate ways: it never gives up on a commit (where the SDK would reject one
// with CommitUnconfirmedError, the model counts sdkWouldGiveUp, which the verdict refuses: the app
// would be told a write the system still delivers may be lost), and on a gap it reconnects rather
// than waiting (so a gap cannot wedge the run; the gap itself is a violation either way). It has no
// probe deadline (responseTimeoutMs): every link fault here closes the pipe, so a dead link is
// always noticed.
type mxClient struct {
	cl             *mxCluster
	name           string
	principal      string
	nonce          string
	room           string
	wantID         string // the derived client_id every commit must travel under
	presenter      bool
	quota          int           // commits to mint during the chaos phase
	mintMin        time.Duration // spacing between minted commits; 0 = stratified over the chaos window
	mintMax        time.Duration
	slow           time.Duration   // per-frame read delay: a very slow client
	ephemeral      bool            // also broadcasts cursor ephemerals
	malformed      bool            // occasionally sends broken frames (W26)
	overCap        bool            // also sends commits over the event body cap, which must be refused (W27)
	lastEnd        string          // how the last session ended (for a non-converging seed's report)
	lastStatus     string          // the last RoomStatus and when
	joinPendingNow bool            // the current session has not had its Joined yet
	sessionAt      time.Duration   // when the current session started
	rng            *chaostest.Rand // this client's own stream: its schedule, keys and junk
	linkRng        *chaostest.Rand // its connection's network faults
	mintC          chan struct{}   // a commit was queued (the app called commit)

	mu          sync.Mutex
	joinedOnce  bool
	baseSeq     uint64
	baseState   *aetherv1.RoomState
	cursor      uint64
	state       *aetherv1.RoomState
	applied     []*aetherv1.Event
	acked       map[uint64]uint64
	ackedByMark map[uint64]bool // commits a snapshot Join settled through Joined.last_client_seq
	minted      []chaostest.Minted
	chaosMinted int         // commits minted during the chaos phase (the quota counts these)
	queue       []mxPending // outstanding commits, client_seq order
	nextSeq     uint64
	stopMint    bool
	reloads     int
	gaps        int
	protoErrs   []string
	st          mxClientStats
	attempts    map[uint64]int  // the SDK's attempt count per commit (see the type doc)
	gaveUp      map[uint64]bool // commits the SDK would have rejected
	sends       map[uint64]int  // every send of a commit, attempts or not
	expectInv   int             // INVALID errors we provoked on purpose and still expect
	connected   bool
	live        bool // the room's feed on this connection is LIVE (Joined, or RoomStatus LIVE, since the last FROZEN)
	lastJoined  time.Time
}

type mxPending struct {
	seq     uint64
	body    *aetherv1.EventBody
	overCap bool // must be refused with Nack INVALID, never land
}

type mxClientStats struct {
	dials, dialFails, joins, reconnects, resends, nacks, dupDeliveries, frozen, live int
	serverDrops, cutByLink, ephemerals, malformedSent, invalidSeen, sdkWouldGiveUp   int
	maxAttempts, maxSends, overCapSent, overCapRefused, gaps                         int
	freshRejoins, settledByMark                                                      int
}

// The TS SDK's defaults (packages/client/src/room.ts): commitMaxAttempts and commitRetryMs.
const (
	sdkCommitMaxAttempts = 10
	sdkCommitRetry       = 5 * time.Second
)

// mxMaxEventBody is the event body cap a commit must stay under (protocol.MaxEventBodyBytes, 64 KiB,
// decided for W27 and enforced once #126 lands). Legal big commits are padded to well below it.
const mxMaxEventBody = 64 << 10

func newMXClient(cl *mxCluster, name, room string, presenter bool) *mxClient {
	c := &mxClient{
		cl: cl, name: name, principal: "user-" + name, nonce: "nonce-" + name, room: room,
		presenter: presenter,
		rng:       cl.root.Derive("client/" + name), linkRng: cl.root.Derive("link/" + name),
		mintC: make(chan struct{}, 1),
		state: &aetherv1.RoomState{}, acked: map[uint64]uint64{}, ackedByMark: map[uint64]bool{},
		attempts: map[uint64]int{}, gaveUp: map[uint64]bool{}, sends: map[uint64]int{},
	}
	c.wantID = deriveClientID(cl.secret, c.principal, c.nonce)
	return c
}

// tagOf extracts a commit's unique tag ("<client>#<client_seq>") from an event, whatever its kind:
// a kv value (before any '|' padding), a slide's deck id, a mute's or a hand's participant id.
func tagOf(ev *aetherv1.Event) (string, bool) {
	b := ev.GetBody()
	var v string
	switch {
	case b.GetKvSet() != nil:
		v = string(b.GetKvSet().GetValue())
		if i := strings.IndexByte(v, '|'); i >= 0 {
			v = v[:i] // padding after '|' (big-commit variant)
		}
	case b.GetSlideSet() != nil:
		v = b.GetSlideSet().GetDeckId()
	case b.GetMuteSet() != nil:
		v = b.GetMuteSet().GetParticipantId()
	case b.GetHandRaise() != nil:
		v = b.GetHandRaise().GetParticipantId()
	}
	if !strings.Contains(v, "#") {
		return "", false
	}
	return v, true
}

// commitBody builds the body of commit seq: kv, slide, mute and hand in turn, each carrying tag, so
// the checker compares every kind the reducer folds. A malformed-variant client pads every 7th to a
// big but legal kv commit; an over-cap client makes every 9th one too big to be legal.
func (c *mxClient) commitBody(seq uint64, tag string) (body *aetherv1.EventBody, overCap bool) {
	switch {
	case c.overCap && seq%9 == 0:
		val := tag + "|" + strings.Repeat("x", mxMaxEventBody+1024)
		return &aetherv1.EventBody{Kind: &aetherv1.EventBody_KvSet{KvSet: &aetherv1.KeyValueSet{
			Key: "big", Value: []byte(val),
		}}}, true
	case c.malformed && seq%7 == 0:
		val := tag + "|" + strings.Repeat("x", 48<<10) // big but legal: under the 64 KiB body cap
		return &aetherv1.EventBody{Kind: &aetherv1.EventBody_KvSet{KvSet: &aetherv1.KeyValueSet{
			Key: "big", Value: []byte(val),
		}}}, false
	}
	switch seq % 4 {
	case 1:
		return &aetherv1.EventBody{Kind: &aetherv1.EventBody_SlideSet{SlideSet: &aetherv1.SlideSet{
			DeckId: tag, SlideIndex: uint32(c.rng.IntN(40)),
		}}}, false
	case 2:
		return &aetherv1.EventBody{Kind: &aetherv1.EventBody_MuteSet{MuteSet: &aetherv1.MuteSet{
			ParticipantId: tag, Muted: c.rng.Chance(0.5),
		}}}, false
	case 3:
		return &aetherv1.EventBody{Kind: &aetherv1.EventBody_HandRaise{HandRaise: &aetherv1.HandRaise{
			ParticipantId: tag, Raised: true,
		}}}, false
	}
	return &aetherv1.EventBody{Kind: &aetherv1.EventBody_KvSet{KvSet: &aetherv1.KeyValueSet{
		Key: fmt.Sprintf("k%d", c.rng.IntN(4)), Value: []byte(tag),
	}}}, false
}

// mintOne queues one commit, as an app calling commit() does. During the chaos phase it respects
// the quota and the heal's stop; postHeal is the one commit every presenter makes after the heal.
// It reports whether it minted.
func (c *mxClient) mintOne(postHeal bool) bool {
	c.mu.Lock()
	if !postHeal && (c.stopMint || c.chaosMinted >= c.quota) {
		c.mu.Unlock()
		return false
	}
	if !postHeal {
		c.chaosMinted++
	}
	c.nextSeq++
	seq := c.nextSeq
	tag := fmt.Sprintf("%s#%d", c.name, seq)
	body, overCap := c.commitBody(seq, tag)
	c.queue = append(c.queue, mxPending{seq: seq, body: body, overCap: overCap})
	if !overCap {
		c.minted = append(c.minted, chaostest.Minted{Seq: seq, Tag: tag})
	}
	c.mu.Unlock()
	select {
	case c.mintC <- struct{}{}:
	default:
	}
	return true
}

// mintLoop is the app: it commits on its own schedule over the chaos window [start, end],
// connected or not. With no explicit spacing the quota is spread over the whole window — one
// commit at a random point of each of quota equal slices — so faults land on a busy log right up to
// the heal. An explicit [mintMin, mintMax] spacing commits at that pace until the quota or the heal.
func (c *mxClient) mintLoop(ctx context.Context, start, end time.Time) {
	if c.quota <= 0 {
		return
	}
	if c.mintMin == 0 {
		slot := end.Sub(start) / time.Duration(c.quota)
		for i := 0; i < c.quota; i++ {
			at := start.Add(time.Duration(i)*slot + c.rng.Dur(slot))
			if !sleepCtx(ctx, time.Until(at)) || !c.mintOne(false) {
				return
			}
		}
		return
	}
	for {
		if !sleepCtx(ctx, c.rng.Between(c.mintMin, c.mintMax)) || !c.mintOne(false) {
			return
		}
	}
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
	c.joinPendingNow = true
	c.sessionAt = time.Since(c.cl.start)
	c.st.joins++
	c.mu.Unlock()

	inFlight := uint64(0)
	joinPending := true
	var cursorAtSend uint64 // the cursor when the head commit went out
	commitPing := ""        // the Ping sent right behind the head commit
	commitRead := false     // …and its Pong came back: the gateway has read the commit
	pings := 0
	write := func(m *aetherv1.ClientMessage) {
		data, err := proto.Marshal(m)
		if err == nil {
			_ = pipe.WriteFrame(sctx, data)
		}
	}
	probe := func() string {
		pings++
		id := fmt.Sprintf("%s-probe-%d", c.name, pings)
		write(&aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Ping{Ping: &aetherv1.Ping{Id: id}}})
		return id
	}
	sendHead := func() {
		c.mu.Lock()
		if joinPending || inFlight != 0 || len(c.queue) == 0 {
			c.mu.Unlock()
			return
		}
		head := c.queue[0]
		if c.attempts[head.seq] >= sdkCommitMaxAttempts && !c.gaveUp[head.seq] {
			// The SDK rejects the commit here (CommitUnconfirmedError). The model keeps going, so the
			// run still checks the write; the verdict reports it.
			c.gaveUp[head.seq] = true
			c.st.sdkWouldGiveUp++
		}
		inFlight = head.seq
		cursorAtSend, commitPing, commitRead = c.cursor, "", false
		c.sends[head.seq]++
		c.st.maxSends = max(c.st.maxSends, c.sends[head.seq])
		if c.sends[head.seq] > 1 {
			c.st.resends++
		}
		if head.overCap {
			c.st.overCapSent++
		}
		c.mu.Unlock()
		write(&aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Commit{Commit: &aetherv1.Commit{
			RoomId: c.room, ClientSeq: head.seq, Body: head.body,
		}}})
	}
	resend := func() { inFlight = 0; sendHead() }
	bumpAttempt := func(seq uint64, n int) { // n < 0 resets
		c.mu.Lock()
		if n < 0 {
			c.attempts[seq] = 0
		} else {
			c.attempts[seq] += n
		}
		c.st.maxAttempts = max(c.st.maxAttempts, c.attempts[seq])
		c.mu.Unlock()
	}
	// chaseHead is the SDK's retry tick: Ping behind the head first; once the Pong proves the
	// gateway read it, re-send, counting an attempt only if nothing arrived since it went out.
	chaseHead := func() {
		if inFlight != 0 {
			if commitPing == "" {
				commitPing = probe()
				return
			}
			if !commitRead {
				return
			}
			c.mu.Lock()
			moved := c.cursor != cursorAtSend
			c.mu.Unlock()
			if !moved {
				bumpAttempt(inFlight, 1)
			}
		}
		resend()
		if inFlight != 0 {
			commitPing = probe()
		}
	}

	write(&aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Join{Join: &aetherv1.Join{
		RoomId: c.room, FromSeq: from, SessionNonce: c.nonce,
	}}})

	var retry *time.Timer
	retryC := func() <-chan time.Time {
		if retry == nil {
			return nil
		}
		return retry.C
	}
	armRetry := func() {
		if retry == nil {
			retry = time.NewTimer(sdkCommitRetry)
		}
	}
	defer func() {
		if retry != nil {
			retry.Stop()
		}
	}()
	c.mu.Lock()
	if len(c.queue) > 0 {
		armRetry()
	}
	c.mu.Unlock()
	var junk <-chan time.Time
	if c.malformed {
		jt := time.NewTicker(c.rng.Between(2*time.Second, 6*time.Second))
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
			c.live = false
			c.lastEnd = fmt.Sprintf("reader: %v", err)
			c.mu.Unlock()
			return joinedHere
		case <-c.mintC:
			sendHead()
			armRetry()
			if c.ephemeral {
				write(&aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Broadcast{Broadcast: &aetherv1.Broadcast{
					RoomId: c.room, Body: &aetherv1.EphemeralBody{Kind: &aetherv1.EphemeralBody_KvSet{KvSet: &aetherv1.KeyValueSet{
						Key: "cursor/" + c.name, Value: []byte("ephemeral"),
					}}},
				}}})
			}
		case <-retryC():
			retry = nil
			c.mu.Lock()
			pending := len(c.queue) > 0
			c.mu.Unlock()
			if pending {
				chaseHead()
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
				c.mu.Lock()
				c.joinPendingNow = false
				c.mu.Unlock()
				joinedHere = true
				if !c.onJoined(b.Joined, from) {
					c.mu.Lock()
					c.lastEnd = "Joined refused by the model"
					c.mu.Unlock()
					return joinedHere
				}
				resend()
			case *aetherv1.ServerMessage_Event:
				ack, ok := c.onEvent(b.Event)
				if !ok {
					c.mu.Lock()
					c.live = false
					c.st.gaps++
					c.lastEnd = fmt.Sprintf("gap: event @%d at cursor %d", b.Event.GetRoomSeq(), c.cursor)
					c.mu.Unlock()
					return joinedHere // a gap: resume from the cursor on a fresh connection
				}
				if ack != 0 && ack == inFlight {
					inFlight = 0
					sendHead()
				}
			case *aetherv1.ServerMessage_Pong:
				if id := b.Pong.GetId(); id != "" && id == commitPing {
					commitRead = true
				}
			case *aetherv1.ServerMessage_Nack:
				n := b.Nack
				c.mu.Lock()
				c.st.nacks++
				known := len(c.queue) > 0 && c.queue[0].seq == n.GetClientSeq()
				overCap := known && c.queue[0].overCap
				reason := n.GetReason()
				switch {
				case overCap && reason == aetherv1.NackReason_NACK_REASON_INVALID:
					// The refusal an over-cap commit must get: definite, so the app drops it.
					c.st.overCapRefused++
					c.queue = c.queue[1:]
				case reason == aetherv1.NackReason_NACK_REASON_UNAVAILABLE, reason == aetherv1.NackReason_NACK_REASON_NOT_JOINED:
				default:
					if n.GetRoomId() == c.room {
						c.protoErr("terminal nack %v for client_seq %d", reason, n.GetClientSeq())
					}
				}
				c.mu.Unlock()
				if known && inFlight == n.GetClientSeq() {
					inFlight = 0
				}
				switch {
				case overCap && reason == aetherv1.NackReason_NACK_REASON_INVALID:
					sendHead() // the next commit may go out
				case known && reason == aetherv1.NackReason_NACK_REASON_UNAVAILABLE:
					bumpAttempt(n.GetClientSeq(), -1) // an answer ("not now"): the count starts again
				case known && reason == aetherv1.NackReason_NACK_REASON_NOT_JOINED:
					bumpAttempt(n.GetClientSeq(), 1)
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
				c.live = live
				c.lastStatus = fmt.Sprintf("%v @%v", b.RoomStatus.GetStatus(), time.Since(c.cl.start).Round(time.Millisecond))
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
					c.lastEnd = "Join answered UNAVAILABLE: " + b.Error.GetMessage()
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

// onJoined adopts the snapshot on the first join, and on a fresh re-join (from_seq 0: the client
// never got past an empty room, so it has nothing to resume from). A snapshot on a resume
// (from_seq > 0) is a reload. Like room.ts, a snapshot settles every sent commit up to
// Joined.last_client_seq: those commits are inside the snapshot, so no replay will ever ack them.
func (c *mxClient) onJoined(j *aetherv1.Joined, from uint64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lastJoined = time.Now()
	if j.GetClientId() != c.wantID {
		c.protoErr("joined as client_id %s, want the derived %s", short(j.GetClientId()), short(c.wantID))
	}
	if snap := j.GetSnapshot(); snap != nil {
		fresh := c.joinedOnce && from == 0 && len(c.applied) == 0
		if c.joinedOnce && !fresh {
			c.reloads++
		}
		if fresh {
			c.st.freshRejoins++
		}
		st := chaostest.Fold(snap.GetState(), nil) // a copy
		if !c.joinedOnce || fresh {
			c.baseSeq, c.baseState = snap.GetRoomSeq(), chaostest.Fold(st, nil)
		}
		c.state, c.cursor = st, snap.GetRoomSeq()
		c.settleUpTo(j.GetLastClientSeq())
	}
	c.joinedOnce = true
	c.live = true // the relay starts LIVE; it says FROZEN if its feed fails
	return true
}

// settleUpTo is room.ts settleUpTo: the queue's sent commits up to mark, in order, are acked by the
// snapshot that holds them. One never sent cannot be in there. Call with c.mu held.
func (c *mxClient) settleUpTo(mark uint64) {
	for len(c.queue) > 0 && c.queue[0].seq <= mark && c.sends[c.queue[0].seq] > 0 {
		seq := c.queue[0].seq
		if _, ok := c.acked[seq]; !ok {
			c.ackedByMark[seq] = true
		}
		c.queue = c.queue[1:]
		c.st.settledByMark++
	}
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
			if c.queue[0].overCap {
				c.protoErr("commit %d is over the %d-byte body cap but landed @%d (want Nack INVALID)", cseq, mxMaxEventBody, rseq)
			}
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
	kind := c.rng.IntN(4)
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

// settled: joined, connected with the room's feed LIVE, nothing un-acked, at the log head.
func (c *mxClient) settled(head uint64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.joinedOnce && c.connected && c.live && len(c.queue) == 0 && c.cursor == head
}

func (c *mxClient) report() chaostest.ClientReport {
	c.mu.Lock()
	defer c.mu.Unlock()
	return chaostest.ClientReport{
		Name: c.name, ClientID: c.wantID,
		BaseSeq: c.baseSeq, BaseState: chaostest.Fold(c.baseState, nil),
		Applied: append([]*aetherv1.Event(nil), c.applied...),
		State:   chaostest.Fold(c.state, nil),
		Acked:   maps.Clone(c.acked), AckedByMark: maps.Clone(c.ackedByMark),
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
	rng  *chaostest.Rand // the client's link stream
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
	if l.rng.Chance(f.inDelay) {
		l.cl.count("link.inDelayed")
		if !sleepCtx(ctx, l.rng.Dur(f.maxDelay)) {
			return nil, ctx.Err()
		}
	}
	if l.rng.Chance(f.inDup) {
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
	if l.rng.Chance(f.outDup) {
		l.cl.count("link.outDuplicated")
		l.writeLater(ctx, data, l.rng.Dur(f.maxDelay))
	}
	if l.rng.Chance(f.outDelay) {
		l.cl.count("link.outDelayed")
		l.writeLater(ctx, data, l.rng.Dur(f.maxDelay))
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
	client  string // the client on the other end
	slow    bool   // …and whether it is one of the very slow ones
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
