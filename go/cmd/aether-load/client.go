package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"maps"
	"math"
	"math/rand/v2"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/coder/websocket"
	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
)

// client is one simulated participant: one WebSocket in one room, with its own client_seq counter.
// nonce is fixed for the session, so client_id (the dedup key) survives reconnects.
type client struct {
	cfg                         *Config
	room, principal, nonce, key string
	ledger                      *ledger    // shared by the room's clients
	rng                         *rand.Rand // used by one goroutine at a time: dial, then drive

	mu      sync.Mutex
	id      string // client_id from Joined
	check   seqCheck
	next    uint64                         // last client_seq used
	pending map[uint64]*aetherv1.EventBody // committed; own Event not seen yet
	n       map[string]int                 // counters, summed into Report.Counts
	lat     map[string][]int64             // latency samples in ns: commit_ack, delivery, join
	marks   map[string]int                 // len(lat[k]) at the last series row

	ackedSeqs, nackedSeqs []uint64 // client_seqs settled each way, for the log audit
}

type link struct {
	ws           *websocket.Conn
	joined, done chan struct{} // closed on Joined / when the read loop ends
}

// dial connects and joins, resuming from the cursor once the client has seen an event, then
// resubmits every commit still waiting for its ack: it reuses its client_seq, so dedup makes it
// safe. A client that drops before its first event re-joins fresh; Joined.last_client_seq then
// settles the commits the snapshot already holds, which get no Event. The principal goes in both
// the dev-auth header (the bare gateway) and ?principal= (aether-node, which browsers need).
func (c *client) dial(ctx context.Context) (*link, error) {
	t0 := time.Now()
	dctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	ws, resp, err := websocket.Dial(dctx, c.cfg.URL+"?principal="+url.QueryEscape(c.principal),
		&websocket.DialOptions{HTTPHeader: http.Header{"X-Aether-Principal": {c.principal}}})
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		return nil, err
	}
	ws.SetReadLimit(64 << 20) // a busy room's snapshot outgrows the 32 KiB default
	l := &link{ws: ws, joined: make(chan struct{}), done: make(chan struct{})}
	go c.read(ctx, l)
	c.mu.Lock()
	join := &aetherv1.Join{RoomId: c.room, FromSeq: c.check.last, SessionNonce: c.nonce}
	c.mu.Unlock()
	if err := c.send(dctx, l, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Join{Join: join}}); err != nil {
		_ = ws.CloseNow()
		return nil, err
	}
	select {
	case <-l.joined:
	case <-l.done:
		return nil, errors.New("connection closed before Joined")
	case <-dctx.Done():
		_ = ws.CloseNow()
		return nil, dctx.Err()
	}
	c.mu.Lock()
	c.lat["join"] = append(c.lat["join"], time.Since(t0).Nanoseconds())
	var resend []*aetherv1.ClientMessage
	for _, s := range slices.Sorted(maps.Keys(c.pending)) {
		resend = append(resend, commitMsg(c.room, s, c.pending[s]))
	}
	c.mu.Unlock()
	for _, m := range resend {
		_ = c.send(ctx, l, m) // a failed write surfaces as l.done
	}
	return l, nil
}

func (c *client) send(ctx context.Context, l *link, m *aetherv1.ClientMessage) error {
	data, err := proto.Marshal(m)
	if err != nil {
		return err
	}
	return l.ws.Write(ctx, websocket.MessageBinary, data)
}

func commitMsg(room string, seq uint64, body *aetherv1.EventBody) *aetherv1.ClientMessage {
	return &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Commit{Commit: &aetherv1.Commit{RoomId: room, ClientSeq: seq, Body: body}}}
}

func (c *client) read(ctx context.Context, l *link) {
	defer close(l.done)
	defer func() { _ = l.ws.CloseNow() }()
	for {
		_, data, err := l.ws.Read(ctx)
		if err != nil {
			return
		}
		var m aetherv1.ServerMessage
		err = proto.Unmarshal(data, &m)
		now := time.Now().UnixNano()
		c.mu.Lock()
		if err != nil {
			c.n["error:BAD_FRAME"]++
		} else {
			c.handle(&m, now, l)
		}
		c.mu.Unlock()
	}
}

// settle acks the sent commits a snapshot already holds (they get no Event): those at or below the
// dedup mark. The snapshot must then hold this client's key at the value of the highest of them.
func (c *client) settle(snap *aetherv1.Snapshot, mark uint64) {
	var top uint64
	for s := range c.pending {
		if s <= mark && s > top {
			top = s
		}
	}
	if top == 0 {
		return
	}
	if top == mark && !bytes.Equal(snap.GetState().GetEntries()[c.key], c.pending[top].GetKvSet().GetValue()) {
		c.n["bad_settle"]++ // the mark says this commit is in, the state says otherwise: settle none
		return
	}
	for s := range c.pending {
		if s <= mark {
			delete(c.pending, s)
			c.ackedSeqs = append(c.ackedSeqs, s)
			c.n["acked"]++
			c.n["acked_by_snapshot"]++
		}
	}
}

// ledger is a room's agreed history, shared by its clients: room_seq → which commit, and commit →
// room_seq. A second room_seq for one commit is a double apply; a second commit at one room_seq is
// a divergence between clients.
type ledger struct {
	mu     sync.Mutex
	bySeq  map[uint64]ledgerEntry
	byOrig map[[2]string]uint64
}

type ledgerEntry struct {
	origin [2]string // origin_client_id, origin_client_seq
	body   [32]byte  // sha256 of the marshalled body
}

func newLedger() *ledger {
	return &ledger{bySeq: map[uint64]ledgerEntry{}, byOrig: map[[2]string]uint64{}}
}

// record checks ev against the room's history and returns "double_applied", "divergent" or "".
func (lg *ledger) record(ev *aetherv1.Event) string {
	if lg == nil {
		return ""
	}
	body, _ := proto.MarshalOptions{Deterministic: true}.Marshal(ev.GetBody())
	e := ledgerEntry{[2]string{ev.GetOriginClientId(), strconv.FormatUint(ev.GetOriginClientSeq(), 10)}, sha256.Sum256(body)}
	lg.mu.Lock()
	defer lg.mu.Unlock()
	if old, ok := lg.bySeq[ev.GetRoomSeq()]; ok {
		if old != e {
			return "divergent"
		}
		return "" // the same event seen by another client, or redelivered (seqCheck counts that)
	}
	lg.bySeq[ev.GetRoomSeq()] = e
	if seq, ok := lg.byOrig[e.origin]; ok && seq != ev.GetRoomSeq() {
		return "double_applied"
	}
	lg.byOrig[e.origin] = ev.GetRoomSeq()
	return ""
}

// handle applies one server frame. Caller holds c.mu.
func (c *client) handle(m *aetherv1.ServerMessage, now int64, l *link) {
	switch b := m.GetBody().(type) {
	case *aetherv1.ServerMessage_Joined:
		c.id = b.Joined.GetClientId()
		if snap := b.Joined.GetSnapshot(); snap != nil { // the relay streams everything after snap.room_seq
			if snap.GetRoomSeq() < c.check.last {
				c.n["snapshot_rollback"]++ // the room went back past events this client already saw
			}
			c.check.last = snap.GetRoomSeq()
			c.settle(snap, b.Joined.GetLastClientSeq())
		}
		select {
		case <-l.joined:
		default:
			close(l.joined)
		}
	case *aetherv1.ServerMessage_Event:
		ev := b.Event
		c.n["events"]++
		c.check.observe(ev.GetRoomSeq())
		if c.ledger == nil {
			c.ledger = newLedger() // a lone client still catches its own double apply
		}
		if v := c.ledger.record(ev); v != "" {
			c.n[v]++
		}
		sent, ok := decodeValue(ev.GetBody().GetKvSet().GetValue())
		switch _, mine := c.pending[ev.GetOriginClientSeq()]; {
		case ev.GetOriginClientId() == c.id && mine:
			delete(c.pending, ev.GetOriginClientSeq())
			c.ackedSeqs = append(c.ackedSeqs, ev.GetOriginClientSeq())
			c.n["acked"]++
			if ok {
				c.lat["commit_ack"] = append(c.lat["commit_ack"], now-sent)
			}
		case ev.GetOriginClientId() != c.id && ok:
			c.lat["delivery"] = append(c.lat["delivery"], now-sent)
		}
	case *aetherv1.ServerMessage_Nack:
		if _, ok := c.pending[b.Nack.GetClientSeq()]; ok {
			delete(c.pending, b.Nack.GetClientSeq())
			c.nackedSeqs = append(c.nackedSeqs, b.Nack.GetClientSeq())
		}
		c.n["nack:"+b.Nack.GetReason().String()]++
	case *aetherv1.ServerMessage_Error:
		c.n["error:"+b.Error.GetCode()]++
		select {
		case <-l.joined:
		default: // the Join was refused: fail the dial now rather than at its timeout
			_ = l.ws.CloseNow()
		}
	case *aetherv1.ServerMessage_RoomStatus:
		c.n["room_status:"+b.RoomStatus.GetStatus().String()]++
	case *aetherv1.ServerMessage_Ephemeral:
		c.n["eph_received"]++
	}
}

// drive sends the client's load on a fixed-rate schedule until end (commits, cursor ephemerals,
// presence beats): each kind first at a random
// phase within one interval, so clients do not send in lockstep, then every interval. A late timer
// still sends what was due, so the offered load is the schedule's, however slow the machine. Only
// sends due before end happen: one interval as long as the window is exactly one send. drive keeps
// the connection up, reconnecting with backoff, until ctx ends (for the drain), and returns once
// its connection's reader has stopped.
//
// sent is called once, when the schedule is done.
func (c *client) drive(ctx context.Context, l *link, start, end time.Time, sent func()) {
	every := [3]time.Duration{c.cfg.commitEvery, c.cfg.ephEvery, c.cfg.PresenceEvery} // 0 = off
	var due [3]time.Time
	var timers [3]*time.Timer
	for i := range every {
		if every[i] > 0 {
			due[i] = start.Add(time.Duration(c.rng.Int64N(int64(every[i]))) - every[i])
			timers[i] = advance(&due[i], every[i], end)
		}
	}
	sent = sync.OnceFunc(sent)
	defer sent()
	for {
		if timers[0] == nil && timers[1] == nil && timers[2] == nil {
			sent()
		}
		select {
		case <-ctx.Done():
			<-l.done
			return
		case <-l.done:
			l = nil
			for backoff := 100 * time.Millisecond; l == nil && ctx.Err() == nil; backoff = min(2*backoff, 2*time.Second) {
				c.count("reconnects")
				if l, _ = c.dial(ctx); l == nil {
					sleepUntil(ctx, time.Now().Add(backoff/2+time.Duration(c.rng.Int64N(int64(backoff)))))
				}
			}
			if l == nil {
				return
			}
		case <-timerC(timers[0]):
			c.commit(ctx, l)
			timers[0] = advance(&due[0], every[0], end)
		case <-timerC(timers[1]):
			cur := &aetherv1.Cursor{ParticipantId: c.principal, X: c.rng.Float32(), Y: c.rng.Float32()}
			if c.send(ctx, l, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Broadcast{Broadcast: &aetherv1.Broadcast{
				RoomId: c.room, Body: &aetherv1.EphemeralBody{Kind: &aetherv1.EphemeralBody_Cursor{Cursor: cur}},
			}}}) == nil {
				c.count("eph_sent")
			}
			timers[1] = advance(&due[1], every[1], end)
		case <-timerC(timers[2]):
			p := &aetherv1.Presence{ParticipantId: c.principal, DisplayName: c.principal}
			if c.send(ctx, l, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Broadcast{Broadcast: &aetherv1.Broadcast{
				RoomId: c.room, Body: &aetherv1.EphemeralBody{Kind: &aetherv1.EphemeralBody_Presence{Presence: p}},
			}}}) == nil {
				c.count("eph_sent")
				c.count("presence_sent")
			}
			timers[2] = advance(&due[2], every[2], end)
		}
	}
}

// advance moves a schedule on by one interval and returns a timer for it, or nil once it reaches end.
func advance(due *time.Time, every time.Duration, end time.Time) *time.Timer {
	if *due = due.Add(every); !due.Before(end) {
		return nil
	}
	return time.NewTimer(time.Until(*due))
}

func timerC(t *time.Timer) <-chan time.Time {
	if t == nil {
		return nil
	}
	return t.C
}

func (c *client) commit(ctx context.Context, l *link) {
	c.mu.Lock()
	c.next++
	seq, body := c.next, &aetherv1.EventBody{Kind: &aetherv1.EventBody_KvSet{KvSet: &aetherv1.KeyValueSet{
		Key: c.key, Value: encodeValue(time.Now().UnixNano(), c.cfg.BodySize),
	}}}
	c.pending[seq] = body
	c.n["commits"]++
	c.mu.Unlock()
	_ = c.send(ctx, l, commitMsg(c.room, seq, body)) // a failed write surfaces as l.done; dial resubmits
}

func (c *client) count(k string) {
	c.mu.Lock()
	c.n[k]++
	c.mu.Unlock()
}

// seqCheck is the gap check for one client's view of its room: room_seq must arrive as last+1,
// last+2, … with nothing skipped, repeated or out of order (invariant 5).
type seqCheck struct {
	last           uint64
	missing        map[uint64]bool // skipped seqs not seen yet; one that turns up later is a reorder
	lost           int             // seqs skipped in a jump too long to track one by one
	dups, reorders int
}

// maxTrackedGap bounds the missing set, so a wild room_seq cannot make the checker allocate
// without limit. A longer jump still counts; it just cannot be resolved by a late arrival.
const maxTrackedGap = 4096

func (s *seqCheck) observe(seq uint64) {
	switch {
	case seq == s.last+1:
		s.last = seq
	case seq > s.last+1:
		if skipped := seq - s.last - 1; skipped > maxTrackedGap {
			s.lost += int(skipped)
		} else {
			if s.missing == nil {
				s.missing = map[uint64]bool{}
			}
			for m := s.last + 1; m < seq; m++ {
				s.missing[m] = true
			}
		}
		s.last = seq
	case s.missing[seq]:
		delete(s.missing, seq)
		s.reorders++
	default:
		s.dups++
	}
}

// gaps counts the holes: seqs this client skipped and never saw.
func (s *seqCheck) gaps() int { return len(s.missing) + s.lost }

// behind counts the seqs this client never got to: roomMax is the highest room_seq any client of
// the room saw. After the drain, a dropped last event and a stuck stream both show up here.
func (s *seqCheck) behind(roomMax uint64) int { return int(roomMax - min(roomMax, s.last)) }

// summary is a latency distribution in milliseconds, nearest-rank percentiles.
type summary struct {
	N                  int
	P50, P95, P99, Max float64
}

func summarize(nanos []int64) summary {
	if len(nanos) == 0 {
		return summary{}
	}
	s := slices.Sorted(slices.Values(nanos))
	rank := func(p float64) float64 { return float64(s[max(int(math.Ceil(p*float64(len(s))))-1, 0)]) / 1e6 }
	return summary{N: len(s), P50: rank(0.50), P95: rank(0.95), P99: rank(0.99), Max: rank(1)}
}

// A kv_set value starts with its send time (same process, same clock), so every receiver can time
// its delivery; the rest is padding up to the configured size.
func encodeValue(sentNanos int64, size int) []byte {
	b := make([]byte, max(size, 8))
	binary.BigEndian.PutUint64(b, uint64(sentNanos))
	return b
}

func decodeValue(b []byte) (sentNanos int64, ok bool) {
	if len(b) < 8 {
		return 0, false
	}
	return int64(binary.BigEndian.Uint64(b)), true
}
