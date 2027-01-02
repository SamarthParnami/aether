package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"sync"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/gen/aether/v1/aetherv1connect"
)

// Audit is the end-of-run check against the log itself: each room's whole log, read from the owner
// (RoomService.Subscribe) from the start of the run on, compared with what the clients saw.
//
//   - Missing: a room_seq some client saw that the log does not hold.
//   - LogHoles: room_seqs the owner's stream skipped, repeated or sent out of order.
//   - Mismatch: the log holds a different commit or body at a room_seq than the clients saw.
//   - DuplicateInLog: one (client_id, client_seq) at two room_seqs: a double apply.
//   - AckedNotInLog: a commit the client counted as acked (its own Event, or Joined.last_client_seq)
//     that the log does not hold: an ack before persist, or a lost write.
//   - Unseen: log events past the highest room_seq any client saw (the run's Behind, from the log's
//     side). Not a failure on its own; Behind is already a breach.
//   - NackedInLog: Nacked commits the log holds. Not a failure: an UNAVAILABLE Nack (a timeout)
//     leaves the outcome unknown, and the commit may have landed.
//
// The ledger already fails a run whose clients disagree on a room_seq (divergent), so "the same
// order for all clients" and "that order is the log's" together come to: every client's view is a
// prefix of the log.
type Audit struct {
	Rooms, LogEvents, Acked                                    int
	Missing, LogHoles, Mismatch, DuplicateInLog, AckedNotInLog int
	Unseen, NackedInLog                                        int
	OK                                                         bool
	Errors                                                     []string `json:",omitempty"`
	Seconds                                                    float64
}

// An auditor reads every room's log along with the run, one stream a room, which the node serves like one
// more gateway. It cannot wait for the end: an owner shortens the log of a room that has a few snapshots.
type auditor struct {
	readers []*logReader
	stop    context.CancelFunc
	reading sync.WaitGroup
}

// logReader has what it has read of one room's log.
type logReader struct {
	room string

	mu    sync.Mutex
	log   []*aetherv1.Event
	moved time.Time // when the last event came, or the reading began
	err   error     // why the last stream ended
}

// startAudit starts reading over the owner RPC at rpcURL (http://host:port). Call it before the first commit.
func startAudit(ctx context.Context, rpcURL string, rooms []string) *auditor {
	ctx, stop := context.WithCancel(context.WithoutCancel(ctx)) // the run's own context ends before the audit
	a := &auditor{stop: stop}
	rpc := aetherv1connect.NewRoomServiceClient(&http.Client{}, rpcURL)
	for _, room := range rooms {
		r := &logReader{room: room, moved: time.Now()}
		a.readers = append(a.readers, r)
		a.reading.Go(func() {
			for ctx.Err() == nil {
				err := r.read(ctx, rpc)
				r.mu.Lock()
				r.err = err
				r.mu.Unlock()
				sleepUntil(ctx, time.Now().Add(100*time.Millisecond))
			}
		})
	}
	return a
}

// read streams the room's events from where the reader is, until the stream ends.
func (r *logReader) read(ctx context.Context, rpc aetherv1connect.RoomServiceClient) error {
	from, _ := r.at()
	stream, err := rpc.Subscribe(ctx, connect.NewRequest(&aetherv1.SubscribeRequest{RoomId: r.room, FromSeq: from, WantReady: true}))
	if err != nil {
		return err
	}
	defer func() { _ = stream.Close() }()
	for stream.Receive() {
		if ev := stream.Msg().GetEvent(); ev != nil {
			r.mu.Lock()
			r.log, r.moved = append(r.log, ev), time.Now()
			r.mu.Unlock()
		}
	}
	return stream.Err()
}

// at is the last room_seq read, and when it came.
func (r *logReader) at() (uint64, time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.log) == 0 {
		return 0, r.moved
	}
	return r.log[len(r.log)-1].GetRoomSeq(), r.moved
}

// readTo waits until the reader has passed head and then nothing new has come for idle.
func (r *logReader) readTo(ctx context.Context, head uint64, idle time.Duration) error {
	begun := time.Now()
	for {
		seq, moved := r.at()
		if moved.Before(begun) {
			moved = begun
		}
		quiet := time.Since(moved)
		switch {
		case seq >= head && quiet >= idle:
			return nil
		case seq < head && quiet >= time.Minute || ctx.Err() != nil: // a long wait: the owner may be slow
			r.mu.Lock()
			err := r.err
			r.mu.Unlock()
			if err == nil {
				err = errors.New("its stream is open")
			}
			return fmt.Errorf("read to room_seq %d of %d, then nothing for %v: %w", seq, head, quiet.Round(time.Second), err)
		}
		sleepUntil(ctx, time.Now().Add(20*time.Millisecond))
	}
}

// finish reads every room's log to its end and compares it with what the clients saw. idle is how long a
// room's stream may stay quiet once it has passed the highest room_seq the clients saw.
func (a *auditor) finish(ctx context.Context, idle time.Duration, clients []*client, ledgers map[string]*ledger) *Audit {
	t0 := time.Now()
	out := &Audit{}
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, r := range a.readers {
		wg.Go(func() {
			lg := ledgers[r.room]
			lg.mu.Lock()
			var head uint64
			for s := range lg.bySeq {
				head = max(head, s)
			}
			lg.mu.Unlock()
			part := &Audit{Rooms: 1}
			if err := r.readTo(ctx, head, idle); err != nil {
				part.Errors = []string{fmt.Sprintf("%s: %v", r.room, err)}
			} else {
				r.mu.Lock()
				part.check(r.room, r.log, lg, clients)
				r.mu.Unlock()
			}
			mu.Lock()
			out.add(part)
			mu.Unlock()
		})
	}
	wg.Wait()
	a.stop()
	a.reading.Wait()
	out.OK = len(out.Errors) == 0 && out.Missing+out.LogHoles+out.Mismatch+out.DuplicateInLog+out.AckedNotInLog == 0
	out.Seconds = time.Since(t0).Seconds()
	return out
}

func (a *Audit) add(p *Audit) {
	a.Rooms, a.LogEvents, a.Acked = a.Rooms+p.Rooms, a.LogEvents+p.LogEvents, a.Acked+p.Acked
	a.Missing, a.LogHoles, a.Mismatch = a.Missing+p.Missing, a.LogHoles+p.LogHoles, a.Mismatch+p.Mismatch
	a.DuplicateInLog, a.AckedNotInLog = a.DuplicateInLog+p.DuplicateInLog, a.AckedNotInLog+p.AckedNotInLog
	a.Unseen, a.NackedInLog = a.Unseen+p.Unseen, a.NackedInLog+p.NackedInLog
	a.Errors = append(a.Errors, p.Errors...)
}

func (a *Audit) check(room string, log []*aetherv1.Event, lg *ledger, clients []*client) {
	type origin = [2]string
	at := map[uint64]ledgerEntry{}
	count := map[origin]int{}
	var next uint64 = 1
	for _, ev := range log {
		seq := ev.GetRoomSeq()
		if seq != next {
			a.LogHoles += int(max(seq, next) - min(seq, next)) // a hole, or a repeat or step back
		}
		next = seq + 1
		body, _ := proto.MarshalOptions{Deterministic: true}.Marshal(ev.GetBody())
		e := ledgerEntry{origin{ev.GetOriginClientId(), strconv.FormatUint(ev.GetOriginClientSeq(), 10)}, sha256.Sum256(body)}
		at[seq] = e
		if count[e.origin]++; count[e.origin] == 2 {
			a.DuplicateInLog++
		}
		a.LogEvents++
	}
	lg.mu.Lock()
	var head uint64
	for seq, want := range lg.bySeq {
		head = max(head, seq)
		switch got, ok := at[seq]; {
		case !ok:
			a.Missing++
		case got != want:
			a.Mismatch++
		}
	}
	lg.mu.Unlock()
	for seq := range at {
		if seq > head {
			a.Unseen++
		}
	}
	for _, c := range clients {
		if c.room != room {
			continue
		}
		c.mu.Lock()
		for _, s := range c.ackedSeqs {
			a.Acked++
			if count[origin{c.id, strconv.FormatUint(s, 10)}] == 0 {
				a.AckedNotInLog++
			}
		}
		for _, s := range c.nackedSeqs {
			if count[origin{c.id, strconv.FormatUint(s, 10)}] > 0 {
				a.NackedInLog++
			}
		}
		c.mu.Unlock()
	}
}
