package main

import (
	"context"
	"crypto/sha256"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/gen/aether/v1/aetherv1connect"
)

// Audit is the end-of-run check against the log itself: each room's whole log, read from the owner
// (RoomService.Subscribe from room_seq 0), compared with what the clients saw.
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

// audit reads every room's log over the owner RPC at rpcURL (http://host:port). idle is how long a
// room's stream may stay quiet once it has passed the highest room_seq the clients saw, before the
// room counts as read to its end.
func audit(ctx context.Context, rpcURL string, idle time.Duration, clients []*client, ledgers map[string]*ledger) *Audit {
	t0 := time.Now()
	a := &Audit{}
	rpc := aetherv1connect.NewRoomServiceClient(&http.Client{}, rpcURL)
	var mu sync.Mutex
	var wg sync.WaitGroup
	sem := make(chan struct{}, 16) // rooms read at once: each waits idle at its end
	for _, room := range slices.Sorted(maps.Keys(ledgers)) {
		lg := ledgers[room]
		lg.mu.Lock()
		var head uint64
		for s := range lg.bySeq {
			head = max(head, s)
		}
		lg.mu.Unlock()
		wg.Go(func() {
			sem <- struct{}{}
			defer func() { <-sem }()
			part := &Audit{Rooms: 1}
			if log, err := readLog(ctx, rpc, room, head, idle); err != nil {
				part.Errors = []string{fmt.Sprintf("%s: %v", room, err)}
			} else {
				part.check(room, log, lg, clients)
			}
			mu.Lock()
			a.add(part)
			mu.Unlock()
		})
	}
	wg.Wait()
	a.OK = len(a.Errors) == 0 && a.Missing+a.LogHoles+a.Mismatch+a.DuplicateInLog+a.AckedNotInLog == 0
	a.Seconds = time.Since(t0).Seconds()
	return a
}

func (a *Audit) add(p *Audit) {
	a.Rooms, a.LogEvents, a.Acked = a.Rooms+p.Rooms, a.LogEvents+p.LogEvents, a.Acked+p.Acked
	a.Missing, a.LogHoles, a.Mismatch = a.Missing+p.Missing, a.LogHoles+p.LogHoles, a.Mismatch+p.Mismatch
	a.DuplicateInLog, a.AckedNotInLog = a.DuplicateInLog+p.DuplicateInLog, a.AckedNotInLog+p.AckedNotInLog
	a.Unseen, a.NackedInLog = a.Unseen+p.Unseen, a.NackedInLog+p.NackedInLog
	a.Errors = append(a.Errors, p.Errors...)
}

// readLog streams room's events from room_seq 0 until it has passed head and then idle has gone
// by with nothing new. A stream that ends or fails before head is an error.
func readLog(ctx context.Context, rpc aetherv1connect.RoomServiceClient, room string, head uint64, idle time.Duration) ([]*aetherv1.Event, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := rpc.Subscribe(ctx, connect.NewRequest(&aetherv1.SubscribeRequest{RoomId: room, FromSeq: 0, WantReady: true}))
	if err != nil {
		return nil, err
	}
	defer func() { _ = stream.Close() }()
	got := make(chan *aetherv1.Event, 1024)
	go func() {
		defer close(got)
		for stream.Receive() {
			if ev := stream.Msg().GetEvent(); ev != nil {
				select {
				case got <- ev:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
	var log []*aetherv1.Event
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	for {
		if n := len(log); n > 0 && log[n-1].GetRoomSeq() >= head || head == 0 {
			timer.Reset(idle)
		} else {
			timer.Reset(time.Minute) // a long wait for the next event below head: the owner is slow
		}
		select {
		case ev, ok := <-got:
			if !ok {
				if err := stream.Err(); err != nil {
					return log, fmt.Errorf("stream ended at %d of %d: %w", len(log), head, err)
				}
				return log, fmt.Errorf("stream ended at %d of %d", len(log), head)
			}
			log = append(log, ev)
		case <-timer.C:
			if n := len(log); head > 0 && (n == 0 || log[n-1].GetRoomSeq() < head) {
				return log, fmt.Errorf("no event for a minute at %d of %d", n, head)
			}
			return log, nil
		case <-ctx.Done():
			return log, ctx.Err()
		}
	}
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
