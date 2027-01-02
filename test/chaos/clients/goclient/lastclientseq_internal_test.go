package goclient

import (
	"context"
	"testing"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/test/chaos/history"
)

// These drive the driver's frame handling directly, with no socket: a session is a queue the test
// drains itself, writing (accounting) each frame as the writer would. That pins the exact protocol
// steps of Joined.last_client_seq without any timing.

const offRoom = "r"

type offline struct {
	t *testing.T
	c *Client
	s *session
}

func newOffline(t *testing.T) *offline {
	t.Helper()
	return &offline{t: t, c: New(Config{URLs: []string{"ws://unused"}, Room: offRoom, Name: "u"})}
}

func kv(k string) *aetherv1.EventBody {
	return &aetherv1.EventBody{Kind: &aetherv1.EventBody_KvSet{KvSet: &aetherv1.KeyValueSet{Key: k, Value: []byte(k)}}}
}

// connect starts a new session (the previous one, if any, ended) and hands it a Joined.
func (o *offline) connect(j *aetherv1.Joined) {
	o.t.Helper()
	o.c.mu.Lock()
	defer o.c.mu.Unlock()
	if o.s != nil {
		o.c.detach(o.s)
	}
	o.s = &session{out: make(chan frame, 64), cancel: func() {}}
	o.c.sess, o.c.joined = o.s, false
	j.RoomId = offRoom
	if !o.c.handle(o.s, &aetherv1.ServerMessage{Body: &aetherv1.ServerMessage_Joined{Joined: j}}) {
		o.t.Fatal("Joined not handled as this room's")
	}
}

// drop ends the session without writing what is still queued on it.
func (o *offline) drop() {
	o.c.mu.Lock()
	defer o.c.mu.Unlock()
	o.c.detach(o.s)
}

// write hands every queued frame to the "socket" and returns the client_seqs of the commit copies
// actually written.
func (o *offline) write() []uint64 {
	var out []uint64
	for {
		select {
		case f := <-o.s.out:
			if !o.c.beginWrite(context.Background(), o.s, f) {
				continue
			}
			if cm := f.commit; cm != nil {
				out = append(out, cm.seq)
			}
		default:
			return out
		}
	}
}

func (o *offline) event(roomSeq, cseq uint64) {
	o.c.mu.Lock()
	defer o.c.mu.Unlock()
	o.c.handle(o.s, &aetherv1.ServerMessage{Body: &aetherv1.ServerMessage_Event{Event: &aetherv1.Event{
		RoomId: offRoom, RoomSeq: roomSeq, OriginClientId: o.c.clientID, OriginClientSeq: cseq, Body: kv("x"),
	}}})
}

func (o *offline) outcome(id uint64) (done bool, at uint64, err error) {
	o.c.mu.Lock()
	defer o.c.mu.Unlock()
	err, done = o.c.outcome[id]
	return done, o.c.confirmAt[id], err
}

func (o *offline) queued() []uint64 {
	o.c.mu.Lock()
	defer o.c.mu.Unlock()
	var out []uint64
	for _, p := range o.c.queue {
		out = append(out, p.seq)
	}
	return out
}

func snapJoined(seq, mark uint64) *aetherv1.Joined {
	return &aetherv1.Joined{
		ClientId: "cid", CurrentSeq: seq, LastClientSeq: mark,
		Snapshot: &aetherv1.Snapshot{RoomSeq: seq, State: &aetherv1.RoomState{}},
	}
}

func records(h history.Client, k history.Kind) []history.Record {
	var out []history.Record
	for _, r := range h.Records {
		if r.Kind == k {
			out = append(out, r)
		}
	}
	return out
}

func equal(a, b []uint64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// Step 1. The first Joined of a reused session_nonce reports the client_id's mark (7): commits
// queued before it are renumbered above it before anything is sent, and the counter goes on from
// there; the handles Commit returned still find their outcomes.
func TestFirstJoinedRenumbersQueuedCommits(t *testing.T) {
	o := newOffline(t)
	h1, h2 := o.c.Commit(kv("a")), o.c.Commit(kv("b"))
	if h1 != 1 || h2 != 2 {
		t.Fatalf("handles %d,%d, want 1,2", h1, h2)
	}
	o.connect(snapJoined(5, 7))
	if got := o.queued(); !equal(got, []uint64{8, 9}) {
		t.Fatalf("queued client_seqs after the first Joined = %v, want [8 9]", got)
	}
	if got := o.write(); !equal(got, []uint64{8}) {
		t.Fatalf("written = %v, want only the head, 8", got)
	}
	o.event(6, 8)
	if done, at, err := o.outcome(h1); !done || err != nil || at != 6 {
		t.Fatalf("handle 1: done=%v err=%v at=%d, want confirmed at 6", done, err, at)
	}
	if got := o.write(); !equal(got, []uint64{9}) {
		t.Fatalf("written = %v, want 9", got)
	}
	o.event(7, 9)
	if h3 := o.c.Commit(kv("c")); h3 != 3 {
		t.Fatalf("handle %d, want 3", h3)
	}
	if got := o.write(); !equal(got, []uint64{10}) {
		t.Fatalf("a commit after the first Joined went out as %v, want client_seq 10", got)
	}
	// A later snapshot Joined never renumbers: 10 is on the wire.
	o.drop()
	o.connect(snapJoined(7, 9))
	if got := o.queued(); !equal(got, []uint64{10}) {
		t.Fatalf("queued after a later Joined = %v, want [10] (not renumbered)", got)
	}
	h := o.c.History()
	for _, r := range records(h, history.Commit) {
		if r.ClientSeq < 8 {
			t.Fatalf("a Commit record with client_seq %d: an un-renumbered seq reached the wire\n%+v", r.ClientSeq, h.Records)
		}
	}
	if n := len(records(h, history.Commit)); n != 3 {
		t.Fatalf("%d Commit records, want 3 (one per commit, at its first write)", n)
	}
}

// Step 2. A snapshot Joined settles, in commit order, each SENT commit at or below the mark — and
// stops at one never sent, which is not ours in there (another holder of the client_id).
func TestSnapshotJoinedSettlesOnlySentCommits(t *testing.T) {
	o := newOffline(t)
	o.connect(snapJoined(0, 0))
	h1 := o.c.Commit(kv("a"))
	if got := o.write(); !equal(got, []uint64{1}) {
		t.Fatalf("written = %v, want 1", got)
	}
	h2 := o.c.Commit(kv("b")) // queued behind the in-flight head: never sent
	o.drop()

	// A resume (no snapshot) never settles, whatever it carries.
	o.connect(&aetherv1.Joined{ClientId: "cid", CurrentSeq: 3, LastClientSeq: 2})
	if done, _, _ := o.outcome(h1); done {
		t.Fatal("a Joined without a snapshot settled a commit")
	}
	o.drop()

	// The mark covers both, but only 1 was ever sent.
	o.connect(snapJoined(3, 2))
	if done, at, err := o.outcome(h1); !done || err != nil || at != 0 {
		t.Fatalf("sent commit 1: done=%v err=%v at=%d, want settled (confirmed, room_seq unknown)", done, err, at)
	}
	if done, _, _ := o.outcome(h2); done {
		t.Fatal("never-sent commit 2 was settled against the mark")
	}
	if got := o.queued(); !equal(got, []uint64{2}) {
		t.Fatalf("queued = %v, want [2]", got)
	}
	confirms := records(o.c.History(), history.Confirm)
	if len(confirms) != 1 || confirms[0].ClientSeq != 1 || confirms[0].Seq != 0 {
		t.Fatalf("Confirm records %+v, want one for client_seq 1 at seq 0", confirms)
	}
	if got := o.write(); !equal(got, []uint64{2}) {
		t.Fatalf("written = %v, want 2 sent once 1 is settled", got)
	}
}

// Mark 0 is "none, or a gateway from before #86": nothing is renumbered or settled.
func TestZeroMarkChangesNothing(t *testing.T) {
	o := newOffline(t)
	h1 := o.c.Commit(kv("a"))
	o.connect(snapJoined(4, 0))
	if got := o.write(); !equal(got, []uint64{1}) {
		t.Fatalf("written = %v, want 1", got)
	}
	o.drop()
	o.connect(snapJoined(5, 0))
	if done, _, _ := o.outcome(h1); done {
		t.Fatal("mark 0 settled a commit")
	}
	if got := o.write(); !equal(got, []uint64{1}) {
		t.Fatalf("written = %v, want the resend of 1", got)
	}
	if n := len(records(o.c.History(), history.Resend)); n != 1 {
		t.Fatalf("%d Resend records, want 1", n)
	}
}

// A copy queued on a connection that dies before its writer gets to it was never sent: it is not
// a send (CommitMaxAttempts, Resend), it is not "sent" (step 2), and the history has no Commit for it.
func TestUnwrittenCopiesAreNotSends(t *testing.T) {
	o := newOffline(t)
	o.c.cfg.CommitMaxAttempts = 1
	o.connect(snapJoined(0, 0))
	h1 := o.c.Commit(kv("a"))
	o.drop() // the copy dies in the queue
	if n := len(records(o.c.History(), history.Commit)); n != 0 {
		t.Fatalf("%d Commit records for a commit never written, want 0", n)
	}
	o.connect(snapJoined(1, 1)) // the mark covers 1 — but it was never sent by us
	if done, _, _ := o.outcome(h1); done {
		t.Fatal("an unwritten commit was settled (or given up as if sent)")
	}
	if got := o.write(); !equal(got, []uint64{1}) {
		t.Fatalf("written = %v, want 1", got)
	}
	if n := len(records(o.c.History(), history.Commit)); n != 1 {
		t.Fatalf("%d Commit records, want 1 at the first write", n)
	}
}
