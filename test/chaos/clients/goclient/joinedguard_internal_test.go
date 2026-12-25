package goclient

import (
	"strings"
	"testing"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/test/chaos/history"
)

// Which Joined the driver acts on, as in the SDK (room.ts onJoined): only the one that answers the
// connection's Join. A second copy (the fault proxy duplicates frames) must not rewind the client;
// an answer behind the cursor starts over from its snapshot, noted, for the checker to judge.

// others hands the client events from..to, written by another client.
func (o *offline) others(from, to uint64) {
	o.c.mu.Lock()
	defer o.c.mu.Unlock()
	for seq := from; seq <= to; seq++ {
		o.c.handle(o.s, &aetherv1.ServerMessage{Body: &aetherv1.ServerMessage_Event{Event: &aetherv1.Event{
			RoomId: offRoom, RoomSeq: seq, OriginClientId: "other", OriginClientSeq: seq, Body: kv("x"),
		}}})
	}
}

// again hands the current session another Joined, as a duplicated or delayed frame would.
func (o *offline) again(j *aetherv1.Joined) {
	o.t.Helper()
	o.c.mu.Lock()
	defer o.c.mu.Unlock()
	j.RoomId = offRoom
	o.c.handle(o.s, &aetherv1.ServerMessage{Body: &aetherv1.ServerMessage_Joined{Joined: j}})
}

func notes(h history.Client, sub string) int {
	n := 0
	for _, r := range records(h, history.Note) {
		if strings.Contains(r.Note, sub) {
			n++
		}
	}
	return n
}

// The W06–W09 seed-3 rewind (W31): the fresh join's Joined arrives a second time after events.
func TestASecondJoinedOnAConnectionChangesNothing(t *testing.T) {
	o := newOffline(t)
	o.connect(snapJoined(0, 0))
	o.others(1, 4)
	o.again(snapJoined(0, 0))
	if got := o.c.Cursor(); got != 4 {
		t.Fatalf("cursor after a second Joined = %d, want 4 (it rewound)", got)
	}
	if got := len(records(o.c.History(), history.Joined)); got != 1 {
		t.Fatalf("Joined records = %d, want 1: the copy must not be recorded as a join", got)
	}
	if notes(o.c.History(), "ignored a second Joined") != 1 {
		t.Fatal("the ignored Joined left no note")
	}
	o.others(5, 5)
	if got := o.c.Cursor(); got != 5 {
		t.Fatalf("cursor after the next event = %d, want 5", got)
	}
}

// The answer to our own Join may be behind the cursor (the room's log was lost or restored): the
// client starts over from it — the log is the truth — and the rewind is on the record.
func TestAStaleSnapshotThatAnswersOurJoinStartsOver(t *testing.T) {
	o := newOffline(t)
	o.connect(snapJoined(0, 0))
	o.others(1, 4)
	o.drop()
	o.connect(snapJoined(2, 0))
	if got := o.c.Cursor(); got != 2 {
		t.Fatalf("cursor = %d, want 2: the answer to our Join is adopted", got)
	}
	if notes(o.c.History(), "snapshot_rewind") != 1 {
		t.Fatal("starting over from a snapshot behind the cursor left no note")
	}
	o.others(3, 3)
	if got := o.c.Cursor(); got != 3 {
		t.Fatalf("cursor after the next event = %d, want 3", got)
	}
}

// The copy may carry no snapshot (a resume's Joined, duplicated): there is nothing to rewind, but it
// is still not an answer. It must not count as a join, nor re-send the commit already on the wire.
func TestASecondResumeJoinedChangesNothing(t *testing.T) {
	o := newOffline(t)
	o.connect(snapJoined(0, 0))
	o.c.Commit(kv("a"))
	if got := o.write(); !equal(got, []uint64{1}) {
		t.Fatalf("written = %v, want [1]", got)
	}
	o.again(&aetherv1.Joined{ClientId: "cid", CurrentSeq: 0})
	if got := o.write(); len(got) != 0 {
		t.Fatalf("after a second, snapshot-less Joined the client wrote %v again, want nothing", got)
	}
	if got := len(records(o.c.History(), history.Joined)); got != 1 {
		t.Fatalf("Joined records = %d, want 1", got)
	}
	if notes(o.c.History(), "ignored a second Joined") != 1 {
		t.Fatal("the ignored Joined left no note")
	}
}
