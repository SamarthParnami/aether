package main

import (
	"testing"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
)

// The gap check classifies every way a room_seq stream can go wrong: a skipped seq that never
// comes (gap), a repeated seq (duplicate), a skipped seq that comes late (reorder), and a tail the
// client never caught up on (behind).
func TestSeqCheck(t *testing.T) {
	cases := []struct {
		name                string
		start               uint64 // snapshot seq at join
		seqs                []uint64
		roomMax             uint64
		gaps, dups, reorder int
		behind              int
	}{
		{name: "in order", seqs: []uint64{1, 2, 3, 4}, roomMax: 4},
		{name: "after a snapshot", start: 10, seqs: []uint64{11, 12}, roomMax: 12},
		{name: "dropped", seqs: []uint64{1, 2, 4, 5}, roomMax: 5, gaps: 1},
		{name: "two dropped in one jump", seqs: []uint64{1, 4}, roomMax: 4, gaps: 2},
		{name: "duplicate", seqs: []uint64{1, 2, 2, 3}, roomMax: 3, dups: 1},
		{name: "duplicate of an old seq", seqs: []uint64{1, 2, 3, 1}, roomMax: 3, dups: 1},
		{name: "reordered", seqs: []uint64{1, 3, 2, 4}, roomMax: 4, reorder: 1},
		{name: "reordered twice is a reorder then a duplicate", seqs: []uint64{1, 3, 2, 2}, roomMax: 3, reorder: 1, dups: 1},
		{name: "event at or below the snapshot", start: 5, seqs: []uint64{5, 6}, roomMax: 6, dups: 1},
		{name: "behind on the tail", seqs: []uint64{1, 2}, roomMax: 5, behind: 3},
		{name: "jump too long to track", seqs: []uint64{1, maxTrackedGap + 3}, roomMax: maxTrackedGap + 3, gaps: maxTrackedGap + 1},
		{name: "nothing seen", roomMax: 3, behind: 3},
		{name: "a hole and behind", seqs: []uint64{1, 3}, roomMax: 4, gaps: 1, behind: 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := seqCheck{last: tc.start}
			for _, seq := range tc.seqs {
				s.observe(seq)
			}
			if g, b := s.gaps(), s.behind(tc.roomMax); g != tc.gaps || s.dups != tc.dups || s.reorders != tc.reorder || b != tc.behind {
				t.Fatalf("gaps %d dups %d reorders %d behind %d; want %d %d %d %d",
					g, s.dups, s.reorders, b, tc.gaps, tc.dups, tc.reorder, tc.behind)
			}
		})
	}
}

func TestSummarize(t *testing.T) {
	var ns []int64
	for i := 100; i >= 1; i-- { // unsorted on purpose
		ns = append(ns, int64(i)*1e6)
	}
	got := summarize(ns)
	if want := (summary{N: 100, P50: 50, P95: 95, P99: 99, Max: 100}); got != want {
		t.Fatalf("summarize(1..100 ms) = %+v, want %+v", got, want)
	}
	if ns[0] != 100e6 {
		t.Fatal("summarize sorted its input in place")
	}
	if got := summarize([]int64{7e6}); got != (summary{N: 1, P50: 7, P95: 7, P99: 7, Max: 7}) {
		t.Fatalf("one sample: %+v", got)
	}
	if got := summarize(nil); got != (summary{}) {
		t.Fatalf("no samples: %+v", got)
	}
}

func TestValueCarriesSendTime(t *testing.T) {
	v := encodeValue(1234567890123, 256)
	if len(v) != 256 {
		t.Fatalf("len = %d, want 256", len(v))
	}
	if sent, ok := decodeValue(v); !ok || sent != 1234567890123 {
		t.Fatalf("decode = %d %v", sent, ok)
	}
	if len(encodeValue(1, 0)) != 8 {
		t.Fatal("a value below 8 bytes cannot carry its send time")
	}
	if _, ok := decodeValue([]byte("short")); ok {
		t.Fatal("decoded a value too short to carry a send time")
	}
}

func ev(seq uint64, origin string, ocs uint64, val string) *aetherv1.ServerMessage {
	return &aetherv1.ServerMessage{Body: &aetherv1.ServerMessage_Event{Event: &aetherv1.Event{
		RoomSeq: seq, OriginClientId: origin, OriginClientSeq: ocs,
		Body: &aetherv1.EventBody{Kind: &aetherv1.EventBody_KvSet{KvSet: &aetherv1.KeyValueSet{Key: "k", Value: []byte(val)}}},
	}}}
}

func joined(snapSeq, current, mark uint64, entries map[string][]byte) *aetherv1.ServerMessage {
	return &aetherv1.ServerMessage{Body: &aetherv1.ServerMessage_Joined{Joined: &aetherv1.Joined{
		ClientId: "me", CurrentSeq: current, LastClientSeq: mark,
		Snapshot: &aetherv1.Snapshot{RoomSeq: snapSeq, State: &aetherv1.RoomState{Entries: entries}},
	}}}
}

func testClient(lg *ledger) (*client, *link) {
	return &client{key: "k", ledger: lg, pending: map[uint64]*aetherv1.EventBody{}, n: map[string]int{}, lat: map[string][]int64{}},
		&link{joined: make(chan struct{}), done: make(chan struct{})}
}

// The room ledger catches what one client's seq view cannot: a commit applied twice, and two
// clients told different things at one room_seq.
func TestLedger(t *testing.T) {
	lg := newLedger()
	a, la := testClient(lg)
	b, lb := testClient(lg)
	a.handle(ev(1, "x", 1, "v1"), 0, la)
	b.handle(ev(1, "x", 1, "v1"), 0, lb) // the same event, another client: fine
	a.handle(ev(2, "x", 1, "v1"), 0, la) // (x, 1) again at a new seq: applied twice
	b.handle(ev(3, "y", 1, "v1"), 0, lb)
	a.handle(ev(3, "y", 1, "OTHER"), 0, la) // seq 3 with another body: divergent
	if a.n["double_applied"] != 1 || a.n["divergent"] != 1 || b.n["double_applied"]+b.n["divergent"] != 0 {
		t.Fatalf("a %v, b %v; want one double_applied and one divergent on a", a.n, b.n)
	}
}

func TestSnapshotJoin(t *testing.T) {
	c, l := testClient(nil)
	c.handle(joined(3, 5, 0, nil), 0, l) // the relay streams after snapshot.room_seq, not current_seq
	c.handle(ev(6, "x", 1, "v"), 0, l)
	if c.check.gaps() != 2 {
		t.Fatalf("gaps = %d; events 4 and 5 were never delivered", c.check.gaps())
	}
	c.handle(joined(2, 2, 0, nil), 0, l) // back past seq 6, which this client saw
	if c.n["snapshot_rollback"] != 1 {
		t.Fatalf("counts %v; want a snapshot_rollback", c.n)
	}

	for _, tc := range []struct {
		name  string
		state []byte
		bad   int
	}{{"state holds the commit", []byte("v2"), 0}, {"state does not", []byte("v1"), 1}} {
		c, l := testClient(nil)
		c.pending[1] = &aetherv1.EventBody{Kind: &aetherv1.EventBody_KvSet{KvSet: &aetherv1.KeyValueSet{Key: "k", Value: []byte("v1")}}}
		c.pending[2] = &aetherv1.EventBody{Kind: &aetherv1.EventBody_KvSet{KvSet: &aetherv1.KeyValueSet{Key: "k", Value: []byte("v2")}}}
		c.pending[3] = &aetherv1.EventBody{Kind: &aetherv1.EventBody_KvSet{KvSet: &aetherv1.KeyValueSet{Key: "k", Value: []byte("v3")}}}
		c.handle(joined(4, 4, 2, map[string][]byte{"k": tc.state}), 0, l)
		if c.n["acked_by_snapshot"] != 2*(1-tc.bad) || len(c.pending) != 1+2*tc.bad || c.n["bad_settle"] != tc.bad {
			t.Fatalf("%s: counts %v, pending %d; want bad_settle %d, and nothing settled on a bad one", tc.name, c.n, len(c.pending), tc.bad)
		}
	}
}
