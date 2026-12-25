package main

import "testing"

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
