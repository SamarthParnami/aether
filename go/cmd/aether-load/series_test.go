package main

import (
	"math"
	"reflect"
	"testing"
	"time"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
)

func TestLockHeldIn(t *testing.T) {
	locks := `1: FLOCK  ADVISORY  WRITE 4242 fd:01:1234567 0 EOF
1: -> FLOCK  ADVISORY  WRITE 4343 fd:01:7654321 0 EOF
2: POSIX  ADVISORY  READ 99 00:1a:555 0 EOF
`
	for ino, want := range map[uint64]string{1234567: "1", 7654321: "0", 555: "1", 234567: "0", 12345678: "0"} {
		if got := lockHeldIn(locks, ino); got != want {
			t.Errorf("inode %d: held = %q, want %q (a waiter or a suffix match is not a holder)", ino, got, want)
		}
	}
}

// Growth that flattens: 60 MiB/h for the first hour, then flat. The warm-up cut drops the first
// 10 minutes, so the fit sees 50 minutes of growth and an hour of flat.
func TestGrowthSlopeAndHalves(t *testing.T) {
	var mem []memPoint
	for i := range 721 { // every 10 s for 2 h
		h := float64(i) * 10 / 3600
		rss := 100 + 60*min(h, 1)
		mem = append(mem, memPoint{hours: h, rssMiB: rss, heapMiB: rss / 2})
	}
	g := growth(mem, 10*time.Minute)
	if g["growth_samples"] != 661 || math.Abs(g["growth_hours"]-(2-1.0/6)) > 1e-9 {
		t.Fatalf("samples %v over %v h", g["growth_samples"], g["growth_hours"])
	}
	if s := g["rss_mib_per_h_second_half"]; math.Abs(s) > 1e-6 {
		t.Errorf("second half slope = %v, want 0 (flat)", s)
	}
	if s := g["rss_mib_per_h_first_half"]; s < 20 || s > 60 {
		t.Errorf("first half slope = %v, want between 20 and 60 (growth, then flat)", s)
	}
	if h, r := g["heap_mib_per_h"], g["rss_mib_per_h"]; math.Abs(h-r/2) > 1e-6 {
		t.Errorf("heap slope %v, want half the RSS slope %v", h, r)
	}
	if g := growth(mem[:3], 0); len(g) != 1 {
		t.Errorf("3 samples fit a slope: %v", g)
	}
}

func logEv(seq uint64, client string, cseq uint64, val string) *aetherv1.Event {
	return &aetherv1.Event{RoomSeq: seq, OriginClientId: client, OriginClientSeq: cseq, Body: &aetherv1.EventBody{
		Kind: &aetherv1.EventBody_KvSet{KvSet: &aetherv1.KeyValueSet{Key: client, Value: []byte(val)}},
	}}
}

// The audit's mutation proof: each way a log can disagree with what the clients were told is
// counted as what it is, and a log that matches passes.
func TestAuditCheck(t *testing.T) {
	seen := []*aetherv1.Event{logEv(1, "a", 1, "x"), logEv(2, "b", 1, "y"), logEv(3, "a", 2, "z")}
	cases := []struct {
		name  string
		log   []*aetherv1.Event
		acked map[string][]uint64
		want  Audit
	}{
		{name: "match", log: seen, acked: map[string][]uint64{"a": {1, 2}, "b": {1}}, want: Audit{LogEvents: 3, Acked: 3}},
		{name: "missing tail", log: seen[:2], acked: map[string][]uint64{"a": {1}}, want: Audit{LogEvents: 2, Acked: 1, Missing: 1}},
		{name: "hole", log: []*aetherv1.Event{seen[0], seen[2]}, want: Audit{LogEvents: 2, Missing: 1, LogHoles: 1}},
		{name: "other body", log: []*aetherv1.Event{seen[0], logEv(2, "b", 1, "Y"), seen[2]}, want: Audit{LogEvents: 3, Mismatch: 1}},
		{
			name: "double apply", log: []*aetherv1.Event{seen[0], seen[1], seen[2], logEv(4, "a", 2, "z")},
			want: Audit{LogEvents: 4, DuplicateInLog: 1, Unseen: 1},
		},
		{name: "acked, not persisted", log: seen, acked: map[string][]uint64{"a": {1, 2, 3}}, want: Audit{LogEvents: 3, Acked: 3, AckedNotInLog: 1}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			lg := newLedger()
			for _, e := range seen {
				if v := lg.record(e); v != "" {
					t.Fatal(v)
				}
			}
			var clients []*client
			for id, seqs := range tc.acked {
				clients = append(clients, &client{room: "r", id: id, ackedSeqs: seqs})
			}
			var got Audit
			got.check("r", tc.log, lg, clients)
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("audit = %+v, want %+v", got, tc.want)
			}
		})
	}
}
