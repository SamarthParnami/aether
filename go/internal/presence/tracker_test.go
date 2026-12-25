package presence

import (
	"fmt"
	"slices"
	"testing"
	"time"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
)

var t0 = time.Date(2026, 12, 25, 8, 0, 0, 0, time.UTC)

func at(sec int) time.Time { return t0.Add(time.Duration(sec) * time.Second) }

func beatP(pid string, interval uint32) *aetherv1.Presence {
	return &aetherv1.Presence{ParticipantId: pid, IntervalSeconds: interval}
}

// conn is the connection a test participant beats from: one each, unless a test says otherwise.
func conn(pid string) string { return "conn-" + pid }

// observe records p as sent from its participant's own connection.
func observe(tr *Tracker, p *aetherv1.Presence, now time.Time) {
	tr.Observe(conn(p.GetParticipantId()), p, now)
}

// pids is the participants in gone, after checking that each came back with its own connection.
func pids(t *testing.T, gone []Gone) []string {
	t.Helper()
	var out []string
	for _, g := range gone {
		if g.ClientID != conn(g.ParticipantID) {
			t.Fatalf("gone %+v: client id is not %s's connection", g, g.ParticipantID)
		}
		out = append(out, g.ParticipantID)
	}
	return out
}

func TestExpiryFormula(t *testing.T) {
	for interval, want := range map[time.Duration]time.Duration{
		30 * time.Second: 100 * time.Second,
		60 * time.Second: 190 * time.Second,
		20 * time.Second: 70 * time.Second,
	} {
		if got := Expiry(interval); got != want {
			t.Errorf("Expiry(%v) = %v, want %v", interval, got, want)
		}
	}
}

func TestIntervalResolvesAndClamps(t *testing.T) {
	iv := DefaultIntervals()
	for sec, want := range map[uint32]time.Duration{
		0: 30 * time.Second, 20: 20 * time.Second, 60: 60 * time.Second, 120: 120 * time.Second,
		1: 20 * time.Second, 19: 20 * time.Second, 121: 120 * time.Second, ^uint32(0): 120 * time.Second,
	} {
		if got := iv.Interval(sec); got != want {
			t.Errorf("Interval(%d) = %v, want %v", sec, got, want)
		}
	}
}

// The edge: a participant last seen at 0 with the default interval is present at 99 s, gone at 100 s.
func TestTrackerExpiresAtExactlyTheDeadline(t *testing.T) {
	for _, stated := range []uint32{0, 30} {
		tr := NewTracker(DefaultIntervals())
		observe(tr, beatP("alice", stated), at(0))
		if got := tr.Expire(at(99)); got != nil {
			t.Fatalf("stated %d: gone at 99 s: %v", stated, got)
		}
		if got := tr.Expire(at(100)); !slices.Equal(pids(t, got), []string{"alice"}) {
			t.Fatalf("stated %d: Expire(100 s) = %v, want [alice]", stated, got)
		}
		if tr.Len() != 0 {
			t.Fatalf("stated %d: entry kept after expiry", stated)
		}
		if got := tr.Expire(at(1000)); got != nil {
			t.Fatalf("stated %d: expired twice: %v", stated, got)
		}
	}
}

// The boundary to the nanosecond: present 1 ns before 3 × interval + 10 s, gone at it.
func TestTrackerBoundaryToTheNanosecond(t *testing.T) {
	for stated, after := range map[uint32]int{0: 100, 30: 100, 60: 190, 20: 70, 120: 370} {
		tr := NewTracker(DefaultIntervals())
		observe(tr, beatP("alice", stated), at(0))
		if got := tr.Expire(at(after).Add(-time.Nanosecond)); got != nil {
			t.Fatalf("stated %d: gone 1 ns before %d s: %v", stated, after, got)
		}
		if got := tr.Expire(at(after)); !slices.Equal(pids(t, got), []string{"alice"}) {
			t.Fatalf("stated %d: Expire(%d s) = %v, want [alice]", stated, after, got)
		}
	}
}

// A leave drops the entry whatever interval it states (the gateway does not range-check leaves).
func TestTrackerLeaveIgnoresItsInterval(t *testing.T) {
	for _, sec := range []uint32{0, 5, 30, 121, ^uint32(0)} {
		tr := NewTracker(DefaultIntervals())
		observe(tr, beatP("alice", 30), at(0))
		observe(tr, &aetherv1.Presence{ParticipantId: "alice", Leaving: true, IntervalSeconds: sec}, at(1))
		if tr.Len() != 0 {
			t.Fatalf("leave stating %d s kept the entry", sec)
		}
		if got := tr.Expire(at(10_000)); got != nil {
			t.Fatalf("leave stating %d s: later server leave %v", sec, got)
		}
	}
}

func TestTrackerSixtySecondBeater(t *testing.T) {
	tr := NewTracker(DefaultIntervals())
	observe(tr, beatP("alice", 60), at(0))
	for _, s := range []int{99, 100, 189} {
		if got := tr.Expire(at(s)); got != nil {
			t.Fatalf("60 s beater gone at %d s", s)
		}
	}
	if got := tr.Expire(at(190)); !slices.Equal(pids(t, got), []string{"alice"}) {
		t.Fatalf("Expire(190 s) = %v, want [alice]", got)
	}
}

func TestTrackerLatestIntervalWins(t *testing.T) {
	tr := NewTracker(DefaultIntervals())
	observe(tr, beatP("alice", 60), at(0))
	observe(tr, beatP("alice", 30), at(10)) // 10 + 100, not 0 + 190
	if got := tr.Expire(at(109)); got != nil {
		t.Fatalf("gone at 109 s: %v", got)
	}
	if got := tr.Expire(at(110)); !slices.Equal(pids(t, got), []string{"alice"}) {
		t.Fatalf("Expire(110 s) = %v, want [alice]", got)
	}

	observe(tr, beatP("bob", 30), at(200))
	observe(tr, beatP("bob", 60), at(210)) // 210 + 190 = 400, not 300
	if got := tr.Expire(at(399)); got != nil {
		t.Fatalf("bob gone at 399 s: %v", got)
	}
	if got := tr.Expire(at(400)); !slices.Equal(pids(t, got), []string{"bob"}) {
		t.Fatalf("Expire(400 s) = %v, want [bob]", got)
	}
}

func TestTrackerLeavingDrops(t *testing.T) {
	tr := NewTracker(DefaultIntervals())
	observe(tr, beatP("alice", 30), at(0))
	observe(tr, &aetherv1.Presence{ParticipantId: "alice", Leaving: true}, at(5))
	if tr.Len() != 0 {
		t.Fatal("leaving did not drop the entry")
	}
	if got := tr.Expire(at(1000)); got != nil {
		t.Fatalf("explicit leave followed by a server leave: %v", got)
	}
	observe(tr, &aetherv1.Presence{Leaving: true}, at(6)) // names nobody: ignored
	observe(tr, beatP("", 30), at(6))
	if tr.Len() != 0 {
		t.Fatal("a presence naming no participant was tracked")
	}
}

// A steady 30 s beater is never expired, however long the class runs; Next stays at most one
// expiry window ahead.
func TestTrackerSteadyBeaterStays(t *testing.T) {
	tr := NewTracker(DefaultIntervals())
	for s := 0; s <= 6*3600; s += 30 {
		observe(tr, beatP("alice", 30), at(s))
		if got := tr.Expire(at(s)); got != nil {
			t.Fatalf("steady beater gone at %d s", s)
		}
		next, ok := tr.Next()
		if !ok || next.After(at(s+100)) {
			t.Fatalf("Next = %v %v at %d s, want <= %v", next, ok, s, at(s+100))
		}
	}
}

func TestTrackerExpireIsSortedAndPartial(t *testing.T) {
	tr := NewTracker(DefaultIntervals())
	for _, pid := range []string{"dave", "carol", "bob", "alice"} {
		observe(tr, beatP(pid, 30), at(0))
	}
	observe(tr, beatP("erin", 60), at(0))
	if got := tr.Expire(at(100)); !slices.Equal(pids(t, got), []string{"alice", "bob", "carol", "dave"}) {
		t.Fatalf("Expire = %v, want sorted a..d", got)
	}
	if next, ok := tr.Next(); !ok || !next.Equal(at(190)) {
		t.Fatalf("Next after partial expiry = %v %v, want 190 s", next, ok)
	}
}

func TestTrackerBoundsMemory(t *testing.T) {
	tr := NewTracker(DefaultIntervals())
	for i := range MaxTracked + 10 {
		observe(tr, beatP(fmt.Sprintf("p%05d", i), 30), at(0))
	}
	if tr.Len() != MaxTracked {
		t.Fatalf("Len = %d, want the bound %d", tr.Len(), MaxTracked)
	}
	observe(tr, beatP("p00000", 30), at(50)) // a tracked participant still refreshes when full
	if got := pids(t, tr.Expire(at(100))); len(got) != MaxTracked-1 || slices.Contains(got, "p00000") {
		t.Fatalf("Expire(100 s) gave %d ids (refreshed one included: %v), want %d", len(got), slices.Contains(got, "p00000"), MaxTracked-1)
	}
}

// The table is per connection, as clients keep it: one person in two tabs is two entries. The tab
// that falls silent is declared gone under its own client id; the one that keeps beating stays.
func TestTrackerKeysByConnection(t *testing.T) {
	tr := NewTracker(DefaultIntervals())
	tr.Observe("tab-1", beatP("alice", 30), at(0))
	var gone []Gone
	for s := 0; s <= 300; s += 30 {
		tr.Observe("tab-2", beatP("alice", 30), at(s))
		gone = append(gone, tr.Expire(at(s))...)
	}
	if !slices.Equal(gone, []Gone{{ClientID: "tab-1", ParticipantID: "alice"}}) {
		t.Fatalf("gone over 300 s = %v, want tab-1 (alice) once and the beating tab never", gone)
	}
	if tr.Len() != 1 {
		t.Fatalf("Len = %d, want the beating tab alone", tr.Len())
	}

	// An explicit leave from one tab drops that tab, not the person's other one.
	tr.Observe("tab-3", beatP("alice", 30), at(300))
	tr.Observe("tab-3", &aetherv1.Presence{ParticipantId: "alice", Leaving: true}, at(301))
	if tr.Len() != 1 {
		t.Fatalf("Len = %d after tab-3 left, want tab-2 alone", tr.Len())
	}
	if got := tr.Expire(at(400)); !slices.Equal(got, []Gone{{ClientID: "tab-2", ParticipantID: "alice"}}) {
		t.Fatalf("Expire(400 s) = %v, want tab-2 (alice) alone", got)
	}
}

// A connection's latest beat names the participant its leave carries; a beat with no origin is ignored.
func TestTrackerConnectionLatestParticipantWins(t *testing.T) {
	tr := NewTracker(DefaultIntervals())
	tr.Observe("c", beatP("alice", 30), at(0))
	tr.Observe("c", beatP("bob", 30), at(10))
	tr.Observe("", beatP("carol", 30), at(10))
	if tr.Len() != 1 {
		t.Fatalf("Len = %d, want one connection", tr.Len())
	}
	if got := tr.Expire(at(110)); !slices.Equal(got, []Gone{{ClientID: "c", ParticipantID: "bob"}}) {
		t.Fatalf("Expire(110 s) = %v, want c (bob)", got)
	}
}

// A second connection with an EARLIER deadline moves Next earlier: alice at 60 s (190 s), then bob
// at 30 s (100 s). bob is gone at 100 s, alice stays until 190 s.
func TestTrackerEarlierDeadlineMovesNext(t *testing.T) {
	tr := NewTracker(DefaultIntervals())
	observe(tr, beatP("alice", 60), at(0))
	observe(tr, beatP("bob", 30), at(0))
	if next, ok := tr.Next(); !ok || !next.Equal(at(100)) {
		t.Fatalf("Next = %v %v, want 100 s", next, ok)
	}
	if got := tr.Expire(at(100)); !slices.Equal(pids(t, got), []string{"bob"}) {
		t.Fatalf("Expire(100 s) = %v, want [bob]", got)
	}
	if next, ok := tr.Next(); !ok || !next.Equal(at(190)) {
		t.Fatalf("Next after bob = %v %v, want 190 s", next, ok)
	}
}
