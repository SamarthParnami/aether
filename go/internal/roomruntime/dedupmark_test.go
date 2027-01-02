package roomruntime_test

import (
	"context"
	"strconv"
	"testing"

	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/fanout"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

// commitN commits client_seq 1..n for client, failing the test on any error or dedup.
func commitN(ctx context.Context, t *testing.T, rt *roomruntime.Runtime, client string, n int) {
	t.Helper()
	for seq := 1; seq <= n; seq++ {
		if _, applied, err := rt.Commit(ctx, "room", client, uint64(seq), kvBody(client, strconv.Itoa(seq))); err != nil || !applied {
			t.Fatalf("commit %s/%d: applied=%v err=%v", client, seq, applied, err)
		}
	}
}

// assertMarks checks the dedup mark Join reports for each client id.
func assertMarks(ctx context.Context, t *testing.T, rt *roomruntime.Runtime, want map[string]uint64) {
	t.Helper()
	for id, w := range want {
		joined, err := rt.Join(ctx, "room", roomruntime.ForClient(id))
		if err != nil {
			t.Fatalf("Join(ForClient(%q)): %v", id, err)
		}
		if got := joined.GetLastClientSeq(); got != w {
			t.Errorf("Join(ForClient(%q)).last_client_seq = %d, want %d", id, got, w)
		}
	}
}

// Join reports the asking client's OWN dedup high-water mark, and nobody else's: A committed 1..3
// and B 1..5, so A learns 3, B 5, and an id that never committed (or no id at all) learns 0.
func TestJoinReportsTheClientsDedupMark(t *testing.T) {
	ctx := context.Background()
	rt := roomruntime.New(logstore.NewMemory(), fanout.NewMemory())
	commitN(ctx, t, rt, "A", 3)
	commitN(ctx, t, rt, "B", 5)

	assertMarks(ctx, t, rt, map[string]uint64{"A": 3, "B": 5, "stranger": 0, "": 0})

	// Without ForClient the mark is 0 (unknown), exactly as before the field existed.
	joined, err := rt.Join(ctx, "room")
	if err != nil {
		t.Fatal(err)
	}
	if joined.GetLastClientSeq() != 0 || joined.GetCurrentSeq() != 8 {
		t.Fatalf("plain Join: last_client_seq=%d current_seq=%d, want 0 and 8",
			joined.GetLastClientSeq(), joined.GetCurrentSeq())
	}
}

// The mark comes from the log, not from the old owner's memory: after the owner hands the room to
// a survivor on the same log, the survivor rebuilds the dedup marks by replay and reports the same
// values. This is the W28 path — owner dies after the append, the client re-Joins elsewhere.
func TestJoinDedupMarkSurvivesRehome(t *testing.T) {
	ctx := context.Background()
	log := logstore.NewMemory()
	co := coord.NewMemory()
	a := roomruntime.New(log, fanout.NewMemory(), roomruntime.WithNodeID("A"), roomruntime.WithCoordinator(co))
	b := roomruntime.New(log, fanout.NewMemory(), roomruntime.WithNodeID("B"), roomruntime.WithCoordinator(co))

	commitN(ctx, t, a, "A", 3)
	commitN(ctx, t, a, "B", 5)
	if err := a.Release(ctx, "room"); err != nil {
		t.Fatal(err)
	}

	assertMarks(ctx, t, b, map[string]uint64{"A": 3, "B": 5, "stranger": 0})
}

// A Join takes as long in a room that had many one-off calls as in any other: each of them is a client of its
// own, and a Join must not copy them all to look one up.
func BenchmarkJoinAfterManyCalls(b *testing.B) {
	rt := roomruntime.New(logstore.NewMemory(), fanout.NewMemory())
	for n := range 10_000 {
		if _, _, err := rt.Commit(b.Context(), "room", "call-"+strconv.Itoa(n), 1, kvBody("k", "v")); err != nil {
			b.Fatal(err)
		}
	}
	for b.Loop() {
		if j, err := rt.Join(b.Context(), "room", roomruntime.ForClient("call-7")); err != nil || j.GetLastClientSeq() != 1 {
			b.Fatal(j, err)
		}
	}
}
