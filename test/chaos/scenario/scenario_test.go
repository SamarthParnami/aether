package scenario

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/SamarthParnami/aether/test/chaos/check"
	"github.com/SamarthParnami/aether/test/chaos/faultproxy"
	"github.com/SamarthParnami/aether/test/chaos/nodeproc"
)

func TestMain(m *testing.M) {
	code := m.Run()
	nodeproc.RemoveBuilt()
	os.Exit(code)
}

// seeds is the seed list a scenario runs. AETHER_CHAOS_SEEDS selects it: "7" (that seed), "7,19"
// (a list) or "1-200" (a range, the sweep). Unset, a scenario runs its pinned seeds (every seed
// that ever failed it, kept for good) plus seeds 1 and 2.
func seeds(t *testing.T, pinned ...uint64) []uint64 {
	v := os.Getenv("AETHER_CHAOS_SEEDS")
	if v == "" {
		return append(pinned, 1, 2)
	}
	var out []uint64
	for _, f := range strings.Split(v, ",") {
		f = strings.TrimSpace(f)
		lo, hi, isRange := strings.Cut(f, "-")
		a, err := strconv.ParseUint(lo, 10, 64)
		b := a
		if err == nil && isRange {
			b, err = strconv.ParseUint(hi, 10, 64)
		}
		if err != nil || b < a {
			t.Fatalf("AETHER_CHAOS_SEEDS=%q: %q is not a seed or a range", v, f)
		}
		for s := a; s <= b; s++ {
			out = append(out, s)
		}
	}
	return out
}

// W06–W09: dropped, repeated, delayed and reordered WebSocket frames, in both directions at once,
// while every student commits. After healing, no confirmed commit is lost, none is applied twice,
// everyone holds the same order and state, and nobody reloaded.
//
// Pinned: seed 3 — a student whose cursor is still 0 gets a gap, re-joins fresh and adopts a
// snapshot that already holds its first commit; without Joined.last_client_seq (#86) that commit
// can never be confirmed and the student hangs re-sending it.
func TestW06W07W08W09_FrameFaultsDuringAClass(t *testing.T) {
	for _, seed := range seeds(t, 3) {
		t.Run(fmt.Sprint("seed=", seed), func(t *testing.T) {
			c := New(t, Config{Seed: seed, Students: 4})
			// A lost frame takes its connection with it (DropCuts), as on a real network; see
			// the PR notes for what happens when it does not (no join timeout; an undetectable
			// lost last event).
			ff := faultproxy.FrameFaults{
				Drop: 0.04, DropCuts: true, Duplicate: 0.1, Delay: 0.2, MinDelay: time.Millisecond, MaxDelay: 40 * time.Millisecond,
				Reorder: 0.1, ReorderWindow: 20 * time.Millisecond,
			}
			c.Proxy.SetFaults(faultproxy.ClientToServer, ff)
			c.Proxy.SetFaults(faultproxy.ServerToClient, ff)
			for range 5 {
				c.CommitAll(4)
				time.Sleep(30 * time.Millisecond)
			}
			c.Settle() // every commit lands and everyone catches up with the faults still on
			c.Converge()
			rep := c.Verify(check.Options{})

			// Teeth: every fault kind fired, and clients had to recover from them.
			ps := c.Proxy.Stats()
			for d, st := range ps.Dir {
				if st.Dropped == 0 || st.Duplicated == 0 || st.Delayed == 0 || st.Reordered == 0 {
					t.Errorf("direction %v: not every fault fired: %+v", faultproxy.Direction(d), st)
				}
			}
			if rep.Stats.Confirms != 4*5*4 {
				t.Errorf("confirms = %d, want %d", rep.Stats.Confirms, 4*5*4)
			}
			if rep.Stats.Replays == 0 && rep.Stats.Resumes == 0 {
				t.Errorf("no client replayed or resumed anything: the faults were not felt (%+v)", rep.Stats)
			}
		})
	}
}
