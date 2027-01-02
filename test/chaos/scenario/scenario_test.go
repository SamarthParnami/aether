package scenario

import (
	"context"
	"fmt"
	"os"
	"slices"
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
// that ever failed it, kept for good) plus seeds 1 and 2; under -short only the first of them.
func seeds(t *testing.T, pinned ...uint64) []uint64 {
	v := os.Getenv("AETHER_CHAOS_SEEDS")
	if v == "" {
		all := slices.Concat(pinned, []uint64{1, 2})
		if testing.Short() {
			return all[:1]
		}
		return all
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
// can never be confirmed and the student hangs re-sending it. Seed 3 also repeats a fresh join's
// Joined after the events that follow it (W31): a client that adopts the copy rewinds below its
// cursor (I5). Only the Joined answering the connection's Join may count (goclient and room.ts).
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

// W16: the node freezes (SIGSTOP) in the middle of a class and wakes up (SIGCONT) believing no
// time has passed. Commits made while it was frozen are confirmed after it wakes; nothing is lost
// or doubled, and every student catches up without a reload.
func TestW16_NodeFreezesMidClassAndWakes(t *testing.T) {
	for _, seed := range seeds(t) {
		t.Run(fmt.Sprint("seed=", seed), func(t *testing.T) {
			c := New(t, Config{Seed: seed, Students: 4})
			c.WarmUp()
			c.CommitAll(3)
			if err := c.Node.Freeze(); err != nil {
				t.Fatal(err)
			}
			c.CommitAll(3)
			time.Sleep(3 * time.Second) // the freeze itself: longer than a commit retry, shorter than a lease
			stuck := 0
			for _, s := range c.Students {
				stuck += s.Outstanding()
			}
			if err := c.Node.Thaw(); err != nil {
				t.Fatal(err)
			}
			if stuck == 0 {
				t.Fatal("no commit was outstanding during the freeze: the freeze was not felt")
			}
			c.Converge()
			rep := c.Verify(check.Options{})
			if rep.Stats.Confirms != 4*7 {
				t.Errorf("confirms = %d, want %d", rep.Stats.Confirms, 4*7)
			}
		})
	}
}

// W17: everyone reconnects at once — every student's connection is cut together, three times,
// while they commit. Each storm is a thundering herd of resumes against one node.
func TestW17_EveryoneReconnectsAtOnce(t *testing.T) {
	for _, seed := range seeds(t) {
		t.Run(fmt.Sprint("seed=", seed), func(t *testing.T) {
			const students = 16
			c := New(t, Config{Seed: seed, Students: students})
			c.WarmUp()
			for range 3 {
				c.CommitAll(2)
				time.Sleep(20 * time.Millisecond)
				c.Storm() // every student cut at once; returns once all of them are back
			}
			c.Converge()
			rep := c.Verify(check.Options{})
			if rep.Stats.Reconnects < 3*students {
				t.Errorf("reconnects = %d, want at least %d (3 storms × %d students)", rep.Stats.Reconnects, 3*students, students)
			}
			if rep.Stats.Resumes < 3*students {
				t.Errorf("resumes = %d, want at least %d: a storm must be ridden out by resuming", rep.Stats.Resumes, 3*students)
			}
		})
	}
}

// W26: broken messages — garbage bytes, a text frame, an empty frame and a Commit with no body —
// from one student. The node must survive them without crashing, the sender must recover, and no
// other student may notice.
func TestW26_BrokenMessagesFromOneStudent(t *testing.T) {
	for _, seed := range seeds(t) {
		t.Run(fmt.Sprint("seed=", seed), func(t *testing.T) {
			c := New(t, Config{Seed: seed, Students: 3})
			c.WarmUp()
			bad := c.Students[0]
			frames := []struct {
				data   []byte
				binary bool
			}{
				{[]byte{0xff, 0xfe, 0x00, 0x13, 0x37}, true},
				{[]byte("not protobuf at all"), false},
				{nil, true},
				{[]byte{0x12, 0x00}, true}, // field 2 (commit), empty: a Commit with no room, no seq, no body
			}
			for _, f := range frames {
				for bad.ClientID() == "" || !bad.Connected() { // a previous frame may have cost it the connection
					time.Sleep(10 * time.Millisecond)
				}
				_ = bad.SendRaw(f.data, f.binary)
				c.CommitAll(1)
				time.Sleep(50 * time.Millisecond)
			}
			c.Converge()
			rep := c.Verify(check.Options{})
			if !c.Node.Ready() {
				t.Fatal("the node stopped serving after broken frames")
			}
			if rep.Stats.Confirms != 3*5 {
				t.Errorf("confirms = %d, want %d", rep.Stats.Confirms, 3*5)
			}
			for i, other := range c.Students[1:] {
				if st := other.Stats(); st.Reconnects != 0 {
					t.Errorf("student %d noticed: %+v", i+1, st)
				}
			}
			if rep.Stats.Gaps != 0 {
				t.Errorf("%d gaps, want none", rep.Stats.Gaps)
			}
		})
	}
}

// W27: an oversized message (2 MiB, over the gateway's frame limit). The gateway must refuse
// it — close the sender's connection — without taking the node down; the sender resumes and
// nothing it sent before or after is lost.
func TestW27_OversizedMessage(t *testing.T) {
	for _, seed := range seeds(t) {
		t.Run(fmt.Sprint("seed=", seed), func(t *testing.T) {
			c := New(t, Config{Seed: seed, Students: 3})
			c.WarmUp()
			big := c.Students[1]
			before := big.Stats().Reconnects
			if err := big.SendOversized(2 << 20); err != nil {
				t.Fatal(err)
			}
			c.CommitAll(2)
			c.Converge()
			if big.Stats().Reconnects == before {
				t.Error("the gateway kept a connection that sent a 2 MiB frame")
			}
			if !c.Node.Ready() {
				t.Fatal("the node stopped serving after an oversized frame")
			}
			rep := c.Verify(check.Options{})
			if rep.Stats.Confirms != 3*3 {
				t.Errorf("confirms = %d, want %d", rep.Stats.Confirms, 3*3)
			}
		})
	}
}

// W19 + W20: one very busy room (16 students, 400 events) with one very slow reader. The slow
// student must not stall the others, and must itself catch up without a reload, whether the
// gateway paces it or disconnects it.
func TestW19W20_SlowClientInABusyRoom(t *testing.T) {
	for _, seed := range seeds(t) {
		t.Run(fmt.Sprint("seed=", seed), func(t *testing.T) {
			const students = 16
			c := New(t, Config{Seed: seed, Students: students, SlowRead: map[int]time.Duration{0: 25 * time.Millisecond}})
			c.WarmUp()
			for range 5 {
				for i := 1; i < students; i++ {
					c.Commit(i, 5)
				}
			}
			const all = students + 5*5*(students-1)
			ctx, cancel := context.WithTimeout(context.Background(), bound)
			defer cancel()
			for i := 1; i < students; i++ {
				if err := c.Students[i].WaitCursor(ctx, all); err != nil {
					t.Fatalf("student %d: %v", i, err)
				}
			}
			if slow := c.Students[0].Cursor(); slow >= all {
				t.Errorf("the slow student is at %d of %d when the others are done: it was not slow", slow, all)
			}
			c.Converge()
			rep := c.Verify(check.Options{})
			if rep.Stats.Confirms != all {
				t.Errorf("confirms = %d, want %d", rep.Stats.Confirms, all)
			}
			if m, err := c.Node.Metrics(); err == nil {
				t.Logf("node: slow disconnects %v, goroutines %v, open fds %v",
					m["aether_ws_slow_disconnects_total"], m["go_goroutines"], m["process_open_fds"])
			}
		})
	}
}
