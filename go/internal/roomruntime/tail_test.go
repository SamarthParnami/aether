package roomruntime_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/fanout"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

// countingLog wraps a LogStore and counts Read calls, to observe Tail's log-read load.
type countingLog struct {
	logstore.LogStore
	reads atomic.Int64
}

func (c *countingLog) Read(ctx context.Context, roomID string, fromSeq uint64) ([]*aetherv1.Event, error) {
	c.reads.Add(1)
	return c.LogStore.Read(ctx, roomID, fromSeq)
}

// recvSeq receives one tailed room_seq, failing the test if none arrives promptly.
func recvSeq(t *testing.T, ch <-chan uint64) uint64 {
	t.Helper()
	select {
	case s := <-ch:
		return s
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for a tailed event")
		return 0
	}
}

// Tail first replays the log (catch-up), then delivers live commits — all in room_seq order.
func TestTailCatchUpThenLive(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rt := roomruntime.New(logstore.NewMemory(), fanout.NewMemory())

	rt.Commit(ctx, "room", "A", 1, kvBody("k", "1"))
	rt.Commit(ctx, "room", "A", 2, kvBody("k", "2"))

	got := make(chan uint64, 16)
	go func() {
		_ = rt.Tail(ctx, "room", 0, func(ev *aetherv1.Event) error {
			got <- ev.GetRoomSeq()
			return nil
		})
	}()

	if s := recvSeq(t, got); s != 1 {
		t.Fatalf("catch-up[0] = %d, want 1", s)
	}
	if s := recvSeq(t, got); s != 2 {
		t.Fatalf("catch-up[1] = %d, want 2", s)
	}

	rt.Commit(ctx, "room", "A", 3, kvBody("k", "3"))
	rt.Commit(ctx, "room", "A", 4, kvBody("k", "4"))
	if s := recvSeq(t, got); s != 3 {
		t.Fatalf("live[0] = %d, want 3", s)
	}
	if s := recvSeq(t, got); s != 4 {
		t.Fatalf("live[1] = %d, want 4", s)
	}
}

// Tail(fromSeq) delivers only events after the cursor — the resume path.
func TestTailResumesFromCursor(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rt := roomruntime.New(logstore.NewMemory(), fanout.NewMemory())
	for i := uint64(1); i <= 3; i++ {
		rt.Commit(ctx, "room", "A", i, kvBody("k", "v"))
	}

	got := make(chan uint64, 16)
	go func() {
		_ = rt.Tail(ctx, "room", 2, func(ev *aetherv1.Event) error {
			got <- ev.GetRoomSeq()
			return nil
		})
	}()

	if s := recvSeq(t, got); s != 3 { // only room_seq 3 is > fromSeq 2
		t.Fatalf("resume delivered %d, want 3", s)
	}
	select {
	case s := <-got:
		t.Fatalf("delivered %d at/before the resume cursor", s)
	case <-time.After(100 * time.Millisecond):
	}
}

// A non-owner refuses to tail (ErrNotOwner) so the gateway re-resolves the real owner.
func TestTailRefusedByNonOwner(t *testing.T) {
	ctx := context.Background()
	a, b, _ := twoNodes()

	if _, applied, err := a.Commit(ctx, "room", "A", 1, kvBody("k", "v")); err != nil || !applied {
		t.Fatalf("A commit: applied=%v err=%v", applied, err)
	}
	err := b.Tail(ctx, "room", 0, func(*aetherv1.Event) error { return nil })
	if !errors.Is(err, roomruntime.ErrNotOwner) {
		t.Fatalf("non-owner Tail err = %v, want ErrNotOwner", err)
	}
}

// Cancelling the context stops the tail with context.Canceled.
func TestTailStopsOnContextCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	rt := roomruntime.New(logstore.NewMemory(), fanout.NewMemory())
	rt.Commit(ctx, "room", "A", 1, kvBody("k", "v"))

	got := make(chan uint64, 4)
	done := make(chan error, 1)
	go func() {
		done <- rt.Tail(ctx, "room", 0, func(ev *aetherv1.Event) error {
			got <- ev.GetRoomSeq()
			return nil
		})
	}()

	recvSeq(t, got) // wait until the catch-up is delivered and Tail is parked on its wakeup
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Tail returned %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Tail did not return after ctx cancel")
	}
}

// A reader doesn't freeze when the room re-homes: even though the new owner's commits fire ITS
// fan-out (never this node's), the poll re-reads the shared log and delivers them within an
// interval — the correctness floor beneath the wake buses. (Short poll interval keeps the test fast.)
func TestTailPollSurvivesReHome(t *testing.T) {
	// Fake time (testing/synctest): the poll ticker and recvSeq's timeout run on the bubble's clock,
	// so the poll fires before the timeout however loaded the machine is.
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		log := logstore.NewMemory()
		co := coord.NewMemory()
		clk := &fakeClock{t: time.Unix(1000, 0)}
		mk := func(id string) *roomruntime.Runtime {
			return roomruntime.New(log, fanout.NewMemory(),
				roomruntime.WithNodeID(id),
				roomruntime.WithCoordinator(co),
				roomruntime.WithClock(clk.now),
				roomruntime.WithLeaseTTL(testTTL),
				roomruntime.WithTailPollInterval(20*time.Millisecond),
			)
		}
		a, b := mk("A"), mk("B")

		if _, applied, err := a.Commit(ctx, "room", "A", 1, kvBody("k", "1")); err != nil || !applied {
			t.Fatalf("A commit: applied=%v err=%v", applied, err)
		}

		got := make(chan uint64, 16)
		go func() {
			_ = a.Tail(ctx, "room", 0, func(ev *aetherv1.Event) error {
				got <- ev.GetRoomSeq()
				return nil
			})
		}()
		if s := recvSeq(t, got); s != 1 {
			t.Fatalf("catch-up = %d, want 1", s)
		}

		// A's lease lapses; B takes over and commits — firing B's fan-out, which A's Tail never sees.
		clk.advance(testTTL + time.Second)
		if _, applied, err := b.Commit(ctx, "room", "B", 1, kvBody("k", "2")); err != nil || !applied {
			t.Fatalf("B takeover commit: applied=%v err=%v", applied, err)
		}

		// The poll re-reads the shared log and delivers B's write — the reader does not freeze.
		if s := recvSeq(t, got); s != 2 {
			t.Fatalf("after re-home the poll delivered %d, want 2 (the new owner's write)", s)
		}
	})
}

// A non-positive poll interval is ignored (the floor can't be disabled, and would otherwise panic
// time.NewTicker) — the stream still works via the wake/catch-up path.
func TestTailPollIntervalNonPositiveIsSafe(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rt := roomruntime.New(logstore.NewMemory(), fanout.NewMemory(),
		roomruntime.WithTailPollInterval(0)) // would panic NewTicker if not clamped
	rt.Commit(ctx, "room", "A", 1, kvBody("k", "v"))

	got := make(chan uint64, 4)
	go func() {
		_ = rt.Tail(ctx, "room", 0, func(ev *aetherv1.Event) error {
			got <- ev.GetRoomSeq()
			return nil
		})
	}()
	if s := recvSeq(t, got); s != 1 {
		t.Fatalf("delivered %d, want 1", s)
	}
}

// A healthy (wake-fed) stream does NO poll-driven reads: each wake resets the poll deadline, so a
// stream getting commits faster than tailPoll re-reads only on wakes, never on the backstop timer.
// Pins the ticker.Reset optimization — without it, the poll would add ~window/tailPoll empty reads.
func TestTailHealthyStreamSkipsPollReads(t *testing.T) {
	// Fake time (testing/synctest): "commit every 15ms against a 50ms poll" only means something if
	// the scheduler cannot stretch 15ms past 50ms. On the wall clock a loaded machine did exactly that
	// and the poll fired (27 reads > 25). In the bubble time moves only when every goroutine blocks.
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		cl := &countingLog{LogStore: logstore.NewMemory()}
		rt := roomruntime.New(cl, fanout.NewMemory(),
			roomruntime.WithTailPollInterval(50*time.Millisecond))

		rt.Commit(ctx, "room", "A", 1, kvBody("k", "v")) // 1 read (ensureRoom); the room is now cached

		got := make(chan uint64, 64)
		go func() {
			_ = rt.Tail(ctx, "room", 0, func(ev *aetherv1.Event) error {
				got <- ev.GetRoomSeq()
				return nil
			})
		}()
		recvSeq(t, got) // 1 read (Tail's initial catch-up of seq 1)

		// Commit faster than tailPoll (15ms < 50ms) across several poll periods. Each wake resets the
		// ticker, so the backstop never fires; serialising on delivery keeps it one read per wake.
		const n = 20
		for i := uint64(2); i <= n+1; i++ {
			time.Sleep(15 * time.Millisecond)
			rt.Commit(ctx, "room", "A", i, kvBody("k", "v"))
			recvSeq(t, got)
		}

		// Expected reads: 1 (first commit's ensureRoom) + 1 (Tail initial) + one per wake (= n) ≈ n+2.
		// Without the reset, ~window/tailPoll (≈6) extra empty poll reads would push it well past n+5.
		if reads, limit := cl.reads.Load(), int64(n+5); reads > limit {
			t.Fatalf("Tail did %d log reads over %d wakes; want <= %d — the poll is firing on a wake-fed stream", reads, n, limit)
		}
	})
}

// A send error ends the tail and is returned to the caller (the RPC handler ends the stream).
func TestTailStopsOnSendError(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rt := roomruntime.New(logstore.NewMemory(), fanout.NewMemory())
	rt.Commit(ctx, "room", "A", 1, kvBody("k", "v"))

	boom := errors.New("send failed")
	err := rt.Tail(ctx, "room", 0, func(*aetherv1.Event) error { return boom })
	if !errors.Is(err, boom) {
		t.Fatalf("Tail returned %v, want the send error", err)
	}
}
