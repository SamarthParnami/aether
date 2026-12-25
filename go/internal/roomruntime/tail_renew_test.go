package roomruntime_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/coord/coordtest"
	"github.com/SamarthParnami/aether/go/internal/fanout"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

// tickWindow is how long the tests below give a buggy Tail tick to misbehave. With a 20ms poll it
// spans ~25 ticks. The tests run in a synctest bubble, so these are fake milliseconds: the window
// holds its ticks on any machine, and a correct runtime passes because nothing it does depends on it.
const tickWindow = 500 * time.Millisecond

// Regression (review of #53): Tail's poll tick renewed by calling acquire, and acquire CLAIMS — so
// a reader re-took a room its own node had just released, within one poll, and the survivor that
// Release promised the room to found it owned again.
func TestTailTickDoesNotRetakeAReleasedRoom(t *testing.T) {
	// Fake time (testing/synctest): the poll ticker, the sleeps and the runtime's default clock all
	// run on the bubble's clock, which moves only when every goroutine is blocked. The window then
	// spans its ~25 ticks however loaded the machine is.
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		co := coord.NewMemory()
		rt := roomruntime.New(logstore.NewMemory(), fanout.NewMemory(),
			roomruntime.WithNodeID("A"), roomruntime.WithAddr("a:1"), roomruntime.WithCoordinator(co),
			roomruntime.WithTailPollInterval(20*time.Millisecond))
		if _, applied, err := rt.Commit(ctx, "room", "x", 1, kvBody("k", "v")); err != nil || !applied {
			t.Fatalf("commit: applied=%v err=%v", applied, err)
		}
		_ = startReader(ctx, t, rt, "room")

		if err := rt.Release(ctx, "room"); err != nil {
			t.Fatal(err)
		}
		for deadline := time.Now().Add(tickWindow); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
			if l, ok, err := co.Current(ctx, "room", time.Now()); err != nil {
				t.Fatal(err)
			} else if ok {
				t.Fatalf("released room re-taken by this node's own reader: owner=%s token=%d", l.Owner, l.Token)
			}
		}
	})
}

// Regression (review of #53): a node whose lease LAPSED re-took the room on its reader's next tick,
// so the node that legitimately re-homed it got ErrNotOwner. TestTailPollSurvivesReHome only passed
// because the re-homing commit landed within microseconds of the lapse; here it waits out many
// ticks first, which is what a loaded box or a GC pause does.
func TestTailTickDoesNotRetakeALapsedLease(t *testing.T) {
	// Fake time (testing/synctest): the poll ticker and the sleep run on the bubble's clock, so the
	// reader really ticks ~25 times while the lease is free, however loaded the machine is.
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		log := logstore.NewMemory()
		co := coord.NewMemory()
		clk := &fakeClock{t: time.Unix(1000, 0)}
		mk := func(id string) *roomruntime.Runtime {
			return roomruntime.New(log, fanout.NewMemory(),
				roomruntime.WithNodeID(id), roomruntime.WithAddr(id+":1"), roomruntime.WithCoordinator(co),
				roomruntime.WithClock(clk.now), roomruntime.WithLeaseTTL(testTTL),
				roomruntime.WithTailPollInterval(20*time.Millisecond))
		}
		a, b := mk("A"), mk("B")
		if _, applied, err := a.Commit(ctx, "room", "A", 1, kvBody("k", "1")); err != nil || !applied {
			t.Fatalf("A commit: applied=%v err=%v", applied, err)
		}
		got := make(chan uint64, 16)
		go func() {
			_ = a.Tail(ctx, "room", 0, func(ev *aetherv1.Event) error { got <- ev.GetRoomSeq(); return nil })
		}()
		if s := recvSeq(t, got); s != 1 {
			t.Fatalf("catch-up delivered %d, want 1", s)
		}

		clk.advance(testTTL + time.Second) // A's lease lapses
		time.Sleep(tickWindow)             // ...and A's reader ticks many times while it is free

		if l, ok, err := co.Current(ctx, "room", clk.now()); err != nil {
			t.Fatal(err)
		} else if ok {
			t.Fatalf("lapsed room re-taken by a reader: owner=%s token=%d", l.Owner, l.Token)
		}
		if _, applied, err := b.Commit(ctx, "room", "B", 1, kvBody("k", "2")); err != nil || !applied {
			t.Fatalf("B re-home commit: applied=%v err=%v", applied, err)
		}
		if s := recvSeq(t, got); s != 2 {
			t.Fatalf("A's reader delivered %d after the re-home, want 2", s)
		}
	})
}

// Regression (review of #53): a caller that gave up (ctx cancelled / its deadline passed) was
// reported as ErrCoordUnavailable, i.e. as a coordinator outage — so it went out on the wire as
// UNAVAILABLE, inviting a retry of a call whose deadline had already passed, and was logged as a
// store brownout. The store failing under a LIVE caller context must still be unavailability.
func TestCallerGivingUpIsNotCoordUnavailable(t *testing.T) {
	co := coordtest.New(coord.NewMemory())
	rt := roomruntime.New(logstore.NewMemory(), fanout.NewMemory(),
		roomruntime.WithNodeID("A"), roomruntime.WithAddr("a:1"), roomruntime.WithCoordinator(co))

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	_, _, err := rt.Commit(cancelled, "room", "x", 1, kvBody("k", "v"))
	if !errors.Is(err, context.Canceled) || errors.Is(err, roomruntime.ErrCoordUnavailable) {
		t.Fatalf("cancelled caller: err=%v; want context.Canceled and NOT ErrCoordUnavailable", err)
	}

	// An adapter's own per-call timeout, under a caller context that is still live, IS the store
	// not answering — it must stay ErrCoordUnavailable even though its chain holds DeadlineExceeded.
	co.FailClaim(fmt.Errorf("dynamo call timed out: %w", context.DeadlineExceeded))
	_, _, err = rt.Commit(context.Background(), "room", "x", 1, kvBody("k", "v"))
	if !errors.Is(err, roomruntime.ErrCoordUnavailable) {
		t.Fatalf("store timeout under a live caller: err=%v; want ErrCoordUnavailable", err)
	}
}

// plainErrCoord is a coordinator whose Claim ignores ctx and fails with a store error that carries
// no context error in its chain — what a real SDK can return when a throttle races the caller's
// cancel. (Memory and coordtest.Faulty check ctx first, so they cannot reach this case.)
type plainErrCoord struct{ coord.Coordinator }

func (plainErrCoord) Claim(context.Context, string, string, string, time.Time, time.Duration) (coord.Lease, bool, error) {
	return coord.Lease{}, false, errors.New("dynamodb: throttled")
}

// Regression (re-review of #53, Should-2): a cancelled caller plus a plain store error must still
// carry the caller's context error, so ownerrpc maps it to CANCELED rather than INTERNAL.
func TestCallerGivingUpKeepsItsCtxErrorOverAPlainStoreError(t *testing.T) {
	rt := roomruntime.New(logstore.NewMemory(), fanout.NewMemory(),
		roomruntime.WithNodeID("A"), roomruntime.WithAddr("a:1"),
		roomruntime.WithCoordinator(plainErrCoord{coord.NewMemory()}))

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	_, _, err := rt.Commit(cancelled, "room", "x", 1, kvBody("k", "v"))
	if !errors.Is(err, context.Canceled) || errors.Is(err, roomruntime.ErrCoordUnavailable) {
		t.Fatalf("cancelled caller + plain store error: err=%v; want context.Canceled, not ErrCoordUnavailable", err)
	}

	// The same store error under a live caller is a coordinator outage.
	_, _, err = rt.Commit(context.Background(), "room", "x", 1, kvBody("k", "v"))
	if !errors.Is(err, roomruntime.ErrCoordUnavailable) {
		t.Fatalf("plain store error under a live caller: err=%v; want ErrCoordUnavailable", err)
	}
}
