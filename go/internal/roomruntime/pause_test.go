package roomruntime_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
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

// scriptLog has each call answered by a function, if one is set; do makes the real call. It counts them, and
// notes from where the room was read.
type scriptLog struct {
	*logstore.Memory
	onAppend, onFence func(do func() error) error
	onRead            func() error
	appends, fences   atomic.Int64
	reads             []uint64
}

func (l *scriptLog) Append(ctx context.Context, room string, seq, epoch uint64, ev *aetherv1.Event) error {
	l.appends.Add(1)
	do := func() error { return l.Memory.Append(ctx, room, seq, epoch, ev) }
	if l.onAppend != nil {
		return l.onAppend(do)
	}
	return do()
}

func (l *scriptLog) Fence(ctx context.Context, room string, epoch uint64) error {
	l.fences.Add(1)
	do := func() error { return l.Memory.Fence(ctx, room, epoch) }
	if l.onFence != nil {
		return l.onFence(do)
	}
	return do()
}

func (l *scriptLog) Read(ctx context.Context, room string, from uint64) ([]*aetherv1.Event, error) {
	l.reads = append(l.reads, from)
	if l.onRead != nil {
		if err := l.onRead(); err != nil {
			return nil, err
		}
	}
	return l.Memory.Read(ctx, room, from)
}

var (
	errSilent = fmt.Errorf("no answer: %w", logstore.ErrUnavailable)
	silent    = func(func() error) error { return errSilent }              // the call never arrives
	landed    = func(do func() error) error { _ = do(); return errSilent } // it does, and the answer is lost
)

// pauseRig is one node with a class of three events, on the bubble's clock. It has read the log already. Its
// requests do not wait for the end of a pause (WithManualRenewal), so that the tests see each of them; those that
// do are tested with patientRig.
func pauseRig(t *testing.T, opts ...roomruntime.Option) (*roomruntime.Runtime, *scriptLog) {
	t.Helper()
	log := &scriptLog{Memory: logstore.NewMemory()}
	rt := roomruntime.New(log, fanout.NewMemory(), append([]roomruntime.Option{
		roomruntime.WithManualRenewal(), roomruntime.WithLeaseTTL(time.Hour),
	}, opts...)...)
	for seq := range uint64(3) {
		mustCommit(t, rt, "room", "teacher", seq+1)
	}
	log.reads = nil
	log.appends.Store(0)
	log.fences.Store(0)
	return rt, log
}

func wantReads(t *testing.T, log *scriptLog, want ...uint64) {
	t.Helper()
	if fmt.Sprint(log.reads) != fmt.Sprint(want) {
		t.Fatalf("the log was read from %v, want %v", log.reads, want)
	}
	log.reads = nil
}

// TestAWriteThatWasNotAnswered: nobody knows whether the event landed. The room's copy stays, and the next
// request reads what comes after it: that event, or nothing.
func TestAWriteThatWasNotAnswered(t *testing.T) {
	for _, tc := range []struct {
		name   string
		answer func(func() error) error
		isIn   bool
	}{{"it never arrived", silent, false}, {"it landed", landed, true}} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				rt, log := pauseRig(t)
				log.onAppend = tc.answer
				if err := commitErr(bg, rt, "room", "student", 1); !errors.Is(err, logstore.ErrUnavailable) {
					t.Fatalf("the write = %v, want ErrUnavailable", err)
				}
				log.onAppend = nil

				// Whoever joins is given what the log has, no more and no less.
				j, err := rt.Join(bg, "room", roomruntime.ForClient("student"))
				want, mark := uint64(3), uint64(0)
				if tc.isIn {
					want, mark = 4, 1
				}
				if err != nil || j.GetCurrentSeq() != want || j.GetLastClientSeq() != mark {
					t.Fatalf("a join = %v, %v; want room_seq %d and the student's mark %d", j, err, want, mark)
				}
				wantReads(t, log, 3)

				// The student sends it again, as a client does: it is in the log once.
				ev, applied, err := rt.Commit(bg, "room", "student", 1, kvBody("k", "1"))
				if err != nil || applied == tc.isIn || (applied && ev.GetRoomSeq() != 4) {
					t.Fatalf("sent again = %v, %v, %v", ev, applied, err)
				}
				mustCommit(t, rt, "room", "student", 2)
				wantReads(t, log) // the copy is sure of itself again
				if evs, _ := log.Memory.Read(bg, "room", 3); len(evs) != 2 {
					t.Fatalf("the log has %d events after the third, want the student's two", len(evs))
				}
				if c := rt.StoreCounters(); c.CaughtUp != 1 || c.Rebuilds != 1 {
					t.Fatalf("counted %+v, want one catch-up, and the one rebuild at the start", c)
				}
			})
		})
	}
}

// TestAWriteThatLandsLate: the room has looked, and the event was not there; then it lands after all. The next
// write finds its place taken, and the log decides.
func TestAWriteThatLandsLate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rt, log := pauseRig(t)
		var late func() error
		log.onAppend = func(do func() error) error { late = do; return errSilent }
		_ = commitErr(bg, rt, "room", "student", 1)
		log.onAppend = nil
		if j, err := rt.Join(bg, "room"); err != nil || j.GetCurrentSeq() != 3 {
			t.Fatalf("a join = %v, %v", j, err)
		}
		if err := late(); err != nil {
			t.Fatal(err)
		}
		if err := commitErr(bg, rt, "room", "teacher", 4); !errors.Is(err, logstore.ErrConflict) {
			t.Fatalf("the next write = %v, want ErrConflict", err)
		}
		mustCommit(t, rt, "room", "teacher", 4)
		if _, applied, err := rt.Commit(bg, "room", "student", 1, kvBody("k", "1")); applied || err != nil {
			t.Fatalf("the student's write sent again = %v, %v, want a duplicate", applied, err)
		}
		if head, _ := log.Head(bg, "room"); head != 5 {
			t.Fatalf("the log has %d events, want 5", head)
		}
	})
}

// TestAnExpiredRoomAfterAWriteThatWasNotAnswered: when the room looks, its log is gone. The copy goes too, and the
// room has started over for whoever had it open.
func TestAnExpiredRoomAfterAWriteThatWasNotAnswered(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rt, log := pauseRig(t)
		ended, done, err := rt.OpenStream(bg, "room")
		if err != nil {
			t.Fatal(err)
		}
		defer done()
		log.onAppend = silent
		_ = commitErr(bg, rt, "room", "student", 1)
		log.onAppend = nil
		log.Memory = logstore.NewMemory()
		j, err := rt.Join(bg, "room")
		if err != nil || j.GetCurrentSeq() != 0 || len(j.GetSnapshot().GetState().GetEntries()) != 0 {
			t.Fatalf("a join = %v, %v; want the empty room", j, err)
		}
		if _, ok, _ := rt.Reaches(bg, "room", 0); ok || rt.StartedOverRooms() != 1 {
			t.Fatal("the node does not know that the room started over")
		}
		select {
		case <-ended:
		default:
			t.Fatal("a reader of the old log was not told")
		}
	})
}

// TestAnEventThatIsRefusedLeavesTheCopyAlone: the log says that it will never take the event. Nothing was written,
// so there is nothing to look up.
func TestAnEventThatIsRefusedLeavesTheCopyAlone(t *testing.T) {
	rt, log := pauseRig(t)
	log.onAppend = func(func() error) error { return logstore.ErrTooLarge }
	for range 3 {
		if err := commitErr(bg, rt, "room", "student", 1); !errors.Is(err, logstore.ErrTooLarge) {
			t.Fatalf("the write = %v, want ErrTooLarge each time", err)
		}
	}
	log.onAppend = nil
	mustCommit(t, rt, "room", "teacher", 4)
	wantReads(t, log)
	if j, err := rt.Join(bg, "room", roomruntime.ForClient("student")); err != nil || j.GetCurrentSeq() != 4 || j.GetLastClientSeq() != 0 {
		t.Fatalf("a join = %v, %v; want 4 events, and none of the student's", j, err)
	}
}

// TestARemovalThatWasNotAnswered: it may be in the log, so from now on nobody passes as admitted from memory. Any
// other write leaves the cursors alone, also while the log is down.
func TestARemovalThatWasNotAnswered(t *testing.T) {
	move := func(rt *roomruntime.Runtime, who string) error {
		return rt.Broadcast(bg, "room", "c-"+who, cursor(1), roomruntime.FromParticipant(who))
	}
	synctest.Test(t, func(t *testing.T) {
		rt, log := pauseRig(t)
		log.onAppend, log.onRead = landed, func() error { return errSilent }
		_ = commitErr(bg, rt, "room", "student", 1)
		if err := move(rt, "ben"); err != nil {
			t.Fatalf("a cursor while the log is down = %v, want it to go through", err)
		}
		log.onRead = nil
		if _, _, err := rt.Commit(bg, "room", "teacher", 4, removes("ben")); !errors.Is(err, logstore.ErrUnavailable) {
			t.Fatalf("the removal = %v, want ErrUnavailable", err)
		}
		for _, when := range []string{"the first, which has the log read", "the second, from memory"} {
			if err := move(rt, "ben"); !errors.Is(err, roomruntime.ErrRemoved) {
				t.Fatalf("a cursor of the removed participant, %s = %v, want ErrRemoved: the removal landed", when, err)
			}
		}
		if err := move(rt, "ada"); err != nil {
			t.Fatalf("a cursor of somebody else = %v", err)
		}
		if _, _, err := rt.Commit(bg, "room", "c-ben", 1, kvBody("k", "v"), roomruntime.FromParticipant("ben")); !errors.Is(err, roomruntime.ErrRemoved) {
			t.Fatalf("a write of the removed participant = %v, want ErrRemoved", err)
		}
	})
}

// TestThePauseOfAStoreThatDoesNotAnswer: how it begins, how long it gets, and how it ends. TTL is 24 s here, so
// the pauses are 0.5, 1, 2 and 4 s.
func TestThePauseOfAStoreThatDoesNotAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rt, log := pauseRig(t, roomruntime.WithLeaseTTL(24*time.Second))
		log.onAppend = silent
		write := func() error { return commitErr(bg, rt, "room", "student", 1) }
		tries := func(want int64, when string) {
			t.Helper()
			before := log.appends.Load()
			if err := write(); !errors.Is(err, logstore.ErrUnavailable) || errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("%s: the write = %v, want ErrUnavailable", when, err)
			}
			if got := log.appends.Load() - before; got != want {
				t.Fatalf("%s: %d calls to the log, want %d", when, got, want)
			}
		}
		tries(1, "the first")
		tries(1, "the second, at once")
		tries(1, "the third: two failures are no reason to wait")
		for i, pause := range []time.Duration{time.Second / 2, time.Second, 2 * time.Second, 4 * time.Second, 4 * time.Second, 4 * time.Second} {
			tries(0, fmt.Sprintf("in pause %d", i+1))
			time.Sleep(pause - time.Millisecond)
			_ = rt.RenewOwned(bg)
			tries(0, fmt.Sprintf("at the end of pause %d", i+1))
			time.Sleep(time.Millisecond)
			tries(1, fmt.Sprintf("after pause %d", i+1))
		}
		if c := rt.StoreCounters(); c.LogWritePauses != 7 || c.Spared != 12 || c.ClaimPauses+c.LogReadPauses != 0 {
			t.Fatalf("counted %+v, want 7 pauses of writes and 12 calls spared", c)
		}
		// It answers again: one write goes through, and it is all as before, with two failures free.
		time.Sleep(4 * time.Second)
		log.onAppend = nil
		mustCommit(t, rt, "room", "student", 1)
		log.onAppend = silent
		_ = commitErr(bg, rt, "room", "student", 2)
		_ = commitErr(bg, rt, "room", "student", 2)
		log.onAppend = nil
		mustCommit(t, rt, "room", "student", 2)
	})
}

// TestAPauseIsForOneRoomAndOneKindOfCall: while a room's log takes no writes, its cursors move, people join it
// from memory, and another room is written to.
func TestAPauseIsForOneRoomAndOneKindOfCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rt, log := pauseRig(t)
		mustCommit(t, rt, "other", "teacher", 1)
		log.onAppend = silent
		for range 3 {
			_ = commitErr(bg, rt, "room", "student", 1)
		}
		log.onAppend = nil
		if err := commitErr(bg, rt, "room", "student", 1); !errors.Is(err, logstore.ErrUnavailable) {
			t.Fatalf("a write in the pause = %v, want ErrUnavailable", err)
		}
		if _, applied, err := rt.Commit(bg, "room", "teacher", 3, kvBody("k", "3")); applied || err != nil {
			t.Fatalf("a duplicate in the pause = %v, %v; want it known from memory", applied, err)
		}
		if j, err := rt.Join(bg, "room"); err != nil || j.GetCurrentSeq() != 3 {
			t.Fatalf("a join in the pause = %v, %v", j, err)
		}
		if err := rt.Broadcast(bg, "room", "c", cursor(1)); err != nil {
			t.Fatalf("a cursor in the pause = %v", err)
		}
		mustCommit(t, rt, "other", "teacher", 2)
	})
}

// TestReadsThatFailArePausedToo: a node that took a room over cannot read its log.
func TestReadsThatFailArePausedToo(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, log := pauseRig(t)
		rt := roomruntime.New(log, fanout.NewMemory(), roomruntime.WithManualRenewal(), roomruntime.WithLeaseTTL(time.Hour))
		log.onRead = func() error { return errSilent }
		for range 10 {
			if _, err := rt.Join(bg, "room"); !errors.Is(err, logstore.ErrUnavailable) {
				t.Fatalf("a join = %v, want ErrUnavailable", err)
			}
		}
		wantReads(t, log, 0, 0, 0)
		log.onRead = nil
		time.Sleep(time.Hour / 48)
		if j, err := rt.Join(bg, "room"); err != nil || j.GetCurrentSeq() != 3 {
			t.Fatalf("a join after the pause = %v, %v", j, err)
		}
	})
}

// TestAFenceThatFailsIsPausedToo: nothing is served in a new term before its fence, so every request tries it.
func TestAFenceThatFailsIsPausedToo(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, log := pauseRig(t)
		rt := roomruntime.New(log, fanout.NewMemory(), roomruntime.WithManualRenewal(), roomruntime.WithLeaseTTL(time.Hour))
		log.onFence = silent
		for range 10 {
			if err := rt.Broadcast(bg, "room", "c", cursor(1)); !errors.Is(err, logstore.ErrUnavailable) {
				t.Fatalf("a cursor = %v, want ErrUnavailable", err)
			}
		}
		if log.fences.Load() != 3 {
			t.Fatalf("ten cursors made %d Fences, want 3 and then a pause", log.fences.Load())
		}
		log.onFence = nil
		time.Sleep(time.Hour / 48)
		if err := rt.Broadcast(bg, "room", "c", cursor(1)); err != nil || log.fences.Load() != 4 {
			t.Fatalf("a cursor after the pause = %v, %d Fences", err, log.fences.Load())
		}
	})
}

// TestWhatIsNoReasonForAPause: a store that says no has answered, and a caller that gives up says nothing about it.
func TestWhatIsNoReasonForAPause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rt, log := pauseRig(t)
		for name, answer := range map[string]func(func() error) error{
			"an event it will never take": func(func() error) error { return logstore.ErrInvalidEvent },
			"a conflict":                  func(func() error) error { return logstore.ErrConflict },
			"a room that is too old":      func(func() error) error { return logstore.ErrTooOld },
		} {
			log.onAppend = answer
			for range 5 {
				before := log.appends.Load()
				_ = commitErr(bg, rt, "room", "student", 1)
				if log.appends.Load() != before+1 {
					t.Fatalf("%s: the log was not asked", name)
				}
			}
		}
		for range 5 {
			before := log.appends.Load()
			ctx, cancel := context.WithCancel(bg)
			log.onAppend = func(func() error) error { cancel(); return ctx.Err() }
			if err := commitErr(ctx, rt, "room", "student", 1); !errors.Is(err, context.Canceled) || log.appends.Load() != before+1 {
				t.Fatalf("a caller that gives up = %v after %d calls, want its own error and one", err, log.appends.Load()-before)
			}
		}
		log.onAppend = nil
		mustCommit(t, rt, "room", "student", 1)
	})
}

// silentLeases is a lease table that does not answer Claims while silent is set.
type silentLeases struct {
	coord.Coordinator
	silent atomic.Bool
	claims atomic.Int64
}

func (c *silentLeases) Claim(
	ctx context.Context, room, owner, addr string, now time.Time, ttl time.Duration,
) (coord.Lease, bool, error) {
	c.claims.Add(1)
	if c.silent.Load() {
		return coord.Lease{}, false, errors.New("no answer")
	}
	return c.Coordinator.Claim(ctx, room, owner, addr, now, ttl)
}

// TestThePauseOfTheLeaseTable: every request that needs a Claim shares it, whatever it is. A Renew that gets
// through ends it, and leaves a fresh lease besides.
func TestThePauseOfTheLeaseTable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		co := &silentLeases{Coordinator: coord.NewMemory()}
		rt, _ := pauseRig(t, roomruntime.WithCoordinator(co), roomruntime.WithLeaseTTL(24*time.Second))
		_, done, err := rt.OpenStream(bg, "room")
		if err != nil {
			t.Fatal(err)
		}
		defer done()
		time.Sleep(13 * time.Second) // the lease is past its half
		co.silent.Store(true)
		co.claims.Store(0)
		for range 3 {
			if err := rt.Broadcast(bg, "room", "c", cursor(1)); !errors.Is(err, roomruntime.ErrCoordUnavailable) {
				t.Fatalf("a cursor = %v, want ErrCoordUnavailable", err)
			}
			if _, err := rt.Join(bg, "room"); !errors.Is(err, roomruntime.ErrCoordUnavailable) {
				t.Fatalf("a join = %v, want ErrCoordUnavailable", err)
			}
			if err := commitErr(bg, rt, "room", "student", 1); !errors.Is(err, roomruntime.ErrCoordUnavailable) {
				t.Fatalf("a write = %v, want ErrCoordUnavailable", err)
			}
		}
		if co.claims.Load() != 3 {
			t.Fatalf("nine requests made %d Claims, want 3 and then a pause", co.claims.Load())
		}
		if s := rt.RenewOwned(bg); s.Renewed != 1 {
			t.Fatalf("the pass = %+v, want the lease renewed", s)
		}
		mustCommit(t, rt, "room", "student", 1)

		// The count began again with it: the next failure is a first one.
		time.Sleep(13 * time.Second)
		co.claims.Store(0)
		for range 5 {
			_ = rt.Broadcast(bg, "room", "c", cursor(1))
		}
		if co.claims.Load() != 3 {
			t.Fatalf("%d Claims, want 3 before the next pause", co.claims.Load())
		}
	})
}

// TestAPauseAndAClockThatIsSetBack: the pause is measured on the node's clock. One that jumps back an hour must not
// make it an hour long.
func TestAPauseAndAClockThatIsSetBack(t *testing.T) {
	clk := &fakeClock{t: time.Unix(1_000_000, 0)}
	rt, log := pauseRig(t, roomruntime.WithClock(clk.now))
	log.onAppend = silent
	for range 5 {
		_ = commitErr(bg, rt, "room", "student", 1)
	}
	if log.appends.Load() != 3 {
		t.Fatalf("%d calls, want 3 and a pause", log.appends.Load())
	}
	log.onAppend = nil
	clk.advance(-time.Hour)
	mustCommit(t, rt, "room", "student", 1)
}

// patientRig is pauseRig with requests that wait, in a room whose log takes no writes and that is in the first
// pause of 0.5 s.
func patientRig(t *testing.T) (*roomruntime.Runtime, *scriptLog) {
	t.Helper()
	_, log := pauseRig(t)
	rt := roomruntime.New(log, fanout.NewMemory(), roomruntime.WithLeaseTTL(24*time.Second), roomruntime.WithNodeID("patient"))
	if _, err := rt.Join(bg, "room"); err != nil {
		t.Fatal(err)
	}
	log.onAppend = silent
	for range 3 {
		if err := commitErr(bg, rt, "room", "student", 1); !errors.Is(err, logstore.ErrUnavailable) {
			t.Fatalf("the write = %v, want ErrUnavailable", err)
		}
	}
	log.appends.Store(0)
	return rt, log
}

// TestAWriteWaitsForTheEndOfThePause: it is in the log half a second later, and its client never hears of it. Were it
// sent away, the client would come back after two.
func TestAWriteWaitsForTheEndOfThePause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rt, log := patientRig(t)
		log.onAppend = nil // it would take writes again, but the room does not know
		began := time.Now()
		var writes []<-chan error
		for i := range 5 {
			writes = append(writes, async(func() error { return commitErr(bg, rt, "room", fmt.Sprint("s", i), 1) }))
		}
		for _, w := range writes {
			parked(t, "a write in the pause", w)
		}
		if err := rt.Broadcast(bg, "room", "c", cursor(1)); err != nil {
			t.Fatalf("a cursor while writes wait = %v", err)
		}
		if log.appends.Load() != 0 {
			t.Fatalf("%d calls in the pause", log.appends.Load())
		}
		time.Sleep(time.Second / 2)
		for i, w := range writes {
			if err := settled(t, "a write after the pause", w); err != nil {
				t.Fatalf("write %d after %v = %v", i, time.Since(began), err)
			}
		}
		if log.appends.Load() != 5 {
			t.Fatalf("%d calls for 5 writes", log.appends.Load())
		}
	})
}

// TestThoseWhoWaitedShareOneTry: the store is still down when the pause is over. One of them finds out for all, and
// they wait no second time: the next pause is the next request's.
func TestThoseWhoWaitedShareOneTry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rt, log := patientRig(t)
		began := time.Now()
		var writes []<-chan error
		for i := range 5 {
			writes = append(writes, async(func() error { return commitErr(bg, rt, "room", fmt.Sprint("s", i), 1) }))
		}
		time.Sleep(time.Second / 2)
		for _, w := range writes {
			if err := settled(t, "a write after the pause", w); !errors.Is(err, logstore.ErrUnavailable) {
				t.Fatalf("a write after %v = %v, want ErrUnavailable", time.Since(began), err)
			}
		}
		if log.appends.Load() != 1 {
			t.Fatalf("%d calls for 5 writes that waited, want 1", log.appends.Load())
		}
	})
}

// TestWhoDoesNotWait: a caller that will be gone before the pause is over is told at once, and one that goes in the
// middle of it gets its own error.
func TestWhoDoesNotWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rt, log := patientRig(t)
		short, cancel := context.WithTimeout(bg, time.Second/2)
		defer cancel()
		began := time.Now()
		if err := commitErr(short, rt, "room", "student", 1); !errors.Is(err, logstore.ErrUnavailable) || time.Since(began) != 0 {
			t.Fatalf("a write whose caller has no time = %v after %v, want ErrUnavailable at once", err, time.Since(began))
		}
		ctx, leave := context.WithCancel(bg)
		w := async(func() error { return commitErr(ctx, rt, "room", "student", 1) })
		parked(t, "a write in the pause", w)
		leave()
		if err := settled(t, "a write whose caller left", w); !errors.Is(err, context.Canceled) || errors.Is(err, logstore.ErrUnavailable) {
			t.Fatalf("a write whose caller left = %v, want context.Canceled", err)
		}
		if log.appends.Load() != 0 {
			t.Fatalf("%d calls in the pause", log.appends.Load())
		}
	})
}

// TestJoinsAndStreamsWaitAndCursorsDoNot: a room whose lease table does not answer.
func TestJoinsAndStreamsWaitAndCursorsDoNot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		co := &silentLeases{Coordinator: coord.NewMemory()}
		co.silent.Store(true)
		rt := roomruntime.New(logstore.NewMemory(), fanout.NewMemory(), roomruntime.WithCoordinator(co),
			roomruntime.WithLeaseTTL(24*time.Second))
		for range 3 {
			_ = rt.Broadcast(bg, "room", "c", cursor(1))
		}
		join := async(func() error { _, err := rt.Join(bg, "room"); return err })
		stream := async(func() error { _, done, err := rt.OpenStream(bg, "room"); done(); return err })
		parked(t, "a join in the pause", join)
		parked(t, "a stream in the pause", stream)
		began := time.Now()
		if err := rt.Broadcast(bg, "room", "c", cursor(1)); !errors.Is(err, roomruntime.ErrCoordUnavailable) || time.Since(began) != 0 {
			t.Fatalf("a cursor in the pause = %v after %v, want ErrCoordUnavailable at once", err, time.Since(began))
		}
		co.silent.Store(false)
		time.Sleep(time.Second / 2)
		if err := settled(t, "the join", join); err != nil {
			t.Fatalf("the join = %v", err)
		}
		if err := settled(t, "the stream", stream); err != nil {
			t.Fatalf("the stream = %v", err)
		}
	})
}

// TestWaitingToReadARoom: the node is reading as many logs as it may. The next room waits, for as long as its
// caller does, and takes the first place that is free, also one that a failure has freed.
func TestWaitingToReadARoom(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log := &scriptLog{Memory: logstore.NewMemory()}
		fillRooms(t, log.Memory, coord.NewMemory(), 3, 2)
		rt := roomruntime.New(log, fanout.NewMemory(), roomruntime.WithManualRenewal(), roomruntime.WithRebuildParallelism(1))
		free := make(chan struct{})
		log.onRead = func() error { <-free; return errSilent }
		join := func(ctx context.Context, i int) <-chan error {
			return async(func() error { _, err := rt.Join(ctx, stormRoom(i)); return err })
		}
		first := join(bg, 0)
		parked(t, "the first room", first)
		ctx, cancel := context.WithTimeout(bg, time.Second)
		defer cancel()
		second, third := join(ctx, 1), join(bg, 2)
		parked(t, "the second room", second)
		if len(log.reads) != 1 {
			t.Fatalf("%d logs are being read, want 1", len(log.reads))
		}
		time.Sleep(time.Second)
		if err := settled(t, "the second room", second); !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, logstore.ErrUnavailable) {
			t.Fatalf("the second room = %v, want its caller's deadline", err)
		}
		parked(t, "the third room", third)
		log.onRead = nil
		close(free)
		if err := settled(t, "the first room", first); !errors.Is(err, logstore.ErrUnavailable) {
			t.Fatalf("the first room = %v", err)
		}
		if err := settled(t, "the third room", third); err != nil {
			t.Fatalf("the third room = %v", err)
		}
	})
}

// TestASnapshotAfterACatchUp: an event that the room took from the log counts towards the next snapshot like any
// other, by its size here, and is in it.
func TestASnapshotAfterACatchUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rt, log := pauseRig(t, roomruntime.WithSnapshotEvery(0), roomruntime.WithSnapshotBytes(5000), roomruntime.WithSnapshotsAtOnce())
		log.onAppend = landed
		_, _, _ = rt.Commit(bg, "room", "student", 1, kvBody("big", strings.Repeat("x", 5000))) // the fourth
		log.onAppend = nil
		mustCommit(t, rt, "room", "student", 2) // the fifth
		if c := rt.SnapshotCounters(); c.Written != 1 {
			t.Fatalf("%+v, want one snapshot", c)
		}
		next := roomruntime.New(log, fanout.NewMemory())
		log.reads = nil
		j, err := next.Join(bg, "room", roomruntime.ForClient("student"))
		if err != nil || j.GetCurrentSeq() != 5 || j.GetLastClientSeq() != 2 {
			t.Fatalf("the next owner has %v, %v; want all 5 events and the student's mark 2", j, err)
		}
		wantReads(t, log, 5)
	})
}

func removes(participantID string) *aetherv1.EventBody {
	return &aetherv1.EventBody{Kind: &aetherv1.EventBody_RemovalSet{RemovalSet: &aetherv1.RemovalSet{
		ParticipantId: participantID, Removed: true,
	}}}
}
