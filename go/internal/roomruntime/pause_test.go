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
				wantReads(t, log, 2) // the copy's last event, to see that it is this log, and what comes after it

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

// TestThePauseOfAStoreThatDoesNotAnswer: how it begins, how long it gets, and how it ends. TTL is 24 s here, so a
// pause is 1/32 of the time since the first failure, 0.25 s at least and 4 s at most, and up to a quarter shorter.
func TestThePauseOfAStoreThatDoesNotAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const ttl, step = 24 * time.Second, 20 * time.Millisecond
		rt, log := pauseRig(t, roomruntime.WithLeaseTTL(ttl))
		began := time.Now()
		var calls []time.Duration
		log.onAppend = func(func() error) error { calls = append(calls, time.Since(began)); return errSilent }
		requests := 0
		for time.Since(began) < 3*time.Minute {
			for range 3 { // three at once, fifty times a second
				requests++
				if err := commitErr(bg, rt, "room", "student", 1); !errors.Is(err, logstore.ErrUnavailable) || errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("a write = %v, want ErrUnavailable", err)
				}
			}
			_ = rt.RenewOwned(bg)
			time.Sleep(step)
		}
		if len(calls) < 50 || calls[2] != 0 {
			t.Fatalf("the calls were at %v, want the first three at once: two failures are no reason to wait", calls)
		}
		different := map[time.Duration]bool{}
		for i := 3; i < len(calls); i++ {
			pause := calls[i] - calls[i-1]
			want := min(max(calls[i-1]/32, ttl/96), ttl/6)
			if pause < want*3/4 || pause > want+step {
				t.Fatalf("after %v of silence the pause was %v, want %v or up to a quarter less", calls[i-1], pause, want)
			}
			if want == ttl/6 {
				different[pause] = true
			}
		}
		if len(different) < 3 {
			t.Errorf("the longest pauses were all of %v, want them spread", different)
		}
		c := rt.StoreCounters()
		if c.LogWritePauses != uint64(len(calls)-2) || c.Spared != uint64(requests-len(calls)) || c.ClaimPauses+c.LogReadPauses != 0 {
			t.Fatalf("counted %+v for %d requests and %d calls", c, requests, len(calls))
		}

		// It answers again: one write goes through, and it is all as before, with two failures free.
		time.Sleep(ttl / 6)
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
		time.Sleep(time.Hour / 96)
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
		time.Sleep(time.Hour / 96)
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

// TestThePauseOfTheLeaseTable: a room asks for as long as its lease runs, and every request that needs a Claim makes
// one. Once the lease has run out they share three, whatever they are, and then there is a pause.
func TestThePauseOfTheLeaseTable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		co := &silentLeases{Coordinator: coord.NewMemory()}
		rt, _ := pauseRig(t, roomruntime.WithCoordinator(co), roomruntime.WithLeaseTTL(24*time.Second))
		nine := func() int64 {
			t.Helper()
			before := co.claims.Load()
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
			return co.claims.Load() - before
		}
		time.Sleep(13 * time.Second) // the lease is past its half
		co.silent.Store(true)
		if n := nine(); n != 9 {
			t.Fatalf("nine requests made %d Claims while the lease runs, want one each", n)
		}
		time.Sleep(10*time.Second + 999*time.Millisecond) // it has 1 ms left
		if n := nine(); n != 9 {
			t.Fatalf("nine requests made %d Claims just before the lease runs out, want one each", n)
		}
		if c := rt.StoreCounters(); c.ClaimPauses != 0 || c.Spared != 0 {
			t.Fatalf("counted %+v, want no pause yet", c)
		}
		time.Sleep(time.Millisecond)
		if n := nine(); n != 3 {
			t.Fatalf("nine requests made %d Claims once the lease has run out, want 3 and then a pause", n)
		}
		if c := rt.StoreCounters(); c.ClaimPauses != 1 || c.Spared != 6 {
			t.Fatalf("counted %+v, want one pause and six calls spared", c)
		}
		co.silent.Store(false)
		time.Sleep(time.Second / 4) // a first pause: the failures while the lease ran do not make it longer
		mustCommit(t, rt, "room", "student", 1)
	})
}

// slowRenew is a lease table whose Renews take a while, and that does not answer Claims meanwhile.
type slowRenew struct {
	silentLeases
	takes time.Duration
}

func (c *slowRenew) Renew(ctx context.Context, room, owner string, now time.Time, ttl time.Duration) (coord.Lease, bool, error) {
	c.silent.Store(true)
	time.Sleep(c.takes)
	c.silent.Store(false)
	return c.Coordinator.Renew(ctx, room, owner, now, ttl)
}

// TestARenewalEndsTheCount: the lease runs out while its Renew is on the way, and the Claims meanwhile fail. Then the
// Renew is answered. When the lease runs out the next time, the count begins anew.
func TestARenewalEndsTheCount(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		co := &slowRenew{silentLeases: silentLeases{Coordinator: coord.NewMemory()}, takes: time.Second}
		rt, _ := pauseRig(t, roomruntime.WithCoordinator(co), roomruntime.WithLeaseTTL(24*time.Second))
		_, done, err := rt.OpenStream(bg, "room")
		if err != nil {
			t.Fatal(err)
		}
		defer done()
		five := func() int64 {
			before := co.claims.Load()
			for range 5 {
				_ = rt.Broadcast(bg, "room", "c", cursor(1))
			}
			return co.claims.Load() - before
		}
		time.Sleep(23*time.Second + 500*time.Millisecond)
		pass := async(func() error { _ = rt.RenewOwned(bg); return nil })
		time.Sleep(600 * time.Millisecond)
		if n := five(); n != 3 {
			t.Fatalf("%d Claims after the lease ran out, want 3 and then a pause", n)
		}
		time.Sleep(time.Second)
		_ = settled(t, "the pass", pass)
		if err := rt.Broadcast(bg, "room", "c", cursor(1)); err != nil {
			t.Fatalf("a cursor after the Renew was answered = %v", err)
		}
		time.Sleep(25 * time.Second)
		co.silent.Store(true)
		if n := five(); n != 3 {
			t.Fatalf("%d Claims after the lease ran out again, want 3 before the next pause", n)
		}
	})
}

// TestAWriteAsksAgainWhileTheRoomIsOurs: its Claim is not answered, and the lease still runs. It asks again every TTL/96
// for TTL/6 in all, so that its client need not come back for it. A cursor does not wait.
func TestAWriteAsksAgainWhileTheRoomIsOurs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		co := &silentLeases{Coordinator: coord.NewMemory()}
		log := logstore.NewMemory()
		rt := roomruntime.New(log, fanout.NewMemory(), roomruntime.WithCoordinator(co), roomruntime.WithLeaseTTL(24*time.Second))
		mustCommit(t, rt, "room", "student", 1)
		time.Sleep(13 * time.Second)
		co.silent.Store(true)
		co.claims.Store(0)
		began := time.Now()
		if err := rt.Broadcast(bg, "room", "c", cursor(1)); !errors.Is(err, roomruntime.ErrCoordUnavailable) || time.Since(began) != 0 {
			t.Fatalf("a cursor = %v after %v, want ErrCoordUnavailable at once", err, time.Since(began))
		}
		write := async(func() error { return commitErr(bg, rt, "room", "student", 2) })
		time.Sleep(2100 * time.Millisecond)
		parked(t, "a write while the room is ours", write)
		if n := co.claims.Load(); n != 10 { // the cursor's, and the write's at once and after each 250 ms
			t.Fatalf("%d Claims, want 10", n)
		}
		co.silent.Store(false)
		time.Sleep(250 * time.Millisecond)
		if err := settled(t, "the write", write); err != nil {
			t.Fatalf("the write = %v", err)
		}
		if head, err := log.Head(bg, "room"); err != nil || head != 2 {
			t.Fatalf("the log has %d events, %v; want 2", head, err)
		}

		// It gives up in the end, with the store's error and nothing about a pause.
		time.Sleep(13 * time.Second)
		co.silent.Store(true)
		began = time.Now()
		err := commitErr(bg, rt, "room", "student", 3)
		if !errors.Is(err, roomruntime.ErrCoordUnavailable) || time.Since(began) != 4*time.Second || strings.Contains(err.Error(), "not asked") {
			t.Fatalf("a write = %v after %v, want ErrCoordUnavailable after 4 s", err, time.Since(began))
		}
		ctx, leave := context.WithCancel(bg)
		write = async(func() error { return commitErr(ctx, rt, "room", "student", 3) })
		parked(t, "a write while the room is ours", write)
		leave()
		if err := settled(t, "a write whose caller left", write); !errors.Is(err, context.Canceled) {
			t.Fatalf("a write whose caller left = %v, want context.Canceled", err)
		}
	})
}

// silentRelease is a lease table that does not answer a Release either.
type silentRelease struct{ silentLeases }

func (c *silentRelease) Release(context.Context, string, string) error {
	return errors.New("no answer")
}

// TestARoomThatIsHandedBackIsNotOurs: its Release was not answered. The lease may still run, but the node does not serve
// the room any more, and its Claims are paused like those of any other.
func TestARoomThatIsHandedBackIsNotOurs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		co := &silentRelease{silentLeases{Coordinator: coord.NewMemory()}}
		rt, _ := pauseRig(t, roomruntime.WithCoordinator(co), roomruntime.WithLeaseTTL(24*time.Second))
		if err := rt.Release(bg, "room"); err == nil {
			t.Fatal("the Release was answered")
		}
		co.silent.Store(true)
		co.claims.Store(0)
		for range 9 {
			_ = rt.Broadcast(bg, "room", "c", cursor(1))
		}
		if n := co.claims.Load(); n != 3 {
			t.Fatalf("nine cursors made %d Claims, want 3 and then a pause", n)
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
// pause, of 0.25 s at most. The requests have a patience of 4 s.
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

// TestAWriteWaitsForTheEndOfThePause: it is in the log a moment later, and its client never hears of it. Were it sent
// away, the client would come back after two seconds.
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
		time.Sleep(time.Second / 4)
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

// TestThoseWhoWaitedTakeTurns: the store is still down when the pause is over. Each time one of them finds out for all,
// and the others wait for the next, until nobody is left.
func TestThoseWhoWaitedTakeTurns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rt, log := patientRig(t)
		began := time.Now()
		var writes []<-chan error
		for i := range 5 {
			writes = append(writes, async(func() error { return commitErr(bg, rt, "room", fmt.Sprint("s", i), 1) }))
		}
		for done := 0; done < len(writes); {
			time.Sleep(time.Second / 4)
			synctest.Wait()
			now := 0
			for _, w := range writes {
				now += len(w)
			}
			if int64(now) != log.appends.Load() || now < done || now > done+2 {
				t.Fatalf("after %v %d writes are over and %d calls were made, want one call for each, a pause apart", time.Since(began), now, log.appends.Load())
			}
			if done = now; time.Since(began) > 2*time.Second {
				t.Fatalf("%d of 5 writes are over after %v", done, time.Since(began))
			}
		}
		for _, w := range writes {
			if err := <-w; !errors.Is(err, logstore.ErrUnavailable) {
				t.Fatalf("a write that had its turn = %v, want ErrUnavailable", err)
			}
		}
	})
}

// TestPatienceEnds: a store that has been silent for long is asked about every 4 s, and many wait for it. Those who
// have not had a turn by then are told after 4 s.
func TestPatienceEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rt, _ := patientRig(t)
		for range 400 { // some two minutes of silence and more
			_ = commitErr(bg, rt, "room", "student", 1)
		}
		var writes []<-chan error
		for i := range 50 {
			writes = append(writes, async(func() error { return commitErr(bg, rt, "room", fmt.Sprint("s", i), 1) }))
		}
		time.Sleep(4*time.Second + time.Millisecond)
		for _, w := range writes {
			if err := settled(t, "a write after 4 s", w); !errors.Is(err, logstore.ErrUnavailable) {
				t.Fatalf("a write after 4 s = %v, want ErrUnavailable", err)
			}
		}
	})
}

// TestWhoDoesNotWait: a caller that will be gone before the pause is over is told at once, and one that goes in the
// middle of it gets its own error.
func TestWhoDoesNotWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rt, log := patientRig(t)
		short, cancel := context.WithTimeout(bg, 50*time.Millisecond)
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
		time.Sleep(time.Second / 4)
		if err := settled(t, "the join", join); err != nil {
			t.Fatalf("the join = %v", err)
		}
		if err := settled(t, "the stream", stream); err != nil {
			t.Fatalf("the stream = %v", err)
		}
	})
}

// TestAdmitsWaitsToo: the gateway's Subscribe asks whether the participant is still admitted, and that may have the
// room read from the log. The log did not answer, and does again.
func TestAdmitsWaitsToo(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, log := pauseRig(t)
		rt := roomruntime.New(log, fanout.NewMemory(), roomruntime.WithLeaseTTL(24*time.Second))
		log.onRead = func() error { return errSilent }
		move := func() error { return rt.Broadcast(bg, "room", "c", cursor(1), roomruntime.FromParticipant("ada")) }
		for range 3 {
			_ = move()
		}
		log.onRead = nil
		began := time.Now()
		if err := move(); !errors.Is(err, logstore.ErrUnavailable) || time.Since(began) != 0 {
			t.Fatalf("a cursor in the pause = %v after %v, want ErrUnavailable at once", err, time.Since(began))
		}
		if err := rt.Admits(bg, "room", "ada"); err != nil {
			t.Fatalf("Admits after %v = %v", time.Since(began), err)
		}
	})
}

// TestTheWholeLogIsDown: a write was not answered, and now nothing is. The room must not read again for each request.
func TestTheWholeLogIsDown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rt, log := pauseRig(t)
		log.onAppend, log.onRead = silent, func() error { return errSilent }
		for range 20 {
			if err := commitErr(bg, rt, "room", "student", 1); !errors.Is(err, logstore.ErrUnavailable) {
				t.Fatalf("a write = %v, want ErrUnavailable", err)
			}
		}
		if log.appends.Load() != 1 || len(log.reads) != 3 {
			t.Fatalf("20 writes made %d Appends and %d reads, want 1 and 3, and then a pause", log.appends.Load(), len(log.reads))
		}
	})
}

// TestACatchUpThatFindsAnotherLog: the log goes on from the copy's place, but it is not the copy's log: the room has
// started over and has got further already. Or the events after the copy are gone. Either way the room is read anew.
func TestACatchUpThatFindsAnotherLog(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(t *testing.T, log *scriptLog)
	}{
		{"another one, and longer", func(t *testing.T, log *scriptLog) {
			log.Memory = logstore.NewMemory()
			other := roomruntime.New(log.Memory, fanout.NewMemory())
			for seq := range uint64(5) {
				if _, _, err := other.Commit(bg, "room", "somebody", seq+1, kvBody("new", "v")); err != nil {
					t.Fatal(err)
				}
			}
		}},
		{"too old", func(_ *testing.T, log *scriptLog) {
			log.onRead = func() error { log.onRead = nil; return logstore.ErrTooOld }
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				rt, log := pauseRig(t)
				log.onAppend = silent
				_ = commitErr(bg, rt, "room", "student", 1)
				log.onAppend = nil
				tc.change(t, log)
				j, err := rt.Join(bg, "room")
				if err != nil {
					t.Fatal(err)
				}
				head, _ := log.Head(bg, "room")
				if _, mixed := j.GetSnapshot().GetState().GetEntries()["k"]; j.GetCurrentSeq() != head || (mixed && head == 5) {
					t.Fatalf("a join = %v, want the log's %d events and nothing of the one before", j, head)
				}
				if c := rt.StoreCounters(); c.Rebuilds != 2 || c.CaughtUp != 0 {
					t.Fatalf("counted %+v, want a second rebuild and no catch-up", c)
				}
			})
		})
	}
}

// TestACatchUpOfARestoredRoom: the copy of a room that was taken over ends with the last event after the snapshot, and
// that one is compared. If there was none after it, nothing can be, and the room is read anew: its log may be another.
func TestACatchUpOfARestoredRoom(t *testing.T) {
	for _, tc := range []struct {
		name               string
		events             uint64 // in the log when the room is taken over, with a snapshot at 4
		log                string // the one that the room has after the write that was not answered
		want               uint64 // how many events are in that one
		rebuilds, caughtUp uint64
	}{
		{"events after the snapshot", 6, "old", 6, 1, 1},
		{"none after it", 4, "old", 4, 2, 0},
		{"none after it, and another log that is longer", 4, "new", 6, 2, 0},
		{"none after it, and another log that is shorter", 4, "new", 2, 2, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				fill := func(log logstore.LogStore, name string, events uint64, opts ...roomruntime.Option) {
					rt := roomruntime.New(log, fanout.NewMemory(), opts...)
					for seq := range events {
						if _, _, err := rt.Commit(bg, "room", "somebody", seq+1, kvBody(fmt.Sprint(name, seq+1), "v")); err != nil {
							t.Fatal(err)
						}
					}
				}
				log := &scriptLog{Memory: logstore.NewMemory()}
				fill(log, "old", tc.events, roomruntime.WithSnapshotEvery(4), roomruntime.WithSnapshotsAtOnce())
				rt := roomruntime.New(log, fanout.NewMemory(), roomruntime.WithManualRenewal(), roomruntime.WithLeaseTTL(time.Hour))
				if _, err := rt.Join(bg, "room"); err != nil {
					t.Fatal(err)
				}
				log.onAppend = silent
				_ = commitErr(bg, rt, "room", "student", 1)
				log.onAppend, log.onRead = nil, func() error { return errSilent }
				if _, err := rt.Join(bg, "room"); !errors.Is(err, logstore.ErrUnavailable) {
					t.Fatalf("a join while the log is down = %v, want ErrUnavailable", err)
				}
				if err := rt.Broadcast(bg, "room", "c", cursor(1), roomruntime.FromParticipant("ada")); err != nil {
					t.Fatalf("a cursor while the log is down = %v, want it to go through", err)
				}
				log.onRead = nil
				if tc.log == "new" {
					log.Memory = logstore.NewMemory()
					fill(log.Memory, tc.log, tc.want)
				}
				j, err := rt.Join(bg, "room")
				if err != nil {
					t.Fatal(err)
				}
				entries := j.GetSnapshot().GetState().GetEntries()
				for seq := range tc.want {
					if _, ok := entries[fmt.Sprint(tc.log, seq+1)]; !ok || j.GetCurrentSeq() != tc.want || len(entries) != int(tc.want) {
						t.Fatalf("a join = %v, want the %d events of the %s log and no others", j, tc.want, tc.log)
					}
				}
				if shorter := tc.want < tc.events; shorter != (rt.StartedOverRooms() == 1) {
					t.Fatalf("the node knows of %d rooms that started over; its log is shorter: %v", rt.StartedOverRooms(), shorter)
				}
				if c := rt.StoreCounters(); c.Rebuilds != tc.rebuilds || c.CaughtUp != tc.caughtUp {
					t.Fatalf("counted %+v, want %d rebuilds and %d catch-ups", c, tc.rebuilds, tc.caughtUp)
				}
			})
		})
	}
}

// TestOldFailuresDoNotMakeAPauseLonger: a pause is as long as the store's silence calls for, and ten minutes in which
// nobody wrote are not silence.
func TestOldFailuresDoNotMakeAPauseLonger(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const ttl = 24 * time.Second
		rt, log := pauseRig(t, roomruntime.WithLeaseTTL(ttl))
		_, done, err := rt.OpenStream(bg, "room")
		if err != nil {
			t.Fatal(err)
		}
		defer done()
		log.onAppend = silent
		_ = commitErr(bg, rt, "room", "student", 1)
		_ = commitErr(bg, rt, "room", "student", 1)
		for range 100 { // the class only watches
			time.Sleep(ttl / 4)
			_ = rt.RenewOwned(bg)
		}
		_ = commitErr(bg, rt, "room", "student", 1)
		log.onAppend = nil
		if err := commitErr(bg, rt, "room", "student", 1); err == nil {
			t.Fatal("a write right after the third failure went through, want a pause")
		}
		time.Sleep(ttl / 96)
		mustCommit(t, rt, "room", "student", 1)
	})
}

// TestASuccessEndsTheCount: after a Claim that is granted and a Fence that lands, two more failures are free.
func TestASuccessEndsTheCount(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		co := &silentLeases{Coordinator: coord.NewMemory()}
		log := &scriptLog{Memory: logstore.NewMemory()}
		rt := roomruntime.New(log, fanout.NewMemory(), roomruntime.WithCoordinator(co), roomruntime.WithManualRenewal(),
			roomruntime.WithLeaseTTL(24*time.Second))
		move := func() error { return rt.Broadcast(bg, "room", "c", cursor(1)) }
		twice := func(what string, calls func() int64, set func(silent bool)) {
			t.Helper()
			for round := range 3 {
				before := calls()
				set(true)
				_, _ = move(), move()
				set(false)
				if err := move(); err != nil || calls() != before+3 {
					t.Fatalf("%s, round %d: %v after %d calls, want it to go through with the third", what, round, err, calls()-before)
				}
				time.Sleep(25 * time.Second) // the lease runs out: the next Claim begins a new term, which has to fence
			}
		}
		twice("Claims", co.claims.Load, func(s bool) { co.silent.Store(s) })
		twice("Fences", log.fences.Load, func(s bool) {
			log.onFence = nil
			if s {
				log.onFence = silent
			}
		})
	})
}

// TestADrainIsToldInAPause: a node that does not take rooms says so, and not that its store is down: the caller has to
// go to another node.
func TestADrainIsToldInAPause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		co := &silentLeases{Coordinator: coord.NewMemory()}
		co.silent.Store(true)
		rt := roomruntime.New(logstore.NewMemory(), fanout.NewMemory(), roomruntime.WithCoordinator(co))
		for range 3 {
			_ = rt.Broadcast(bg, "room", "c", cursor(1))
		}
		rt.SetDraining(true)
		if err := rt.Broadcast(bg, "room", "c", cursor(1)); !errors.Is(err, roomruntime.ErrDraining) {
			t.Fatalf("a cursor = %v, want ErrDraining", err)
		}
	})
}

// TestShutdownDoesNotWaitForThoseWhoWait: one waits for the end of a pause, another for a place to read its room.
func TestShutdownDoesNotWaitForThoseWhoWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log := &scriptLog{Memory: logstore.NewMemory()}
		co := coord.NewMemory()
		fillRooms(t, log.Memory, co, 2, 2)
		rt := roomruntime.New(log, fanout.NewMemory(), roomruntime.WithCoordinator(co), roomruntime.WithNodeID("A"),
			roomruntime.WithRebuildParallelism(1), roomruntime.WithLeaseTTL(time.Hour))
		mustCommit(t, rt, "room", "teacher", 1)
		log.onAppend = silent
		for range 3 {
			_ = commitErr(bg, rt, "room", "student", 1)
		}
		write := async(func() error { return commitErr(bg, rt, "room", "student", 1) })
		parked(t, "the write", write)
		free := make(chan struct{})
		log.onRead = func() error { <-free; return nil }
		reading := async(func() error { _, err := rt.Join(bg, stormRoom(0)); return err })
		parked(t, "the room that is being read", reading)
		waiting := async(func() error { _, err := rt.Join(bg, stormRoom(1)); return err })
		parked(t, "the room that waits for a place", waiting)

		ctx, cancel := context.WithTimeout(bg, time.Second)
		defer cancel()
		down := async(func() error { return rt.Shutdown(ctx) })
		if err := settled(t, "the room that waits for a place", waiting); !errors.Is(err, roomruntime.ErrNotOwner) {
			t.Fatalf("the room that waits for a place = %v, want ErrNotOwner", err)
		}
		if err := settled(t, "the write", write); !errors.Is(err, roomruntime.ErrNotOwner) {
			t.Fatalf("the write = %v, want ErrNotOwner", err)
		}
		close(free)
		_ = settled(t, "the room that was being read", reading)
		if err := settled(t, "Shutdown", down); err != nil {
			t.Fatalf("Shutdown = %v, want every lease handed back", err)
		}
		if left := rt.LeaseRecords(); len(left) != 0 {
			t.Fatalf("leases left: %v", left)
		}
	})
}

// TestWaitingToReadARoom: the node is reading as many logs as it may. The next rooms wait for a place, and take the
// first one that is free, also one that a failure has freed. A room keeps its turn if its caller gives up.
func TestWaitingToReadARoom(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log := &scriptLog{Memory: logstore.NewMemory()}
		fillRooms(t, log.Memory, coord.NewMemory(), 3, 2)
		rt := roomruntime.New(log, fanout.NewMemory(), roomruntime.WithManualRenewal(), roomruntime.WithRebuildParallelism(1))
		letFirst, letSecond := make(chan struct{}), make(chan struct{})
		log.onRead = func() error { <-letFirst; return errSilent }
		join := func(ctx context.Context, i int) <-chan error {
			return async(func() error { _, err := rt.Join(ctx, stormRoom(i)); return err })
		}
		first := join(bg, 0)
		parked(t, "the first room", first)
		ctx, cancel := context.WithTimeout(bg, time.Second)
		defer cancel()
		second := join(ctx, 1)
		parked(t, "the second room", second)
		third := join(bg, 2)
		parked(t, "the third room", third)
		if len(log.reads) != 1 {
			t.Fatalf("%d logs are being read, want 1", len(log.reads))
		}
		time.Sleep(time.Second)
		if err := settled(t, "the second room", second); !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, logstore.ErrUnavailable) {
			t.Fatalf("the second room = %v, want its caller's deadline", err)
		}
		parked(t, "the third room", third)
		log.onRead = func() error { <-letSecond; return nil }
		close(letFirst)
		if err := settled(t, "the first room", first); !errors.Is(err, logstore.ErrUnavailable) {
			t.Fatalf("the first room = %v", err)
		}
		parked(t, "the third room", third)
		if len(log.reads) != 2 {
			t.Fatalf("%d logs were read, want the first and the second", len(log.reads))
		}
		log.onRead = nil
		close(letSecond)
		if err := settled(t, "the third room", third); err != nil {
			t.Fatalf("the third room = %v", err)
		}
		if got := rt.MaterializedRooms(); len(got) != 2 || got[0] != stormRoom(1) {
			t.Fatalf("the node has the rooms %v, want the second and the third", got)
		}
	})
}

// TestASnapshotAfterACatchUp: an event that the room took from the log counts towards the next snapshot like any
// other, by its size here, and is in it. The one before it, which was only read to compare it, does not count again.
func TestASnapshotAfterACatchUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rt, log := pauseRig(t, roomruntime.WithSnapshotEvery(0), roomruntime.WithSnapshotBytes(5000), roomruntime.WithSnapshotsAtOnce())
		if _, _, err := rt.Commit(bg, "room", "teacher", 4, kvBody("big", strings.Repeat("x", 3000))); err != nil {
			t.Fatal(err)
		}
		log.onAppend = landed
		_ = commitErr(bg, rt, "room", "teacher", 5)
		log.onAppend = nil
		mustCommit(t, rt, "room", "teacher", 6)
		if c := rt.SnapshotCounters(); c.Written != 0 {
			t.Fatalf("%+v after 3,000 bytes and a catch-up, want no snapshot before 5,000", c)
		}
		log.onAppend = landed
		_, _, _ = rt.Commit(bg, "room", "student", 1, kvBody("big", strings.Repeat("x", 2500)))
		log.onAppend = nil
		mustCommit(t, rt, "room", "student", 2) // the eighth
		if c := rt.SnapshotCounters(); c.Written != 1 {
			t.Fatalf("%+v, want one snapshot", c)
		}
		next := roomruntime.New(log, fanout.NewMemory())
		log.reads = nil
		j, err := next.Join(bg, "room", roomruntime.ForClient("student"))
		if err != nil || j.GetCurrentSeq() != 8 || j.GetLastClientSeq() != 2 {
			t.Fatalf("the next owner has %v, %v; want all 8 events and the student's mark 2", j, err)
		}
		wantReads(t, log, 8)
	})
}

func removes(participantID string) *aetherv1.EventBody {
	return &aetherv1.EventBody{Kind: &aetherv1.EventBody_RemovalSet{RemovalSet: &aetherv1.RemovalSet{
		ParticipantId: participantID, Removed: true,
	}}}
}
