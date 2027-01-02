package roomruntime_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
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

// These tests are about a room that takes long to read from the log, and callers that do not wait for that: a gateway
// gives an owner 5 s, and then asks again.

const gatewayWaits = 5 * time.Second

// slowReads takes a while for each read, and stops when its caller does, as a store's client would. With loses set, the
// next append never arrives, and is not answered.
type slowReads struct {
	*logstore.Memory
	takes         atomic.Int64 // a time.Duration
	begun, cut    atomic.Int64
	panics, loses atomic.Bool
}

func (l *slowReads) Append(ctx context.Context, room string, seq, epoch uint64, ev *aetherv1.Event) error {
	if l.loses.Swap(false) {
		return errSilent
	}
	return l.Memory.Append(ctx, room, seq, epoch, ev)
}

func (l *slowReads) Read(ctx context.Context, room string, from uint64) ([]*aetherv1.Event, error) {
	l.begun.Add(1)
	if err := sleepCtx(ctx, time.Duration(l.takes.Load())); err != nil {
		l.cut.Add(1)
		return nil, err
	}
	if l.panics.Load() {
		panic("an event that cannot be")
	}
	return l.Memory.Read(ctx, room, from)
}

// loadRig is a node A that has just taken over some rooms of three events each, of which a read takes a while.
func loadRig(t *testing.T, rooms int, takes time.Duration, opts ...roomruntime.Option) (*roomruntime.Runtime, *slowReads, coord.Coordinator) {
	t.Helper()
	log := &slowReads{Memory: logstore.NewMemory()}
	log.takes.Store(int64(takes))
	co := coord.NewMemory()
	fillRooms(t, log.Memory, co, rooms, 3)
	rt := roomruntime.New(log, fanout.NewMemory(), append([]roomruntime.Option{
		roomruntime.WithCoordinator(co), roomruntime.WithNodeID("A"), roomruntime.WithLeaseTTL(time.Hour),
		roomruntime.WithManualRenewal(), roomruntime.WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))),
	}, opts...)...)
	return rt, log, co
}

func joining(ctx context.Context, rt *roomruntime.Runtime, room int) <-chan error {
	return async(func() error {
		j, err := rt.Join(ctx, stormRoom(room))
		if err == nil && j.GetCurrentSeq() != 3 {
			return errors.New("the room is not as it was")
		}
		return err
	})
}

// TestALoadGoesOnWithoutTheCallerThatStartedIt: the room takes 7 s to read. Whoever asked first gives up, and so does the
// next one. The reading goes on, and a third gets the room from it.
func TestALoadGoesOnWithoutTheCallerThatStartedIt(t *testing.T) {
	for name, leave := range map[string]func(ctx context.Context) (context.Context, error){
		"its time is up": func(ctx context.Context) (context.Context, error) {
			ctx, cancel := context.WithTimeout(ctx, gatewayWaits)
			context.AfterFunc(ctx, cancel)
			return ctx, context.DeadlineExceeded
		},
		"it goes away": func(ctx context.Context) (context.Context, error) {
			ctx, cancel := context.WithCancel(ctx)
			time.AfterFunc(gatewayWaits, cancel)
			return ctx, context.Canceled
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				rt, log, _ := loadRig(t, 1, 7*time.Second)
				ctx, why := leave(bg)
				first := joining(ctx, rt, 0)
				time.Sleep(time.Second)
				ctx2, _ := leave(bg)
				write := async(func() error { return commitErr(ctx2, rt, stormRoom(0), "stale", 1) })
				time.Sleep(3 * time.Second)
				third := joining(bg, rt, 0)
				parked(t, "the first caller, after 4 s", first)

				time.Sleep(time.Second)
				if err := settled(t, "the first caller, after 5 s", first); !errors.Is(err, why) || errors.Is(err, logstore.ErrUnavailable) {
					t.Fatalf("the first caller = %v, want its own %v", err, why)
				}
				time.Sleep(time.Second)
				if err := settled(t, "the write, after 6 s", write); !errors.Is(err, why) {
					t.Fatalf("the write = %v, want its own %v", err, why)
				}
				parked(t, "the third caller, after 6 s", third)
				time.Sleep(time.Second)
				if err := settled(t, "the third caller, after 7 s", third); err != nil {
					t.Fatalf("the third caller = %v, want the room", err)
				}
				if begun, cut := log.begun.Load(), log.cut.Load(); begun != 1 || cut != 0 {
					t.Fatalf("%d reads begun and %d cut off, want the one", begun, cut)
				}
				if head, _ := log.Head(bg, stormRoom(0)); head != 3 {
					t.Fatalf("the log has %d events, want 3: nobody waited for the write", head)
				}
				if n := rt.RoomLocks(); n != 0 {
					t.Fatalf("%d room locks are left", n)
				}
			})
		})
	}
}

// TestALoadThatNobodyWaitsFor: the only caller gives up, and comes back later. The room is there.
func TestALoadThatNobodyWaitsFor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rt, log, _ := loadRig(t, 1, 7*time.Second)
		ctx, cancel := context.WithTimeout(bg, gatewayWaits)
		defer cancel()
		if _, err := rt.Join(ctx, stormRoom(0)); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("the caller = %v, want its deadline", err)
		}
		if n := rt.RoomLocks(); n != 1 {
			t.Fatalf("%d room locks while the room is being read, want its own", n)
		}
		time.Sleep(3 * time.Second)
		began := time.Now()
		if err := <-joining(bg, rt, 0); err != nil || time.Since(began) != 0 {
			t.Fatalf("back again = %v after %v, want the room at once", err, time.Since(began))
		}
		if n := log.begun.Load(); n != 1 {
			t.Fatalf("the room was read %d times, want once", n)
		}
	})
}

// TestALoadLongerThanTheLease: the lease is kept until the room is there, although nobody has a stream on it, and then
// no longer. Otherwise the term would be over by then, and the next one would read the room again.
func TestALoadLongerThanTheLease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rt, log, co := loadRig(t, 1, 20*time.Second, roomruntime.WithLeaseTTL(6*time.Second))
		rt.Start()
		defer func() { _ = rt.Shutdown(bg) }()
		ctx, cancel := context.WithTimeout(bg, gatewayWaits)
		defer cancel()
		first := joining(ctx, rt, 0)
		time.Sleep(time.Second)
		term := rt.FencedEpoch(stormRoom(0))
		for range 18 {
			time.Sleep(time.Second)
			if _, ok, err := co.Claim(bg, stormRoom(0), "B", "", time.Now(), time.Second); ok || err != nil {
				t.Fatalf("another node's claim while the room is being read = %v, %v; want it refused", ok, err)
			}
		}
		if err := settled(t, "the first caller", first); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("the first caller = %v", err)
		}
		time.Sleep(2 * time.Second)
		if err := settled(t, "a caller after 21 s", joining(bg, rt, 0)); err != nil {
			t.Fatalf("a caller after 21 s = %v, want the room", err)
		}
		if n, now := log.begun.Load(), rt.FencedEpoch(stormRoom(0)); n != 1 || now != term {
			t.Fatalf("the room was read %d times, in term %d and now %d; want once, in one term", n, term, now)
		}
		time.Sleep(13 * time.Second)
		if _, held, _ := co.Current(bg, stormRoom(0), time.Now()); held {
			t.Fatal("the lease of a room that nobody reads or writes is still kept")
		}
	})
}

// TestALoadOfATermThatIsOver: the room goes to another node while it is being read, and its caller has gone. What was
// read is not kept.
func TestALoadOfATermThatIsOver(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rt, _, co := loadRig(t, 1, 7*time.Second)
		ctx, cancel := context.WithTimeout(bg, gatewayWaits)
		defer cancel()
		first := joining(ctx, rt, 0)
		time.Sleep(time.Second)
		if err := co.Release(bg, stormRoom(0), "A"); err != nil { // as if it had run out
			t.Fatal(err)
		}
		if _, ok, err := co.Claim(bg, stormRoom(0), "B", "", time.Now(), time.Hour); !ok || err != nil {
			t.Fatal(ok, err)
		}
		if s := rt.RenewOwned(bg); s.Lost != 1 {
			t.Fatalf("the pass = %+v, want the room lost", s)
		}
		second := joining(bg, rt, 0)
		time.Sleep(7 * time.Second)
		if err := settled(t, "the first caller", first); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("the first caller = %v", err)
		}
		if err := settled(t, "the second caller", second); !errors.Is(err, roomruntime.ErrNotOwner) {
			t.Fatalf("the second caller = %v, want ErrNotOwner", err)
		}
		if rooms, leases := rt.MaterializedRooms(), rt.LeaseRecords(); len(rooms) != 0 || len(leases) != 0 {
			t.Fatalf("the node keeps the rooms %v and the leases %v of a term that is over", rooms, leases)
		}
	})
}

// TestShutdownEndsALoad: nobody else would. One room is being read, and nobody waits for it any more; of two others that
// wait for a place, one has a caller and one has none.
func TestShutdownEndsALoad(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rt, log, co := loadRig(t, 3, time.Hour, roomruntime.WithRebuildParallelism(1))
		ctx, cancel := context.WithTimeout(bg, time.Second)
		defer cancel()
		gone := joining(ctx, rt, 0)
		synctest.Wait()
		goneToo, waits := joining(ctx, rt, 1), joining(bg, rt, 2)
		behind := joining(bg, rt, 0)
		time.Sleep(2 * time.Second)
		for _, c := range []<-chan error{gone, goneToo} {
			if err := settled(t, "a caller with a second", c); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("a caller with a second = %v", err)
			}
		}
		parked(t, "the caller of the room that waits for a place", waits)

		bound, cancel := context.WithTimeout(bg, time.Second)
		defer cancel()
		began := time.Now()
		if err := rt.Shutdown(bound); err != nil || time.Since(began) != 0 {
			t.Fatalf("Shutdown = %v after %v, want every lease handed back at once", err, time.Since(began))
		}
		for _, c := range []<-chan error{waits, behind} {
			if err := settled(t, "a caller that still waits", c); !errors.Is(err, roomruntime.ErrNotOwner) {
				t.Fatalf("a caller that still waits = %v, want ErrNotOwner", err)
			}
		}
		for i := range 3 {
			if l, held, _ := co.Current(bg, stormRoom(i), time.Now()); held {
				t.Errorf("%s is still leased to %s", stormRoom(i), l.Owner)
			}
		}
		if n := rt.RoomLocks(); n != 0 || log.begun.Load() != 1 {
			t.Errorf("%d room locks are left, and %d reads were begun; want 0 and 1", n, log.begun.Load())
		}
	})
}

// TestShutdownAndTheCallerOfALoad: the caller is still there, and is told to ask the next owner.
func TestShutdownAndTheCallerOfALoad(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rt, _, _ := loadRig(t, 1, time.Hour)
		reading := joining(bg, rt, 0)
		parked(t, "the caller", reading)
		if err := rt.Shutdown(bg); err != nil {
			t.Fatal(err)
		}
		if err := settled(t, "the caller", reading); !errors.Is(err, roomruntime.ErrNotOwner) {
			t.Fatalf("the caller = %v, want ErrNotOwner", err)
		}
	})
}

// TestALoadThatDoesNotEnd: it holds the room's lock, so it has a limit of its own. That reads as a store that does not
// answer, which it is, and not as the caller's deadline. The next request reads again.
func TestALoadThatDoesNotEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var said strings.Builder
		rt, log, _ := loadRig(t, 1, time.Hour, roomruntime.WithLogger(slog.New(slog.NewTextHandler(&said, nil))))
		began := time.Now()
		err := <-joining(bg, rt, 0)
		if !errors.Is(err, logstore.ErrUnavailable) || errors.Is(err, context.DeadlineExceeded) || time.Since(began) != 30*time.Second {
			t.Fatalf("the caller = %v after %v, want ErrUnavailable after 30 s", err, time.Since(began))
		}
		if !strings.Contains(said.String(), "not read from the log in time") || !strings.Contains(said.String(), stormRoom(0)) {
			t.Fatalf("the node's log says %q, want that the room was not read", said.String())
		}
		again := joining(bg, rt, 0)
		parked(t, "the next one", again)
		if n := log.begun.Load(); n != 2 {
			t.Fatalf("%d reads begun, want 2", n)
		}
		<-again
		<-joining(bg, rt, 0)
		if err := <-joining(bg, rt, 0); !errors.Is(err, logstore.ErrUnavailable) || log.begun.Load() != 3 {
			t.Fatalf("the fourth = %v after %d reads, want it held off: three were not answered", err, log.begun.Load())
		}
	})
}

// TestALoadThatPanics: the reading has no RPC server above it that would catch this. It may cost the room, and not the
// node with every other room on it.
func TestALoadThatPanics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rt, log, _ := loadRig(t, 1, time.Second)
		log.panics.Store(true)
		for i := range 3 {
			if err := <-joining(bg, rt, 0); err == nil || !strings.Contains(err.Error(), "an event that cannot be") {
				t.Fatalf("caller %d = %v, want what went wrong", i, err)
			}
		}
		if err := <-joining(bg, rt, 0); err == nil || log.begun.Load() != 3 {
			t.Fatalf("the next one = %v after %d reads, want it held off: three went wrong in a row", err, log.begun.Load())
		}
		log.panics.Store(false)
		time.Sleep(time.Minute)
		if err := <-joining(bg, rt, 0); err != nil {
			t.Fatalf("once it can be read = %v", err)
		}
		if n := rt.RoomLocks(); n != 0 {
			t.Fatalf("%d room locks are left", n)
		}
	})
}

// catchUpRig is loadRig with a room whose copy may lack its last event: an append was not answered. The next request reads
// what comes after the copy, and that takes as long as takes says.
func catchUpRig(t *testing.T, takes time.Duration, opts ...roomruntime.Option) (*roomruntime.Runtime, *slowReads, coord.Coordinator) {
	t.Helper()
	rt, log, co := loadRig(t, 1, 0, opts...)
	mustCommit(t, rt, stormRoom(0), "student", 1)
	log.loses.Store(true)
	if err := commitErr(bg, rt, stormRoom(0), "student", 2); !errors.Is(err, logstore.ErrUnavailable) {
		t.Fatalf("the append = %v, want no answer", err)
	}
	log.takes.Store(int64(takes))
	log.begun.Store(0)
	return rt, log, co
}

// TestACatchUpGoesOnToo: it is no other than the reading of a whole room.
func TestACatchUpGoesOnToo(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rt, log, _ := catchUpRig(t, 7*time.Second)
		ctx, cancel := context.WithTimeout(bg, gatewayWaits)
		defer cancel()
		if err := commitErr(ctx, rt, stormRoom(0), "student", 2); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("the caller = %v, want its deadline", err)
		}
		time.Sleep(3 * time.Second)
		if err := commitErr(bg, rt, stormRoom(0), "student", 2); err != nil || log.begun.Load() != 1 {
			t.Fatalf("the same write again = %v after %d reads, want it through after one", err, log.begun.Load())
		}
	})
}

// TestACatchUpThatDoesNotEnd: it holds the room's lock and its lease, so it has the same limit. After that the room can be
// had again, here once the store is well, or on another node once the lease has run out.
func TestACatchUpThatDoesNotEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rt, log, co := catchUpRig(t, time.Hour, roomruntime.WithLeaseTTL(6*time.Second))
		rt.Start()
		defer func() { _ = rt.Shutdown(bg) }()
		began := time.Now()
		err := commitErr(bg, rt, stormRoom(0), "student", 2)
		if !errors.Is(err, logstore.ErrUnavailable) || errors.Is(err, context.DeadlineExceeded) || time.Since(began) != 30*time.Second {
			t.Fatalf("the caller = %v after %v, want ErrUnavailable after 30 s", err, time.Since(began))
		}
		ctx, cancel := context.WithTimeout(bg, gatewayWaits)
		defer cancel()
		if err := commitErr(ctx, rt, stormRoom(0), "student", 2); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("the next one = %v, want its deadline", err)
		}
		time.Sleep(25*time.Second + 7*time.Second)
		if l, held, _ := co.Current(bg, stormRoom(0), time.Now()); held {
			t.Fatalf("%s still has the lease, 7 s after the last read was given up", l.Owner)
		}
		log.takes.Store(0)
		if err := commitErr(bg, rt, stormRoom(0), "student", 2); err != nil {
			t.Fatalf("once the store is well = %v", err)
		}
	})
}

// TestShutdownDuringACatchUp: its caller is told to ask the next owner, and the lease is handed back.
func TestShutdownDuringACatchUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rt, _, co := catchUpRig(t, time.Hour)
		write := async(func() error { return commitErr(bg, rt, stormRoom(0), "student", 2) })
		parked(t, "the write", write)
		if err := rt.Shutdown(bg); err != nil {
			t.Fatal(err)
		}
		if err := settled(t, "the write", write); !errors.Is(err, roomruntime.ErrNotOwner) {
			t.Fatalf("the write = %v, want ErrNotOwner", err)
		}
		if l, held, _ := co.Current(bg, stormRoom(0), time.Now()); held {
			t.Fatalf("%s still has the lease", l.Owner)
		}
	})
}

// TestARoomThatIsLostBeforeItIsRead: another node has taken it while it waited for a place. It is not read for nothing.
func TestARoomThatIsLostBeforeItIsRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rt, log, co := loadRig(t, 2, 10*time.Second, roomruntime.WithRebuildParallelism(1))
		first := joining(bg, rt, 0)
		parked(t, "the first room", first)
		second := joining(bg, rt, 1)
		parked(t, "the second room", second)
		if err := co.Release(bg, stormRoom(1), "A"); err != nil { // as if it had run out
			t.Fatal(err)
		}
		if _, ok, err := co.Claim(bg, stormRoom(1), "B", "", time.Now(), time.Hour); !ok || err != nil {
			t.Fatal(ok, err)
		}
		if s := rt.RenewOwned(bg); s.Lost != 1 || s.Renewed != 1 {
			t.Fatalf("the pass = %+v, want the second room lost and the first renewed", s)
		}
		time.Sleep(10 * time.Second)
		if err := settled(t, "the first room", first); err != nil {
			t.Fatalf("the first room = %v", err)
		}
		if err := settled(t, "the second room", second); !errors.Is(err, roomruntime.ErrNotOwner) || log.begun.Load() != 1 {
			t.Fatalf("the second room = %v after %d reads, want ErrNotOwner and only the first one read", err, log.begun.Load())
		}
	})
}

// TestARoomWithAStreamThatIsBeingRead: a pass renews it once.
func TestARoomWithAStreamThatIsBeingRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rt, _, _ := loadRig(t, 1, 7*time.Second)
		_, closeStream, err := rt.OpenStream(bg, stormRoom(0))
		if err != nil {
			t.Fatal(err)
		}
		defer closeStream()
		reading := joining(bg, rt, 0)
		parked(t, "the caller", reading)
		if s := rt.RenewOwned(bg); s.Renewed != 1 {
			t.Fatalf("the pass = %+v, want one lease renewed", s)
		}
		time.Sleep(7 * time.Second)
		if err := settled(t, "the caller", reading); err != nil {
			t.Fatal(err)
		}
	})
}
