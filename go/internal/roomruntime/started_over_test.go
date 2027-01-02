package roomruntime_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/fanout"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

// expiringLog is a log whose rooms can expire: expire puts an empty log in its place, as a store with
// retention does to a room nobody has written to for long enough.
type expiringLog struct {
	mu sync.Mutex
	logstore.LogStore
	reads, heads int
	beforeHead   func()            // if set, runs first in every Head
	beforeRead   func(from uint64) // if set, runs first in every Read
	afterRead    func(from uint64) // if set, runs last in every Read, before the caller has the answer
}

func (l *expiringLog) expire() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.LogStore = logstore.NewMemory()
}

// startOver has the room of rt expire and somebody write to it writes times.
func startOver(t *testing.T, log *expiringLog, rt *roomruntime.Runtime, writes uint64) {
	t.Helper()
	log.expire()
	if err := commitErr(bg, rt, "room", "student", 1); err != nil && !errors.Is(err, logstore.ErrConflict) {
		t.Errorf("the first write = %v, want ErrConflict, or none if the owner holds no copy", err)
	}
	for seq := range writes { // sent again, as a client does
		if ev, _, err := rt.Commit(bg, "room", "student", seq+1, kvBody("k", "new")); err != nil || (ev != nil && ev.GetRoomSeq() != seq+1) {
			t.Errorf("commit %d = %v, %v", seq+1, ev, err)
		}
	}
}

func (l *expiringLog) now() logstore.LogStore {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.LogStore
}

func (l *expiringLog) Append(ctx context.Context, room string, seq, epoch uint64, ev *aetherv1.Event) error {
	return l.now().Append(ctx, room, seq, epoch, ev)
}

func (l *expiringLog) Read(ctx context.Context, room string, from uint64) ([]*aetherv1.Event, error) {
	l.mu.Lock()
	l.reads++
	before, after := l.beforeRead, l.afterRead
	l.mu.Unlock()
	if before != nil {
		before(from)
	}
	evs, err := l.now().Read(ctx, room, from)
	if after != nil {
		after(from)
	}
	return evs, err
}

// once has the hook run in the next Read from that cursor, and in no other.
func (l *expiringLog) once(hook *func(uint64), cursor uint64, f func()) {
	l.mu.Lock()
	defer l.mu.Unlock()
	*hook = func(from uint64) {
		l.mu.Lock()
		if from != cursor || f == nil {
			l.mu.Unlock()
			return
		}
		g := f
		f = nil
		l.mu.Unlock()
		g()
	}
}

func (l *expiringLog) Head(ctx context.Context, room string) (uint64, error) {
	l.mu.Lock()
	l.heads++
	before := l.beforeHead
	l.mu.Unlock()
	if before != nil {
		before()
	}
	return l.now().Head(ctx, room)
}

// calls returns how many Reads and Heads there were since the last time.
func (l *expiringLog) calls() (reads, heads int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	reads, heads = l.reads, l.heads
	l.reads, l.heads = 0, 0
	return reads, heads
}

// TestReadersOfARoomThatStartsOverAreTold: a room expires while people have it open, and is then
// written to. The write is confirmed, at room_seq 1 of a new log. Everybody who reads the room holds a
// cursor of the old one, and must hear that instead of waiting: also when the old log was so short that
// the new one has passed the cursor by the next look.
func TestReadersOfARoomThatStartsOverAreTold(t *testing.T) {
	for _, old := range []int{1, 2, 50} {
		t.Run(fmt.Sprintf("after %d events", old), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				log := &expiringLog{LogStore: logstore.NewMemory()}
				rt := roomruntime.New(log, fanout.NewMemory(), roomruntime.WithManualRenewal())
				for seq := range uint64(old) {
					mustCommit(t, rt, "room", "teacher", seq+1)
				}
				var got []uint64
				reader := async(func() error {
					return rt.Tail(bg, "room", uint64(old), func(ev *aetherv1.Event) error {
						got = append(got, ev.GetRoomSeq())
						return nil
					})
				})
				parked(t, "the reader", reader)
				cursors := async(func() error {
					return rt.TailEphemeral(bg, "room", func(*aetherv1.Ephemeral) error { return nil })
				})
				parked(t, "the reader's cursor stream", cursors)

				log.expire()
				// The owner still has the room in memory, so its first write does not fit the new log.
				if err := commitErr(bg, rt, "room", "student", 1); !errors.Is(err, logstore.ErrConflict) {
					t.Fatalf("the first write = %v, want ErrConflict", err)
				}
				for seq := range uint64(3) { // sent again, as a client does, and two more in one go
					ev, applied, err := rt.Commit(bg, "room", "student", seq+1, kvBody("k", "new"))
					if err != nil || !applied || ev.GetRoomSeq() != seq+1 {
						t.Fatalf("commit %d = %v, applied %v, %v", seq+1, ev, applied, err)
					}
				}
				if err := settled(t, "the reader", reader); !errors.Is(err, logstore.ErrCursorAhead) {
					t.Fatalf("the reader ended with %v, want ErrCursorAhead", err)
				}
				if err := settled(t, "the cursor stream", cursors); !errors.Is(err, logstore.ErrCursorAhead) {
					t.Fatalf("the cursor stream ended with %v, want ErrCursorAhead", err)
				}
				if len(got) != 0 {
					t.Fatalf("the reader was given events %v of the new log for its old cursor", got)
				}

				// Whoever starts from a snapshot is fine, and is not sent away again.
				j, err := rt.Join(bg, "room")
				if err != nil || j.GetCurrentSeq() != 3 {
					t.Fatalf("a join = %v, %v; want the new log's 3 events", j, err)
				}
				fresh := async(func() error {
					return rt.Tail(bg, "room", 3, func(ev *aetherv1.Event) error {
						got = append(got, ev.GetRoomSeq())
						return errors.New("seen enough")
					})
				})
				parked(t, "a reader from the snapshot", fresh)
				mustCommit(t, rt, "room", "student", 4)
				if _ = settled(t, "the reader from the snapshot", fresh); len(got) != 1 || got[0] != 4 {
					t.Fatalf("the reader from the snapshot got %v, want event 4", got)
				}
			})
		})
	}
}

// TestAReadUnderWayWhenARoomStartsOverIsNotPassedOn: a reader at room_seq 1 is about to look again, and
// just then the room starts over and grows to 3. Its read then finds events 2 and 3, of the new log, which
// look like the next ones.
func TestAReadUnderWayWhenARoomStartsOverIsNotPassedOn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log := &expiringLog{LogStore: logstore.NewMemory()}
		rt := roomruntime.New(log, fanout.NewMemory(), roomruntime.WithManualRenewal(),
			roomruntime.WithTailPollInterval(time.Second))
		mustCommit(t, rt, "room", "teacher", 1)
		reader := async(func() error {
			return rt.Tail(bg, "room", 1, func(ev *aetherv1.Event) error {
				return fmt.Errorf("the reader was given room_seq %d of the new log", ev.GetRoomSeq())
			})
		})
		parked(t, "the reader", reader)
		log.once(&log.beforeRead, 1, func() { startOver(t, log, rt, 3) })
		time.Sleep(time.Second)
		if err := settled(t, "the reader", reader); !errors.Is(err, logstore.ErrCursorAhead) {
			t.Fatalf("the reader ended with %v, want ErrCursorAhead", err)
		}
	})
}

// TestAResumePastTheEndOfTheLogIsRefused: a reader comes back, perhaps to another node, with a cursor
// the room's log does not reach.
func TestAResumePastTheEndOfTheLogIsRefused(t *testing.T) {
	rt := roomruntime.New(logstore.NewMemory(), fanout.NewMemory())
	mustCommit(t, rt, "room", "x", 1)
	ready := false
	err := rt.Tail(bg, "room", 7, func(*aetherv1.Event) error { return nil },
		roomruntime.WithTailReady(func() error { ready = true; return nil }))
	if !errors.Is(err, logstore.ErrCursorAhead) || ready {
		t.Fatalf("a Tail from 7 with the head at 1 = %v (ready %v), want ErrCursorAhead and never ready", err, ready)
	}
}

// TestAConflictAloneSendsNobodyAway: an Append that fails makes the owner re-read the log. If the log
// is as long as it was, or longer, nothing has started over.
func TestAConflictAloneSendsNobodyAway(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newLockRig()
		mustCommit(t, n.Runtime, "room", "x", 1)
		ended, done, err := n.OpenStream(bg, "room")
		if err != nil {
			t.Fatal(err)
		}
		defer done()
		n.g.arm("append", "room")
		ctx, cancel := context.WithCancel(bg)
		commit := async(func() error { return commitErr(ctx, n.Runtime, "room", "x", 2) })
		parked(t, "the commit", commit)
		cancel()
		if err := settled(t, "the commit", commit); !errors.Is(err, context.Canceled) {
			t.Fatalf("the commit = %v", err)
		}
		if j, err := n.Join(bg, "room"); err != nil || j.GetCurrentSeq() != 1 {
			t.Fatalf("a join = %v, %v", j, err)
		}
		select {
		case <-ended:
			t.Fatal("the reader was sent away from a room that did not start over")
		default:
		}
	})
}

// TestAnOwnerThatHeldNoCopyTellsItsReaders: a node that only serves readers never builds the room, so
// it has no copy to miss anything from. The first write after the room expired is then taken at once,
// and the readers must hear before they are given it.
func TestAnOwnerThatHeldNoCopyTellsItsReaders(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log := &expiringLog{LogStore: logstore.NewMemory()}
		mustCommit(t, roomruntime.New(log, fanout.NewMemory()), "room", "teacher", 1)
		// The next owner; a reader comes to it with cursor 0, so what it was given is not what it asked from.
		rt := roomruntime.New(log, fanout.NewMemory(), roomruntime.WithManualRenewal())
		var got []string
		reader := async(func() error {
			return rt.Tail(bg, "room", 0, func(ev *aetherv1.Event) error {
				got = append(got, ev.GetOriginClientId())
				return nil
			})
		})
		parked(t, "the reader", reader)

		log.expire()
		mustCommit(t, rt, "room", "student", 1)
		if err := settled(t, "the reader", reader); !errors.Is(err, logstore.ErrCursorAhead) {
			t.Fatalf("the reader ended with %v, want ErrCursorAhead", err)
		}
		if len(got) != 1 || got[0] != "teacher" {
			t.Fatalf("the reader was given events of %v, want the teacher's one of the old log", got)
		}
	})
}

// TestJoinChecksItsCopyWhenAsked: a room expires while it is open and nobody writes. The node still has
// its copy, and Join answers from that. For a client that is back because its cursor is past the log,
// that would be the old state once more, and the client would be sent away again, over and over.
func TestJoinChecksItsCopyWhenAsked(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log := &expiringLog{LogStore: logstore.NewMemory()}
		rt := roomruntime.New(log, fanout.NewMemory(), roomruntime.WithManualRenewal())
		for seq := range uint64(3) {
			mustCommit(t, rt, "room", "teacher", seq+1)
		}
		reader := async(func() error {
			return rt.Tail(bg, "room", 3, func(*aetherv1.Event) error { return nil })
		})
		parked(t, "the reader", reader)
		join := func(head, want uint64) {
			t.Helper()
			j, err := rt.Join(bg, "room", roomruntime.CheckCopy(head))
			if err != nil || j.GetCurrentSeq() != want || (want == 0) != (len(j.GetSnapshot().GetState().GetEntries()) == 0) {
				t.Fatalf("a checked join = %v, %v; want the log's %d events", j, err, want)
			}
		}
		_, _ = log.calls()
		if _, err := rt.Join(bg, "room"); err != nil {
			t.Fatal(err)
		}
		if reads, heads := log.calls(); reads != 0 || heads != 0 {
			t.Fatalf("a plain join of a room in memory did %d reads and %d heads, want none", reads, heads)
		}
		// The log agrees: nothing changes for the reader, and the copy stays. It takes another look at the
		// log only if the caller saw it shorter than the copy (somebody has written since).
		for head, looks := range map[uint64]int{2: 1, 3: 0, 4: 0} {
			join(head, 3)
			parked(t, "the reader", reader)
			if reads, heads := log.calls(); reads != 0 || heads != looks {
				t.Fatalf("a join checked against %d did %d reads and %d heads, want 0 and %d", head, reads, heads, looks)
			}
		}

		log.expire()
		join(0, 0)
		if err := settled(t, "the reader", reader); !errors.Is(err, logstore.ErrCursorAhead) {
			t.Fatalf("the reader ended with %v, want ErrCursorAhead", err)
		}
		mustCommit(t, rt, "room", "student", 1)
		join(0, 1)
	})
}

// TestACursorNobodyWasGivenEndsNoStream: a client can ask from any room_seq it likes. That is refused,
// and is no reason to send the room's other readers away when the room is next rebuilt.
func TestACursorNobodyWasGivenEndsNoStream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newLockRig()
		mustCommit(t, n.Runtime, "room", "x", 1)
		rctx, leave := context.WithCancel(bg)
		reader := async(func() error {
			return n.Tail(rctx, "room", 1, func(*aetherv1.Event) error { return nil })
		})
		parked(t, "the reader", reader)
		if err := n.Tail(bg, "room", 1<<60, func(*aetherv1.Event) error { return nil }); !errors.Is(err, logstore.ErrCursorAhead) {
			t.Fatalf("a Tail from nowhere = %v, want ErrCursorAhead", err)
		}
		ctx, cancel := context.WithCancel(bg) // an Append that does not answer makes the owner rebuild
		open := n.g.arm("append", "room")
		commit := async(func() error { return commitErr(ctx, n.Runtime, "room", "x", 2) })
		parked(t, "the commit", commit)
		cancel()
		_ = settled(t, "the commit", commit)
		open()
		mustCommit(t, n.Runtime, "room", "y", 1)
		parked(t, "the reader", reader)
		leave()
		if err := settled(t, "the reader", reader); !errors.Is(err, context.Canceled) {
			t.Fatalf("the reader ended with %v, want its own cancel", err)
		}
	})
}

func wantReaches(t *testing.T, rt *roomruntime.Runtime, cursor, wantHead uint64, want bool) {
	t.Helper()
	if head, ok, err := rt.Reaches(bg, "room", cursor); err != nil || head != wantHead || ok != want {
		t.Fatalf("Reaches(%d) = %d, %v, %v; want %d, %v", cursor, head, ok, err, wantHead, want)
	}
}

// TestAnOwnerRemembersThatARoomStartedOver: by the time a reader is back, the new log may have passed its
// cursor, and then the two numbers say "go on". The owner has to know better, whichever way it found
// out: from its copy, from its readers, or from a reader's own look at the log.
func TestAnOwnerRemembersThatARoomStartedOver(t *testing.T) {
	const poll = time.Second
	read := func(rt *roomruntime.Runtime, from uint64) <-chan error {
		return async(func() error { return rt.Tail(bg, "room", from, func(*aetherv1.Event) error { return nil }) })
	}
	for name, run := range map[string]func(t *testing.T, log *expiringLog, rt *roomruntime.Runtime){
		"a write finds out, nobody is reading": func(t *testing.T, log *expiringLog, rt *roomruntime.Runtime) {
			mustCommit(t, rt, "room", "teacher", 1)
			startOver(t, log, rt, 3)
		},
		"a write finds out, the owner has readers and no copy": func(t *testing.T, log *expiringLog, rt *roomruntime.Runtime) {
			mustCommit(t, roomruntime.New(log, fanout.NewMemory()), "room", "teacher", 1)
			r := read(rt, 0)
			parked(t, "the reader", r)
			startOver(t, log, rt, 3)
			_ = settled(t, "the reader", r)
		},
		"a reader finds out, and leaves before anybody writes": func(t *testing.T, log *expiringLog, rt *roomruntime.Runtime) {
			mustCommit(t, roomruntime.New(log, fanout.NewMemory()), "room", "teacher", 1)
			r := read(rt, 1)
			parked(t, "the reader", r)
			log.expire()
			time.Sleep(poll)
			if err := settled(t, "the reader", r); !errors.Is(err, logstore.ErrCursorAhead) {
				t.Fatalf("the reader ended with %v", err)
			}
			startOver(t, log, rt, 3)
		},
		"a client that comes back finds out, nobody is reading": func(t *testing.T, log *expiringLog, rt *roomruntime.Runtime) {
			mustCommit(t, rt, "room", "teacher", 1)
			log.expire()
			wantReaches(t, rt, 1, 0, false)
			if j, err := rt.Join(bg, "room", roomruntime.CheckCopy(0)); err != nil || j.GetCurrentSeq() != 0 {
				t.Fatalf("a checked join = %v, %v; want the empty room", j, err)
			}
			for seq := range uint64(3) {
				mustCommit(t, rt, "room", "student", seq+1)
			}
		},
		"a write finds out in a new term": func(t *testing.T, log *expiringLog, rt *roomruntime.Runtime) {
			mustCommit(t, rt, "room", "teacher", 1)
			time.Sleep(testTTL / 2) // the lease is due for a Renew: the owner asks, and hears of a new term
			log.expire()
			time.Sleep(2 * testTTL)
			for seq := range uint64(3) {
				mustCommit(t, rt, "room", "student", seq+1)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				log := &expiringLog{LogStore: logstore.NewMemory()}
				rt := roomruntime.New(log, fanout.NewMemory(), roomruntime.WithManualRenewal(),
					roomruntime.WithTailPollInterval(poll), roomruntime.WithLeaseTTL(testTTL))
				run(t, log, rt)
				time.Sleep(time.Minute)
				rt.RenewOwned(bg) // a pass keeps it
				wantReaches(t, rt, 1, 3, false)
				wantReaches(t, rt, 3, 3, false) // it cannot know whose cursor this is
				if _, ok, err := rt.Reaches(bg, "another room", 0); err != nil || !ok {
					t.Fatalf("another room is affected: %v, %v", ok, err)
				}
				time.Sleep(time.Hour)
				wantReaches(t, rt, 3, 3, true)
				if n := rt.StartedOverRooms(); n != 1 {
					t.Fatalf("%d rooms remembered, want 1", n)
				}
				rt.RenewOwned(bg) // a pass forgets it for good
				if n := rt.StartedOverRooms(); n != 0 {
					t.Fatalf("%d rooms still remembered after an hour and a pass", n)
				}
			})
		})
	}
}

// TestARoomThatStartsOverWhileACursorIsChecked: the owner is asked about a cursor, and before its look at
// the log is through, the room has started over and passed the cursor.
func TestARoomThatStartsOverWhileACursorIsChecked(t *testing.T) {
	log := &expiringLog{LogStore: logstore.NewMemory()}
	rt := roomruntime.New(log, fanout.NewMemory())
	mustCommit(t, rt, "room", "teacher", 1)
	log.beforeHead = sync.OnceFunc(func() { startOver(t, log, rt, 3) })
	wantReaches(t, rt, 1, 3, false)
}

// TestAnOrdinaryRebuildIsNoStartOver: an Append with an unknown outcome makes the owner read the log
// again. Here the write lands after that read, and a reader is given it before the owner compares: the
// reader is then further than the rebuilt copy, and still nothing has started over.
func TestAnOrdinaryRebuildIsNoStartOver(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log := &expiringLog{LogStore: logstore.NewMemory()}
		rt := roomruntime.New(log, fanout.NewMemory(), roomruntime.WithManualRenewal(),
			roomruntime.WithTailPollInterval(time.Second), roomruntime.WithLeaseTTL(time.Hour))
		mustCommit(t, roomruntime.New(log, fanout.NewMemory()), "room", "teacher", 1)
		ctx, leave := context.WithCancel(bg)
		var got atomic.Uint64
		reader := async(func() error {
			return rt.Tail(ctx, "room", 1, func(ev *aetherv1.Event) error { got.Store(ev.GetRoomSeq()); return nil })
		})
		parked(t, "the reader", reader)
		log.once(&log.afterRead, 0, func() {
			late := &aetherv1.Event{RoomId: "room", RoomSeq: 2, OriginClientId: "late", OriginClientSeq: 1, Body: kvBody("k", "late")}
			if err := log.Append(bg, "room", 2, 1<<40, late); err != nil {
				t.Errorf("the late write: %v", err)
			}
			time.Sleep(2 * time.Second) // the reader's poll
			if got.Load() != 2 {
				t.Errorf("the reader is at %d, want 2: this tests nothing", got.Load())
			}
		})
		if _, err := rt.Join(bg, "room"); err != nil {
			t.Fatal(err)
		}
		parked(t, "the reader", reader)
		wantReaches(t, rt, 2, 2, true)
		leave()
		_ = settled(t, "the reader", reader)
	})
}

// TestALateReaderEndsNoStreamOfTheNewLog: one reader's look at the log is still on its way back when the
// room has started over and somebody has joined the new one. What it then hears is old news.
func TestALateReaderEndsNoStreamOfTheNewLog(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log := &expiringLog{LogStore: logstore.NewMemory()}
		rt := roomruntime.New(log, fanout.NewMemory(), roomruntime.WithManualRenewal(),
			roomruntime.WithTailPollInterval(time.Second), roomruntime.WithLeaseTTL(time.Hour))
		for seq := range uint64(5) {
			mustCommit(t, rt, "room", "teacher", seq+1)
		}
		late := async(func() error {
			return rt.Tail(bg, "room", 5, func(*aetherv1.Event) error { return nil })
		})
		parked(t, "the late reader", late)
		ctx, leave := context.WithCancel(bg)
		var fresh <-chan error
		log.once(&log.afterRead, 5, func() {
			startOver(t, log, rt, 2)
			fresh = async(func() error {
				return rt.Tail(ctx, "room", 2, func(*aetherv1.Event) error { return nil })
			})
			time.Sleep(10 * time.Millisecond) // it is reading
		})
		log.expire()
		time.Sleep(time.Second + 100*time.Millisecond) // its poll, and what happens meanwhile
		if err := settled(t, "the late reader", late); !errors.Is(err, logstore.ErrCursorAhead) {
			t.Fatalf("the late reader ended with %v", err)
		}
		parked(t, "the reader of the new log", fresh)
		leave()
		_ = settled(t, "the reader of the new log", fresh)
	})
}

// A cursor is given out, the room starts over, and the new log passes the cursor before the stream from it is
// opened. Nothing in the numbers shows that, but the mark that was given out with the cursor does.
func TestAStreamOpenedAfterTheRoomStartedOverIsRefused(t *testing.T) {
	log := &expiringLog{LogStore: logstore.NewMemory()}
	rt := roomruntime.New(log, fanout.NewMemory(), roomruntime.WithManualRenewal())
	mustCommit(t, rt, "room", "teacher", 1)
	before := rt.LogMark("room")
	startOver(t, log, rt, 3)
	after := rt.LogMark("room")
	if before != 0 || after == 0 {
		t.Fatalf("the marks are %d and %d, want 0 and another", before, after)
	}
	other := roomruntime.New(log, fanout.NewMemory(), roomruntime.WithManualRenewal(), roomruntime.WithNodeID("other")) // it saw nothing
	stop := errors.New("that was the last one")
	for _, tc := range []struct {
		name string
		rt   *roomruntime.Runtime
		from uint64
		mark *uint64
		want []uint64 // nil: refused
	}{
		{"from the old log", rt, 1, &before, nil},
		{"from the new log", rt, 1, &after, []uint64{2, 3}},
		{"from the start", rt, 0, &before, []uint64{1, 2, 3}},
		{"with no mark, as an older gateway", rt, 1, nil, []uint64{2, 3}},
		{"at an owner that cannot know", other, 1, &after, []uint64{2, 3}},
	} {
		var got []uint64
		ready := false
		err := tc.rt.Tail(bg, "room", tc.from, func(ev *aetherv1.Event) error {
			if got = append(got, ev.GetRoomSeq()); ev.GetRoomSeq() == 3 {
				return stop
			}
			return nil
		}, roomruntime.WithLogMark(tc.mark), roomruntime.WithTailReady(func() error { ready = true; return nil }))
		switch {
		case tc.want == nil && (!errors.Is(err, logstore.ErrCursorAhead) || got != nil || ready):
			t.Errorf("%s: %v, ready %v, and then %v; want ErrCursorAhead and nothing", tc.name, got, ready, err)
		case tc.want != nil && (!errors.Is(err, stop) || !slices.Equal(got, tc.want)):
			t.Errorf("%s: %v, and then %v; want %v", tc.name, got, err, tc.want)
		}
	}
}
