package roomruntime_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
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
	beforeRead   func(from uint64) // if set, runs first in every Read
}

func (l *expiringLog) expire() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.LogStore = logstore.NewMemory()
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
	before := l.beforeRead
	l.mu.Unlock()
	if before != nil {
		before(from)
	}
	return l.now().Read(ctx, room, from)
}

func (l *expiringLog) Head(ctx context.Context, room string) (uint64, error) {
	l.mu.Lock()
	l.heads++
	l.mu.Unlock()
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
		log.mu.Lock()
		var once bool
		log.beforeRead = func(from uint64) {
			if from == 0 || once { // the owner's own reads
				return
			}
			once = true
			log.expire()
			_ = commitErr(bg, rt, "room", "student", 1) // the conflict that makes the owner look
			for seq := range uint64(3) {
				mustCommit(t, rt, "room", "student", seq+1)
			}
		}
		log.mu.Unlock()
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
		join := func(want uint64) {
			t.Helper()
			j, err := rt.Join(bg, "room", roomruntime.CheckCopy())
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
		join(3) // the log agrees: nothing changes for the reader, and the copy stays
		parked(t, "the reader", reader)
		if reads, heads := log.calls(); reads != 0 || heads != 1 {
			t.Fatalf("a checked join did %d reads and %d heads, want one head", reads, heads)
		}

		log.expire()
		join(0)
		if err := settled(t, "the reader", reader); !errors.Is(err, logstore.ErrCursorAhead) {
			t.Fatalf("the reader ended with %v, want ErrCursorAhead", err)
		}
		mustCommit(t, rt, "room", "student", 1)
		join(1)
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
