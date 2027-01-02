package roomruntime_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/fanout"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/roomcore"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

// tape is a log that also keeps every event it took, so that a test can hold a room against all that was
// ever written to it, whatever its owner dropped since.
type tape struct {
	logstore.LogStore
	mu     sync.Mutex
	events map[string][]*aetherv1.Event
}

func newTape(log logstore.LogStore) *tape {
	return &tape{LogStore: log, events: map[string][]*aetherv1.Event{}}
}

func (l *tape) Append(ctx context.Context, room string, seq, epoch uint64, ev *aetherv1.Event) error {
	if err := l.LogStore.Append(ctx, room, seq, epoch, ev); err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events[room] = append(l.events[room], proto.CloneOf(ev))
	return nil
}

func (l *tape) all(room string) []*aetherv1.Event {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.events[room]
}

// wantWhole fails unless the node serves the room as everything ever written to it makes it, and still knows
// every write of every client.
func (l *tape) wantWhole(t *testing.T, rt *roomruntime.Runtime, room string) {
	t.Helper()
	want := roomcore.RestoreAndReplay(roomcore.Snapshot{}, l.all(room)).Snapshot()
	for client, mark := range want.Dedup {
		joined, err := rt.Join(bg, room, roomruntime.ForClient(client))
		if err != nil {
			t.Fatalf("join %s: %v", room, err)
		}
		if got := joined.GetSnapshot(); got.GetRoomSeq() != want.RoomSeq || !proto.Equal(got.GetState(), want.State) {
			t.Fatalf("%s is served at %d as %v\nits log makes it, at %d, %v", room, got.GetRoomSeq(), got.GetState(), want.RoomSeq, want.State)
		}
		if got := joined.GetLastClientSeq(); got != mark {
			t.Fatalf("%s: the mark of %s is %d, want %d", room, client, got, mark)
		}
	}
}

// snapLog counts and can spoil what the owner does with snapshots.
type snapLog struct {
	logstore.LogStore
	mu sync.Mutex
	// before and after run around each of the three steps; an error from either is the answer. With after, the
	// step has landed and only the answer is lost.
	before, after func(ctx context.Context, step string, seq uint64) error
	// read, if set, may spoil a snapshot on its way back.
	read   func(blob []byte, seq uint64) []byte
	torn   uint64 // if set, every snapshot from this room_seq on misses a part
	most   int    // events in the longest Read
	floors int    // questions for the floor
}

func (l *snapLog) step(ctx context.Context, step string, seq uint64, do func() error) error {
	if l.before != nil {
		if err := l.before(ctx, step, seq); err != nil {
			return err
		}
	}
	if err := do(); err != nil {
		return err
	}
	if l.after != nil {
		return l.after(ctx, step, seq)
	}
	return nil
}

func (l *snapLog) WriteSnapshot(ctx context.Context, room string, seq, epoch uint64, data []byte) error {
	return l.step(ctx, "write", seq, func() error { return l.LogStore.WriteSnapshot(ctx, room, seq, epoch, data) })
}

func (l *snapLog) PruneSnapshots(ctx context.Context, room string, keep int, epoch uint64) (kept []uint64, err error) {
	err = l.step(ctx, "prune", 0, func() (err error) { kept, err = l.LogStore.PruneSnapshots(ctx, room, keep, epoch); return err })
	return kept, err
}

func (l *snapLog) Compact(ctx context.Context, room string, floor, epoch uint64) error {
	return l.step(ctx, "compact", floor, func() error { return l.LogStore.Compact(ctx, room, floor, epoch) })
}

func (l *snapLog) ReadSnapshotBefore(ctx context.Context, room string, before uint64) ([]byte, uint64, bool, error) {
	blob, seq, ok, err := l.LogStore.ReadSnapshotBefore(ctx, room, before)
	if ok && l.torn != 0 && seq >= l.torn {
		return nil, seq, false, logstore.ErrBrokenSnapshot
	}
	if ok && l.read != nil {
		blob = l.read(blob, seq)
	}
	return blob, seq, ok, err
}

func (l *snapLog) Floor(ctx context.Context, room string) (uint64, error) {
	l.mu.Lock()
	l.floors++
	l.mu.Unlock()
	return l.LogStore.Floor(ctx, room)
}

func (l *snapLog) Read(ctx context.Context, room string, from uint64) ([]*aetherv1.Event, error) {
	events, err := l.LogStore.Read(ctx, room, from)
	l.mu.Lock()
	defer l.mu.Unlock()
	l.most = max(l.most, len(events))
	return events, err
}

// snapRig is a store and a coordinator for several nodes.
type snapRig struct {
	mem   *logstore.Memory
	tape  *tape
	log   *snapLog
	coord coord.Coordinator
}

func newSnapRig() *snapRig {
	mem := logstore.NewMemory()
	l := &snapLog{LogStore: mem}
	return &snapRig{mem: mem, tape: newTape(l), log: l, coord: coord.NewMemory()}
}

// node is one that writes its snapshots before Commit returns.
func (s *snapRig) node(id string, opts ...roomruntime.Option) *roomruntime.Runtime {
	return roomruntime.New(s.tape, fanout.NewMemory(), append([]roomruntime.Option{
		roomruntime.WithNodeID(id), roomruntime.WithAddr(id + ":7001"), roomruntime.WithCoordinator(s.coord),
		roomruntime.WithManualRenewal(), roomruntime.WithSnapshotsAtOnce(),
	}, opts...)...)
}

// kept returns the room_seqs of the room's snapshots, newest first.
func (s *snapRig) kept(t *testing.T, room string) (seqs []uint64) {
	t.Helper()
	for before := uint64(1 << 62); ; {
		_, seq, ok, err := s.mem.ReadSnapshotBefore(bg, room, before)
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			return seqs
		}
		seqs, before = append(seqs, seq), seq
	}
}

func (s *snapRig) floor(t *testing.T, room string) uint64 {
	t.Helper()
	floor, err := s.mem.Floor(bg, room)
	if err != nil {
		t.Fatal(err)
	}
	return floor
}

// commits has n clients take turns to write, going on where they were.
func commits(t *testing.T, rt *roomruntime.Runtime, room string, clients, each int, from uint64) {
	t.Helper()
	for i := range uint64(each) {
		for c := range clients {
			client := fmt.Sprint("client-", c)
			body := kvBody(fmt.Sprint("key-", (int(i)+c)%7), fmt.Sprint(client, "/", from+i))
			if _, applied, err := rt.Commit(bg, room, client, from+i, body); err != nil || !applied {
				t.Fatalf("%s/%d: applied %v, %v", client, from+i, applied, err)
			}
		}
	}
}

func handOver(t *testing.T, rt *roomruntime.Runtime, room string) {
	t.Helper()
	if err := rt.Release(bg, room); err != nil {
		t.Fatal(err)
	}
}

// A class of any length keeps its last 200 to 300 events and three snapshots, and the next owner reads no
// more than the last hundred to have all of it.
func TestSnapshotsKeepTheLogOfALongClassShort(t *testing.T) {
	s := newSnapRig()
	a := s.node("A")
	commits(t, a, "room", 5, 250, 1)
	if got := fmt.Sprint(s.kept(t, "room")); got != "[1200 1100 1000]" {
		t.Fatalf("the room keeps the snapshots %s", got)
	}
	if got := s.floor(t, "room"); got != 1000 {
		t.Fatalf("the log is kept from %d", got)
	}
	if got, want := a.SnapshotCounters(), (roomruntime.SnapshotCounters{Written: 12}); got != want {
		t.Fatalf("counted %+v, want %+v", got, want)
	}
	handOver(t, a, "room")

	s.log.most = 0
	b := s.node("B")
	s.tape.wantWhole(t, b, "room")
	if s.log.most != 50 {
		t.Fatalf("the next owner read %d events at once, want the 50 after the last snapshot", s.log.most)
	}
	// Every client goes on, and nothing it sends again counts twice.
	if _, applied, err := b.Commit(bg, "room", "client-3", 250, kvBody("key-0", "again")); err != nil || applied {
		t.Fatalf("a repeat: applied %v, %v", applied, err)
	}
	commits(t, b, "room", 5, 10, 251) // event 1,300 is due for the next one
	if got := s.kept(t, "room")[0]; got != 1300 {
		t.Fatalf("the newest snapshot is at %d: the new owner did not count on", got)
	}
	s.tape.wantWhole(t, b, "room")
}

// Few large events weigh as much as many small ones.
func TestASnapshotIsAlsoDueByTheSizeOfTheEvents(t *testing.T) {
	s := newSnapRig()
	rt := s.node("A", roomruntime.WithSnapshotBytes(10_000), roomruntime.WithSnapshotEvery(0))
	for i := range uint64(12) {
		if _, _, err := rt.Commit(bg, "room", "x", i+1, kvBody("k", strings.Repeat("x", 3_000))); err != nil {
			t.Fatal(err)
		}
	}
	if got := fmt.Sprint(s.kept(t, "room")); got != "[12 8 4]" {
		t.Fatalf("snapshots %s, want one after every 10,000 bytes", got)
	}
	// What a new owner has to replay counts as well.
	for i := range uint64(2) {
		if _, _, err := rt.Commit(bg, "room", "x", i+13, kvBody("k", strings.Repeat("x", 3_000))); err != nil {
			t.Fatal(err)
		}
	}
	handOver(t, rt, "room")
	b := s.node("B", roomruntime.WithSnapshotBytes(10_000), roomruntime.WithSnapshotEvery(0))
	for i := range uint64(2) {
		if _, _, err := b.Commit(bg, "room", "x", i+15, kvBody("k", strings.Repeat("x", 3_000))); err != nil {
			t.Fatal(err)
		}
	}
	if got := s.kept(t, "room")[0]; got != 16 {
		t.Fatalf("the newest snapshot is at %d, want 16", got)
	}
}

// What rotted in the store is noticed and passed over for the snapshot before it, and in the end for the whole
// log. When none of it is left, nothing is served: part of a room must not pass for the room.
func TestARoomIsRestoredPastASnapshotThatCannotBeRead(t *testing.T) {
	rot := func(newer uint64) func([]byte, uint64) []byte {
		return func(blob []byte, seq uint64) []byte {
			if seq < newer {
				return blob
			}
			blob = append([]byte{}, blob...)
			blob[len(blob)/2] ^= 0x10
			return blob
		}
	}
	for _, tc := range []struct {
		name   string
		events int
		read   func([]byte, uint64) []byte
		torn   uint64
		want   error
	}{
		{"the newest", 450, rot(400), 0, nil},
		{"all but the oldest", 450, rot(300), 0, nil},
		{"all, and the log is whole", 250, rot(0), 0, nil},
		{"all, and the log is not", 450, rot(0), 0, roomruntime.ErrRoomUnrecoverable},
		{"one is empty", 450, func(_ []byte, seq uint64) []byte {
			if seq == 400 {
				return nil
			}
			return rot(1000)(nil, seq)
		}, 0, roomruntime.ErrRoomUnrecoverable},
		{"the newest misses a part", 450, nil, 400, nil},
		{"the newest misses a part, and the one before has rotted", 450, rot(300), 400, nil},
		{"all miss a part, and the log is whole", 250, nil, 1, nil},
		{"all miss a part, and the log is not", 450, nil, 1, roomruntime.ErrRoomUnrecoverable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newSnapRig()
			a := s.node("A")
			commits(t, a, "room", 1, tc.events, 1)
			handOver(t, a, "room")
			s.log.read, s.log.torn = tc.read, tc.torn
			b := s.node("B")
			if tc.want == nil {
				s.tape.wantWhole(t, b, "room")
				return
			}
			if joined, err := b.Join(bg, "room"); !errors.Is(err, tc.want) {
				t.Fatalf("join = %v, %v; want %v", joined, err, tc.want)
			}
			if _, applied, err := b.Commit(bg, "room", "x", 1, kvBody("k", "v")); !errors.Is(err, tc.want) || applied {
				t.Fatalf("commit = %v, %v; want %v", applied, err, tc.want)
			}
			if head, _ := s.mem.Head(bg, "room"); head != uint64(tc.events) {
				t.Fatalf("something was written to a room that cannot be read: the head is %d", head)
			}
		})
	}
}

// The owner dies at each step of making a snapshot, with the step done and with it not done. The next one has
// the whole room every time, and goes on making snapshots.
func TestAnOwnerThatDiesWhileItMakesASnapshotLosesNothing(t *testing.T) {
	dead := errors.New("the owner is dead")
	for nth := range 9 { // three steps for each of the last three snapshots
		for _, landed := range []bool{false, true} {
			t.Run(fmt.Sprintf("step %d, landed %v", nth+1, landed), func(t *testing.T) {
				s := newSnapRig()
				opts := []roomruntime.Option{roomruntime.WithSnapshotEvery(10), roomruntime.WithSnapshotKeep(2)}
				a := s.node("A", opts...)
				commits(t, a, "room", 1, 25, 1)
				var steps int
				die := func(context.Context, string, uint64) error {
					if steps++; steps > nth {
						return dead
					}
					return nil
				}
				if landed {
					s.log.after = die
				} else {
					s.log.before = die
				}
				commits(t, a, "room", 1, 30, 26)
				if steps <= nth {
					t.Fatalf("the owner made only %d steps", steps)
				}
				s.log.before, s.log.after = nil, nil

				handOver(t, a, "room")
				b := s.node("B", opts...)
				s.tape.wantWhole(t, b, "room")
				commits(t, b, "room", 1, 20, 56)
				s.tape.wantWhole(t, b, "room")
				if got := s.kept(t, "room"); len(got) != 2 || got[0] < 60 || s.floor(t, "room") != got[1] {
					t.Fatalf("the next owner keeps %v, with the log from %d", got, s.floor(t, "room"))
				}
			})
		}
	}
}

// An owner that was replaced while it made a snapshot changes nothing any more.
func TestAReplacedOwnerLeavesSnapshotsAndLogAlone(t *testing.T) {
	for _, step := range []string{"write", "prune", "compact"} {
		t.Run(step, func(t *testing.T) {
			s := newSnapRig()
			clk := &fakeClock{t: time.Unix(1000, 0)}
			opts := []roomruntime.Option{
				roomruntime.WithSnapshotEvery(10), roomruntime.WithSnapshotKeep(2),
				roomruntime.WithClock(clk.now), roomruntime.WithLeaseTTL(testTTL),
			}
			a := s.node("A", opts...)
			commits(t, a, "room", 1, 39, 1)
			b := s.node("B", opts...)
			var kept, keptAfter []uint64
			var floor uint64
			s.log.before = func(_ context.Context, now string, _ uint64) error {
				if now == step { // A freezes here, and B takes the room over and makes a snapshot of its own
					s.log.before = nil
					clk.advance(testTTL + time.Second)
					commits(t, b, "room", 1, 15, 41)
					kept, floor = s.kept(t, "room"), s.floor(t, "room")
				}
				return nil
			}
			commits(t, a, "room", 1, 1, 40)
			if keptAfter = s.kept(t, "room"); fmt.Sprint(keptAfter) != fmt.Sprint(kept) || s.floor(t, "room") != floor {
				t.Fatalf("B had %v from %d. Once A woke up it is %v from %d", kept, floor, keptAfter, s.floor(t, "room"))
			}
			if kept == nil || kept[0] < 50 {
				t.Fatalf("B kept %v: it never made a snapshot of its own", kept)
			}
			wantFailed := uint64(0)
			if step == "write" {
				wantFailed = 1
			}
			if got := a.SnapshotCounters().Failed; got != wantFailed {
				t.Fatalf("A counts %d failed snapshots, want %d", got, wantFailed)
			}
			s.tape.wantWhole(t, b, "room")
		})
	}
}

// A store that does not take a snapshot is not asked again with every commit, and the class does not notice.
func TestAFailedSnapshotIsTriedAgainLater(t *testing.T) {
	s := newSnapRig()
	rt := s.node("A", roomruntime.WithSnapshotEvery(20))
	var tried []uint64
	s.log.before = func(_ context.Context, step string, seq uint64) error {
		if step != "write" {
			return nil
		}
		if tried = append(tried, seq); len(tried) < 3 {
			return logstore.ErrUnavailable
		}
		return nil
	}
	commits(t, rt, "room", 1, 55, 1)
	if got := fmt.Sprint(tried); got != "[20 25 30 50]" {
		t.Fatalf("tried at %s", got)
	}
	if got, want := rt.SnapshotCounters(), (roomruntime.SnapshotCounters{Written: 2, Failed: 2}); got != want {
		t.Fatalf("counted %+v, want %+v", got, want)
	}
	s.tape.wantWhole(t, rt, "room")
}

// A node that may not delete in the store still writes its snapshots, and its metrics say that the logs do not get
// shorter.
func TestASnapshotAfterWhichTheLogStaysLongIsCounted(t *testing.T) {
	for _, refused := range []string{"prune", "compact"} {
		t.Run(refused, func(t *testing.T) {
			s := newSnapRig()
			rt := s.node("A", roomruntime.WithSnapshotEvery(10), roomruntime.WithSnapshotKeep(1))
			s.log.before = func(_ context.Context, step string, _ uint64) error {
				if step == refused {
					return errors.New("access denied")
				}
				return nil
			}
			commits(t, rt, "room", 1, 30, 1)
			if got, want := rt.SnapshotCounters(), (roomruntime.SnapshotCounters{Written: 3, Untidied: 3}); got != want {
				t.Fatalf("counted %+v, want %+v", got, want)
			}
			s.log.before = nil
			commits(t, rt, "room", 1, 10, 31)
			if got, want := rt.SnapshotCounters(), (roomruntime.SnapshotCounters{Written: 4, Untidied: 3}); got != want {
				t.Fatalf("counted %+v once it may, want %+v", got, want)
			}
			if got := fmt.Sprint(s.kept(t, "room"), s.floor(t, "room")); got != "[40] 40" {
				t.Fatalf("snapshots and floor %s, want the next one to have tidied up", got)
			}
		})
	}
}

// An event whose Append has no answer is not in a snapshot: nobody knows yet whether it is in the log.
func TestNoSnapshotOfAnEventThatMayNotBeInTheLog(t *testing.T) {
	s := newSnapRig()
	flaky := &failingAppend{LogStore: s.tape, at: 10}
	rt := roomruntime.New(flaky, fanout.NewMemory(), roomruntime.WithSnapshotEvery(10), roomruntime.WithSnapshotsAtOnce())
	commits(t, rt, "room", 1, 9, 1)
	if _, _, err := rt.Commit(bg, "room", "client-0", 10, kvBody("k", "lost")); !errors.Is(err, logstore.ErrUnavailable) {
		t.Fatalf("commit = %v, want ErrUnavailable", err)
	}
	if got := s.kept(t, "room"); got != nil {
		t.Fatalf("snapshots at %v of a log of 9", got)
	}
	commits(t, rt, "room", 1, 1, 10)
	if got := fmt.Sprint(s.kept(t, "room")); got != "[10]" {
		t.Fatalf("snapshots at %s, want one at 10", got)
	}
	s.tape.wantWhole(t, rt, "room")
}

// failingAppend refuses the event at room_seq at, once, without an answer.
type failingAppend struct {
	logstore.LogStore
	at uint64
}

func (l *failingAppend) Append(ctx context.Context, room string, seq, epoch uint64, ev *aetherv1.Event) error {
	if seq == l.at {
		l.at = 0
		return logstore.ErrUnavailable
	}
	return l.LogStore.Append(ctx, room, seq, epoch, ev)
}

// During an update of the fleet, an owner may meet an event of a version newer than itself. It cannot fold it,
// so it must not write down what it made of the room: the newer version would restore from that, and never
// know that the event is missing.
func TestAnOwnerKeepsTheLogOfARoomItDoesNotFullyKnow(t *testing.T) {
	s := newSnapRig()
	a := s.node("A", roomruntime.WithSnapshotEvery(10))
	commits(t, a, "room", 1, 12, 1)
	newer := &aetherv1.EventBody{}
	newer.ProtoReflect().SetUnknown([]byte{0xfa, 0x3e, 0x01, 'x'}) // field 1007, a message
	if _, applied, err := a.Commit(bg, "room", "newer", 1, newer); err != nil || !applied {
		t.Fatalf("applied %v, %v", applied, err)
	}
	commits(t, a, "room", 1, 300, 13)
	if got := fmt.Sprint(s.kept(t, "room"), s.floor(t, "room")); got != "[10] 0" {
		t.Fatalf("snapshots and floor %s, want the snapshot from before that event, and the whole log", got)
	}
	got := a.SnapshotCounters()
	if got.Written != 1 || got.Withheld != 3 {
		t.Fatalf("counted %+v, want one written and a word about it every 100 events", got)
	}
	handOver(t, a, "room")
	b := s.node("B", roomruntime.WithSnapshotEvery(10)) // as old as A: it finds the event in the log
	commits(t, b, "room", 1, 30, 313)
	if got := b.SnapshotCounters(); got.Written != 0 || got.Withheld != 1 {
		t.Fatalf("the next owner of the same version counted %+v", got)
	}
}

// Nobody waits for a snapshot: not its own room, and not the others. One room has one on its way at most, and
// a node four; a room that had to do without tries again at its next commit.
func TestASlowSnapshotHoldsNobodyUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newSnapRig()
		var mu sync.Mutex
		writing, most := map[uint64]int{}, 0
		open := make(chan struct{})
		s.log.before = func(ctx context.Context, step string, seq uint64) error {
			if step != "write" {
				return nil
			}
			mu.Lock()
			writing[seq]++
			most = max(most, writing[10])
			mu.Unlock()
			select {
			case <-open:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		rt := roomruntime.New(s.tape, fanout.NewMemory(), roomruntime.WithManualRenewal(), roomruntime.WithSnapshotEvery(10))
		for i := range 6 {
			commits(t, rt, fmt.Sprint("room-", i), 1, 45, 1)
		}
		synctest.Wait()
		if len(writing) != 1 || writing[10] != 4 {
			t.Fatalf("on their way: %v; want the first one of four rooms", writing)
		}
		close(open)
		synctest.Wait()
		if got := rt.SnapshotCounters().Written; got != 4 {
			t.Fatalf("%d written, want 4", got)
		}
		for i := range 6 {
			commits(t, rt, fmt.Sprint("room-", i), 1, 1, 46)
			synctest.Wait()
			if got := s.kept(t, fmt.Sprint("room-", i))[0]; got != 46 {
				t.Fatalf("room-%d has its newest snapshot at %d, want 46", i, got)
			}
			s.tape.wantWhole(t, rt, fmt.Sprint("room-", i))
		}
		if err := rt.Shutdown(bg); err != nil {
			t.Fatal(err)
		}
	})
}

// stepGate holds the steps it is told to until they are let go, and says how many snapshots of the room are being
// written at once.
type stepGate struct {
	mu            sync.Mutex
	hold          map[string]chan error // by step and room_seq
	writing, most int
}

func (g *stepGate) before(_ context.Context, step string, seq uint64) error {
	g.mu.Lock()
	held := g.hold[fmt.Sprint(step, " ", seq)]
	if step == "write" {
		g.writing++
		g.most = max(g.most, g.writing)
	}
	g.mu.Unlock()
	var err error
	if held != nil {
		err = <-held
	}
	if step == "compact" || err != nil {
		g.mu.Lock()
		g.writing--
		g.mu.Unlock()
	}
	return err
}

// The copy of a room is dropped and made again while a snapshot of it is on its way. What is known of that
// snapshot goes with the new copy: no second one starts, and nothing is counted twice or not at all.
func TestARoomRebuiltWhileItsSnapshotIsWritten(t *testing.T) {
	big := strings.Repeat("x", 1_000)
	for _, step := range []string{"write 10", "prune 0"} {
		t.Run(step, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := newSnapRig()
				gate := &stepGate{hold: map[string]chan error{step: make(chan error, 9)}}
				s.log.before = gate.before
				flaky := &failingAppend{LogStore: s.tape, at: 14}
				rt := roomruntime.New(flaky, fanout.NewMemory(), roomruntime.WithManualRenewal(), roomruntime.WithSnapshotKeep(1),
					roomruntime.WithSnapshotEvery(0), roomruntime.WithSnapshotBytes(10_000))
				commit := func(from, to uint64, want error) {
					t.Helper()
					for seq := from; seq <= to; seq++ {
						if _, _, err := rt.Commit(bg, "room", "x", seq, kvBody("k", big)); !errors.Is(err, want) {
							t.Fatalf("commit %d = %v, want %v", seq, err, want)
						}
						synctest.Wait()
					}
				}
				commit(1, 13, nil)
				commit(14, 14, logstore.ErrUnavailable)
				commit(14, 15, nil) // from a copy made anew
				if gate.most != 1 {
					t.Fatalf("%d snapshots of the room on their way at once", gate.most)
				}
				for range 9 {
					gate.hold[step] <- nil
				}
				synctest.Wait()
				// The five events after the snapshot at 10 count, and nothing else.
				commit(16, 19, nil)
				if got := fmt.Sprint(s.kept(t, "room")); got != "[10]" {
					t.Fatalf("snapshots %s after nine more events, want the one at 10", got)
				}
				commit(20, 20, nil)
				if got := fmt.Sprint(s.kept(t, "room")); got != "[20]" {
					t.Fatalf("snapshots %s after ten more events, want one at 20", got)
				}
				s.tape.wantWhole(t, rt, "room")
			})
		})
	}
}

// A node loses a room while it makes a snapshot of it, and gets the room back before that has come to anything.
// What becomes of the old snapshot says nothing about the new term.
func TestASnapshotOfAnEarlierTermDoesNotCount(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newSnapRig()
		gate := &stepGate{hold: map[string]chan error{"write 10": make(chan error), "write 20": make(chan error)}}
		s.log.before = gate.before
		opts := []roomruntime.Option{
			roomruntime.WithManualRenewal(), roomruntime.WithCoordinator(s.coord), roomruntime.WithSnapshotEvery(10), roomruntime.WithSnapshotKeep(1),
		}
		a := roomruntime.New(s.tape, fanout.NewMemory(), append(opts, roomruntime.WithNodeID("A"))...)
		b := roomruntime.New(s.tape, fanout.NewMemory(), roomruntime.WithManualRenewal(), roomruntime.WithCoordinator(s.coord),
			roomruntime.WithNodeID("B"), roomruntime.WithSnapshotEvery(0))
		commits(t, a, "room", 1, 10, 1)
		handOver(t, a, "room")
		commits(t, b, "room", 1, 9, 11)
		handOver(t, b, "room")
		commits(t, a, "room", 1, 1, 20) // due at once: 20 events, and no snapshot yet
		synctest.Wait()
		gate.hold["write 10"] <- logstore.ErrUnavailable
		synctest.Wait()
		commits(t, a, "room", 1, 15, 21)
		synctest.Wait()
		if gate.most != 2 { // the one of the earlier term, and one of this
			t.Fatalf("%d on their way at once: the new term waited for the old one", gate.most)
		}
		if got := a.SnapshotCounters(); got.Written != 0 {
			t.Fatalf("counted %+v: the end of the old one was taken for the end of the new one", got)
		}
		gate.hold["write 20"] <- nil
		synctest.Wait()
		commits(t, a, "room", 1, 1, 36)
		synctest.Wait()
		if got := fmt.Sprint(s.kept(t, "room")); got != "[36]" {
			t.Fatalf("snapshots %s, want one at 36", got)
		}
		s.tape.wantWhole(t, a, "room")
	})
}

// The same when nobody else had the room in between: its lease lapses while a snapshot is on its way, and the node
// takes it again.
func TestASnapshotOfALapsedTermDoesNotHoldUpTheNext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newSnapRig()
		gate := &stepGate{hold: map[string]chan error{"write 10": make(chan error)}}
		s.log.before = gate.before
		rt := roomruntime.New(s.tape, fanout.NewMemory(), roomruntime.WithManualRenewal(), roomruntime.WithCoordinator(s.coord),
			roomruntime.WithNodeID("A"), roomruntime.WithSnapshotEvery(10), roomruntime.WithSnapshotKeep(1))
		commits(t, rt, "room", 1, 10, 1)
		synctest.Wait()
		time.Sleep(time.Minute) // longer than any lease
		commits(t, rt, "room", 1, 1, 11)
		gate.hold["write 10"] <- nil // too late: the store refuses it
		synctest.Wait()
		commits(t, rt, "room", 1, 9, 12)
		synctest.Wait()
		if got := rt.SnapshotCounters(); got.Written == 0 {
			t.Fatalf("counted %+v: the new term writes no snapshots", got)
		}
		s.tape.wantWhole(t, rt, "room")
	})
}

// A shutdown gives up on a snapshot the store is slow with, and waits for it only as long as it may.
func TestShutdownDoesNotWaitForASnapshot(t *testing.T) {
	for _, heeds := range []bool{true, false} {
		t.Run(fmt.Sprint("the store heeds its context: ", heeds), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := newSnapRig()
				s.log.before = func(ctx context.Context, _ string, _ uint64) error {
					if heeds {
						<-ctx.Done()
						return ctx.Err()
					}
					time.Sleep(time.Minute)
					return logstore.ErrUnavailable
				}
				rt := roomruntime.New(s.tape, fanout.NewMemory(), roomruntime.WithNodeID("A"), roomruntime.WithCoordinator(s.coord),
					roomruntime.WithManualRenewal(), roomruntime.WithSnapshotEvery(10))
				commits(t, rt, "room", 1, 10, 1)
				ctx, cancel := context.WithTimeout(bg, 5*time.Second)
				defer cancel()
				start := time.Now()
				if err := rt.Shutdown(ctx); err != nil {
					t.Fatal(err)
				}
				want := 5 * time.Second
				if heeds {
					want = 0
				}
				if took := time.Since(start); took != want {
					t.Fatalf("the shutdown took %v, want %v", took, want)
				}
				if got := rt.SnapshotCounters(); got.Failed != 0 {
					t.Fatalf("counted %+v: giving up is no failure of the store", got)
				}
				s.tape.wantWhole(t, s.node("B"), "room") // the lease was handed back
				time.Sleep(2 * time.Minute)
			})
		})
	}
}

// A commit that was on its way when the shutdown began still counts, and takes no snapshot: nobody would wait for it.
func TestNoSnapshotIsTakenOnceTheNodeShutsDown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newSnapRig()
		s.log.before = func(_ context.Context, step string, seq uint64) error {
			t.Errorf("%s at %d", step, seq)
			return nil
		}
		rt := roomruntime.New(slowLog{s.tape, time.Second}, fanout.NewMemory(), roomruntime.WithManualRenewal(), roomruntime.WithSnapshotEvery(10))
		commits(t, rt, "room", 1, 9, 1)
		last := async(func() error { return commitErr(bg, rt, "room", "client-0", 10) })
		synctest.Wait() // its Append is under way
		if err := rt.Shutdown(bg); err != nil {
			t.Fatal(err)
		}
		if err := <-last; err != nil {
			t.Fatalf("the commit = %v", err)
		}
		synctest.Wait()
	})
}

// A client whose cursor is older than what the log keeps cannot go on from it, and its stream says so.
func TestACursorOlderThanTheLogNeedsASnapshot(t *testing.T) {
	s := newSnapRig()
	rt := s.node("A")
	commits(t, rt, "room", 1, 450, 1) // kept from 200
	wantReaches(t, rt, 199, 450, false)
	wantReaches(t, rt, 1, 450, false)
	wantReaches(t, rt, 200, 450, true)
	s.log.floors = 0
	wantReaches(t, rt, 450, 450, true)
	if s.log.floors != 0 {
		t.Error("a cursor at the head cost a question for the floor: after a reconnect that is the whole class")
	}

	ctx, cancel := context.WithCancel(bg)
	defer cancel()
	sent := 0
	count := func(ev *aetherv1.Event) error {
		if sent++; ev.GetRoomSeq() == 450 {
			cancel()
		}
		return nil
	}
	if err := rt.Tail(ctx, "room", 199, count); !errors.Is(err, logstore.ErrTooOld) || sent != 0 {
		t.Fatalf("a stream from 199 sent %d and ended with %v, want ErrTooOld", sent, err)
	}
	if err := rt.Tail(ctx, "room", 200, count); !errors.Is(err, context.Canceled) || sent != 250 {
		t.Fatalf("a stream from 200 sent %d and ended with %v", sent, err)
	}
}

// A call is remembered for the next 1,000, across owners, and no longer: what a room has to remember must not
// grow for ever.
func TestTheLastThousandCallsAreRemembered(t *testing.T) {
	s := newSnapRig()
	call := func(rt *roomruntime.Runtime, n int) bool {
		t.Helper()
		_, applied, err := rt.Commit(bg, "room", fmt.Sprint(roomcore.CallPrefix, n), 1, kvBody("k", fmt.Sprint(n)))
		if err != nil {
			t.Fatal(err)
		}
		return applied
	}
	a := s.node("A")
	commits(t, a, "room", 1, 1, 1)
	for n := range 1_250 {
		if !call(a, n) {
			t.Fatalf("call %d counts as a repeat", n)
		}
	}
	handOver(t, a, "room")
	b := s.node("B")
	for n := 250; n < 1_250; n++ {
		if call(b, n) {
			t.Fatalf("call %d counted twice", n)
		}
	}
	if !call(b, 249) {
		t.Fatal("call 249 is still remembered")
	}
	if call(b, 249) || !call(b, 250) {
		t.Fatal("the oldest call was not the one that was forgotten")
	}
	assertMarks(bg, t, b, map[string]uint64{"client-0": 1}) // people are never forgotten
}
