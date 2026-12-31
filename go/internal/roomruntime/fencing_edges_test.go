package roomruntime_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/fanout"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

// injectOnFence runs hook once, just before the first Fence at an epoch of at least `at` reaches
// the store: a frozen predecessor's write that lands a moment before its successor's fence.
type injectOnFence struct {
	logstore.LogStore
	at   uint64
	hook func()
}

func (l *injectOnFence) Fence(ctx context.Context, roomID string, epoch uint64) error {
	if l.hook != nil && epoch >= l.at {
		h := l.hook
		l.hook = nil
		h()
	}
	return l.LogStore.Fence(ctx, roomID, epoch)
}

// A new term rebuilds the room from a Read that runs only AFTER its fence has landed. From that
// moment no older term's write can land, so that Read sees everything a predecessor will ever write.
// Here the predecessor's last write lands just before the fence. Read before the fence, the room
// would be served without it. Then the new owner's next write would conflict, and its Join would
// already have handed out a state that never was the log's.
func TestTheRebuildReadsTheLogOnlyAfterTheTermsFenceLands(t *testing.T) {
	ctx := context.Background()
	mem := logstore.NewMemory()
	co := coord.NewMemory()
	clk := &fakeClock{t: time.Unix(1000, 0)}
	node := func(id string, log logstore.LogStore) *roomruntime.Runtime {
		return roomruntime.New(log, fanout.NewMemory(), roomruntime.WithNodeID(id),
			roomruntime.WithAddr(id+".example:7001"), roomruntime.WithCoordinator(co),
			roomruntime.WithClock(clk.now), roomruntime.WithLeaseTTL(testTTL))
	}
	a := node("A", mem)
	mustCommit(t, a, "room", "x", 1)   // A's term: token 1, room_seq 1 at epoch 1
	clk.advance(testTTL + time.Second) // A's lease lapses while A is frozen

	inj := &injectOnFence{LogStore: mem, at: 2, hook: func() {
		ev := &aetherv1.Event{RoomId: "room", RoomSeq: 2, OriginClientId: "x", OriginClientSeq: 2, Body: kvBody("k", "late")}
		if err := mem.Append(ctx, "room", 2, 1, ev); err != nil {
			t.Errorf("the predecessor's write just before the fence: %v", err)
		}
	}}
	b := node("B", inj)
	joined, err := b.Join(ctx, "room")
	if err != nil {
		t.Fatal(err)
	}
	if inj.hook != nil {
		t.Fatal("B served the room without fencing it at its token")
	}
	if got := joined.GetCurrentSeq(); got != 2 {
		t.Fatalf("B's Join is at room_seq %d, want 2: the room was rebuilt before the fence landed", got)
	}
	ev, applied, err := b.Commit(ctx, "room", "y", 1, kvBody("k", "b"))
	if err != nil || !applied || ev.GetRoomSeq() != 3 {
		t.Fatalf("B's first commit = seq %d, applied %v, %v; want seq 3 with no conflict", ev.GetRoomSeq(), applied, err)
	}
}

// A token regression (the lease table reset or restored: the coordinator grants tokens the log is
// already past) is not "refused for good", and the coord.go note says what it is instead:
//   - each refused term hands its lease back;
//   - the next Claim of the free row takes token+1;
//   - once the token EQUALS the log's epoch, Fence (idempotent at an equal epoch) lets that term
//     serve.
//
// The room recovers by itself, but at that point it shares its epoch with the last term that fenced
// the log, and only room_seq separates the two. This pins that behaviour. If the log is ever made
// strict for a new term, the last step here fails, and coord.go's note has to change with it.
func TestATokenRegressionClimbsBackToTheLogsEpoch(t *testing.T) {
	ctx := context.Background()
	mem := logstore.NewMemory()
	// The last legitimate term, token 3, wrote room_seq 1 (an implicit fence at 3). Then the lease
	// table was reset, so tokens start again at 1.
	if err := mem.Append(ctx, "room", 1, 3,
		&aetherv1.Event{RoomId: "room", RoomSeq: 1, OriginClientId: "old", OriginClientSeq: 1, Body: kvBody("k", "old")}); err != nil {
		t.Fatal(err)
	}
	co := &countingCoord{Coordinator: coord.NewMemory()}
	c := &cluster{log: &countingLog{LogStore: mem}, co: co, clk: &fakeClock{t: time.Unix(1000, 0)}}
	a := c.node("A")

	for token := uint64(1); token < 3; token++ {
		_, _, err := a.Commit(ctx, "room", "x", 1, kvBody("k", "v"))
		if !errors.Is(err, roomruntime.ErrNotOwner) || !errors.Is(err, logstore.ErrFenced) {
			t.Fatalf("commit under token %d on a log fenced at 3 = %v, want ErrNotOwner + ErrFenced", token, err)
		}
		if got := c.owner(t, "room"); got != "" {
			t.Fatalf("the refused term at token %d is still in the directory (%q)", token, got)
		}
	}
	if got := co.releases.Load(); got != 2 {
		t.Fatalf("releases = %d, want 2: one per refused term", got)
	}

	ev, applied, err := a.Commit(ctx, "room", "x", 1, kvBody("k", "v"))
	if err != nil || !applied || ev.GetRoomSeq() != 2 {
		t.Fatalf("third commit (token 3, the log's epoch) = seq %d, applied %v, %v; want it served at seq 2",
			ev.GetRoomSeq(), applied, err)
	}
	if got := a.FencedEpoch("room"); got != 3 {
		t.Fatalf("A serves under epoch %d, want 3", got)
	}

	// What is left between A and the old term's writer is the room_seq condition. The old writer's
	// in-flight write, numbered against the head it knew, is refused...
	late := &aetherv1.Event{RoomId: "room", RoomSeq: 2, OriginClientId: "old", OriginClientSeq: 2, Body: kvBody("k", "late")}
	if err := mem.Append(ctx, "room", 2, 3, late); !errors.Is(err, logstore.ErrConflict) {
		t.Fatalf("the old term's write at A's seq = %v, want ErrConflict", err)
	}
	// ...but nothing else is left. At the shared epoch, a write numbered past A's head is accepted.
	// That is the window coord.go documents and accepts. It ends when the old writer's Renew meets
	// the rewound row.
	next := &aetherv1.Event{RoomId: "room", RoomSeq: 3, OriginClientId: "old", OriginClientSeq: 3, Body: kvBody("k", "next")}
	if err := mem.Append(ctx, "room", 3, 3, next); err != nil {
		t.Fatalf("the old term's write past A's head = %v; the log now separates equal epochs — "+
			"update coord.go's token-regression note and this test", err)
	}
}

// zeroTokenCoord grants every lease at token 0: a coordinator adapter that fails to read its token
// back.
type zeroTokenCoord struct{ coord.Coordinator }

func (z zeroTokenCoord) Claim(
	ctx context.Context, roomID, owner, addr string, now time.Time, ttl time.Duration,
) (coord.Lease, bool, error) {
	l, ok, err := z.Coordinator.Claim(ctx, roomID, owner, addr, now, ttl)
	l.Token = 0
	return l, ok, err
}

// Token 0 is the epoch of a log nobody has fenced, and the runtime's "never fenced" mark. A grant at
// 0 would count as fenced without a Fence, and write at an epoch every older writer still passes.
// Nothing is served under it, on any entry point.
func TestATokenZeroGrantIsNeverServed(t *testing.T) {
	ctx := context.Background()
	log := &flakyFenceLog{LogStore: logstore.NewMemory()}
	clk := &fakeClock{t: time.Unix(1000, 0)}
	a := roomruntime.New(log, fanout.NewMemory(), roomruntime.WithCoordinator(zeroTokenCoord{coord.NewMemory()}),
		roomruntime.WithClock(clk.now), roomruntime.WithLeaseTTL(testTTL))

	if _, _, err := a.Commit(ctx, "room", "x", 1, kvBody("k", "v")); !errors.Is(err, roomruntime.ErrZeroToken) {
		t.Fatalf("commit under a token-0 grant = %v, want ErrZeroToken", err)
	}
	if _, err := a.Join(ctx, "room"); !errors.Is(err, roomruntime.ErrZeroToken) {
		t.Fatalf("join under a token-0 grant = %v, want ErrZeroToken", err)
	}
	if err := a.Broadcast(ctx, "room", "x", cursor(1)); !errors.Is(err, roomruntime.ErrZeroToken) {
		t.Fatalf("broadcast under a token-0 grant = %v, want ErrZeroToken", err)
	}
	if head, _ := log.Head(ctx, "room"); head != 0 || log.fences.Load() != 0 {
		t.Fatalf("head = %d, fences = %d; want nothing written", head, log.fences.Load())
	}
}

// ctxFenceLog's Fence outlives its caller: it waits for the caller's context to end, then fails with
// a plain error, as an SDK call racing a cancel can.
type ctxFenceLog struct{ logstore.LogStore }

func (ctxFenceLog) Fence(ctx context.Context, _ string, _ uint64) error {
	<-ctx.Done()
	return errors.New("request canceled")
}

// A fence the CALLER gave up on reads as the caller's own deadline, not as the log being
// unavailable: "the store did not answer" must not be blamed on a caller that left (the gateway
// would freeze the room instead of ranking the call slow).
func TestAFenceTheCallerGaveUpOnReadsAsTheCallersDeadline(t *testing.T) {
	clk := &fakeClock{t: time.Unix(1000, 0)}
	a := roomruntime.New(ctxFenceLog{logstore.NewMemory()}, fanout.NewMemory(),
		roomruntime.WithClock(clk.now), roomruntime.WithLeaseTTL(testTTL))
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, _, err := a.Commit(ctx, "room", "x", 1, kvBody("k", "v"))
	if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, logstore.ErrUnavailable) {
		t.Fatalf("commit whose fence outlived the caller = %v, want DeadlineExceeded and not ErrUnavailable", err)
	}
}

// TestANewTokenRebuildsWhileStillBelieving is TestANewTermRebuildsFromTheLogNotAStaleCopy for an
// owner that never noticed its first term end. A's clock is slow, so while A still believes in its
// lease B takes the room, writes and hands it back. A's next Claim is granted a new token, and A must
// rebuild from the log rather than answer from the copy it has.
func TestANewTokenRebuildsWhileStillBelieving(t *testing.T) {
	ctx := context.Background()
	c := newCluster(coord.NewMemory())
	a := c.node("A", roomruntime.WithClock(func() time.Time { return c.clk.now().Add(-6 * time.Second) }))
	b := c.node("B")
	mustCommit(t, a, "room", "x", 1)
	c.clk.advance(5 * time.Second) // lapsed for B, more than half left for A
	mustCommit(t, b, "room", "y", 1)
	if err := b.Release(ctx, "room"); err != nil {
		t.Fatal(err)
	}
	c.clk.advance(time.Second)
	if !a.HoldsLease("room") {
		t.Fatal("A noticed that its first term ended: this is no longer the case under test")
	}
	j, err := a.Join(ctx, "room")
	if err != nil {
		t.Fatal(err)
	}
	if j.GetCurrentSeq() != 2 {
		t.Fatalf("A joined at seq %d, want 2: it served the copy from its earlier term", j.GetCurrentSeq())
	}
}

// TestARenewOfAGrantWeNeverHeardOfIsNotServed: B had the room for a moment, A claimed it back and the
// answer was lost, so the store holds a grant of A's (token 3) that A knows nothing about, while A
// still has the record and the copy of its first term. A renewal pass then renews the store's grant.
// That must not breathe life into the old term, which A would go on serving, unfenced and stale, for
// as long as somebody watches the room.
func TestARenewOfAGrantWeNeverHeardOfIsNotServed(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	co := &lostAnswerClaim{Coordinator: coord.NewMemory()}
	c := newCluster(co)
	a := c.node("A", // 500 ms slow: within the clock-skew SLO
		roomruntime.WithClock(func() time.Time { return c.clk.now().Add(-500 * time.Millisecond) }))
	b := c.node("B")
	mustCommit(t, a, "room", "x", 1)
	startReader(ctx, t, a, "room")
	c.clk.advance(testTTL - 500*time.Millisecond) // lapsed for B, 500 ms left for A
	mustCommit(t, b, "room", "y", 1)
	if err := b.Release(ctx, "room"); err != nil {
		t.Fatal(err)
	}
	c.clk.advance(200 * time.Millisecond)
	co.lose.Store(true)
	if _, err := a.Join(ctx, "room"); !errors.Is(err, roomruntime.ErrCoordUnavailable) {
		t.Fatalf("a join whose claim's answer is lost = %v, want ErrCoordUnavailable", err)
	}
	co.lose.Store(false)

	for i := range 4 {
		a.RenewOwned(ctx)
		if a.HoldsLease("room") && a.FencedEpoch("room") != 3 {
			t.Fatalf("pass %d: A serves at fenced epoch %d a room the store granted it at token 3", i, a.FencedEpoch("room"))
		}
		j, err := a.Join(ctx, "room")
		if err != nil {
			t.Fatalf("join after pass %d: %v", i, err)
		}
		if j.GetCurrentSeq() != 2 {
			t.Fatalf("join after pass %d at seq %d, want 2: A served the copy from its earlier term", i, j.GetCurrentSeq())
		}
		c.clk.advance(testTTL / 3)
	}
}

// expiredLog's Fence answers that the room's events have expired (dynamolog's retention).
type expiredLog struct{ logstore.LogStore }

func (expiredLog) Fence(context.Context, string, uint64) error {
	return fmt.Errorf("the room's oldest events expired: %w", logstore.ErrTooOld)
}

// ErrTooOld is the store's answer, not the lack of one: it must not read as "unavailable, retry".
func TestAFenceOnAnExpiredRoomIsNotUnavailable(t *testing.T) {
	a := roomruntime.New(expiredLog{logstore.NewMemory()}, fanout.NewMemory())
	_, err := a.Join(context.Background(), "room")
	if !errors.Is(err, logstore.ErrTooOld) || errors.Is(err, logstore.ErrUnavailable) {
		t.Fatalf("join on a room whose events expired = %v, want ErrTooOld and not ErrUnavailable", err)
	}
}
