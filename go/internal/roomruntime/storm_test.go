package roomruntime_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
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

// These tests hold the limits on what a node asks of a store that is in trouble (pause.go): many classes on
// one node, a store that refuses calls, and a count of the calls that reach it. A refusal takes refuseIn, as
// a throttled DynamoDB call does, so that whoever asks again at once asks some 200 times a second.

const refuseIn = 5 * time.Millisecond

// stormCoord is a lease table that refuses writes while down is set.
type stormCoord struct {
	coord.Coordinator
	down   atomic.Bool
	claims atomic.Int64
}

func (c *stormCoord) refuse() error {
	if !c.down.Load() {
		return nil
	}
	time.Sleep(refuseIn)
	return errors.New("throttled")
}

func (c *stormCoord) Claim(
	ctx context.Context, room, owner, addr string, now time.Time, ttl time.Duration,
) (coord.Lease, bool, error) {
	c.claims.Add(1)
	if err := c.refuse(); err != nil {
		return coord.Lease{}, false, err
	}
	return c.Coordinator.Claim(ctx, room, owner, addr, now, ttl)
}

func (c *stormCoord) Renew(ctx context.Context, room, owner string, now time.Time, ttl time.Duration) (coord.Lease, bool, error) {
	if err := c.refuse(); err != nil {
		return coord.Lease{}, false, err
	}
	return c.Coordinator.Renew(ctx, room, owner, now, ttl)
}

// stormLog is a log that refuses writes while noWrites is set, and everything while down is. slow is what a
// read of a whole log takes.
type stormLog struct {
	*logstore.Memory
	down, noWrites        atomic.Bool
	slow                  time.Duration
	appends, fences       atomic.Int64
	wholeReads, tailReads atomic.Int64 // from 0, and from further on
	eventsRead            atomic.Int64
	reading, peak         atomic.Int64 // whole logs being read at once
}

func (l *stormLog) refuse(write bool) error {
	if !l.down.Load() && (!write || !l.noWrites.Load()) {
		return nil
	}
	time.Sleep(refuseIn)
	return fmt.Errorf("throttled: %w", logstore.ErrUnavailable)
}

func (l *stormLog) Append(ctx context.Context, room string, seq, epoch uint64, ev *aetherv1.Event) error {
	l.appends.Add(1)
	if err := l.refuse(true); err != nil {
		return err
	}
	return l.Memory.Append(ctx, room, seq, epoch, ev)
}

func (l *stormLog) Fence(ctx context.Context, room string, epoch uint64) error {
	l.fences.Add(1)
	if err := l.refuse(true); err != nil {
		return err
	}
	return l.Memory.Fence(ctx, room, epoch)
}

func (l *stormLog) Read(ctx context.Context, room string, from uint64) ([]*aetherv1.Event, error) {
	if from == 0 {
		l.wholeReads.Add(1)
		n := l.reading.Add(1)
		defer l.reading.Add(-1)
		for p := l.peak.Load(); n > p; p = l.peak.Load() {
			l.peak.CompareAndSwap(p, n)
		}
		time.Sleep(l.slow)
	} else {
		l.tailReads.Add(1)
	}
	if err := l.refuse(false); err != nil {
		return nil, err
	}
	evs, err := l.Memory.Read(ctx, room, from)
	l.eventsRead.Add(int64(len(evs)))
	return evs, err
}

func stormRoom(i int) string { return fmt.Sprintf("class-%03d", i) }

// fillRooms writes events into every room as another node would have, and hands the rooms back.
func fillRooms(t *testing.T, log logstore.LogStore, co coord.Coordinator, rooms, events int) {
	t.Helper()
	rt := roomruntime.New(log, fanout.NewMemory(), roomruntime.WithCoordinator(co), roomruntime.WithNodeID("before"),
		roomruntime.WithSnapshotEvery(0), roomruntime.WithSnapshotBytes(0))
	for i := range rooms {
		for seq := range uint64(events) {
			mustCommit(t, rt, stormRoom(i), "teacher", seq+1)
		}
	}
	if err := rt.Shutdown(bg); err != nil {
		t.Fatal(err)
	}
}

// TestAStormOfCursorsOnTheLeaseTable: the lease table refuses writes, and every class on the node has 30
// people who move their cursors. Once the leases are at half their life each cursor needs a Claim.
func TestAStormOfCursorsOnTheLeaseTable(t *testing.T) {
	const rooms, people = 20, 10
	synctest.Test(t, func(t *testing.T) {
		co := &stormCoord{Coordinator: coord.NewMemory()}
		rt := roomruntime.New(logstore.NewMemory(), fanout.NewMemory(), roomruntime.WithCoordinator(co),
			roomruntime.WithNodeID("A"), roomruntime.WithManualRenewal())
		ctx, stop := context.WithCancel(bg)
		var all sync.WaitGroup
		var served [rooms]atomic.Int64 // when a cursor last got through, in ms
		began := time.Now()
		for i := range rooms {
			mustCommit(t, rt, stormRoom(i), "teacher", 1)
			for range people {
				all.Go(func() {
					for ctx.Err() == nil {
						if rt.Broadcast(ctx, stormRoom(i), "c", ephBody("cursor", "1")) == nil {
							served[i].Store(time.Since(began).Milliseconds())
						}
						time.Sleep(50 * time.Millisecond)
					}
				})
			}
		}
		co.down.Store(true)
		time.Sleep(8 * time.Second) // all leases have run out, and the pauses have reached their length
		co.claims.Store(0)
		time.Sleep(10 * time.Second)
		perRoom := float64(co.claims.Load()) / 10 / rooms
		t.Logf("%.0f refused Claims a second from the node, %.2f from each class", perRoom*rooms, perRoom)
		if perRoom > 1.1 {
			t.Errorf("each class sends %.1f Claims a second to a table that refuses them, want 1", perRoom)
		}

		co.down.Store(false)
		back := time.Since(began).Milliseconds()
		time.Sleep(1200 * time.Millisecond)
		for i := range served {
			if served[i].Load() < back {
				t.Errorf("%s has not had a cursor through 1.2 s after the table answers again", stormRoom(i))
			}
		}
		stop()
		all.Wait()
	})
}

// TestAStormOfWritesOnTheLog: the log refuses writes and answers reads. Every class has ten people with a
// write on their hands that they send again every 2 s, as the SDK does.
func TestAStormOfWritesOnTheLog(t *testing.T) {
	const rooms, people, events = 20, 10, 200
	synctest.Test(t, func(t *testing.T) {
		log := &stormLog{Memory: logstore.NewMemory()}
		co := coord.NewMemory()
		fillRooms(t, log, co, rooms, events)
		rt := roomruntime.New(log, fanout.NewMemory(), roomruntime.WithCoordinator(co), roomruntime.WithNodeID("A"),
			roomruntime.WithSnapshotEvery(0), roomruntime.WithSnapshotBytes(0))
		for i := range rooms {
			if _, err := rt.Join(bg, stormRoom(i)); err != nil {
				t.Fatal(err)
			}
		}
		log.noWrites.Store(true)
		log.wholeReads.Store(0)
		log.eventsRead.Store(0)
		log.appends.Store(0)
		var all sync.WaitGroup
		for i := range rooms {
			for p := range people {
				all.Go(func() {
					time.Sleep(time.Duration(p) * 200 * time.Millisecond)
					for seq := uint64(1); seq <= 2; {
						if _, _, err := rt.Commit(bg, stormRoom(i), fmt.Sprintf("p%d", p), seq, kvBody("k", "v")); err == nil {
							seq++
							continue
						}
						time.Sleep(2 * time.Second)
					}
				})
			}
		}
		time.Sleep(20 * time.Second)
		t.Logf("in 20 s: %d Appends, %d whole logs read, %d small reads, %d events read again",
			log.appends.Load(), log.wholeReads.Load(), log.tailReads.Load(), log.eventsRead.Load())
		if n := log.wholeReads.Load(); n != 0 {
			t.Errorf("%d whole logs were read from a table that is in trouble, want none: the copies are good", n)
		}
		if per := float64(log.appends.Load()) / 20 / rooms; per > 1.2 {
			t.Errorf("each class sends %.1f Appends a second to a table that refuses them, want 1", per)
		}
		log.noWrites.Store(false)
		all.Wait() // everybody gets both writes in
		for i := range rooms {
			if head, err := log.Head(bg, stormRoom(i)); err != nil || head != events+2*people {
				t.Errorf("%s has %d events, %v; want %d, each write once", stormRoom(i), head, err, events+2*people)
			}
		}
	})
}

// TestATakeoverOfManyRoomsReadsAFewAtATime: a node is given 200 rooms at once. Each log is read into memory
// whole, so the number read at the same time is what its memory has to hold.
func TestATakeoverOfManyRoomsReadsAFewAtATime(t *testing.T) {
	const rooms, limit = 200, 32
	synctest.Test(t, func(t *testing.T) {
		log := &stormLog{Memory: logstore.NewMemory(), slow: 100 * time.Millisecond}
		co := coord.NewMemory()
		fillRooms(t, log.Memory, co, rooms, 3)
		rt := roomruntime.New(log, fanout.NewMemory(), roomruntime.WithCoordinator(co), roomruntime.WithNodeID("A"),
			roomruntime.WithManualRenewal())
		began := time.Now()
		var all sync.WaitGroup
		for i := range rooms {
			all.Go(func() {
				if j, err := rt.Join(bg, stormRoom(i)); err != nil || j.GetCurrentSeq() != 3 {
					t.Errorf("%s: %v, %v", stormRoom(i), j, err)
				}
			})
		}
		all.Wait()
		t.Logf("%d logs at once at the most, %v in all", log.peak.Load(), time.Since(began))
		if p := log.peak.Load(); p > limit {
			t.Errorf("%d whole logs were read at once, want %d at the most", p, limit)
		}
	})
}
