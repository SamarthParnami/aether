package roomruntime_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/fanout"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

// WithTailReady fires once, with the room already held by this node, and before the first replayed
// event — so "ready" really means "serving", which is what lets the gateway signal LIVE on it.
func TestTailReadyFiresOnceAfterAcquireBeforeTheFirstEvent(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	log := logstore.NewMemory()
	co := coord.NewMemory()
	seeder := roomruntime.New(log, fanout.NewMemory(), roomruntime.WithNodeID("seeder"), roomruntime.WithCoordinator(co))
	for seq := uint64(1); seq <= 2; seq++ {
		if _, applied, err := seeder.Commit(ctx, "room", "A", seq, kvBody("k", "v")); err != nil || !applied {
			t.Fatalf("seed commit %d: applied=%v err=%v", seq, applied, err)
		}
	}
	if err := seeder.Release(ctx, "room"); err != nil {
		t.Fatal(err)
	}
	// A fresh node that has never held the room: its Tail must claim it before saying ready.
	rt := roomruntime.New(log, fanout.NewMemory(), roomruntime.WithNodeID("B"), roomruntime.WithCoordinator(co))

	var mu sync.Mutex
	var order []string
	note := func(s string) { mu.Lock(); order = append(order, s); mu.Unlock() }
	got := make(chan uint64, 4)
	done := make(chan error, 1)
	go func() {
		done <- rt.Tail(ctx, "room", 0, func(ev *aetherv1.Event) error {
			note(fmt.Sprintf("event %d", ev.GetRoomSeq()))
			got <- ev.GetRoomSeq()
			return nil
		}, roomruntime.WithTailReady(func() error {
			l, ok, err := co.Current(ctx, "room", time.Now())
			if err != nil || !ok || l.Owner != "B" {
				note(fmt.Sprintf("ready before acquire: lease=%+v ok=%v err=%v", l, ok, err))
				return nil
			}
			note("ready")
			return nil
		}))
	}()
	recvSeq(t, got)
	recvSeq(t, got)
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("Tail returned %v, want context.Canceled", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if want := []string{"ready", "event 1", "event 2"}; !slices.Equal(order, want) {
		t.Fatalf("order = %q, want %q", order, want)
	}
}

// A quiet room — nothing to replay, nothing arriving — still hears ready: it does not wait for an
// event, which is the whole point for a room where nobody is committing.
func TestTailReadyFiresForAQuietRoom(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rt := roomruntime.New(logstore.NewMemory(), fanout.NewMemory())
	ready := make(chan struct{}, 2)
	done := make(chan error, 1)
	go func() {
		done <- rt.Tail(ctx, "room", 0, func(*aetherv1.Event) error {
			t.Error("a quiet room sent an event")
			return nil
		}, roomruntime.WithTailReady(func() error { ready <- struct{}{}; return nil }))
	}()
	select {
	case <-ready:
	case <-time.After(5 * time.Second):
		t.Fatal("ready never fired for a quiet room")
	}
	cancel()
	<-done
	if n := len(ready); n != 0 {
		t.Fatalf("ready fired %d more times, want exactly once", n)
	}
}

// A refused Tail never says ready: the gateway would otherwise signal LIVE for a node that is
// about to end the stream.
func TestTailReadyNotCalledWhenRefused(t *testing.T) {
	ctx := context.Background()
	a, b, _ := twoNodes()
	if _, applied, err := a.Commit(ctx, "room", "A", 1, kvBody("k", "v")); err != nil || !applied {
		t.Fatalf("A commit: applied=%v err=%v", applied, err)
	}
	called := false
	err := b.Tail(ctx, "room", 0, func(*aetherv1.Event) error { return nil },
		roomruntime.WithTailReady(func() error { called = true; return nil }))
	if !errors.Is(err, roomruntime.ErrNotOwner) {
		t.Fatalf("non-owner Tail err = %v, want ErrNotOwner", err)
	}
	if called {
		t.Fatal("ready fired on a refused Tail")
	}
}

// An error from ready ends Tail with that error, before anything is sent (a failed marker Send
// means the caller is gone).
func TestTailReadyErrorEndsTheTail(t *testing.T) {
	// Bounded, so a Tail that never calls ready fails here instead of hanging the package.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	rt := roomruntime.New(logstore.NewMemory(), fanout.NewMemory())
	if _, applied, err := rt.Commit(ctx, "room", "A", 1, kvBody("k", "v")); err != nil || !applied {
		t.Fatalf("commit: applied=%v err=%v", applied, err)
	}
	gone := errors.New("caller gone")
	sent := 0
	err := rt.Tail(ctx, "room", 0, func(*aetherv1.Event) error { sent++; return nil },
		roomruntime.WithTailReady(func() error { return gone }))
	if !errors.Is(err, gone) {
		t.Fatalf("Tail err = %v, want the ready error", err)
	}
	if sent != 0 {
		t.Fatalf("Tail sent %d events after ready failed, want 0", sent)
	}
}

// failingReads is a log whose Reads can be made to fail (a throttled or unreachable store) while
// appends and the coordinator stay healthy.
type failingReads struct {
	logstore.LogStore
	mu   sync.Mutex
	fail bool
}

func (f *failingReads) Read(ctx context.Context, roomID string, fromSeq uint64) ([]*aetherv1.Event, error) {
	f.mu.Lock()
	fail := f.fail
	f.mu.Unlock()
	if fail {
		return nil, errors.New("failingReads: read throttled")
	}
	return f.LogStore.Read(ctx, roomID, fromSeq)
}

// An owner that holds the room but cannot read its log is not serving it: Tail fails on its first
// read and must not have said ready first (W11-W13 — the store throttling reads; the gateway would
// signal LIVE and end the stream on every attempt).
func TestTailReadyNotCalledWhenTheFirstReadFails(t *testing.T) {
	ctx := context.Background()
	log := &failingReads{LogStore: logstore.NewMemory()}
	rt := roomruntime.New(log, fanout.NewMemory())
	if _, applied, err := rt.Commit(ctx, "room", "A", 1, kvBody("k", "v")); err != nil || !applied {
		t.Fatalf("commit: applied=%v err=%v", applied, err)
	}
	log.mu.Lock()
	log.fail = true
	log.mu.Unlock()

	called := false
	err := rt.Tail(ctx, "room", 0, func(*aetherv1.Event) error { return nil },
		roomruntime.WithTailReady(func() error { called = true; return nil }))
	if err == nil {
		t.Fatal("Tail with a failing log returned nil, want the read error")
	}
	if called {
		t.Fatal("ready fired although the first log read failed")
	}
}
