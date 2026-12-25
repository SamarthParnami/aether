package gateway_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/coord/coordtest"
	"github.com/SamarthParnami/aether/go/internal/gateway"
)

// gatedDir is a directory whose reads park until released, counting reads per room.
type gatedDir struct {
	coord.Coordinator
	gate chan struct{}

	mu    sync.Mutex
	reads map[string]int
}

func newGatedDir(inner coord.Coordinator) *gatedDir {
	return &gatedDir{Coordinator: inner, gate: make(chan struct{}), reads: map[string]int{}}
}

func (g *gatedDir) Current(ctx context.Context, roomID string, now time.Time) (coord.Lease, bool, error) {
	g.mu.Lock()
	g.reads[roomID]++
	g.mu.Unlock()
	select {
	case <-g.gate:
	case <-ctx.Done():
		return coord.Lease{}, false, ctx.Err()
	}
	return g.Coordinator.Current(ctx, roomID, now)
}

func (g *gatedDir) readsOf(roomID string) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.reads[roomID]
}

type resolved struct {
	addr string
	err  error
}

// W17: when an owner dies, every relay on the gateway re-resolves its room in the same window. The
// locator sends ONE directory read per room however many callers are asking, and every caller gets
// its answer. The caller that started the read can leave without failing the others; a different
// room is a different read; and a read that has finished is not cached, so the next resolve reads
// the directory again.
func TestLocatorSharesOneDirectoryReadPerRoom(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		base := coord.NewMemory()
		now := time.Now()
		mustClaim(t, base, "class", "node-a", "10.0.0.9:9090", now, time.Hour)
		dir := newGatedDir(base)
		loc := gateway.NewOwnerLocator(dir)

		// The first caller starts the read, then leaves.
		leaderCtx, leave := context.WithCancel(t.Context())
		leader := make(chan resolved, 1)
		go func() {
			_, addr, err := loc.Owner(leaderCtx, "class")
			leader <- resolved{addr, err}
		}()
		synctest.Wait()

		const n = 30
		answers := make(chan resolved, n)
		for range n {
			go func() {
				_, addr, err := loc.Owner(t.Context(), "class")
				answers <- resolved{addr, err}
			}()
		}
		other := make(chan resolved, 1)
		go func() {
			_, addr, err := loc.Owner(t.Context(), "another-class")
			other <- resolved{addr, err}
		}()
		synctest.Wait()
		if got := dir.readsOf("class"); got != 1 {
			t.Fatalf("%d concurrent resolves of one room sent %d directory reads, want 1", n+1, got)
		}
		if got := dir.readsOf("another-class"); got != 1 {
			t.Fatalf("a resolve of another room sent %d reads, want its own 1", got)
		}

		leave()
		synctest.Wait()
		if r := <-leader; !errors.Is(r.err, context.Canceled) {
			t.Fatalf("the caller that left got %q, %v; want its own context.Canceled", r.addr, r.err)
		}

		close(dir.gate)
		synctest.Wait()
		for range n {
			if r := <-answers; r.err != nil || r.addr != "10.0.0.9:9090" {
				t.Fatalf("a waiting caller got %q, %v; want the owner, after the reader left", r.addr, r.err)
			}
		}
		if r := <-other; !errors.Is(r.err, gateway.ErrNoOwner) {
			t.Fatalf("the other room resolved to %q, %v; want ErrNoOwner", r.addr, r.err)
		}

		if _, _, err := loc.Owner(t.Context(), "class"); err != nil {
			t.Fatal(err)
		}
		if got := dir.readsOf("class"); got != 2 {
			t.Fatalf("a resolve after the shared read finished made %d reads in all, want 2 (no caching)", got)
		}
	})
}

// A shared read that fails fails every caller sharing it the same way: ErrDirectoryUnavailable,
// never ErrNoOwner. One failed read must not turn into a herd of "unowned" answers that placement
// would act on.
func TestLocatorSharedReadFailureIsDirectoryUnavailableForAll(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		faulty := coordtest.New(coord.NewMemory())
		faulty.FailCurrent(errors.New("throttled"))
		dir := newGatedDir(faulty)
		loc := gateway.NewOwnerLocator(dir)

		const n = 10
		answers := make(chan error, n)
		for range n {
			go func() {
				_, _, err := loc.Owner(t.Context(), "class")
				answers <- err
			}()
		}
		synctest.Wait()
		close(dir.gate)
		synctest.Wait()
		for range n {
			if err := <-answers; !errors.Is(err, gateway.ErrDirectoryUnavailable) {
				t.Fatalf("a caller sharing a failed read got %v, want ErrDirectoryUnavailable", err)
			}
		}
		if got := dir.readsOf("class"); got != 1 {
			t.Fatalf("%d callers sent %d reads, want 1", n, got)
		}
	})
}

// The shared read is bounded by the owner-call timeout, so a store that never answers cannot pin
// it: every caller gets ErrDirectoryUnavailable once the bound passes, and the next resolve reads
// again.
func TestLocatorSharedReadIsBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := newGatedDir(coord.NewMemory()) // the gate never opens: a hung store
		loc := gateway.NewOwnerLocator(dir, gateway.WithOwnerCallTimeout(2*time.Second))

		start := time.Now()
		_, _, err := loc.Owner(context.Background(), "class")
		if !errors.Is(err, gateway.ErrDirectoryUnavailable) || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("a read of a hung store = %v, want ErrDirectoryUnavailable wrapping DeadlineExceeded", err)
		}
		if waited := time.Since(start); waited != 2*time.Second {
			t.Fatalf("the caller waited %v, want the 2s bound", waited)
		}
		_, _, _ = loc.Owner(context.Background(), "class")
		if got := dir.readsOf("class"); got != 2 {
			t.Fatalf("reads after a timed-out shared read = %d, want 2 (a fresh read, not the dead one)", got)
		}
	})
}

// Disabling the owner-call bound does not unbound the shared read: it is detached from every caller,
// so nothing else would end it, and one hung read would then hold the room's resolves forever.
// Each caller still stops at its own deadline; the read gives up at DefaultOwnerCallTimeout, and
// the next resolve reads afresh.
func TestLocatorSharedReadIsBoundedWithTheOwnerCallBoundOff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := newGatedDir(coord.NewMemory()) // the gate never opens: a hung store
		loc := gateway.NewOwnerLocator(dir, gateway.WithOwnerCallTimeout(0))
		defer time.Sleep(gateway.DefaultOwnerCallTimeout) // runs last: let the second hung read give up too

		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if _, _, err := loc.Owner(ctx, "class"); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("a caller with a 1s deadline got %v, want its own DeadlineExceeded", err)
		}
		time.Sleep(gateway.DefaultOwnerCallTimeout) // the hung read has given up by now
		start := time.Now()
		ctx2, cancel2 := context.WithTimeout(context.Background(), time.Second)
		defer cancel2()
		_, _, _ = loc.Owner(ctx2, "class")
		if got := dir.readsOf("class"); got != 2 {
			t.Fatalf("reads after the hung read's bound passed = %d, want 2 (a fresh read)", got)
		}
		if waited := time.Since(start); waited != time.Second {
			t.Fatalf("the fresh resolve waited %v, want its own 1s deadline", waited)
		}
	})
}
