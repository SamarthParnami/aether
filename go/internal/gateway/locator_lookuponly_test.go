package gateway

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/SamarthParnami/aether/go/internal/coord"
)

// placesOnMissDir is a directory that places on a miss unless the read is lookup-only, the way
// aether-node's localPlacement does: a non-lookup-only read of an unowned room claims it for "node-p".
// Each read takes its answer from the store as it was when the read STARTED (a GetItem that has
// reached the server), then parks until released, and it records whether each read was lookup-only.
type placesOnMissDir struct {
	coord.Coordinator
	gate chan struct{}

	mu          sync.Mutex
	lookupOnly  []bool // one entry per read, in call order
	placedClaim int    // claims made on a miss
}

func (d *placesOnMissDir) Current(ctx context.Context, roomID string, now time.Time) (coord.Lease, bool, error) {
	d.mu.Lock()
	d.lookupOnly = append(d.lookupOnly, LookupOnly(ctx))
	d.mu.Unlock()
	// Read first, then park: released together, two parked reads must not see each other's claim.
	l, ok, err := d.Coordinator.Current(ctx, roomID, now)
	select {
	case <-d.gate:
	case <-ctx.Done():
		return coord.Lease{}, false, ctx.Err()
	}
	if err != nil || ok || LookupOnly(ctx) {
		return l, ok, err
	}
	d.mu.Lock()
	d.placedClaim++
	d.mu.Unlock()
	if _, _, err := d.Claim(ctx, roomID, "node-p", "10.0.0.7:9090", now, time.Hour); err != nil {
		return coord.Lease{}, false, err
	}
	return d.Coordinator.Current(ctx, roomID, now)
}

func (d *placesOnMissDir) reads() []bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]bool(nil), d.lookupOnly...)
}

// The singleflight never shares a lookup-only read (a Broadcast's) with a placing one (a Join's,
// the relay's, a Commit's), in either order. The shared read runs on its first caller's ctx values,
// and a directory that places on a miss reads LookupOnly from them: shared, a Join could get a
// Broadcast's lookup-only "unowned" (and freeze for nothing), or a Broadcast could place a room by
// riding a Join's read. The answer each caller gets must be the one its own kind of read gives.
func TestLocatorNeverSharesALookupOnlyReadWithAPlacingOne(t *testing.T) {
	for _, broadcastFirst := range []bool{true, false} {
		name := map[bool]string{true: "lookup-only read in flight first", false: "placing read in flight first"}[broadcastFirst]
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				dir := &placesOnMissDir{Coordinator: coord.NewMemory(), gate: make(chan struct{})}
				loc := NewOwnerLocator(dir)

				type answer struct {
					addr string
					err  error
				}
				bcast, join := make(chan answer, 1), make(chan answer, 1)
				startBroadcast := func() {
					go func() {
						_, addr, err := loc.Owner(withLookupOnly(t.Context()), "class")
						bcast <- answer{addr, err}
					}()
				}
				startJoin := func() {
					go func() {
						_, addr, err := loc.Owner(t.Context(), "class")
						join <- answer{addr, err}
					}()
				}
				if broadcastFirst {
					startBroadcast()
					synctest.Wait()
					startJoin()
				} else {
					startJoin()
					synctest.Wait()
					startBroadcast()
				}
				synctest.Wait()
				if got := dir.reads(); len(got) != 2 || got[0] == got[1] {
					t.Fatalf("directory reads (lookup-only?) = %v, want two: one of each kind", got)
				}

				close(dir.gate)
				synctest.Wait()
				j, b := <-join, <-bcast
				if j.err != nil || j.addr != "10.0.0.7:9090" {
					t.Fatalf("the placing resolve got %q, %v; want the node its own read placed the room on", j.addr, j.err)
				}
				if broadcastFirst && !errors.Is(b.err, ErrNoOwner) {
					// Its read ran before the room was placed, and it never places: no owner.
					t.Fatalf("the lookup-only resolve got %q, %v; want ErrNoOwner", b.addr, b.err)
				}
				if dir.placedClaim != 1 {
					t.Fatalf("%d claims on a miss, want exactly 1 (the placing read's)", dir.placedClaim)
				}
			})
		})
	}
}
