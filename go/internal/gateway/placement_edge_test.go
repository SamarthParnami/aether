package gateway

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/membership"
)

// A client that leaves during a Join's ride-out of a placement gap ends the ride-out: the gateway
// reads the directory no more for it. The bounded Join retry (05-design-gateway §7) is bounded by
// the connection as well as by its attempt count.
func TestJoinRideOutEndsWhenTheClientLeaves(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		dir := &countingDir{Coordinator: coord.NewMemory(), reads: map[string]int{}}
		// No WithPlacement: the room is unowned and stays so, a gap the Join rides out.
		gw := NewServer(DevAuthenticator{Header: "X"}, NewOwnerLocator(dir), WithRand(newLockedRand(1)))

		cl := newDSTClient("leaver", "between-owners")
		cl.connect(ctx, gw, 0)
		time.Sleep(10 * time.Millisecond) // inside the first ride-out wait ([100ms, 200ms])
		synctest.Wait()
		if got := dir.readsOf("between-owners"); got != 1 {
			t.Fatalf("directory reads before the client left = %d, want 1", got)
		}
		cl.disconnect()
		time.Sleep(time.Second)
		synctest.Wait()
		if got := dir.readsOf("between-owners"); got != 1 {
			t.Fatalf("directory reads after the client left mid ride-out = %d, want still 1", got)
		}
	})
}

// A transport failure drops the pooled client for that address, so the pool does not keep an entry
// per dead pod across a fleet's churn. (The RPCs themselves would behave the same either way:
// pooled clients are stateless, which is why mutation M14 survived the routing tests.)
func TestTransportFailureDropsThePooledClient(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		reg := membership.NewMemory()
		pn := newPartNet() // nothing serves "ghost": every dial fails at the transport
		if _, err := reg.Register(ctx, membership.Node{ID: "ghost", Addr: "ghost"}, time.Now(), time.Hour); err != nil {
			t.Fatal(err)
		}
		loc := NewOwnerLocator(coord.NewMemory(), WithLocatorHTTPClient(pn.client("gw")), WithPlacement(reg, time.Second))
		if err := loc.RefreshView(ctx); err != nil {
			t.Fatal(err)
		}
		gw := NewServer(DevAuthenticator{Header: "X"}, loc, WithRand(newLockedRand(1)))
		cl := newDSTClient("c", "room")
		cl.connect(ctx, gw, 0) // a fresh Join: GetSnapshot to "ghost" fails at the transport
		time.Sleep(2 * time.Second)
		synctest.Wait()
		cl.mu.Lock()
		state := cl.state
		cl.mu.Unlock()
		loc.mu.Lock()
		_, pooled := loc.clients["ghost"]
		loc.mu.Unlock()
		if state != joinFailed {
			t.Fatalf("join state %v, want failed", state)
		}
		if pooled {
			t.Fatal("the pooled client for an address whose dial failed is still pooled after the Join gave up")
		}
		cl.disconnect()
		synctest.Wait()
	})
}
