package roomruntime_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/coord/coordtest"
	"github.com/SamarthParnami/aether/go/internal/fanout"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

func cursor(x int32) *aetherv1.EphemeralBody {
	return &aetherv1.EphemeralBody{Kind: &aetherv1.EphemeralBody_Cursor{Cursor: &aetherv1.Cursor{X: float32(x)}}}
}

// The hot paths must not write to the lease row while the lease is fresh. Broadcast carries every
// cursor move and presence ping; a Claim on each one is a conditional DynamoDB write per message —
// docs/09-cost.md's largest line (~$6k/month at 1,000 classes). The background loop keeps a read-held
// lease fresh, so a request on a held room only needs the store once the lease is half gone.
func TestHotPathsSkipTheStoreWhileTheLeaseIsFresh(t *testing.T) {
	ctx := context.Background()
	co := &countingCoord{Coordinator: coord.NewMemory()}
	c := newCluster(co)
	a := c.node("A")

	mustCommit(t, a, "room", "x", 1) // takes the room: the one Claim this test allows up front
	if got := co.claims.Load(); got != 1 {
		t.Fatalf("claims after the first commit = %d, want 1", got)
	}

	hammer := func(seq *uint64) {
		t.Helper()
		for i := range 100 {
			if err := a.Broadcast(ctx, "room", "x", cursor(int32(i))); err != nil {
				t.Fatalf("broadcast: %v", err)
			}
		}
		for range 5 {
			*seq++
			mustCommit(t, a, "room", "x", *seq)
			if _, err := a.Join(ctx, "room"); err != nil {
				t.Fatalf("join: %v", err)
			}
		}
		_, closeStream, err := a.OpenStream(ctx, "room")
		if err != nil {
			t.Fatalf("open stream: %v", err)
		}
		closeStream()
	}

	seq := uint64(1)
	hammer(&seq)
	c.clk.advance(testTTL/2 - time.Second) // still more than half the lease left
	hammer(&seq)
	if got := co.claims.Load(); got != 1 {
		t.Fatalf("claims = %d after 200 broadcasts, 10 commits, 10 joins and 2 stream opens on a fresh "+
			"held lease, want still 1 — the hot paths are writing to the lease row", got)
	}

	// Past the halfway mark the next request extends the lease — once — and the ones after it are
	// back on the fresh path.
	c.clk.advance(2 * time.Second)
	hammer(&seq)
	if got := co.claims.Load(); got != 2 {
		t.Fatalf("claims = %d past half the lease, want 2 (one extension, then fresh again)", got)
	}
	if !a.HoldsLease("room") || c.owner(t, "room") != "A" {
		t.Fatal("A lost the room it was serving")
	}
}

// The other side: a room this node does NOT hold always asks the store, so the fresh path cannot be
// satisfied by never claiming — a takeover still happens, and a room someone else holds is refused.
func TestHotPathsStillClaimARoomTheNodeDoesNotHold(t *testing.T) {
	ctx := context.Background()
	co := &countingCoord{Coordinator: coord.NewMemory()}
	c := newCluster(co)
	a, b := c.node("A"), c.node("B")

	if err := a.Broadcast(ctx, "room", "x", cursor(1)); err != nil {
		t.Fatalf("first broadcast on a free room: %v", err)
	}
	if co.claims.Load() != 1 || c.owner(t, "room") != "A" {
		t.Fatalf("a broadcast on a free room did not take it (claims=%d owner=%q)", co.claims.Load(), c.owner(t, "room"))
	}
	if err := b.Broadcast(ctx, "room", "y", cursor(2)); !errors.Is(err, roomruntime.ErrNotOwner) {
		t.Fatalf("broadcast on a room another node holds = %v, want ErrNotOwner", err)
	}
	if co.claims.Load() != 2 {
		t.Fatalf("claims = %d, want 2 — B must ask the store, it holds nothing", co.claims.Load())
	}
}

// The lease boundary is exclusive at expiry, on the node exactly as in the store: at now == expiry
// the lease is gone. A node that still counted it as held would serve a room the store has already
// freed — and a draining node would take it back instead of refusing it.
func TestLeaseBoundaryIsExclusiveAtExpiry(t *testing.T) {
	ctx := context.Background()
	co := &countingCoord{Coordinator: coord.NewMemory()}
	c := newCluster(co)
	a, b := c.node("A"), c.node("B")

	mustCommit(t, a, "room", "x", 1)
	l, ok, err := co.Current(ctx, "room", c.clk.now())
	if err != nil || !ok {
		t.Fatalf("Current after the commit: %+v %v %v", l, ok, err)
	}

	c.clk.advance(l.Expiry.Sub(c.clk.now()) - time.Nanosecond) // one tick before expiry
	if !a.HoldsLease("room") || c.owner(t, "room") != "A" {
		t.Fatalf("one nanosecond before expiry: A holds=%v, store owner=%q — want A on both",
			a.HoldsLease("room"), c.owner(t, "room"))
	}

	c.clk.advance(time.Nanosecond) // now == expiry
	if a.HoldsLease("room") {
		t.Fatal("A still believes it holds the room at now == expiry")
	}
	if got := c.owner(t, "room"); got != "" {
		t.Fatalf("store owner at now == expiry = %q, want none", got)
	}

	a.SetDraining(true)
	claims := co.claims.Load()
	if _, _, err := a.Commit(ctx, "room", "x", 2, kvBody("k", "v2")); !errors.Is(err, roomruntime.ErrDraining) {
		t.Fatalf("draining commit at now == expiry = %v, want ErrDraining — the lease is gone, so "+
			"the admission gate applies", err)
	}
	if co.claims.Load() != claims || c.owner(t, "room") != "" {
		t.Fatalf("the draining node touched the store (claims %d → %d, owner %q) — it must refuse "+
			"without claiming", claims, co.claims.Load(), c.owner(t, "room"))
	}

	// And the store agrees the room is free at that instant: another node takes it.
	mustCommit(t, b, "room", "y", 1)
	if got := c.owner(t, "room"); got != "B" {
		t.Fatalf("owner after B's commit at now == expiry = %q, want B", got)
	}
}

// durationTickers records the period of every ticker the runtime asks for.
type durationTickers struct {
	mu     sync.Mutex
	asked  []time.Duration
	ticker *tickers
}

func (d *durationTickers) option() roomruntime.Option {
	return roomruntime.WithTicker(func(p time.Duration) roomruntime.Ticker {
		d.mu.Lock()
		d.asked = append(d.asked, p)
		d.mu.Unlock()
		ft := &fakeTicker{c: make(chan time.Time)}
		d.ticker.made <- ft
		return ft
	})
}

func (d *durationTickers) last(t *testing.T) time.Duration {
	t.Helper()
	d.ticker.next(t)
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.asked[len(d.asked)-1]
}

// tailPoll asks for the poll period a Tail on rt runs with.
func tailPoll(t *testing.T, rt *roomruntime.Runtime, d *durationTickers) time.Duration {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- rt.Tail(ctx, "room", 0, func(*aetherv1.Event) error { return nil }) }()
	p := d.last(t)
	cancel()
	<-done
	return p
}

// The Tail poll is kept below the lease TTL. After a re-home it is how a reader on the old node sees
// the new owner's writes, so it must never be the slowest step of a recovery the TTL already bounds.
func TestTailPollIsKeptBelowTheLeaseTTL(t *testing.T) {
	cases := []struct {
		name string
		ttl  time.Duration
		poll time.Duration // 0: the default
		want time.Duration
	}{
		{"default poll under the default TTL is kept", 0, 0, 3 * time.Second},
		{"explicit poll under the TTL is kept", 10 * time.Second, 5 * time.Second, 5 * time.Second},
		{"default poll above a short TTL is capped", time.Second, 0, time.Second / 3},
		{"explicit poll above the TTL is capped", 3 * time.Second, 5 * time.Second, time.Second},
		{"explicit poll equal to the TTL is capped", 3 * time.Second, 3 * time.Second, time.Second},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d := &durationTickers{ticker: newTickers()}
			opts := []roomruntime.Option{d.option()}
			if tc.ttl > 0 {
				opts = append(opts, roomruntime.WithLeaseTTL(tc.ttl))
			}
			if tc.poll > 0 {
				opts = append(opts, roomruntime.WithTailPollInterval(tc.poll))
			}
			rt := roomruntime.New(logstore.NewMemory(), fanout.NewMemory(), opts...)
			if got := tailPoll(t, rt, d); got != tc.want {
				t.Fatalf("tail poll = %v, want %v", got, tc.want)
			}
		})
	}
}

// A non-positive TTL is ignored rather than producing leases born expired and a renewal ticker that
// panics on a zero period.
func TestNonPositiveLeaseTTLIsIgnored(t *testing.T) {
	for _, ttl := range []time.Duration{0, -time.Second} {
		d := &durationTickers{ticker: newTickers()}
		clk := &fakeClock{t: time.Unix(1000, 0)}
		co := coord.NewMemory()
		rt := roomruntime.New(logstore.NewMemory(), fanout.NewMemory(),
			roomruntime.WithCoordinator(co), roomruntime.WithClock(clk.now),
			roomruntime.WithLeaseTTL(ttl), d.option())

		rt.Start()
		if got := d.last(t); got != 2*time.Second {
			t.Fatalf("WithLeaseTTL(%v): renewal period = %v, want the default TTL/3 = 2s", ttl, got)
		}
		rt.Stop()

		mustCommit(t, rt, "room", "x", 1)
		l, ok, err := co.Current(context.Background(), "room", clk.now())
		if err != nil || !ok || l.Expiry.Sub(clk.now()) != 6*time.Second {
			t.Fatalf("WithLeaseTTL(%v): lease %+v (held=%v err=%v), want the default 6s", ttl, l, ok, err)
		}
	}
}

// A room whose Release did not answer is being handed back, so the fresh-lease fast path must not
// serve it from memory: a request that arrives anyway (the directory still names this node) has to
// take the lease again first. Served on the record it was releasing, the room would be read but
// never renewed — the renewal loop skips a room being released — and its readers would lose it one
// TTL later on a perfectly healthy node.
func TestARoomWhoseReleaseFailedIsReclaimedBeforeItIsServed(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	faulty := coordtest.New(coord.NewMemory())
	c := newCluster(faulty)
	a := c.node("A")

	mustCommit(t, a, "room", "x", 1)
	faulty.FailRelease(errStore)
	if err := a.Release(ctx, "room"); err == nil {
		t.Fatal("Release succeeded while the store was failing")
	}
	faulty.FailRelease(nil)

	done := startReader(ctx, t, a, "room") // a request arrives anyway
	c.passTime(ctx, 3*testTTL, a)
	if !a.HoldsLease("room") || c.owner(t, "room") != "A" {
		t.Fatalf("after three lease lifetimes with a reader: A holds=%v, owner=%q — the room was "+
			"served on the record it was releasing and never renewed", a.HoldsLease("room"), c.owner(t, "room"))
	}
	stillStreaming(t, done, "serving a room whose release had failed")
}
