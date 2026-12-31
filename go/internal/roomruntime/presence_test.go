package roomruntime_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/fanout"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

// fakeTime is a clock plus the AfterFunc seam. Advance runs every timer that falls due, in time
// order, on the test goroutine, with Now set to the timer's own time.
type fakeTime struct {
	mu      sync.Mutex
	now     time.Time
	seq     int
	pending []*fakeTimer
}

type fakeTimer struct {
	at      time.Time
	seq     int
	f       func()
	stopped bool
}

func newFakeTime() *fakeTime { return &fakeTime{now: time.Date(2026, 12, 25, 8, 0, 0, 0, time.UTC)} }

func (c *fakeTime) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeTime) AfterFunc(d time.Duration, f func()) func() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seq++
	ft := &fakeTimer{at: c.now.Add(d), seq: c.seq, f: f}
	c.pending = append(c.pending, ft)
	return func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		was := !ft.stopped
		ft.stopped = true
		return was
	}
}

// timerStorm is how many timers may fire at one instant before Advance gives up: a timer that
// re-arms itself at "now" forever (a busy loop in production) fails fast instead of hanging.
const timerStorm = 10_000

// Advance moves the clock forward by d, firing due timers on the way.
func (c *fakeTime) Advance(d time.Duration) {
	c.mu.Lock()
	target := c.now.Add(d)
	c.mu.Unlock()
	var last time.Time
	same := 0
	for {
		c.mu.Lock()
		var due *fakeTimer
		for _, ft := range c.pending {
			if ft.stopped || ft.at.After(target) {
				continue
			}
			if due == nil || ft.at.Before(due.at) || (ft.at.Equal(due.at) && ft.seq < due.seq) {
				due = ft
			}
		}
		if due == nil {
			c.now = target
			c.mu.Unlock()
			return
		}
		due.stopped = true
		c.now = due.at
		c.mu.Unlock()
		if due.at.Equal(last) {
			if same++; same > timerStorm {
				panic("fakeTime: more than 10000 timers fired at " + due.at.String() + ": a timer re-arms itself at now")
			}
		} else {
			last, same = due.at, 0
		}
		due.f()
	}
}

// armed is the number of timers still pending.
func (c *fakeTime) armed() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, ft := range c.pending {
		if !ft.stopped {
			n++
		}
	}
	return n
}

// leave is one server-declared leave as the bus saw it.
type leave struct {
	client string        // its Ephemeral.origin_client_id: the silent connection's
	pid    string        // its Presence.participant_id
	at     time.Duration // since the start
	from   string        // which node published it
}

// presenceRoom is one fake clock, one coordinator, one log and one SHARED ephemeral bus (a stale
// owner's publish would reach the clients, as on the Redis bus), with owners added as needed.
type presenceRoom struct {
	t      *testing.T
	clock  *fakeTime
	start  time.Time
	co     coord.Coordinator
	log    logstore.LogStore
	bus    *fanout.MemoryEphemeral
	mu     sync.Mutex
	leaves []leave
	// sending is set while a test client's Broadcast runs: what is published then is the client's
	// own Presence, anything else is the owner's. Timers fire only inside Advance, on the test
	// goroutine, so the two never overlap.
	sending bool
}

func newPresenceRoom(t *testing.T) *presenceRoom {
	t.Helper()
	c := newFakeTime()
	return &presenceRoom{
		t: t, clock: c, start: c.Now(), co: coord.NewMemory(), log: logstore.NewMemory(), bus: fanout.NewMemoryEphemeral(),
	}
}

// owner adds a node. Each node publishes through a tagging view of the shared bus.
func (p *presenceRoom) owner(name string, ttl time.Duration) *roomruntime.Runtime {
	p.t.Helper()
	return p.ownerAt(name, ttl, p.clock.Now)
}

// ownerAt is owner with the node's own wall clock, for a node whose clock is off.
func (p *presenceRoom) ownerAt(name string, ttl time.Duration, now func() time.Time) *roomruntime.Runtime {
	p.t.Helper()
	return roomruntime.New(p.log, fanout.NewMemory(),
		roomruntime.WithNodeID(name), roomruntime.WithAddr(name), roomruntime.WithCoordinator(p.co),
		roomruntime.WithClock(now), roomruntime.WithPresenceTimer(p.clock.AfterFunc),
		roomruntime.WithLeaseTTL(ttl), roomruntime.WithEphemeralFanout(&taggingBus{name: name, room: p}))
}

// taggingBus records every server-declared leave (a leave no test client sent) with the node that
// published it.
type taggingBus struct {
	name string
	room *presenceRoom
}

func (b *taggingBus) Publish(roomID string, e *aetherv1.Ephemeral) {
	b.room.mu.Lock()
	sending := b.room.sending
	b.room.mu.Unlock()
	if pr := e.GetBody().GetPresence(); pr.GetLeaving() && !sending {
		if e.GetRoomId() != roomID || pr.GetDisplayName() != "" || pr.GetIntervalSeconds() != 0 || pr.GetRole() != 0 {
			b.room.t.Errorf("server leave %v in room %q is not Presence{participant_id, leaving}", e, roomID)
		}
		b.room.mu.Lock()
		b.room.leaves = append(b.room.leaves,
			leave{e.GetOriginClientId(), pr.GetParticipantId(), b.room.clock.Now().Sub(b.room.start), b.name})
		b.room.mu.Unlock()
	}
	b.room.bus.Publish(roomID, e)
}

func (b *taggingBus) Subscribe(roomID string, fn func(*aetherv1.Ephemeral)) fanout.Subscription {
	return b.room.bus.Subscribe(roomID, fn)
}

func (p *presenceRoom) got() []leave {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.leaves)
}

func presenceBody(pr *aetherv1.Presence) *aetherv1.EphemeralBody {
	return &aetherv1.EphemeralBody{Kind: &aetherv1.EphemeralBody_Presence{Presence: pr}}
}

// beat sends pid's Presence through rt into "room", stating interval seconds (0 = not stated).
func (p *presenceRoom) beat(rt *roomruntime.Runtime, pid string, interval uint32) {
	p.t.Helper()
	p.send(rt, &aetherv1.Presence{ParticipantId: pid, DisplayName: pid, IntervalSeconds: interval})
}

// send broadcasts pr from its participant's own connection, client-<pid>.
func (p *presenceRoom) send(rt *roomruntime.Runtime, pr *aetherv1.Presence) {
	p.t.Helper()
	p.sendFrom(rt, client(pr.GetParticipantId()), pr)
}

// sendFrom broadcasts pr from connection clientID (one person may have several, one per tab).
func (p *presenceRoom) sendFrom(rt *roomruntime.Runtime, clientID string, pr *aetherv1.Presence) {
	p.t.Helper()
	p.mu.Lock()
	p.sending = true
	p.mu.Unlock()
	err := rt.Broadcast(context.Background(), "room", clientID, presenceBody(pr))
	p.mu.Lock()
	p.sending = false
	p.mu.Unlock()
	if err != nil {
		p.t.Fatalf("broadcast %v from %s: %v", pr, clientID, err)
	}
}

func client(pid string) string { return "client-" + pid }

// until advances the clock to sec seconds after the start.
func (p *presenceRoom) until(sec int) {
	p.clock.Advance(p.start.Add(time.Duration(sec) * time.Second).Sub(p.clock.Now()))
}

func (p *presenceRoom) wantLeaves(want ...leave) {
	p.t.Helper()
	if got := p.got(); !slices.Equal(got, want) {
		p.t.Fatalf("at %v: server leaves = %v, want %v", p.clock.Now().Sub(p.start), got, want)
	}
}

// left is the owner's leave for pid's own connection, at sec, published by node from.
func left(pid string, sec int, from string) leave { return leftConn(client(pid), pid, sec, from) }

// leftConn is the owner's leave for connection clientID, which named pid.
func leftConn(clientID, pid string, sec int, from string) leave {
	return leave{clientID, pid, time.Duration(sec) * time.Second, from}
}

const longTTL = 24 * time.Hour

// TestPresenceSteadyBeaterStays: a participant beating every 30 s for six hours is never declared
// gone, and the room never holds more than one timer.
func TestPresenceSteadyBeaterStays(t *testing.T) {
	p := newPresenceRoom(t)
	rt := p.owner("a", longTTL)
	for s := 0; s <= 6*3600; s += 30 {
		p.until(s)
		p.beat(rt, "alice", 30)
		if n := p.clock.armed(); n != 1 {
			t.Fatalf("%d timers armed at %d s, want 1", n, s)
		}
	}
	p.wantLeaves()
}

// TestPresenceSilentAt100NotAt99: a 30 s beater (stated, or 0 = the default) that stops is declared
// gone exactly 100 s after its last beat, once; afterwards the room holds no timer.
func TestPresenceSilentAt100NotAt99(t *testing.T) {
	for _, stated := range []uint32{0, 30} {
		p := newPresenceRoom(t)
		rt := p.owner("a", longTTL)
		p.beat(rt, "alice", stated)
		p.until(30)
		p.beat(rt, "alice", stated) // the last beat
		p.until(129)
		p.wantLeaves()
		p.until(130)
		p.wantLeaves(left("alice", 130, "a"))
		p.until(10_000)
		p.wantLeaves(left("alice", 130, "a"))
		if n := p.clock.armed(); n != 0 {
			t.Fatalf("stated %d: %d timers still armed for an empty room", stated, n)
		}
	}
}

// TestPresenceSixtySecondBeater survives 100 s and is declared gone at 190 s; a 30 s beater in the
// same room goes at 100 s.
func TestPresenceSixtySecondBeater(t *testing.T) {
	p := newPresenceRoom(t)
	rt := p.owner("a", longTTL)
	p.beat(rt, "alice", 60)
	p.beat(rt, "bob", 30)
	p.until(189)
	p.wantLeaves(left("bob", 100, "a"))
	p.until(190)
	p.wantLeaves(left("bob", 100, "a"), left("alice", 190, "a"))
}

// TestPresenceLatestIntervalWins: 60 → 30 shortens the deadline to the 30 s one; 30 → 60 lengthens it.
func TestPresenceLatestIntervalWins(t *testing.T) {
	p := newPresenceRoom(t)
	rt := p.owner("a", longTTL)
	p.beat(rt, "alice", 60)
	p.until(10)
	p.beat(rt, "alice", 30) // due at 10 + 100, not 0 + 190
	p.until(109)
	p.wantLeaves()
	p.until(110)
	p.wantLeaves(left("alice", 110, "a"))

	p.until(200)
	p.beat(rt, "bob", 30)
	p.until(210)
	p.beat(rt, "bob", 60) // due at 210 + 190 = 400; the timer armed for 300 finds nobody due
	p.until(399)
	p.wantLeaves(left("alice", 110, "a"))
	p.until(400)
	p.wantLeaves(left("alice", 110, "a"), left("bob", 400, "a"))
}

// TestPresenceExplicitLeaveNoDuplicate: a client's own leaving (the gateway goodbye is the same
// Broadcast) drops the entry, so the server never sends a second leave. A later beat tracks afresh.
func TestPresenceExplicitLeaveNoDuplicate(t *testing.T) {
	p := newPresenceRoom(t)
	rt := p.owner("a", longTTL)
	p.beat(rt, "alice", 30)
	p.beat(rt, "bob", 30)
	p.until(20)
	p.send(rt, &aetherv1.Presence{ParticipantId: "alice", Leaving: true})
	p.until(10_000)
	p.wantLeaves(left("bob", 100, "a"))

	p.beat(rt, "alice", 30)
	p.until(10_100)
	p.wantLeaves(left("bob", 100, "a"), left("alice", 10_100, "a"))
}

// TestPresenceTwoTabsOneSilent: one person in two tabs is two connections. The tab that falls
// silent is declared gone under its own client id, once; the tab that keeps beating is not, until
// it too falls silent. A connection that beats again after its leave is tracked afresh.
func TestPresenceTwoTabsOneSilent(t *testing.T) {
	p := newPresenceRoom(t)
	rt := p.owner("a", longTTL)
	p.sendFrom(rt, "tab-1", &aetherv1.Presence{ParticipantId: "alice", IntervalSeconds: 30})
	for s := 0; s <= 300; s += 30 {
		p.until(s)
		p.sendFrom(rt, "tab-2", &aetherv1.Presence{ParticipantId: "alice", IntervalSeconds: 30})
	}
	p.wantLeaves(leftConn("tab-1", "alice", 100, "a"))
	p.until(399)
	p.wantLeaves(leftConn("tab-1", "alice", 100, "a"))
	p.until(400)
	p.wantLeaves(leftConn("tab-1", "alice", 100, "a"), leftConn("tab-2", "alice", 400, "a"))

	p.until(500)
	p.sendFrom(rt, "tab-1", &aetherv1.Presence{ParticipantId: "alice", IntervalSeconds: 30})
	p.until(600)
	p.wantLeaves(leftConn("tab-1", "alice", 100, "a"), leftConn("tab-2", "alice", 400, "a"),
		leftConn("tab-1", "alice", 600, "a"))
}

// TestPresenceClientsDropTheSilentConnection holds the owner's leave to the contract the shipped
// client keeps (packages/react presence.tsx): peers are kept per Ephemeral.origin_client_id, a
// beat adds its origin, a leave deletes its origin. The model below is that client's receive. A
// person with a dead tab and a live one stays listed; one who goes silent everywhere is dropped.
func TestPresenceClientsDropTheSilentConnection(t *testing.T) {
	p := newPresenceRoom(t)
	rt := p.owner("a", longTTL)
	var mu sync.Mutex
	peers := map[string]string{} // origin client id -> participant id, as presence.tsx keeps it
	// On the room's bus itself (what every gateway relays to its clients), which runs handlers in
	// the publisher's goroutine: the map is current as soon as a send or a timer returns.
	sub := p.bus.Subscribe("room", func(e *aetherv1.Ephemeral) {
		pr := e.GetBody().GetPresence()
		mu.Lock()
		defer mu.Unlock()
		switch {
		case pr == nil:
		case pr.GetLeaving():
			delete(peers, e.GetOriginClientId())
		default:
			peers[e.GetOriginClientId()] = pr.GetParticipantId()
		}
	})
	defer sub.Cancel()
	listed := func() []string {
		mu.Lock()
		defer mu.Unlock()
		var out []string
		for c, pid := range peers {
			out = append(out, c+"="+pid)
		}
		slices.Sort(out)
		return out
	}
	wantListed := func(sec int, want ...string) {
		t.Helper()
		p.until(sec)
		if got := listed(); !slices.Equal(got, want) {
			t.Fatalf("at %d s the client lists %v, want %v", sec, got, want)
		}
	}

	p.sendFrom(rt, "alice-tab-1", &aetherv1.Presence{ParticipantId: "alice", IntervalSeconds: 30})
	p.sendFrom(rt, "alice-tab-2", &aetherv1.Presence{ParticipantId: "alice", IntervalSeconds: 30})
	p.sendFrom(rt, "bob", &aetherv1.Presence{ParticipantId: "bob", IntervalSeconds: 60})
	wantListed(0, "alice-tab-1=alice", "alice-tab-2=alice", "bob=bob")
	for s := 30; s <= 180; s += 30 {
		p.until(s)
		p.sendFrom(rt, "alice-tab-2", &aetherv1.Presence{ParticipantId: "alice", IntervalSeconds: 30})
	}
	// alice's first tab went silent at 0 (gone at 100); bob at 0 with 60 s (gone at 190).
	wantListed(189, "alice-tab-2=alice", "bob=bob")
	wantListed(190, "alice-tab-2=alice")
	wantListed(279, "alice-tab-2=alice")
	wantListed(280) // everyone gone
}

// TestPresenceFailoverNoFalseLeave: owner A is cut off (no release) after alice, bob and carol
// beat; once its lease lapses, B takes over and alice and bob beat to B within one interval. Nobody
// who keeps beating is declared gone: not by A (its timer finds its lease lapsed and drops the table
// silently) and not by B (which starts empty). carol, silent since before the failover, is not
// declared by the server at all: that is the documented cost of a memory-only table (the clients'
// own expiry removes her). alice then stops, and B declares her exactly 100 s after her last beat to B.
func TestPresenceFailoverNoFalseLeave(t *testing.T) {
	p := newPresenceRoom(t)
	ttl := 45 * time.Second
	a := p.owner("a", ttl)
	b := p.owner("b", ttl)
	p.beat(a, "alice", 30)
	p.beat(a, "bob", 30)
	p.beat(a, "carol", 30)
	p.until(30)
	p.beat(a, "alice", 30)
	p.beat(a, "bob", 30) // A's lease now runs to 75 s; A is cut off from here on

	p.until(76) // lapsed: B claims on the first beat it serves
	p.beat(b, "alice", 30)
	p.until(80)
	p.beat(b, "bob", 30)
	for s := 106; s <= 1006; s += 30 {
		p.until(s)
		p.beat(b, "alice", 30)
		p.beat(b, "bob", 30)
	}
	p.wantLeaves()
	if n := p.clock.armed(); n != 1 {
		t.Fatalf("%d timers armed, want B's alone (A's must have dropped on its lapsed lease)", n)
	}

	for _, s := range []int{1036, 1066, 1096} { // alice's last beat was at 1006; bob keeps B's lease
		p.until(s)
		p.beat(b, "bob", 30)
	}
	p.until(1105)
	p.wantLeaves()
	p.until(1106)
	p.wantLeaves(left("alice", 1106, "b"))
}

// TestPresenceNewTermStartsEmpty: A hands the room to B, alice keeps beating to B, then A takes the
// room back. A's table from its first term missed every beat B saw, so A must not declare alice on
// that table's deadline (100 s): it relearns her from her next beat.
func TestPresenceNewTermStartsEmpty(t *testing.T) {
	p := newPresenceRoom(t)
	a := p.owner("a", longTTL)
	b := p.owner("b", longTTL)
	p.beat(a, "alice", 30) // A: alice due at 100 s
	p.until(1)
	if err := a.Release(context.Background(), "room"); err != nil {
		t.Fatal(err)
	}
	for _, s := range []int{30, 60, 90} {
		p.until(s)
		p.beat(b, "alice", 30)
	}
	p.until(95)
	if err := b.Release(context.Background(), "room"); err != nil {
		t.Fatal(err)
	}
	p.beat(a, "bob", 30) // A's second term starts here
	p.until(120)
	p.beat(a, "alice", 30)
	p.until(190)
	p.beat(a, "bob", 30)
	p.until(219)
	p.wantLeaves()
	p.until(220)
	p.wantLeaves(left("alice", 220, "a"))
}

// TestPresenceNewTokenStartsEmptyWhileStillBelieving: the same, for an owner that never noticed its
// first term end. A's clock runs 80 s slow, so while A still believes in its lease B takes the room,
// hears alice twice and hands it back. A's next Claim is granted under a new token. That is a new
// term, although A believed it held the room throughout, so A's table must start empty here too.
func TestPresenceNewTokenStartsEmptyWhileStillBelieving(t *testing.T) {
	p := newPresenceRoom(t)
	ttl := 120 * time.Second
	a := p.ownerAt("a", ttl, func() time.Time { return p.clock.Now().Add(-80 * time.Second) })
	b := p.owner("b", ttl)
	p.beat(a, "alice", 30) // A's lease ends at 40 s; by A's clock that is at 120 s. alice due at 100 s
	for _, s := range []int{41, 71} {
		p.until(s)
		p.beat(b, "alice", 30)
	}
	p.until(90)
	if err := b.Release(context.Background(), "room"); err != nil {
		t.Fatal(err)
	}
	p.until(95)
	if !a.HoldsLease("room") {
		t.Fatal("A noticed that its first term ended: this is no longer the case under test")
	}
	p.beat(a, "bob", 30) // past TTL/2 of A's belief, so A claims: a new token
	p.until(101)
	p.wantLeaves() // alice beat at 71 s, to B
	p.beat(a, "alice", 30)
	for _, s := range []int{125, 155, 185} {
		p.until(s)
		p.beat(a, "bob", 30)
	}
	p.until(200)
	p.wantLeaves()
	p.until(201)
	p.wantLeaves(left("alice", 201, "a"))
}

// TestPresenceStopsWhenOwnershipEnds: after Release the old owner never declares anyone and its
// timer is gone by the deadline; Shutdown cancels every room's timer at once.
func TestPresenceStopsWhenOwnershipEnds(t *testing.T) {
	p := newPresenceRoom(t)
	a := p.owner("a", longTTL)
	p.beat(a, "alice", 30)
	if err := a.Release(context.Background(), "room"); err != nil {
		t.Fatal(err)
	}
	p.until(10_000)
	p.wantLeaves()
	if n := p.clock.armed(); n != 0 {
		t.Fatalf("%d timers armed after the released room's deadline", n)
	}

	b := p.owner("b", longTTL)
	for _, room := range []string{"room", "room-2", "room-3"} {
		if err := b.Broadcast(context.Background(), room, "c", presenceBody(&aetherv1.Presence{ParticipantId: "alice"})); err != nil {
			t.Fatal(err)
		}
	}
	if n := p.clock.armed(); n != 3 {
		t.Fatalf("%d timers armed for 3 rooms, want 3", n)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := b.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if n := p.clock.armed(); n != 0 {
		t.Fatalf("%d timers still armed after Shutdown", n)
	}
	p.until(20_000)
	p.wantLeaves()
}

// TestPresenceNonOwnerTracksNothing: a beat refused with ErrNotOwner (another node holds the room)
// leaves no entry and arms no timer on the refusing node.
func TestPresenceNonOwnerTracksNothing(t *testing.T) {
	p := newPresenceRoom(t)
	a := p.owner("a", longTTL)
	b := p.owner("b", longTTL)
	p.beat(a, "alice", 30)
	err := b.Broadcast(context.Background(), "room", "c", presenceBody(&aetherv1.Presence{ParticipantId: "bob"}))
	if !errors.Is(err, roomruntime.ErrNotOwner) {
		t.Fatalf("non-owner Broadcast = %v, want ErrNotOwner", err)
	}
	if n := p.clock.armed(); n != 1 {
		t.Fatalf("%d timers armed, want A's alone", n)
	}
	p.until(100)
	p.wantLeaves(left("alice", 100, "a"))
}

// TestPresenceOtherBroadcastsIgnored: a cursor neither creates an entry nor refreshes one.
func TestPresenceOtherBroadcastsIgnored(t *testing.T) {
	p := newPresenceRoom(t)
	rt := p.owner("a", longTTL)
	cursor := &aetherv1.EphemeralBody{Kind: &aetherv1.EphemeralBody_Cursor{Cursor: &aetherv1.Cursor{ParticipantId: "alice"}}}
	if err := rt.Broadcast(context.Background(), "room", "c", cursor); err != nil {
		t.Fatal(err)
	}
	if n := p.clock.armed(); n != 0 {
		t.Fatalf("a cursor armed %d timers", n)
	}
	p.beat(rt, "alice", 30)
	p.until(50)
	if err := rt.Broadcast(context.Background(), "room", "c", cursor); err != nil {
		t.Fatal(err)
	}
	p.until(100)
	p.wantLeaves(left("alice", 100, "a"))
}

// TestPresenceRealTimerPath runs the default timer (time.AfterFunc, in its own goroutine) on fake
// time, under -race: the leave reaches a TailEphemeral subscriber at exactly 100 s, not at 99 s.
func TestPresenceRealTimerPath(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rt := roomruntime.New(logstore.NewMemory(), fanout.NewMemory(), roomruntime.WithLeaseTTL(longTTL))
		ctx, cancel := context.WithCancel(context.Background())
		got := make(chan *aetherv1.Ephemeral, 8)
		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = rt.TailEphemeral(ctx, "room", func(e *aetherv1.Ephemeral) error { got <- e; return nil })
		}()
		synctest.Wait()
		if err := rt.Broadcast(ctx, "room", "c", presenceBody(&aetherv1.Presence{ParticipantId: "alice"})); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if e := <-got; e.GetBody().GetPresence().GetLeaving() {
			t.Fatalf("the beat came back as a leave: %v", e)
		}
		time.Sleep(99 * time.Second)
		synctest.Wait()
		select {
		case e := <-got:
			t.Fatalf("ephemeral at 99 s: %v", e)
		default:
		}
		time.Sleep(time.Second)
		synctest.Wait()
		select {
		case e := <-got:
			if pr := e.GetBody().GetPresence(); !pr.GetLeaving() || pr.GetParticipantId() != "alice" || e.GetOriginClientId() != "c" {
				t.Fatalf("at 100 s got %v, want the owner's leave for alice", e)
			}
		default:
			t.Fatal("no leave at 100 s")
		}
		cancel()
		<-done
		sctx, scancel := context.WithTimeout(context.Background(), time.Minute)
		defer scancel()
		if err := rt.Shutdown(sctx); err != nil {
			t.Fatal(err)
		}
	})
}
