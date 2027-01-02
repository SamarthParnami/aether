package roomruntime

import (
	"time"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/presence"
)

// AfterFunc schedules f to run once, in its own goroutine, after d, and returns a stop func that
// cancels it if it has not started (the shape of time.AfterFunc(d, f).Stop). It is the presence
// tracker's only timer, injected like the clock so a fake clock or the simulator drives it.
type AfterFunc func(d time.Duration, f func()) (stop func() bool)

func realAfterFunc(d time.Duration, f func()) func() bool { return time.AfterFunc(d, f).Stop }

// WithPresenceIntervals sets the beat intervals the owner's presence tracker assumes: a beat that
// states 0 counts as iv.Default, any other stated value is clamped into [iv.Min, iv.Max]. Pass the
// same settings as the gateway's WithPresenceIntervals. Default: presence.DefaultIntervals(). New
// panics on intervals that fail presence.Intervals.Validate.
func WithPresenceIntervals(iv presence.Intervals) Option {
	return func(r *Runtime) { r.presence.iv = iv }
}

// WithPresenceTimer injects the tracker's timer. Defaults to time.AfterFunc; tests pass a fake clock's.
func WithPresenceTimer(af AfterFunc) Option {
	return func(r *Runtime) { r.presence.after = af }
}

// PresenceIntervals is the beat setting the owner's tracker assumes (WithPresenceIntervals, or the
// default). The node checks with it that the owner and the gateway were given the same setting.
func (r *Runtime) PresenceIntervals() presence.Intervals { return r.presence.iv }

// presenceState is the owner's presence table for every room it tracks, plus one timer per room
// armed at that room's earliest deadline. Guarded by r.mu.
//
// Why the owner: it is the one place that sees every Presence of a room, from every gateway, so it
// can tell "nobody heard from connection X for 3 × interval + 10 s" without any shared store. It is
// kept per connection (the beat's origin client id), as clients keep it. It is memory only: a new
// owner relearns each connection from its next beat (presence.Tracker). Cost: no store reads or
// writes; one timer per room with connections, firing about once per connection's expiry window;
// one ephemeral publish per connection that goes silent.
type presenceState struct {
	iv    presence.Intervals
	after AfterFunc
	rooms map[string]*roomPresence
}

type roomPresence struct {
	tracker *presence.Tracker
	stop    func() bool // the pending timer; nil when none is armed
	at      time.Time   // when the pending timer fires
	gen     uint64      // bumped on every arm, so a timer that fires after being replaced does nothing
}

// initPresence fills the defaults; New calls it after the options.
func (r *Runtime) initPresence() {
	if r.presence.iv == (presence.Intervals{}) {
		r.presence.iv = presence.DefaultIntervals()
	}
	if err := r.presence.iv.Validate(); err != nil {
		panic("roomruntime: " + err.Error())
	}
	if r.presence.after == nil {
		r.presence.after = realAfterFunc
	}
	r.presence.rooms = map[string]*roomPresence{}
}

// observePresenceLocked records a Presence that connection clientID sent and this owner just
// published for roomID, and makes sure a timer is armed no later than the room's earliest deadline.
// Caller holds r.mu and has confirmed ownership (acquire).
func (r *Runtime) observePresenceLocked(roomID, clientID string, p *aetherv1.Presence, now time.Time) {
	rp := r.presence.rooms[roomID]
	if rp == nil {
		if p.GetLeaving() {
			return // nothing tracked, nothing to drop
		}
		rp = &roomPresence{tracker: presence.NewTracker(r.presence.iv)}
		r.presence.rooms[roomID] = rp
	}
	rp.tracker.Observe(clientID, p, now)
	r.armPresenceLocked(roomID, rp, now)
}

// armPresenceLocked arms the room's timer at its tracker's next deadline, unless one is already
// pending at or before it (a beat moves deadlines later, so the pending timer is usually early: it
// fires, finds nobody due, and re-arms). An empty tracker is dropped with its timer.
func (r *Runtime) armPresenceLocked(roomID string, rp *roomPresence, now time.Time) {
	next, ok := rp.tracker.Next()
	if !ok {
		r.dropPresenceLocked(roomID)
		return
	}
	if rp.stop != nil && !rp.at.After(next) {
		return
	}
	if rp.stop != nil {
		rp.stop()
	}
	rp.gen++
	gen := rp.gen
	rp.at = next
	rp.stop = r.presence.after(max(next.Sub(now), 0), func() { r.firePresence(roomID, gen) })
}

// dropPresenceLocked forgets a room's table and cancels its timer.
func (r *Runtime) dropPresenceLocked(roomID string) {
	if rp := r.presence.rooms[roomID]; rp != nil {
		if rp.stop != nil {
			rp.stop()
		}
		delete(r.presence.rooms, roomID)
	}
}

// stopPresenceLocked drops every room's table (Shutdown).
func (r *Runtime) stopPresenceLocked() {
	for roomID := range r.presence.rooms {
		r.dropPresenceLocked(roomID)
	}
}

// firePresence is the room's timer. If this node no longer holds a live lease on the room (released,
// lost, lapsed, shut down), the table is dropped WITHOUT declaring anyone gone: ownership has moved,
// and the new owner keeps its own table. Otherwise every connection past its deadline is broadcast
// as leaving, on the ephemeral tier like any other Presence, and the timer re-armed.
func (r *Runtime) firePresence(roomID string, gen uint64) {
	r.mu.Lock()
	rp := r.presence.rooms[roomID]
	if rp == nil || rp.gen != gen {
		r.mu.Unlock()
		return // replaced or dropped after this timer was armed
	}
	rp.stop = nil
	now := r.now()
	if r.closed || !r.holdsLocked(roomID, now) {
		r.dropPresenceLocked(roomID)
		r.mu.Unlock()
		return
	}
	gone := rp.tracker.Expire(now)
	r.armPresenceLocked(roomID, rp, now)
	r.mu.Unlock()

	r.publishLeaves(roomID, gone)
}

// publishLeaves broadcasts a leave for each connection. The caller must not hold r.mu, as for Broadcast:
// the bus runs subscriber handlers synchronously.
func (r *Runtime) publishLeaves(roomID string, gone []presence.Gone) {
	for _, g := range gone {
		r.efanout.Publish(roomID, &aetherv1.Ephemeral{
			RoomId: roomID,
			// The silent connection's own client id: clients keep peers per origin
			// (packages/react presence.tsx), so this drops exactly that connection, and a person's
			// other tab that still beats stays listed.
			OriginClientId: g.ClientID,
			Body: &aetherv1.EphemeralBody{Kind: &aetherv1.EphemeralBody_Presence{
				Presence: &aetherv1.Presence{ParticipantId: g.ParticipantID, Leaving: true},
			}},
		})
	}
}
