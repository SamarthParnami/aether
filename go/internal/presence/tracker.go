package presence

import (
	"slices"
	"strings"
	"time"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
)

// Grace is added to three beat intervals before a silent participant is declared gone: 100 s at
// 30 s (today's client EXPIRE_MS), 190 s at 60 s, 70 s at the 20 s floor.
const Grace = 10 * time.Second

// MissedBeats is how many beat intervals may pass without a beat before Grace starts.
const MissedBeats = 3

// MaxTracked bounds the connections one room's Tracker holds. A beat from a connection beyond it is
// not tracked: that connection is never declared gone by the server, and the clients' own expiry
// (3 × the peer's stated interval + 10 s) still removes it. A class is far smaller; the bound only
// caps what a flood of connections can cost: about 150 bytes an entry, so ≤ ~600 KiB a room.
const MaxTracked = 4096

// Expiry is how long a participant beating every interval may stay silent before it is declared
// gone: MissedBeats × interval + Grace.
func Expiry(interval time.Duration) time.Duration { return MissedBeats*interval + Grace }

// Tracker is one room's presence table, kept by the room's owner: each connection's last beat, the
// participant it named and the interval it stated. It is pure (the caller passes the time in) and
// not safe for concurrent use; the owner serialises access.
//
// It is keyed by connection, the beat's origin client id, not by participant: clients keep peers
// per connection (packages/react presence.tsx, keyed by Ephemeral.origin_client_id), so one person
// with two tabs is two entries, and closing one tab must not make them disappear. A leave the owner
// declares carries the silent connection's client id as its origin, so clients drop exactly that
// connection.
//
// It is memory only. A new owner after failover starts empty and relearns each connection from its
// next beat, so nobody who keeps beating is ever declared gone by the new owner; a connection that
// went silent just before the failover is not declared gone by the server at all (clients expire it
// on their own).
type Tracker struct {
	iv      Intervals
	entries map[string]entry
	// next is never later than the earliest deadline in entries, so Expire can skip the scan until
	// it is due. It can be earlier (a connection's deadline moved later); Expire then recomputes it.
	next time.Time
}

type entry struct {
	participantID string
	deadline      time.Time
}

// Gone is a connection whose deadline passed: the client id its beats came from, and the participant
// they named.
type Gone struct {
	ClientID      string
	ParticipantID string
}

// NewTracker returns an empty table that resolves a stated interval of 0 to iv.Default and clamps
// any other stated interval into [iv.Min, iv.Max] (the gateway refuses values outside it; the clamp
// keeps an older gateway or a direct RPC from setting a deadline days away or seconds away).
func NewTracker(iv Intervals) *Tracker {
	return &Tracker{iv: iv, entries: map[string]entry{}}
}

// Interval is the beat interval the owner assumes for a participant that stated seconds.
func (iv Intervals) Interval(seconds uint32) time.Duration {
	if seconds == 0 {
		return iv.Default
	}
	return min(max(time.Duration(seconds)*time.Second, iv.Min), iv.Max)
}

// Observe records a Presence that connection clientID sent at now. A beat (re)sets the connection's
// deadline to now + Expiry(its interval): the latest beat's interval, and participant, win. leaving
// drops the connection, so no server-side leave follows an explicit one. A Presence with no origin
// client id, or a beat naming no participant, is ignored.
func (t *Tracker) Observe(clientID string, p *aetherv1.Presence, now time.Time) {
	if clientID == "" {
		return
	}
	if p.GetLeaving() {
		delete(t.entries, clientID)
		return
	}
	pid := p.GetParticipantId()
	if pid == "" {
		return
	}
	if _, known := t.entries[clientID]; !known && len(t.entries) >= MaxTracked {
		return
	}
	d := now.Add(Expiry(t.iv.Interval(p.GetIntervalSeconds())))
	t.entries[clientID] = entry{participantID: pid, deadline: d}
	if len(t.entries) == 1 || d.Before(t.next) {
		t.next = d
	}
}

// Expire removes every connection whose deadline is at or before now and returns them, sorted by
// client id (deterministic output for a deterministic input). A connection last heard from at T
// with a 30 s interval is still present at T+99s and gone at T+100s.
func (t *Tracker) Expire(now time.Time) []Gone {
	if len(t.entries) == 0 || now.Before(t.next) {
		return nil
	}
	var gone []Gone
	var next time.Time
	for cid, e := range t.entries {
		if !now.Before(e.deadline) {
			gone = append(gone, Gone{ClientID: cid, ParticipantID: e.participantID})
			delete(t.entries, cid)
			continue
		}
		if next.IsZero() || e.deadline.Before(next) {
			next = e.deadline
		}
	}
	t.next = next
	slices.SortFunc(gone, func(a, b Gone) int { return strings.Compare(a.ClientID, b.ClientID) })
	return gone
}

// Remove drops every connection of the participant and returns them, sorted by client id.
func (t *Tracker) Remove(participantID string) []Gone {
	var gone []Gone
	for cid, e := range t.entries {
		if e.participantID == participantID {
			gone = append(gone, Gone{ClientID: cid, ParticipantID: participantID})
			delete(t.entries, cid)
		}
	}
	slices.SortFunc(gone, func(a, b Gone) int { return strings.Compare(a.ClientID, b.ClientID) })
	return gone
}

// Next is the earliest time Expire may have something to return; ok is false when the table is
// empty. It may be earlier than the true earliest deadline, never later.
func (t *Tracker) Next() (next time.Time, ok bool) {
	if len(t.entries) == 0 {
		return time.Time{}, false
	}
	return t.next, true
}

// Len is the number of connections tracked.
func (t *Tracker) Len() int { return len(t.entries) }
