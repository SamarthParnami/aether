package presence

import (
	"slices"
	"time"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
)

// Grace is added to three beat intervals before a silent participant is declared gone: 100 s at
// 30 s (today's client EXPIRE_MS), 190 s at 60 s, 70 s at the 20 s floor.
const Grace = 10 * time.Second

// MissedBeats is how many beat intervals may pass without a beat before Grace starts.
const MissedBeats = 3

// MaxTracked bounds the participants one room's Tracker holds. A beat from a participant beyond it
// is not tracked: that participant is never declared gone by the server, and the clients' own
// expiry (3 × the peer's stated interval + 10 s) still removes them. A class is far smaller; the
// bound only caps what a flood of made-up participant ids (an admin may state any) can cost:
// about 100 bytes an entry, so ≤ ~400 KiB a room.
const MaxTracked = 4096

// Expiry is how long a participant beating every interval may stay silent before it is declared
// gone: MissedBeats × interval + Grace.
func Expiry(interval time.Duration) time.Duration { return MissedBeats*interval + Grace }

// Tracker is one room's presence table, kept by the room's owner: each participant's last beat and
// the interval it stated. It is pure (the caller passes the time in) and not safe for concurrent
// use; the owner serialises access.
//
// It is memory only. A new owner after failover starts empty and relearns each participant from
// its next beat, so nobody who keeps beating is ever declared gone by the new owner; someone who
// went silent just before the failover is not declared gone by the server at all (clients expire
// them on their own).
type Tracker struct {
	iv      Intervals
	entries map[string]entry
	// next is never later than the earliest deadline in entries, so Expire can skip the scan until
	// it is due. It can be earlier (a participant's deadline moved later); Expire then recomputes it.
	next time.Time
}

type entry struct {
	deadline time.Time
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

// Observe records a Presence seen at now. A beat (re)sets the participant's deadline to now +
// Expiry(its interval): the latest beat's interval wins. leaving drops the participant, so no
// server-side leave follows an explicit one. A Presence naming no participant is ignored.
func (t *Tracker) Observe(p *aetherv1.Presence, now time.Time) {
	pid := p.GetParticipantId()
	if pid == "" {
		return
	}
	if p.GetLeaving() {
		delete(t.entries, pid)
		return
	}
	if _, known := t.entries[pid]; !known && len(t.entries) >= MaxTracked {
		return
	}
	d := now.Add(Expiry(t.iv.Interval(p.GetIntervalSeconds())))
	t.entries[pid] = entry{deadline: d}
	if len(t.entries) == 1 || d.Before(t.next) {
		t.next = d
	}
}

// Expire removes every participant whose deadline is at or before now and returns their ids,
// sorted (deterministic output for a deterministic input). A participant last seen at T with a 30 s
// interval is still present at T+99s and gone at T+100s.
func (t *Tracker) Expire(now time.Time) []string {
	if len(t.entries) == 0 || now.Before(t.next) {
		return nil
	}
	var gone []string
	var next time.Time
	for pid, e := range t.entries {
		if !now.Before(e.deadline) {
			gone = append(gone, pid)
			delete(t.entries, pid)
			continue
		}
		if next.IsZero() || e.deadline.Before(next) {
			next = e.deadline
		}
	}
	t.next = next
	slices.Sort(gone)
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

// Len is the number of participants tracked.
func (t *Tracker) Len() int { return len(t.entries) }
