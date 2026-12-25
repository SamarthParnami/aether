// Package presence is the server side of participant presence: the beat intervals the gateway
// accepts and advertises.
//
// A client repeats its Presence (a "beat") every interval while it is in a room, and states that
// interval in Presence.interval_seconds (0 = not stated, meaning the server's default). The gateway
// refuses a stated interval outside [Min, Max] with Nack{INVALID} and advertises Default in
// Joined.presence_interval_seconds, so an operator can change the default without a client release.
//
// It is pure: no clock, no I/O, no global state that changes.
package presence

import (
	"errors"
	"fmt"
	"time"
)

// The default settings. 30 s is today's client beat. The bounds cover both 30 and 60 s.
//
// The lower bound is 20 s, not lower, because a browser runs a hidden tab's timers about once a
// minute. A participant is declared gone after 3 × interval + 10 s without a beat: at 15 s that is
// 55 s, so a hidden tab would be declared gone every minute; at 20 s it is 70 s, which a hidden tab
// still meets. The client refuses below 20 s as well.
const (
	DefaultInterval    = 30 * time.Second
	DefaultMinInterval = 20 * time.Second
	DefaultMaxInterval = 120 * time.Second
)

// Intervals is the beat interval policy: the default a client is told to use, and the inclusive
// range of intervals a client may state. Each is a whole number of seconds, because the wire
// carries seconds.
type Intervals struct {
	Default time.Duration
	Min     time.Duration
	Max     time.Duration
}

// DefaultIntervals is 30 s, accepting 20–120 s.
func DefaultIntervals() Intervals {
	return Intervals{Default: DefaultInterval, Min: DefaultMinInterval, Max: DefaultMaxInterval}
}

// HardMinInterval is the lowest Min that Validate accepts, whatever is configured: browsers run a
// hidden tab's timers about once a minute and the client refuses to beat faster than every 20 s
// (see DefaultMinInterval), so a server must never advertise or require anything below it.
const HardMinInterval = 20 * time.Second

// maxSeconds caps every setting so it fits Presence.interval_seconds (uint32) and 3 × interval
// cannot overflow a time.Duration. A day is far beyond any useful beat.
const maxSeconds = 24 * 60 * 60

// ErrInvalidIntervals is wrapped by every Validate error.
var ErrInvalidIntervals = errors.New("presence: invalid beat intervals")

// Validate reports whether iv is usable: every value a whole number of seconds from 1 s to a day,
// Min at least HardMinInterval, and Min <= Default <= Max.
func (iv Intervals) Validate() error {
	for _, f := range []struct {
		name string
		d    time.Duration
	}{{"default", iv.Default}, {"min", iv.Min}, {"max", iv.Max}} {
		switch {
		case f.d < time.Second || f.d > maxSeconds*time.Second:
			return fmt.Errorf("%w: %s %v is not between 1s and 24h", ErrInvalidIntervals, f.name, f.d)
		case f.d%time.Second != 0:
			return fmt.Errorf("%w: %s %v is not a whole number of seconds", ErrInvalidIntervals, f.name, f.d)
		}
	}
	if iv.Min < HardMinInterval {
		return fmt.Errorf("%w: min %v is below %v: a browser runs a hidden tab's timers about once a minute, "+
			"so 3 × min + 10s must stay above a minute, and clients refuse to beat faster than every %v",
			ErrInvalidIntervals, iv.Min, HardMinInterval, HardMinInterval)
	}
	if iv.Min > iv.Default || iv.Default > iv.Max {
		return fmt.Errorf("%w: want min %v <= default %v <= max %v", ErrInvalidIntervals, iv.Min, iv.Default, iv.Max)
	}
	return nil
}

// Accepts reports whether a beat stating seconds may be relayed: 0 (not stated) or a value in
// [Min, Max], both ends included.
func (iv Intervals) Accepts(seconds uint32) bool {
	if seconds == 0 {
		return true
	}
	d := time.Duration(seconds) * time.Second
	return d >= iv.Min && d <= iv.Max
}

// DefaultSeconds is Default in whole seconds, as Joined.presence_interval_seconds carries it.
func (iv Intervals) DefaultSeconds() uint32 { return uint32(iv.Default / time.Second) }
