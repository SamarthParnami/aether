package roomruntime

import (
	"context"
	"errors"
	"fmt"
	"time"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/logstore"
)

// What a node asks of a store that is in trouble.
//
// Every room has its own lock, so nothing but the rooms' requests themselves sets the pace of the store calls. A
// store that answers is no problem: most requests need no call. One that refuses them is: each cursor of each
// class then asks again, some 200 times a second and class, and a table that is throttled gets many times its
// ordinary load. This keeps it at about the ordinary one:
//
//   - A pause per room. When three calls in a row have gone unanswered, the room makes no such call for a moment:
//     TTL/48, and twice as long each time after that, up to TTL/6 (from an eighth of a second to a second). So a
//     class asks about once a second, however many people are in it. One failure or two start no pause: a store
//     that refuses some calls and takes others is best asked again.
//   - What a request does in a pause. A write, a join or a new stream waits until it is over, once, if its caller
//     has the time, and then has its try (patiently). To send it away at once would cost it more: its client comes back
//     after 2 s. A cursor is refused at once with the store's last error. Later it is worth nothing.
//   - A room keeps its copy when an Append goes unanswered (persist). It used to drop it and read the whole log
//     again at the next write, from the very table that had just refused one. Now it reads what comes after
//     the copy, which is that event or nothing (catchUp).
//   - At most WithRebuildParallelism rooms are read from the log at once in the node (ensureRoom).
//
// A room has a pause for each kind of call (storeCall), since a store may take one and not the other: DynamoDB
// throttles the writes of a table and its reads apart, and the lease table is another one. So while the log is
// down, cursors go on and the lease is claimed and renewed as ever. And a read that is answered does not end the
// pause of the writes.
//
// Not limited across rooms are the Claims, the Fences and the Appends. A limit for the whole node would have
// classes that are fine wait for those that are not, which is what the lock per room did away with. Nor are the
// reads of a room's streams and resumes: the gateway asks again with a backoff of up to 5 s, and that holds them.

// storeCall is a kind of call that is paused by itself.
type storeCall int

const (
	claims    storeCall = iota // of the lease table
	logReads                   // the rebuild of a room, or what came after its copy
	logWrites                  // Append and Fence
	storeCalls
)

// pause is what a room remembers of a store that does not answer. Guarded by Runtime.mu.
type pause struct {
	fails int       // calls in a row that went unanswered. Three start a pause
	err   error     // what the last of them said
	until time.Time // no call before this
}

// longestPause is how long a pause gets under that TTL.
func longestPause(ttl time.Duration) time.Duration { return max(ttl/6, 1) }

// failed notes a call that the store did not answer, at now.
func (p *pause) failed(now time.Time, ttl time.Duration, err error) {
	p.fails++
	p.err = err
	if p.fails < pauseAfter {
		return
	}
	length := longestPause(ttl)
	if doubled := p.fails - pauseAfter; doubled < 3 {
		length = min(length, ttl/48<<doubled)
	}
	p.until = now.Add(length)
}

// pauseAfter is how many calls in a row have to fail before the first pause.
const pauseAfter = 3

// running returns the error that requests share during a pause, or nil if a call may be made. Of a clock that
// was set back it believes no more than the longest pause.
func (p *pause) running(now time.Time, ttl time.Duration) error {
	left := p.until.Sub(now)
	if left <= 0 || left > longestPause(ttl) {
		return nil
	}
	return &pausedError{left: left, fails: p.fails, err: p.err}
}

// pausedError is what a request gets in a pause. It is the store's last error, and reads as that on the wire.
type pausedError struct {
	left  time.Duration // of the pause
	fails int
	err   error
}

func (e *pausedError) Error() string {
	return fmt.Sprintf("not asked again yet, after %d failures: %v", e.fails, e.err)
}

func (e *pausedError) Unwrap() error { return e.err }

// patiently runs a request, and if that meets a pause, waits until it is over and runs it once more. The
// requests that waited then come all at once, one after the other under the room's lock: if the first gets
// through, so do the others, and if not, there is a new pause and they fail with it. It does not wait if the
// caller will be gone by then, nor in a simulation (manualRenewal).
func (r *Runtime) patiently(ctx context.Context, request func() error) error {
	err := request()
	var met *pausedError
	if !errors.As(err, &met) || r.manualRenewal {
		return err
	}
	if until, ok := ctx.Deadline(); ok && time.Until(until) <= met.left {
		return err
	}
	over := time.NewTimer(met.left)
	defer over.Stop()
	select {
	case <-over.C:
		return request()
	case <-ctx.Done():
		return fmt.Errorf("waiting for a store that does not answer: %w", ctx.Err())
	}
}

// StoreCounters count since New, for the node's metrics.
type StoreCounters struct {
	// The pauses begun, by the kind of call that was not answered. They go up by about one a second for each class
	// that is waiting for the store.
	ClaimPauses, LogReadPauses, LogWritePauses uint64
	// Spared are the calls that were not made because of one. A request that waited and met the next counts twice.
	Spared uint64
	// Rebuilds are the rooms read from the log, from their newest snapshot on. CaughtUp are those that kept their
	// copy after a write that was not answered, and read only what came after it.
	Rebuilds, CaughtUp uint64
}

// StoreCounters returns what was counted since New.
func (r *Runtime) StoreCounters() StoreCounters {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.storeTotals
}

// note notes how a store call for the room ended, made for a caller with that ctx. A refusal with a reason is an
// answer. If the caller gave up, the call says nothing about the store.
func (r *Runtime) note(ctx context.Context, roomID string, call storeCall, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.noteLocked(ctx, roomID, call, err)
}

// noteLocked is note for a caller that holds r.mu.
func (r *Runtime) noteLocked(ctx context.Context, roomID string, call storeCall, err error) {
	rec := r.owned[roomID]
	if rec == nil {
		return
	}
	p := &rec.pauses[call]
	if err == nil || answered(err) {
		*p = pause{}
		return
	}
	if ctx.Err() != nil {
		return
	}
	p.failed(r.now(), r.ttl, err)
	if p.fails < pauseAfter {
		return
	}
	switch call {
	case claims:
		r.storeTotals.ClaimPauses++
	case logReads:
		r.storeTotals.LogReadPauses++
	case logWrites:
		r.storeTotals.LogWritePauses++
	}
}

// paused returns what a request gets instead of such a call for the room during a pause, or nil.
func (r *Runtime) paused(roomID string, call storeCall) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.pausedLocked(roomID, call, r.now())
}

// pausedLocked is paused for a caller that holds r.mu.
func (r *Runtime) pausedLocked(roomID string, call storeCall, now time.Time) error {
	rec := r.owned[roomID]
	if rec == nil {
		return nil
	}
	err := rec.pauses[call].running(now, r.ttl)
	if err != nil {
		r.storeTotals.Spared++
	}
	return err
}

// answered reports whether an error of the log is an answer: what it refused, and why. Every other one is a store
// that did not say, and after a write nobody knows then whether it landed (logstore.LogStore).
func answered(err error) bool {
	for _, definite := range []error{
		logstore.ErrFenced, logstore.ErrConflict, logstore.ErrInvalidEvent, logstore.ErrTooOld, logstore.ErrCursorAhead,
		ErrRoomUnrecoverable,
	} {
		if errors.Is(err, definite) {
			return true
		}
	}
	return false
}

// appendFailed decides what becomes of the node's copy of the room after an Append of ev that failed. The copy has
// everything before ev and not ev itself: that is added once it is durable. Caller must hold the room's lock, and
// not r.mu.
func (r *Runtime) appendFailed(ctx context.Context, roomID string, ev *aetherv1.Event, err error) error {
	r.note(ctx, roomID, logWrites, err)
	if errors.Is(err, logstore.ErrFenced) {
		return r.deposed(ctx, roomID, err)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	c := r.rooms[roomID]
	switch {
	case c == nil || errors.Is(err, logstore.ErrInvalidEvent): // the copy is as good as it was
	case answered(err):
		// The log is not what the copy says it is: somebody else has written to it, or it has expired.
		r.dropCopyLocked(roomID)
	default:
		// It may have landed. The next request that needs the room asks the log (catchUp).
		c.unsure = true
		c.removalUnsure = c.removalUnsure || ev.GetBody().GetRemovalSet() != nil
	}
	return err
}

// dropCopyLocked drops the node's copy of a room that it goes on owning, and remembers how far it had got. Caller
// must hold the room's lock and r.mu.
func (r *Runtime) dropCopyLocked(roomID string) {
	if c := r.rooms[roomID]; c != nil {
		if rec := r.owned[roomID]; rec != nil {
			rec.was = c.Seq()
		}
		delete(r.rooms, roomID)
	}
}

// catchUp brings a copy up to date with the log after an Append that was not answered: it reads what comes after
// the copy, which is that event if it landed. If the log does not go on from there, because the room expired
// meanwhile, the copy is dropped and ok is false. The same term wrote everything that is in the copy and the log
// (claimed drops the copy with the term), so the one is the beginning of the other.
//
// An Append can land after this has looked. The next one then finds its place taken, and the copy is dropped.
//
// Caller must hold the room's lock, and not r.mu, with token from acquire.
func (r *Runtime) catchUp(ctx context.Context, roomID string, token uint64, c *roomCopy) (ok bool, err error) {
	events, err := r.log.Read(ctx, roomID, c.Seq())
	r.note(ctx, roomID, logReads, err)
	gone := errors.Is(err, logstore.ErrCursorAhead) || errors.Is(err, logstore.ErrTooOld)
	if err != nil && !gone {
		return false, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.servesLocked(roomID, token) {
		return false, termEnded(roomID)
	}
	if gone {
		r.dropCopyLocked(roomID)
		return false, nil
	}
	snap := &r.owned[roomID].snap
	for _, ev := range events {
		c.follow(ev)
		snap.count(ev)
	}
	c.unsure, c.removalUnsure = false, false
	r.storeTotals.CaughtUp++
	return true, nil
}
