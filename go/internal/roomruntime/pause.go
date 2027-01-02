package roomruntime

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"time"

	"google.golang.org/protobuf/proto"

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
//   - A pause per room. After three calls in a row that were not answered, the room makes no such call for a
//     moment: 1/32 of the time that the store has refused it without a break, TTL/96 at least and TTL/6 at most (from
//     60 ms to a second). So a store that lets some calls through gets many tries, and the room goes on: if one in five
//     gets through, in a fraction of a second. One that refuses everything is asked some 13 times a second and room at
//     first, and about once a second after half a minute, however many people are in the room. Rooms that began to fail
//     together spread out.
//   - No pause of the Claims while the room's lease still runs. If it runs out, the room moves to another node or has
//     to be fenced again, and everybody's stream ends: that costs the class a good deal more than the pause spares the
//     table. A request needs a Claim only once the lease has TTL/2 or less left, so that is how long a class may ask at
//     its own pace, which is some 200 times a second if it is refused in 5 ms. With a table that refuses everything that
//     happens once. With one that lets some calls through it happens again each time the lease has been extended.
//   - What a request does in a pause. A write, a join or a new stream waits for the end of it, and of the next, for TTL/6
//     in all, if its caller has the time (patiently). To send it away at once would cost it more: its client comes back
//     after 2 s. On the connection of whoever writes, their cursors for that room wait behind it. Any other cursor is
//     refused at once with the store's last error. Later it is worth nothing. While the lease runs, it is the same
//     after each Claim that was not answered, with TTL/96 to wait (askAgain). The TTL/6 are what it waits. The calls come
//     on top, and there can be 17: a write that is refused each time takes 1 s in all if a refusal takes 5 ms, and
//     some 3 s if it takes 300 ms, and the writer's cursors wait as long.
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
	fails int       // calls in a row that went unanswered
	since time.Time // the one that began the first pause
	err   error     // what the last of them said
	until time.Time // no call before this
}

// pauseAfter is how many calls in a row have to go unanswered before the first pause.
const pauseAfter = 3

// longestPause is how long a pause gets under that TTL.
func longestPause(ttl time.Duration) time.Duration { return max(ttl/6, 1) }

// failed notes a call for the room that the store did not answer, at now.
func (p *pause) failed(roomID string, now time.Time, ttl time.Duration, err error) {
	if p.fails < pauseAfter {
		p.since = now // the ones before it may be old, in a room where little happens
	}
	p.fails++
	p.err = err
	if p.fails < pauseAfter {
		return
	}
	length := min(max(now.Sub(p.since)/32, ttl/96), longestPause(ttl))
	// Up to a quarter shorter, by the room and the try: rooms that failed at the same moment would otherwise all ask
	// again at the same moment. It is no random number, so that a simulation can be repeated.
	h := fnv.New32a()
	_, _ = fmt.Fprint(h, roomID, p.fails)
	length -= length / 4 * time.Duration(h.Sum32()%256) / 256
	p.until = now.Add(length)
}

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
	fails int           // 0 if it is no pause (askAgain)
	err   error
}

func (e *pausedError) Error() string {
	if e.fails == 0 {
		return e.err.Error()
	}
	return fmt.Sprintf("not asked again yet, after %d failures: %v", e.fails, e.err)
}

func (e *pausedError) Unwrap() error { return e.err }

// askAgain is what a request gets whose Claim was not answered while the room's lease still runs. Nobody else is held
// up; the request itself asks again in a moment if it is one that waits (patiently).
func (r *Runtime) askAgain(err error) error { return &pausedError{left: max(r.ttl/96, 1), err: err} }

// patiently runs a request, and while that meets a pause, waits until it is over and runs it again, for TTL/6 in all,
// not counting what the calls take: one slow call would use that up.
// A request that met one has made no write yet, so none is made twice, and nor has one that got askAgain. Those that
// waited come all at once, one after the other under the room's lock: if the first gets through, so do the others, and if
// not, they meet the next pause. It does not wait if the caller will be gone by then, nor in a simulation (manualRenewal).
func (r *Runtime) patiently(ctx context.Context, request func() error) error {
	patience := longestPause(r.ttl)
	for {
		err := request()
		var met *pausedError
		if !errors.As(err, &met) || met.left > patience || r.manualRenewal {
			return err
		}
		if until, ok := ctx.Deadline(); ok && time.Until(until) <= met.left {
			return err
		}
		patience -= met.left
		over := time.NewTimer(met.left)
		select {
		case <-over.C:
		case <-r.running.Done():
			over.Stop()
			return ErrNotOwner
		case <-ctx.Done():
			over.Stop()
			return fmt.Errorf("waiting for a store that does not answer: %w", ctx.Err())
		}
	}
}

// StoreCounters count since New, for the node's metrics.
type StoreCounters struct {
	// The pauses begun, by the kind of call that was not answered. They go up by one a second or a few for each room
	// that is waiting for the store.
	ClaimPauses, LogReadPauses, LogWritePauses uint64
	// Spared are the calls that were not made because of one. A request that waited counts for each.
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
	p.failed(roomID, r.now(), r.ttl, err)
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
		logstore.ErrFenced, logstore.ErrConflict, logstore.ErrInvalidEvent, logstore.ErrCursorAhead,
		logstore.ErrTooOld, // ErrRoomUnrecoverable too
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
// the copy, which is that event if it landed. If this node has lost the room meanwhile and does not know it, the next
// owner's events come too. They belong there as well, and the next write is refused.
//
// The copy has to be the beginning of that log. So the copy's last event is read again with them. If it is another
// one, or the log does not get that far, the room has expired and started over: the copy is dropped, and ok is false.
// It is false too for a copy that is as its snapshot was, and has no event to compare. To read that room again costs
// little more. Until that is done the copy stays, and cursors go on by it.
//
// An Append can land after this has looked. The next one then finds its place taken, and the copy is dropped.
//
// Caller must hold the room's lock, and not r.mu, with token from acquire.
func (r *Runtime) catchUp(roomID string, token uint64, c *roomCopy) (ok bool, err error) {
	from := c.Seq()
	if from > 0 {
		if c.last == nil {
			r.mu.Lock()
			defer r.mu.Unlock()
			if rec := r.owned[roomID]; rec != nil {
				rec.was = from
			}
			return false, nil
		}
		from--
	}
	var events []*aetherv1.Event
	err = r.readLog(roomID, func(ctx context.Context) (err error) {
		events, err = r.log.Read(ctx, roomID, from)
		return err
	})
	gone := errors.Is(err, logstore.ErrCursorAhead) || errors.Is(err, logstore.ErrTooOld)
	if err != nil && !gone {
		return false, err
	}
	if c.last != nil && !gone {
		gone = len(events) == 0 || !proto.Equal(events[0], c.last)
		events = events[min(1, len(events)):]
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
