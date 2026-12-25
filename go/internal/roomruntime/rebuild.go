package roomruntime

import (
	"context"
	"fmt"
	"time"

	"github.com/SamarthParnami/aether/go/internal/roomcore"
)

// defaultRebuildTimeout bounds one rebuild of a room from the log: the owner's own limit on the
// full Read, independent of whoever asked for it.
//
// The caller's deadline cannot be that bound. The gateway gives an owner call 5s. A large room on
// a slow or throttled store can take longer than that to read, and then every attempt would time
// out, be retried, and start the same read again from the beginning, so the room would never come
// back. 30s covers a room far bigger than a class (a full read is about 1 RCU per 4 KB, strongly
// consistent) on a store that is throttling. A read that runs into the bound fails like any other
// read error, and the next request starts a fresh one.
const defaultRebuildTimeout = 30 * time.Second

// maxRebuildRounds bounds how often one request goes round "confirm the lease, wait for the
// rebuild" when the term keeps changing under it. Each change already means another node took the
// room or this one re-took it, so after a few rounds the honest answer is ErrNotOwner: the gateway
// re-resolves.
const maxRebuildRounds = 3

// WithRebuildTimeout sets the owner's own bound on rebuilding a room from the log (default
// defaultRebuildTimeout). A non-positive d keeps the default.
func WithRebuildTimeout(d time.Duration) Option {
	return func(r *Runtime) {
		if d > 0 {
			r.rebuildTimeout = d
		}
	}
}

// rebuild is one read of a room's log into memory. Every request that needs the room while it runs
// waits for this one instead of starting its own (single-flight).
type rebuild struct {
	token   uint64        // the term it was started in; its result is kept only while that term lasts
	done    chan struct{} // closed once the read has finished and its result was kept or discarded
	err     error         // the read's error, written before done is closed
	waiters int           // requests waiting on it right now (r.mu); a test hook
	run     func()        // does the read; called exactly once, by the request that started it
}

// roomLocked confirms this node's lease on the room and returns the room's state, rebuilding it
// from the log if it is not in memory. Caller must hold r.mu, which is RELEASED while a rebuild is
// awaited and held again on return.
//
// Why it lets go of the lock: the Read is the slowest call a request can make, and the lock is the
// whole node's. Holding it would stall every other room on the node behind one room's read.
//
// Why the read outlives the request: a caller that gives up (the gateway's 5s bound, a client
// gone) only stops waiting. The read goes on under defaultRebuildTimeout, so the gateway's retry
// finds it in flight, or finished, instead of starting it again.
//
// Because the lock was let go, everything acquire established may have changed by the time the
// read is done. So the lease is confirmed again on every round, and a read's result is kept only if
// the term it started in is still the one being served (see startRebuildLocked).
func (r *Runtime) roomLocked(ctx context.Context, roomID string) (*roomcore.Room, error) {
	for range maxRebuildRounds {
		if err := r.acquire(ctx, roomID); err != nil {
			return nil, err
		}
		if room := r.rooms[roomID]; room != nil {
			return room, nil
		}
		rb, started := r.startRebuildLocked(ctx, roomID)
		rb.waiters++
		r.mu.Unlock()
		switch {
		case started && ctx.Done() == nil:
			// A caller that can never give up gains nothing from a detached read, so it reads on
			// its own goroutine. This is also what keeps a single-threaded simulator, whose
			// requests carry a background context, free of goroutines.
			rb.run()
		case started:
			go rb.run()
		}
		var err error
		select {
		case <-rb.done:
			err = rb.err
		case <-ctx.Done():
			err = fmt.Errorf("waiting for %q to rebuild from the log: %w", roomID, ctx.Err())
		}
		r.mu.Lock()
		rb.waiters--
		if err != nil {
			return nil, err
		}
	}
	return nil, fmt.Errorf("%w: the term on %q changed %d times while it was rebuilt",
		ErrNotOwner, roomID, maxRebuildRounds)
}

// startRebuildLocked returns the rebuild in flight for the room's current term, or a new one; started
// says the caller made it and must call its run. A rebuild left over from an earlier term is not
// joined: its read may predate the current term's fence, so it can miss what the owners in between
// wrote. Caller must hold r.mu, and the room's record must be confirmed (acquire succeeded).
func (r *Runtime) startRebuildLocked(ctx context.Context, roomID string) (*rebuild, bool) {
	token := r.owned[roomID].token
	if rb := r.rebuilds[roomID]; rb != nil && rb.token == token {
		return rb, false
	}
	rb := &rebuild{token: token, done: make(chan struct{})}
	r.rebuilds[roomID] = rb
	// Detached from the caller, bounded by the owner. WithoutCancel keeps the caller's values
	// (tracing) and drops its deadline and cancellation.
	detached := context.WithoutCancel(ctx)
	rb.run = func() {
		rctx, cancel := context.WithTimeout(detached, r.rebuildTimeout)
		events, err := r.log.Read(rctx, roomID, 0) // full log; snapshots are an optimization added later
		cancel()
		var room *roomcore.Room
		if err == nil {
			room = roomcore.RestoreAndReplay(roomcore.Snapshot{}, events) // outside the lock too
		} else {
			err = fmt.Errorf("rebuild %q from the log: %w", roomID, err)
		}

		r.mu.Lock()
		if r.rebuilds[roomID] == rb {
			delete(r.rebuilds, roomID)
		}
		// Keep the result only for the term it was read in, and only if that term is still being
		// served: not released, not refused by the log (deposed resets fenced), not replaced by a
		// newer grant. Anything else and the next request reads again under its own fence.
		if rec := r.owned[roomID]; err == nil && r.rooms[roomID] == nil && rec != nil &&
			!rec.releasing && rec.token == rb.token && rec.fenced == rb.token {
			r.rooms[roomID] = room
		}
		rb.err = err
		r.mu.Unlock()
		close(rb.done)
	}
	return rb, true
}
