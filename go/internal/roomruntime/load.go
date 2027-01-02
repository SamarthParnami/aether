package roomruntime

import (
	"context"
	"fmt"
	"runtime/debug"

	"github.com/SamarthParnami/aether/go/internal/logstore"
)

// ensureRoom returns the in-memory room, rebuilding it from the durable log (restore) on first access. The
// copy is kept only for the term it was read in: if the term ended while the log was being read,
// the answer is ErrNotOwner, so rooms never holds a room owned does not. Caller must hold the room's
// lock, and not r.mu, with token from acquire.
//
// A copy that may lack its last event (roomCopy.unsure) first catches up. Of the rooms that have no copy, no more
// than WithRebuildParallelism are read at once; the others wait for a place.
//
// The reading is the room's, not the caller's. If the caller gives up, it gets its own error, and the reading goes on,
// with its place, under the lock that the caller took (roomLock.holds): whoever waits for the lock finds the room
// loaded, and so does whoever comes back. Otherwise a room that takes longer to read than a gateway waits would be read
// from the start again and again, and never be there. Shutdown ends it, and each of its reads has a limit (readLog).
func (r *Runtime) ensureRoom(ctx context.Context, roomID string, token uint64) (*roomCopy, error) {
	r.mu.Lock()
	room := r.rooms[roomID]
	if room != nil && !room.unsure {
		r.mu.Unlock()
		return room, nil
	}
	if err := r.pausedLocked(roomID, logReads, r.now()); err != nil {
		r.mu.Unlock()
		return nil, err
	}
	if rec := r.owned[roomID]; rec != nil {
		rec.loading = true
	}
	lock := r.locks[roomID]
	lock.holds.Add(1)
	r.mu.Unlock()

	var err error
	done := make(chan struct{})
	go func() {
		defer close(done)
		room, err = r.load(roomID, token, room)
		r.mu.Lock()
		if rec := r.owned[roomID]; rec != nil {
			rec.loading = false
		}
		r.mu.Unlock()
		r.letGo(roomID, lock)
	}()
	select {
	case <-done:
		return room, err
	case <-ctx.Done():
		return nil, fmt.Errorf("waiting for room %q to be read from the log: %w", roomID, ctx.Err())
	}
}

// load reads the room from the log, or what its copy lacks. It runs under the room's lock, and not r.mu.
func (r *Runtime) load(roomID string, token uint64, room *roomCopy) (loaded *roomCopy, err error) {
	defer func() {
		if p := recover(); p != nil {
			// A request's own goroutine would end here, and only that: the RPC server sees to it. This one would take the
			// node with it, and then the next owner of the room.
			r.logger.Error("the reading of the room panicked", "room", roomID, "panic", p, "stack", string(debug.Stack()))
			loaded, err = nil, fmt.Errorf("reading room %q from the log: panic: %v", roomID, p)
			r.note(r.running, roomID, logReads, err)
		}
	}()
	if room != nil {
		ok, err := r.catchUp(roomID, token, room)
		if err != nil {
			return nil, err
		}
		if ok {
			return room, nil
		}
	}
	select {
	case r.rebuilds <- struct{}{}:
		defer func() { <-r.rebuilds }()
	case <-r.running.Done():
		return nil, ErrNotOwner // and Shutdown can have the room's lock
	}
	r.mu.Lock()
	if !r.servesLocked(roomID, token) { // lost while it waited, which can be long
		r.mu.Unlock()
		return nil, termEnded(roomID)
	}
	var given uint64 // how far this node's readers are. Taken before the read: the log only grows.
	if set := r.active[roomID]; set != nil {
		given = set.given.Load()
	}
	r.mu.Unlock()
	var snap snapRecord
	err = r.readLog(roomID, func(ctx context.Context) (err error) {
		room, snap, err = r.restore(ctx, roomID)
		return err
	})
	if err != nil {
		return nil, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.servesLocked(roomID, token) {
		return nil, termEnded(roomID)
	}
	rec := r.owned[roomID]
	if had := max(given, rec.was); room.Seq() < had {
		// The log is shorter than what this node has had from it, in its last copy or for its readers:
		// the room expired while it was open, and starts over.
		r.noteStartedOverLocked(roomID, had, room.Seq())
	}
	rec.was = 0
	snap.writing = rec.snap.writing
	rec.snap = snap
	r.rooms[roomID] = room
	r.storeTotals.Rebuilds++
	return room, nil
}

// readLog makes a read of the room that no caller's context ends, and notes for the room's pause how it went. It has a
// limit, because the room's lock is held for it and the lease renewed: without one, nobody could have the room any more,
// on this node or another. If Shutdown ends it, it is the room's next owner that has to be asked.
func (r *Runtime) readLog(roomID string, read func(ctx context.Context) error) error {
	ctx, cancel := context.WithTimeout(r.running, rebuildTimeout)
	defer cancel()
	err := read(ctx)
	switch {
	case err == nil || answered(err):
	case r.running.Err() != nil:
		err = ErrNotOwner
	case ctx.Err() != nil:
		// By now its callers have left with errors of their own, so this is the only word of it.
		r.logger.Warn("the room was not read from the log in time", "room", roomID, "limit", rebuildTimeout)
		err = fmt.Errorf("%w: room %q was not read within %v", logstore.ErrUnavailable, roomID, rebuildTimeout)
	}
	r.note(r.running, roomID, logReads, err)
	return err
}
