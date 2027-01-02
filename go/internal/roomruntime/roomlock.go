package roomruntime

import (
	"context"
	"fmt"
	"sync/atomic"
)

// roomLock serializes the durable work on ONE room: ownership (Claim, Fence, Release), the rebuild
// from the log, and dedup → seq → Append. It is held across those store calls, so a room whose store
// calls are slow makes its own requests queue and nobody else's.
//
// Lock order: a room lock first, then r.mu. r.mu guards the runtime's maps and is only ever held for
// map work, never across a store call. Nothing takes a room lock while holding r.mu or another room's
// lock, so the two cannot deadlock.
//
// It is a one-slot channel and not a sync.Mutex because the wait has to end when the caller does. The
// gateway bounds an owner call at 5 s and clients re-send an unconfirmed commit every 2 s, so on a
// slow store most of a mutex's queue would be requests nobody is waiting for any more, each still
// spending store calls when its turn came, ahead of the live ones.
type roomLock struct {
	slot chan struct{} // capacity 1: whoever put the value in holds the lock; waiters are served in order
	refs int           // the holder plus everyone waiting; guarded by r.mu
	// holds is who works under the lock: the request that took it, and the reading of the room that it may have
	// started (ensureRoom), which goes on without it. The last one to finish gives the lock back.
	holds atomic.Int32
}

// lockRoom takes the room's lock, waiting until ctx is done at most. On success the caller must call
// unlock exactly once. An error is the caller's own ctx error, and nothing was done.
//
// A lock exists only while somebody holds or waits for it, so rooms that come and go (classes) leave
// nothing behind.
func (r *Runtime) lockRoom(ctx context.Context, roomID string) (unlock func(), err error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	r.mu.Lock()
	l := r.locks[roomID]
	if l == nil {
		l = &roomLock{slot: make(chan struct{}, 1)}
		r.locks[roomID] = l
	}
	l.refs++
	r.mu.Unlock()

	select {
	case l.slot <- struct{}{}:
		l.holds.Store(1)
		return func() { r.letGo(roomID, l) }, nil
	case <-ctx.Done():
		r.unrefLock(roomID, l)
		return nil, fmt.Errorf("waiting for room %q, which is busy: %w", roomID, ctx.Err())
	}
}

// tryLockRoom takes the room's lock if nobody holds it or waits for it, without waiting.
func (r *Runtime) tryLockRoom(roomID string) (unlock func(), ok bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.locks[roomID] != nil {
		return nil, false
	}
	l := &roomLock{slot: make(chan struct{}, 1), refs: 1}
	l.slot <- struct{}{}
	l.holds.Store(1)
	r.locks[roomID] = l
	return func() { r.letGo(roomID, l) }, true
}

// letGo ends one hold on the room's lock, and frees it with the last one.
func (r *Runtime) letGo(roomID string, l *roomLock) {
	if l.holds.Add(-1) == 0 {
		<-l.slot
		r.unrefLock(roomID, l)
	}
}

// lockRequest is lockRoom for a request that wants the room served. A node that has shut down refuses
// it at once, instead of after the wait for the release that is using the lock.
func (r *Runtime) lockRequest(ctx context.Context, roomID string) (unlock func(), err error) {
	r.mu.Lock()
	closed := r.closed
	r.mu.Unlock()
	if closed {
		return nil, ErrNotOwner
	}
	return r.lockRoom(ctx, roomID)
}

func (r *Runtime) unrefLock(roomID string, l *roomLock) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if l.refs--; l.refs == 0 {
		delete(r.locks, roomID)
	}
}
