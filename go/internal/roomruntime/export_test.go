package roomruntime

import "context"

// Test-only views into a Runtime's ownership bookkeeping. They exist so tests can assert what the
// node BELIEVES (which is what decides whether it acts as owner) separately from what the
// coordinator says — the gap between the two is exactly where split-brain lives.

// HoldsLease reports whether the node believes it holds a live, confirmed lease on roomID now.
func (r *Runtime) HoldsLease(roomID string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.holdsLocked(roomID, r.now())
}

// LeaseRecords returns the rooms the node keeps a lease record for (held, possibly held, or
// pending release), sorted.
func (r *Runtime) LeaseRecords() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return sortedKeys(r.owned)
}

// MaterializedRooms returns the rooms whose state is held in memory, sorted.
func (r *Runtime) MaterializedRooms() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return sortedKeys(r.rooms)
}

// OpenStream / CloseStream are the registration Tail and TailEphemeral perform, exposed so the
// single-threaded simulator can hold a "reader" open without a blocking goroutine.
// ended is closed if the node's ownership of the room ends while the stream is open.
func (r *Runtime) OpenStream(ctx context.Context, roomID string) (ended <-chan struct{}, closeFn func(), err error) {
	set, err := r.openStream(ctx, roomID)
	if err != nil {
		return nil, nil, err
	}
	return set.ended, func() { r.closeStream(roomID, set) }, nil
}

// FencedEpoch returns the token this node last fenced the room's log at — the term it is serving
// under — or 0 if it has none.
func (r *Runtime) FencedEpoch(roomID string) uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	if rec := r.owned[roomID]; rec != nil {
		return rec.fenced
	}
	return 0
}

// WithManualRenewal declares that the caller drives RenewOwned itself, on its own schedule, instead
// of calling Start: a seeded simulator does. It only silences the report of a missing renewal loop
// (see Start); renewal itself is whatever the caller makes it. And it has no request wait for a store that does
// not answer (patiently): the simulator's clock stands still meanwhile. Test-only on purpose: a production
// caller that could set it could also silence the one signal that it forgot Start.
func WithManualRenewal() Option { return func(r *Runtime) { r.manualRenewal = true } }

// RoomLocks is the number of rooms somebody holds or waits for the lock of.
func (r *Runtime) RoomLocks() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.locks)
}

// StartedOverRooms is the number of rooms this node remembers to have started over.
func (r *Runtime) StartedOverRooms() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.startedOver)
}

// WithSnapshotsAtOnce writes each snapshot before the Commit that made it due returns.
func WithSnapshotsAtOnce() Option { return WithSnapshotRunner(func(write func()) { write() }) }

// WithSnapshotRunner has run start the writing of a snapshot, in place of a goroutine.
func WithSnapshotRunner(run func(write func())) Option {
	return func(r *Runtime) { r.snaps.run = run }
}
