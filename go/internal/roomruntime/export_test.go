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
func (r *Runtime) OpenStream(ctx context.Context, roomID string) error {
	return r.openStream(ctx, roomID)
}

func (r *Runtime) CloseStream(roomID string) { r.closeStream(roomID) }

// WithManualRenewal declares that the caller drives RenewOwned itself, on its own schedule, instead
// of calling Start: a seeded simulator does. It only silences the report of a missing renewal loop
// (see Start); renewal itself is whatever the caller makes it. Test-only on purpose: a production
// caller that could set it could also silence the one signal that it forgot Start.
func WithManualRenewal() Option { return func(r *Runtime) { r.manualRenewal = true } }
