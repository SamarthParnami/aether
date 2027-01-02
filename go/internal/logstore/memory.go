package logstore

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
)

// Memory is an in-memory LogStore for tests and local development. It enforces the same
// conditional-append, fencing and compaction semantics as the durable store, and frees compacted
// events and pruned snapshots at once. With WithRetention it also expires rooms like the durable
// store. Safe for concurrent use.
type Memory struct {
	mu        sync.Mutex
	rooms     map[string]*memRoom
	clock     func() time.Time
	retention time.Duration // 0: nothing expires
}

type memRoom struct {
	events []memEvent // index i holds room_seq base+i+1
	base   uint64     // events at or below base have been freed (base <= floor)
	floor  uint64     // Read below it is ErrTooOld; only rises
	epoch  uint64     // fencing epoch; only rises
	snaps  []memSnap  // ascending by seq, one per seq
	exp    time.Time  // META's expiry under retention; only moves forward
}

type memEvent struct {
	EpochEvent // Event is nil once Reap has freed it
	exp        time.Time
}

type memSnap struct {
	seq  uint64
	data []byte
	exp  time.Time
}

// head is the highest room_seq ever appended; compaction never lowers it.
func (r *memRoom) head() uint64 { return r.base + uint64(len(r.events)) }

// MemoryOption configures a Memory store.
type MemoryOption func(*Memory)

// WithRetention makes the store expire rooms as Compaction's "Retention" describes, with clock as
// its only time source (D-RET; a non-positive retention is ignored). Every item expires retention
// after the clock's time of the write that made it, and every successful owner write refreshes
// the room: META, each event above the floor and the newest snapshot then expire no earlier than
// retention from now (a refresh lag of 0). An expired item is invisible at once; Reap frees it.
// Without this option nothing ever expires.
func WithRetention(clock func() time.Time, retention time.Duration) MemoryOption {
	return func(m *Memory) {
		if retention > 0 {
			m.clock, m.retention = clock, retention
		}
	}
}

// NewMemory returns an empty in-memory log store.
func NewMemory(opts ...MemoryOption) *Memory {
	m := &Memory{rooms: map[string]*memRoom{}}
	for _, o := range opts {
		o(m)
	}
	return m
}

// room returns roomID's current lifetime. A room whose META has expired is gone, and what it held
// with it: the next use starts a new, empty lifetime (as if every stale item had been reaped).
// Snapshots that have expired on their own are dropped here too.
func (m *Memory) room(roomID string) *memRoom {
	r := m.rooms[roomID]
	if r == nil || (m.retention > 0 && !r.exp.After(m.clock())) {
		r = &memRoom{}
		m.rooms[roomID] = r
	}
	if m.retention > 0 {
		now := m.clock()
		r.snaps = slices.DeleteFunc(r.snaps, func(s memSnap) bool { return !s.exp.After(now) })
	}
	return r
}

// broken reports whether the room lost an event above its floor to retention: then Read and every
// write are ErrTooOld until the room expires.
func (m *Memory) broken(r *memRoom) bool {
	if m.retention == 0 {
		return false
	}
	now := m.clock()
	for _, e := range r.events {
		if e.Event == nil || !e.exp.After(now) {
			return true
		}
	}
	return false
}

// expiry is the expiry of an item written now: zero without retention.
func (m *Memory) expiry() time.Time {
	if m.retention == 0 {
		return time.Time{}
	}
	return m.clock().Add(m.retention)
}

// begin gives a room that this write creates its expiry. Opening or tidying up a room that is there
// moves none.
func (m *Memory) begin(r *memRoom) {
	if r.exp.IsZero() {
		r.exp = m.expiry()
	}
}

// refresh ends every write that stores something: META, the events above the floor and the newest
// snapshot then expire no earlier than a fresh stamp. Each expiry only moves forward, so a writer
// whose clock is behind never shortens one.
func (m *Memory) refresh(r *memRoom) {
	if m.retention == 0 {
		return
	}
	x := m.expiry()
	later := func(t *time.Time) {
		if t.Before(x) {
			*t = x
		}
	}
	later(&r.exp)
	for i := range r.events {
		later(&r.events[i].exp)
	}
	if n := len(r.snaps); n > 0 {
		later(&r.snaps[n-1].exp)
	}
}

// Fence implements LogStore.
func (m *Memory) Fence(ctx context.Context, roomID string, epoch uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	r := m.room(roomID)
	if epoch < r.epoch {
		return ErrFenced
	}
	if m.broken(r) {
		return ErrTooOld
	}
	r.epoch = epoch
	m.begin(r)
	return nil
}

// Append implements LogStore.
func (m *Memory) Append(ctx context.Context, roomID string, expectedSeq, epoch uint64, event *aetherv1.Event) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if event.GetRoomSeq() != expectedSeq {
		return fmt.Errorf("logstore: event room_seq %d at expectedSeq %d: %w",
			event.GetRoomSeq(), expectedSeq, ErrInvalidEvent) // a caller bug, not lost ownership
	}
	if n := proto.Size(event); n > MaxEventBytes {
		return fmt.Errorf("logstore: event is %d bytes, over MaxEventBytes (%d): %w", n, MaxEventBytes, ErrTooLarge)
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	r := m.room(roomID)
	if epoch < r.epoch {
		return ErrFenced // checked before the seq: being deposed outranks a seq mismatch
	}
	if m.broken(r) {
		return ErrTooOld
	}
	if expectedSeq != r.head()+1 {
		return ErrConflict
	}
	r.events = append(r.events, memEvent{
		EpochEvent: EpochEvent{Epoch: epoch, Event: proto.Clone(event).(*aetherv1.Event)},
		exp:        m.expiry(),
	})
	r.epoch = epoch
	m.refresh(r)
	return nil
}

// Read implements LogStore.
func (m *Memory) Read(ctx context.Context, roomID string, fromSeq uint64) ([]*aetherv1.Event, error) {
	stored, err := m.ReadWithEpochs(ctx, roomID, fromSeq)
	if err != nil {
		return nil, err
	}
	if len(stored) == 0 {
		return nil, nil
	}
	out := make([]*aetherv1.Event, len(stored))
	for i, s := range stored {
		out[i] = s.Event
	}
	return out, nil
}

// ReadWithEpochs is Read plus the fencing epoch each event was appended under. It is a test and
// debug hook (the chaos harness checks epochs never decrease along a log), not part of LogStore.
func (m *Memory) ReadWithEpochs(ctx context.Context, roomID string, fromSeq uint64) ([]EpochEvent, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	r := m.room(roomID)
	switch head := r.head(); {
	case fromSeq > head:
		return nil, fmt.Errorf("read %q from %d, head %d: %w", roomID, fromSeq, head, ErrCursorAhead)
	case fromSeq < r.floor || m.broken(r):
		return nil, ErrTooOld
	case fromSeq == head:
		return nil, nil
	}
	tail := r.events[fromSeq-r.base:]
	out := make([]EpochEvent, len(tail))
	for i, e := range tail {
		out[i] = EpochEvent{Epoch: e.Epoch, Event: proto.Clone(e.Event).(*aetherv1.Event)}
	}
	return out, nil
}

// Head implements LogStore.
func (m *Memory) Head(ctx context.Context, roomID string) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.room(roomID).head(), nil
}

// WriteSnapshot implements LogStore. It keeps one snapshot per room_seq: an older snapshot arriving
// late is kept as an older one and never shadows a newer one.
func (m *Memory) WriteSnapshot(ctx context.Context, roomID string, seq, epoch uint64, data []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	r := m.room(roomID)
	if epoch < r.epoch {
		return ErrFenced
	}
	if m.broken(r) {
		return ErrTooOld
	}
	if seq > r.head() {
		return ErrInvalidArgument // a snapshot of events that do not exist yet
	}
	r.epoch = epoch
	cp := make([]byte, len(data))
	copy(cp, data)
	defer m.refresh(r)
	i, found := slices.BinarySearchFunc(r.snaps, seq, func(s memSnap, seq uint64) int {
		switch {
		case s.seq < seq:
			return -1
		case s.seq > seq:
			return 1
		}
		return 0
	})
	if found {
		r.snaps[i].data, r.snaps[i].exp = cp, m.expiry()
	} else {
		r.snaps = slices.Insert(r.snaps, i, memSnap{seq: seq, data: cp, exp: m.expiry()})
	}
	return nil
}

// ReadSnapshot implements LogStore.
func (m *Memory) ReadSnapshot(ctx context.Context, roomID string) ([]byte, uint64, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, false, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	r := m.room(roomID)
	if len(r.snaps) == 0 {
		return nil, 0, false, nil
	}
	s := r.snaps[len(r.snaps)-1]
	return slices.Clone(s.data), s.seq, true, nil
}

// ReadSnapshotBefore implements LogStore.
func (m *Memory) ReadSnapshotBefore(ctx context.Context, roomID string, beforeSeq uint64) ([]byte, uint64, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, false, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	r := m.room(roomID)
	for i := len(r.snaps) - 1; i >= 0; i-- {
		if s := r.snaps[i]; s.seq < beforeSeq {
			return slices.Clone(s.data), s.seq, true, nil
		}
	}
	return nil, 0, false, nil
}

// PruneSnapshots implements LogStore.
func (m *Memory) PruneSnapshots(ctx context.Context, roomID string, keep int, epoch uint64) ([]uint64, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if keep < 1 {
		return nil, ErrInvalidArgument // the newest snapshot is never deleted
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	r := m.room(roomID)
	if epoch < r.epoch {
		return nil, ErrFenced
	}
	if m.broken(r) {
		return nil, ErrTooOld
	}
	r.epoch = epoch
	m.begin(r)
	if len(r.snaps) > keep {
		r.snaps = slices.Clone(r.snaps[len(r.snaps)-keep:]) // a fresh array, so the pruned blobs are freed
	}
	kept := make([]uint64, len(r.snaps))
	for i, s := range r.snaps {
		kept[len(r.snaps)-1-i] = s.seq
	}
	return kept, nil
}

// Floor implements LogStore.
func (m *Memory) Floor(ctx context.Context, roomID string) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.room(roomID).floor, nil
}

// Compact implements LogStore. The compacted events are freed at once.
func (m *Memory) Compact(ctx context.Context, roomID string, floor, epoch uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	r := m.room(roomID)
	if epoch < r.epoch {
		return ErrFenced
	}
	if m.broken(r) {
		return ErrTooOld
	}
	// Nothing above every snapshot is ever removed, and nothing above the head: a floor past the
	// head would hide the events appended next, acked and never readable.
	if len(r.snaps) == 0 || floor > r.snaps[len(r.snaps)-1].seq || floor > r.head() {
		return ErrNotCovered
	}
	r.epoch = epoch
	m.begin(r)
	if floor <= r.floor {
		return nil // the floor never falls
	}
	r.floor = floor
	drop := floor - r.base // free the events at or below the new floor (floor <= head, checked above)
	if rest := r.events[drop:]; len(rest) > 0 {
		r.events = slices.Clone(rest) // a fresh array, so the dropped events are freed
	} else {
		r.events = nil
	}
	r.base += drop
	return nil
}

// Retained reports how many events and snapshots the room currently holds in memory: a test hook
// for "compaction bounds the store", not part of LogStore.
func (m *Memory) Retained(roomID string) (events, snapshots int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	r := m.room(roomID)
	return len(r.events), len(r.snaps)
}

// Reap frees, as of now, every item whose expiry is at or before now — what DynamoDB's TTL
// deleter would have deleted by then — and returns how many items the store still holds: per room,
// its META, its events and its snapshots. A room whose META expired goes whole (nothing outlives
// META). A test hook, not part of LogStore; without retention it frees nothing.
func (m *Memory) Reap(now time.Time) (left int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for id, r := range m.rooms {
		if m.retention > 0 && !r.exp.After(now) {
			delete(m.rooms, id)
			continue
		}
		left++ // META
		for i := range r.events {
			if m.retention > 0 && !r.events[i].exp.After(now) {
				r.events[i].Event = nil
			}
			if r.events[i].Event != nil {
				left++
			}
		}
		if m.retention > 0 {
			r.snaps = slices.DeleteFunc(r.snaps, func(s memSnap) bool { return !s.exp.After(now) })
		}
		left += len(r.snaps)
	}
	return left
}

// compile-time check that Memory satisfies the interface.
var _ LogStore = (*Memory)(nil)
