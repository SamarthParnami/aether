package logstore

import (
	"context"
	"fmt"
	"sync"

	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
)

// Memory is an in-memory LogStore for tests and local development. It enforces the same
// conditional-append and fencing semantics as the durable store. Safe for concurrent use.
type Memory struct {
	mu    sync.Mutex
	rooms map[string]*memRoom
}

type memRoom struct {
	events   []EpochEvent // index i holds room_seq i+1
	epoch    uint64       // fencing epoch; only rises
	snapData []byte
	snapSeq  uint64
	hasSnap  bool
}

// NewMemory returns an empty in-memory log store.
func NewMemory() *Memory {
	return &Memory{rooms: map[string]*memRoom{}}
}

func (m *Memory) room(roomID string) *memRoom {
	r := m.rooms[roomID]
	if r == nil {
		r = &memRoom{}
		m.rooms[roomID] = r
	}
	return r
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
	r.epoch = epoch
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
	if expectedSeq >= 1 && expectedSeq <= uint64(len(r.events)) {
		if e := r.events[expectedSeq-1]; e.Epoch == epoch && proto.Equal(e.Event, event) {
			return nil // an exact repeat of a write that landed: already in the log
		}
	}
	if epoch < r.epoch {
		return ErrFenced // checked before the seq: being deposed outranks a seq mismatch
	}
	if expectedSeq != uint64(len(r.events))+1 {
		return ErrConflict
	}
	r.events = append(r.events, EpochEvent{Epoch: epoch, Event: proto.Clone(event).(*aetherv1.Event)})
	r.epoch = epoch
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
	if fromSeq >= uint64(len(r.events)) {
		return nil, nil
	}
	tail := r.events[fromSeq:]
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
	return uint64(len(m.room(roomID).events)), nil
}

// WriteSnapshot implements LogStore. Like the durable store, it keeps the snapshot with the highest
// room_seq: an older snapshot arriving late never shadows a newer one.
func (m *Memory) WriteSnapshot(ctx context.Context, roomID string, seq, epoch uint64, data []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(data) > MaxEventBytes { // interim cap: see ErrTooLarge's TODO(chunking)
		return fmt.Errorf("logstore: snapshot is %d bytes, over MaxEventBytes (%d): %w", len(data), MaxEventBytes, ErrTooLarge)
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	r := m.room(roomID)
	if epoch < r.epoch {
		return ErrFenced
	}
	r.epoch = epoch
	if r.hasSnap && seq < r.snapSeq {
		return nil
	}
	cp := make([]byte, len(data))
	copy(cp, data)
	r.snapData, r.snapSeq, r.hasSnap = cp, seq, true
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
	if !r.hasSnap {
		return nil, 0, false, nil
	}
	cp := make([]byte, len(r.snapData))
	copy(cp, r.snapData)
	return cp, r.snapSeq, true, nil
}

// compile-time check that Memory satisfies the interface.
var _ LogStore = (*Memory)(nil)
