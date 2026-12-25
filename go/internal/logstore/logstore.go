// Package logstore is the durable per-room event log abstraction.
//
// The real implementation is DynamoDB (PR-13, partition=room_id, sort=room_seq); this
// interface keeps the room-runtime decoupled from storage and lets tests run against an
// in-memory implementation.
//
// Two guards make a deposed owner harmless, and both are enforced atomically by the store:
//
//   - Sequence: Append is conditional on expectedSeq == head+1. If two would-be owners race
//     for the same room_seq only one wins; the loser gets ErrConflict.
//   - Epoch fencing: every write carries the writer's epoch (its coord lease token). Each room
//     stores a fencing epoch that only ever rises. A write below it fails with ErrFenced. A new
//     owner will call Fence with its token before serving, so from that moment the old owner can
//     write nothing — not even the next room_seq, which the sequence guard alone would allow
//     if the new owner has not written yet. (This package provides the contract; roomruntime
//     wires the token and the Fence-on-claim in separately. Until then it writes at epoch 0 and
//     only the sequence guard is in force.)
package logstore

import (
	"context"
	"errors"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
)

// ErrConflict is returned by Append when expectedSeq does not match the log head — i.e.
// the write would create a gap or overwrite an existing entry. It is how a stale owner
// discovers it has lost ownership.
var ErrConflict = errors.New("logstore: sequence conflict")

// ErrFenced is returned by every write (Fence, Append, WriteSnapshot, PruneSnapshots, Compact)
// when the writer's epoch is below the room's stored fencing epoch: a newer owner has taken over
// and this writer is deposed. It is never retried by the store; the caller must stop acting as
// owner.
var ErrFenced = errors.New("logstore: writer fenced by a newer epoch")

// ErrInvalidEvent is returned by Append when the event's room_seq is not expectedSeq: a caller
// bug, refused so the log can never hand a client a cursor that disagrees with its position. It
// is not a lost-ownership error.
var ErrInvalidEvent = errors.New("logstore: event room_seq does not match expectedSeq")

// LogStore is a durable, append-only, per-room ordered event log plus snapshot storage.
//
// Fencing: each room has a fencing epoch, 0 until first raised. Every write (Fence, Append,
// WriteSnapshot, PruneSnapshots, Compact) at epoch e fails with ErrFenced if e is below it; a
// write that succeeds also raises it to e, so a successful Append, WriteSnapshot, PruneSnapshots
// or Compact is an implicit Fence. Consequently the epochs recorded along a room's log never
// decrease. A rejected write changes nothing — not the log, not the snapshots, not the floor, not
// the fencing epoch. All of this holds within one lifetime of a room: a store with retention lets
// a whole room expire, and the next write under its id starts a new one at epoch 0 (see
// Compaction, "Retention", for why that reset is safe).
//
// Precedence when several checks fail: a dead context first, then ErrInvalidEvent, then
// ErrFenced (being deposed is the more fundamental fact), then ErrConflict.
//
// Every method honours ctx: a cancelled or expired context yields an error wrapping ctx.Err(),
// never ErrConflict or ErrFenced. ErrConflict, ErrFenced and ErrInvalidEvent are definite: nothing
// was written. Any other error from a write means the outcome is unknown (the write may or may not
// have landed); the log, re-read, is the answer.
// The conformance suite in package logstoretest pins this contract for every implementation.
type LogStore interface {
	// Fence raises the room's fencing epoch to epoch. It fails with ErrFenced if the stored
	// epoch is already higher, and is idempotent for an equal epoch. A new owner is meant to call
	// it with its lease token before it serves the room (wired in roomruntime separately).
	Fence(ctx context.Context, roomID string, epoch uint64) error

	// Append writes event as room_seq == expectedSeq on behalf of a writer at epoch. It fails
	// with ErrFenced if epoch is below the room's fencing epoch, otherwise with ErrConflict
	// unless expectedSeq is exactly one past the current head (no gaps, no overwrite). The
	// event's own room_seq must equal expectedSeq, or ErrInvalidEvent.
	Append(ctx context.Context, roomID string, expectedSeq, epoch uint64, event *aetherv1.Event) error

	// Read returns events with room_seq > fromSeq, in ascending order, contiguous, up to at least
	// the head and never above it. A fromSeq below the room's floor (see Compaction) is ErrTooOld:
	// those events are gone. So is a run with an expired event in it: never a short read.
	Read(ctx context.Context, roomID string, fromSeq uint64) ([]*aetherv1.Event, error)

	// Head returns the highest room_seq stored for a room (0 if the room is empty, or has expired).
	Head(ctx context.Context, roomID string) (uint64, error)

	// WriteSnapshot stores an opaque snapshot blob taken at room_seq seq, fenced exactly like
	// Append (ErrFenced below the room's fencing epoch, checked before anything about seq). The
	// blob is produced by the owner (a serialized roomcore snapshot); logstore treats it as
	// bytes, of any size (see Compaction for what that asks of a store with an item limit). A room
	// keeps one snapshot per seq: a later write at the same seq replaces the earlier one; a write
	// below the newest snapshot's seq is kept as an older one and never shadows the newest — and,
	// like any successful write, still raises the fencing epoch. A snapshot describes a log
	// prefix: a seq above the log's head is ErrInvalidArgument, and a snapshot never moves the head.
	WriteSnapshot(ctx context.Context, roomID string, seq, epoch uint64, data []byte) error

	// ReadSnapshot returns the snapshot with the highest room_seq written so far in the room's
	// lifetime, and that room_seq; never one of an expired lifetime. ok is false if the room has no
	// snapshot. An empty blob is a valid snapshot.
	ReadSnapshot(ctx context.Context, roomID string) (data []byte, seq uint64, ok bool, err error)

	// Compaction: several snapshots per room, the log floor, and compaction below it.
	Compaction
}

// EpochEvent is a stored event together with the fencing epoch of the writer that appended it.
// It is what the debug hook ReadWithEpochs returns (implemented by the stores in this module,
// deliberately not part of LogStore): the chaos harness uses it to check that epochs never
// decrease along a log.
type EpochEvent struct {
	Epoch uint64
	Event *aetherv1.Event
}
