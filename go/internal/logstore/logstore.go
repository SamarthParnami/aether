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
//     owner calls Fence with its token before serving, so from that moment the old owner can
//     write nothing — not even the next room_seq, which the sequence guard alone would allow
//     if the new owner has not written yet.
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

// ErrFenced is returned by Fence, Append and WriteSnapshot when the writer's epoch is below the
// room's stored fencing epoch: a newer owner has taken over and this writer is deposed. It is
// never retried by the store; the caller must stop acting as owner.
var ErrFenced = errors.New("logstore: writer fenced by a newer epoch")

// LogStore is a durable, append-only, per-room ordered event log plus snapshot storage.
//
// Fencing: each room has a fencing epoch, 0 until first raised. Every write (Fence, Append,
// WriteSnapshot) at epoch e fails with ErrFenced if e is below it; a write that succeeds also
// raises it to e, so a successful Append or WriteSnapshot is an implicit Fence. Consequently the
// epochs recorded along a room's log never decrease. When a write would fail both checks,
// ErrFenced is reported in preference to ErrConflict: being deposed is the more fundamental fact.
// A rejected write changes nothing — not the log, not the snapshot, not the fencing epoch.
//
// Every method honours ctx: a cancelled or expired context yields an error wrapping ctx.Err(),
// never ErrConflict or ErrFenced. An error from a write other than ErrConflict/ErrFenced means
// the outcome is unknown (the write may or may not have landed); the log, re-read, is the answer.
// The conformance suite in package logstoretest pins this contract for every implementation.
type LogStore interface {
	// Fence raises the room's fencing epoch to epoch. It fails with ErrFenced if the stored
	// epoch is already higher, and is idempotent for an equal epoch. A new owner calls it with
	// its lease token before it serves the room.
	Fence(ctx context.Context, roomID string, epoch uint64) error

	// Append writes event as room_seq == expectedSeq on behalf of a writer at epoch. It fails
	// with ErrFenced if epoch is below the room's fencing epoch, otherwise with ErrConflict
	// unless expectedSeq is exactly one past the current head (no gaps, no overwrite).
	Append(ctx context.Context, roomID string, expectedSeq, epoch uint64, event *aetherv1.Event) error

	// Read returns events with room_seq > fromSeq, in ascending order.
	Read(ctx context.Context, roomID string, fromSeq uint64) ([]*aetherv1.Event, error)

	// Head returns the highest room_seq stored for a room (0 if the room is empty).
	Head(ctx context.Context, roomID string) (uint64, error)

	// WriteSnapshot stores an opaque snapshot blob taken at room_seq seq, fenced exactly like
	// Append (ErrFenced below the room's fencing epoch). The blob is produced by the owner (a
	// serialized roomcore snapshot); logstore treats it as bytes. A later write at the same seq
	// replaces the earlier one.
	WriteSnapshot(ctx context.Context, roomID string, seq, epoch uint64, data []byte) error

	// ReadSnapshot returns the snapshot with the highest room_seq written so far, and that
	// room_seq. ok is false if the room has no snapshot. An empty blob is a valid snapshot.
	ReadSnapshot(ctx context.Context, roomID string) (data []byte, seq uint64, ok bool, err error)
}

// EpochEvent is a stored event together with the fencing epoch of the writer that appended it.
// It is what the debug hook ReadWithEpochs returns (implemented by the stores in this module,
// deliberately not part of LogStore): the chaos harness uses it to check that epochs never
// decrease along a log.
type EpochEvent struct {
	Epoch uint64
	Event *aetherv1.Event
}
