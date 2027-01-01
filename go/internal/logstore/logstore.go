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
//     if the new owner has not written yet. (This package provides the contract; roomruntime
//     fences the log with its lease token before serving a new term, and writes at that token.)
package logstore

import (
	"context"
	"errors"
	"fmt"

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

// ErrInvalidEvent is returned by Append for an event that cannot be stored as given: its
// room_seq is not expectedSeq (a caller bug, refused so the log can never hand a client a cursor
// that disagrees with its position), or it is too large (ErrTooLarge, which wraps this). It is
// definite — nothing was written, and the same input is always refused, so it must not be retried
// — and it is not a lost-ownership error.
var ErrInvalidEvent = errors.New("logstore: invalid event")

// ErrTooOld is returned by Read when events the reader needs are no longer stored. The cause is
// retention: a store that expires rooms (dynamolog's WithRetention) has deleted them, or may have.
// It is never a short read. A Read returns a contiguous range or ErrTooOld, and retrying the same
// cursor can never succeed. A store with retention also returns it from a write to a room whose
// oldest events may have expired while its META has not: the room can be neither replayed nor
// restarted until it expires. Such a write is definite: nothing was written. (#123 extends this
// to reads below the log floor.)
var ErrTooOld = errors.New("logstore: events are no longer stored")

// ErrCursorAhead is returned by Read when fromSeq is past the room's head. A cursor that came from this
// log cannot be, so it is of a log that is gone, and the room started over at room_seq 1 (it expired, or
// a store was replaced), unless somebody made it up. Answering "nothing new" would be the worst of
// answers: the reader would wait while the new log grew up to its cursor, and then take the rest for its
// own. Whoever holds the cursor has to start from a snapshot. Definite, like ErrTooOld.
//
// It cannot catch a log that has already grown past an old cursor. For that the owner remembers rooms
// it saw start over (roomruntime.Reaches). What neither catches: a reader who comes to an owner that
// did not see it, and a Subscribe from an old cursor that the new log has just passed, at any owner. That
// needs an id for the log's lifetime, in Join and in Subscribe.
var ErrCursorAhead = errors.New("logstore: the cursor is past the head: the room's log started over")

// MaxEventBytes is the largest event, by the size of its protobuf encoding (proto.Size), that a
// LogStore accepts. Every store enforces it, the in-memory one included, so a test against memory
// refuses exactly what production would. It is DynamoDB's 400 KB item limit less room for the
// item's key and other attributes, with a room id as long as DynamoDB's 2048-byte key limit.
// Product limits on what a client may commit must sit well below it.
const MaxEventBytes = 384 << 10

// ErrTooLarge is returned by Append for an event over MaxEventBytes and, for now, by
// WriteSnapshot for a blob over MaxEventBytes. It wraps ErrInvalidEvent: definite, never retried,
// and checked in the same place (after a dead context, before ErrFenced).
//
// TODO(chunking): snapshots are to be any size, split by the store into parts with a manifest
// written last; the snapshot cap is an interim measure until then.
var ErrTooLarge = fmt.Errorf("%w: too large to store", ErrInvalidEvent)

// ErrUnavailable wraps a failure of the store itself: it did not answer within the store's own
// call timeout, throttled the call, failed with a server error, or could not be reached. For a
// write the outcome is unknown (it may have landed); the log, re-read, is the answer. It is not a
// lost-ownership error, and an RPC layer should report it as UNAVAILABLE (transient, retryable).
//
// It is distinct from the caller giving up. When the CALLER's context is done, a store returns
// that context's error and never ErrUnavailable; when the store's own call timeout fires under a
// live caller context, the error wraps ErrUnavailable and does NOT satisfy
// errors.Is(err, context.DeadlineExceeded) — "the store did not answer" must not read as "the
// caller's deadline passed" (a gateway would rank this node slow instead of freezing the room).
var ErrUnavailable = errors.New("logstore: store unavailable")

// LogStore is a durable, append-only, per-room ordered event log plus snapshot storage.
//
// Fencing: each room has a fencing epoch, 0 until first raised. Every write (Fence, Append,
// WriteSnapshot) at epoch e fails with ErrFenced if e is below it; a write that succeeds also
// raises it to e, so a successful Append or WriteSnapshot is an implicit Fence. Consequently the
// epochs recorded along a room's log never decrease. A rejected write changes nothing — not the
// log, not the snapshot, not the fencing epoch.
//
// Precedence when several checks fail: a dead context first, then ErrInvalidEvent (ErrTooLarge
// included), then ErrFenced (being deposed is the more fundamental fact), then ErrConflict.
//
// Every method honours ctx: a cancelled or expired context yields an error wrapping ctx.Err(),
// never ErrConflict, ErrFenced or ErrUnavailable. ErrConflict, ErrFenced and ErrInvalidEvent are
// definite: nothing was written. Any other error from a write means the outcome is unknown (the
// write may or may not have landed); the log, re-read, is the answer. A store failure among those
// wraps ErrUnavailable.
// The conformance suite in package logstoretest pins this contract for every implementation.
type LogStore interface {
	// Fence raises the room's fencing epoch to epoch. It fails with ErrFenced if the stored
	// epoch is already higher, and is idempotent for an equal epoch. roomruntime calls it with its
	// lease token once per ownership term, before it serves the room, and then writes at that token.
	Fence(ctx context.Context, roomID string, epoch uint64) error

	// Append writes event as room_seq == expectedSeq on behalf of a writer at epoch. It fails
	// with ErrFenced if epoch is below the room's fencing epoch, otherwise with ErrConflict
	// unless expectedSeq is exactly one past the current head (no gaps, no overwrite). The
	// event's own room_seq must equal expectedSeq, or ErrInvalidEvent; an event over
	// MaxEventBytes is ErrTooLarge.
	//
	// A seq that is already taken is refused even if the event is identical to the stored one, at
	// the same epoch (ErrConflict, or ErrFenced). The store cannot tell a writer's own retry from a
	// stale owner re-deriving the same event, and the runtime relies on the refusal: it rebuilds
	// the room from the log, where dedup answers a retried commit as a duplicate. A lost answer
	// within one call is the store's to resolve (DynamoDB's idempotency token does it).
	Append(ctx context.Context, roomID string, expectedSeq, epoch uint64, event *aetherv1.Event) error

	// Read returns events with room_seq > fromSeq, in ascending order: none if fromSeq is the head,
	// ErrCursorAhead if it is past it.
	Read(ctx context.Context, roomID string, fromSeq uint64) ([]*aetherv1.Event, error)

	// Head returns the highest room_seq stored for a room (0 if the room is empty).
	Head(ctx context.Context, roomID string) (uint64, error)

	// WriteSnapshot stores an opaque snapshot blob taken at room_seq seq, fenced exactly like
	// Append (ErrFenced below the room's fencing epoch, checked before anything about seq). The
	// blob is produced by the owner (a serialized roomcore snapshot); logstore treats it as
	// bytes. A later write at the same seq replaces the earlier one; a write below the stored
	// snapshot's seq is accepted but never shadows it — and, like any successful write, still
	// raises the fencing epoch. A snapshot describes a log prefix: callers must not write one at
	// a seq above the log's head (stores do not check this), and a snapshot never moves the head.
	// For now a blob over MaxEventBytes is refused with ErrTooLarge, before the fence is checked
	// (see ErrTooLarge's TODO(chunking)).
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
