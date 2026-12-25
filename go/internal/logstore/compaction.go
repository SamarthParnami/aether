package logstore

import (
	"context"
	"errors"
)

// ErrTooOld is returned by Read (and the ReadWithEpochs debug hook) when fromSeq is below the
// room's floor: the events just after fromSeq were compacted away, so the log can no longer replay
// from there. It is definite, it is not a lost-ownership error, and retrying the same cursor can
// never succeed (the floor only rises). A reader that gets it restarts from a snapshot instead — a
// deep resume. The owner RPC reports it as OUT_OF_RANGE.
var ErrTooOld = errors.New("logstore: fromSeq is below the log floor")

// ErrNotCovered is returned by Compact when the requested floor is not covered: it is above the
// room's newest snapshot or above the room's head, or the room has no snapshot at all. Events
// above every snapshot are the only record of what they did, and a floor past the head would hide
// the events appended next (acked, and never readable), so a store never compacts there. Definite:
// nothing changed, the fencing epoch included.
var ErrNotCovered = errors.New("logstore: compaction floor not covered by a snapshot")

// ErrInvalidArgument is returned for a caller bug that is not about an event (ErrInvalidEvent is
// that one): today, PruneSnapshots with keep < 1, and WriteSnapshot at a seq above the room's
// head. Definite, never a lost-ownership error, and it changes nothing.
var ErrInvalidArgument = errors.New("logstore: invalid argument")

// Compaction is the part of LogStore that keeps a room's storage bounded: several snapshots per
// room, a log floor, and compaction below it. It is declared apart only to keep its contract in one
// place; LogStore embeds it, so every store implements it. It cannot be a separate store: the
// guard on Compact ("never above the newest snapshot") reads the snapshots and writes the log
// floor in one atomic step, and every write here is fenced by the same per-room epoch as Append.
//
// # Snapshots
//
// A room holds a set of snapshots keyed by room_seq, each of a prefix of its log: WriteSnapshot
// refuses a seq above the head. WriteSnapshot adds one (a later write at the same room_seq replaces
// it); ReadSnapshot returns the newest; ReadSnapshotBefore walks to older ones, so a reader that
// finds the newest unreadable falls back to the next (01 §Q15). Snapshots stay until
// PruneSnapshots removes them; Compact never does.
//
// A snapshot blob is opaque bytes of ANY size. A room's state can outgrow a store's item limit
// (DynamoDB caps an item at 400 KB), and the contract does not cap it: such a store splits the blob
// into parts and writes it so that a reader never sees part of one — for example every part first,
// then a manifest naming them, with a snapshot that has no manifest treated as absent. A reader
// gets a whole blob or no snapshot at that room_seq, never a torn or mixed one; an interrupted or
// failed WriteSnapshot leaves the snapshots that were visible before it exactly as they were.
// Cost of a big one on DynamoDB on-demand (Mumbai, $0.71 per million WRU, docs/09-cost.md): writes
// bill per 1 KB, so a 1 MiB snapshot is 1,024 WRU ≈ $0.00073 (plus one manifest write), and
// reading it back about 256 RRU strongly consistent.
//
// # Floor and compaction
//
// Each room has a floor, 0 until the first Compact. Read(fromSeq) with fromSeq < floor fails with
// ErrTooOld; with fromSeq >= floor it returns every event above fromSeq, as before. Compact raises
// the floor and lets the store drop the events at or below it; once Compact returns nil, no read
// below the floor succeeds.
//
// Whether and when the events at or below the floor are physically deleted is the store's choice:
// Memory frees them at once; a DynamoDB adapter leaves them by default, and can mark them for TTL,
// which costs one write unit per event, the same as deleting them. Events ABOVE the floor, never:
// a store may delete only events at or below the floor. An expiry stamped on each event when it is
// appended (a write-time TTL) breaks that rule — it deletes by age, and the events above the newest
// snapshot of a room whose owner crashed are as old as any — so a TTL may only be set by Compact,
// or after it, on events already below the floor. A store that cannot rule out a missing event
// above the floor must report ErrTooOld rather than return a short Read: it checks that what it
// returns starts at fromSeq+1 and has no gap.
//
// Compaction never moves the head: Head, and therefore the next Append, are exactly what they would
// have been, even when every event is below the floor.
//
// A room stays recoverable at every instant, whatever crashes in between: some snapshot is at or
// above the floor (Compact refuses otherwise, and PruneSnapshots always keeps the newest), and every
// event above the floor is readable. A snapshot below the floor is still returned by ReadSnapshot
// and ReadSnapshotBefore until PruneSnapshots removes it, but cannot be restored from (the events
// just above it are gone); callers skip it. The store guarantees one usable snapshot; fallbacks
// past it are the caller's: the owner compacts only below the OLDEST snapshot it keeps, so that
// each kept snapshot remains a usable fallback.
//
// # Fencing
//
// PruneSnapshots and Compact are writes, fenced exactly like Append and WriteSnapshot: at an epoch
// below the room's fencing epoch they fail with ErrFenced and change nothing; when they succeed —
// including a Compact at or below the current floor, which changes nothing else — they raise the
// fencing epoch to theirs. Precedence: a dead context first; then an argument that is invalid on
// its own (PruneSnapshots' keep < 1: ErrInvalidArgument); then ErrFenced; then the checks against
// the room's state (WriteSnapshot's seq above the head: ErrInvalidArgument; Compact's
// ErrNotCovered). Floor and the snapshot reads are not fenced.
//
// # Notes for a DynamoDB adapter
//
// Each method is a few conditional writes on the room's META item (which already holds the head
// and the fencing epoch) and no Scan, but four points are easy to get wrong:
//   - PruneSnapshots must fence and delete in one TransactWriteItems: an Update of META (epoch <=
//     :e, SET epoch) plus a Delete of each pruned manifest (parts deleted afterwards). A META check
//     followed by plain DeleteItems lets a deposed owner, past the check, delete after the new
//     owner's Fence.
//   - Compact's no-op path takes two writes: DynamoDB has no max(), so "the floor never falls" and
//     "a no-op still raises the epoch" are not one SET. First UpdateItem with floor < :f (plus the
//     epoch, cover and head conditions); on a failed condition, classify from ALL_OLD, and if only
//     floor >= :f failed, a second UpdateItem raises the epoch alone.
//   - The newest snapshot's seq, Compact's cover, lives in META and is written in the manifest's
//     transaction, never before the parts are durable; a late lower-seq write must not lower it.
//   - Read checks the floor and contiguity after its Query (the first event must be fromSeq+1),
//     not only the floor before it, or a concurrent physical delete can return a gap.
//
// Infra follow-ups: PruneSnapshots needs dynamodb:DeleteItem on the snapshots table, and an
// interrupted overwrite leaves parts no manifest names (write-unique part keys; the next prune
// sweeps them).
type Compaction interface {
	// ReadSnapshotBefore returns the newest snapshot with room_seq strictly below beforeSeq, and
	// that room_seq; ok is false if there is none. ReadSnapshot is ReadSnapshotBefore past every
	// seq; walking ReadSnapshotBefore(previous seq) visits the snapshots newest-first.
	ReadSnapshotBefore(ctx context.Context, roomID string, beforeSeq uint64) (data []byte, seq uint64, ok bool, err error)

	// PruneSnapshots deletes every snapshot of the room but the keep newest (by room_seq), on
	// behalf of a writer at epoch, and returns the room_seqs of the snapshots it kept, newest-first
	// — so the caller learns the oldest kept snapshot without reading any blob. keep < 1 is
	// ErrInvalidArgument: the newest snapshot is never deleted. Pruning a room with keep or fewer
	// snapshots deletes nothing (and still raises the epoch).
	PruneSnapshots(ctx context.Context, roomID string, keep int, epoch uint64) (kept []uint64, err error)

	// Floor returns the room's log floor: the lowest fromSeq Read accepts (0 for a room never
	// compacted).
	Floor(ctx context.Context, roomID string) (uint64, error)

	// Compact raises the room's floor to floor on behalf of a writer at epoch: from then on Read
	// below floor is ErrTooOld, and the events with room_seq <= floor may be dropped. It fails with
	// ErrNotCovered if floor is above the room's newest snapshot or above its head, and on a room
	// with no snapshot even for a floor at or below the current one: no event above every snapshot
	// is ever removed, and the floor never passes an event not yet appended. The floor never falls:
	// on a room with a snapshot, a Compact at or below the current floor succeeds and changes
	// nothing but the fencing epoch. Compact never deletes a snapshot.
	Compact(ctx context.Context, roomID string, floor, epoch uint64) error
}
