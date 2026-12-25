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

// ErrNotCovered is returned by Compact when the requested floor is above the room's newest
// snapshot. Events above every snapshot are the only record of what they did, so a store never
// removes them. Definite: nothing changed, the fencing epoch included.
var ErrNotCovered = errors.New("logstore: compaction floor above the newest snapshot")

// ErrInvalidArgument is returned for a caller bug that is not about an event (ErrInvalidEvent is
// that one): today, PruneSnapshots with keep < 1. Definite, never a lost-ownership error, and it
// changes nothing.
var ErrInvalidArgument = errors.New("logstore: invalid argument")

// Compaction is the part of LogStore that keeps a room's storage bounded: several snapshots per
// room, a log floor, and compaction below it. It is declared apart only to keep its contract in one
// place; LogStore embeds it, so every store implements it. It cannot be a separate store: the
// guard on Compact ("never above the newest snapshot") reads the snapshots and writes the log
// floor in one atomic step, and every write here is fenced by the same per-room epoch as Append.
//
// # Snapshots
//
// A room holds a set of snapshots keyed by room_seq. WriteSnapshot adds one (a later write at the
// same room_seq replaces it); ReadSnapshot returns the newest; ReadSnapshotBefore walks to older
// ones, so a reader that finds the newest unreadable falls back to the next (01 §Q15). Snapshots
// stay until PruneSnapshots removes them.
//
// A snapshot blob is opaque bytes of ANY size. A room's state can outgrow a store's item limit
// (DynamoDB caps an item at 400 KB), and the contract does not cap it: such a store splits the blob
// into parts and writes it so that a reader never sees part of one — for example every part first,
// then a manifest naming them, with a snapshot that has no manifest treated as absent. A reader
// gets a whole blob or no snapshot at that room_seq, never a torn or mixed one; an interrupted or
// failed WriteSnapshot leaves the snapshots that were visible before it exactly as they were.
// Cost of a big one on DynamoDB on-demand: writes bill per 1 KB, so a 1 MiB snapshot is about
// 1,000 WRU ≈ $0.0006 (plus one manifest write), and reading it back about 256 RRU strongly
// consistent.
//
// # Floor and compaction
//
// Each room has a floor, 0 until the first Compact. Read(fromSeq) with fromSeq < floor fails with
// ErrTooOld; with fromSeq >= floor it returns every event above fromSeq, as before. Compact raises
// the floor and lets the store drop the events at or below it. Whether and when those events are
// physically deleted is the store's choice (Memory frees them at once; a DynamoDB adapter may leave
// them to the table's TTL, which deletes for free, instead of paying a write unit per event) — but
// once Compact returns nil, no read below the floor succeeds.
//
// Compaction never moves the head: Head, and therefore the next Append, are exactly what they would
// have been, even when every event is below the floor.
//
// A room stays recoverable at every instant, whatever crashes in between: some snapshot is at or
// above the floor (Compact refuses otherwise, and PruneSnapshots always keeps the newest), and every
// event above the floor is readable. A snapshot below the floor is still returned by ReadSnapshot
// and ReadSnapshotBefore, but cannot be restored from (the events just above it are gone); callers
// skip it. The owner compacts only below the OLDEST snapshot it keeps, so that each kept snapshot
// remains a usable fallback.
//
// # Fencing
//
// PruneSnapshots and Compact are writes, fenced exactly like Append and WriteSnapshot: at an epoch
// below the room's fencing epoch they fail with ErrFenced and change nothing; when they succeed —
// including a Compact at or below the current floor, which changes nothing else — they raise the
// fencing epoch to theirs. Precedence: a dead context first, then ErrInvalidArgument, then
// ErrFenced, then ErrNotCovered. Floor and the snapshot reads are not fenced.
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
	// ErrNotCovered if floor is above the room's newest snapshot (or the room has none), so no event
	// above every snapshot is ever removed. The floor never falls: a Compact at or below the current
	// floor succeeds and changes nothing but the fencing epoch.
	Compact(ctx context.Context, roomID string, floor, epoch uint64) error
}
