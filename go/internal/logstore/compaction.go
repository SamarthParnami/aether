package logstore

import (
	"context"
	"errors"
)

// ErrTooOld is returned by Read (and the ReadWithEpochs debug hook) when the log can no longer
// replay from fromSeq: fromSeq is below the room's floor (the events just after it were compacted
// away), or events above fromSeq have expired under retention (see Compaction, "Retention"). It is
// never a short read: Read returns ErrTooOld or every event above fromSeq, contiguous. It is
// definite, it is not a lost-ownership error, and retrying the same cursor can never succeed in
// the room's lifetime (the floor only rises, and an expired event never comes back). A reader that
// gets it restarts from a snapshot instead — a deep resume. The owner RPC reports it as
// OUT_OF_RANGE. A store with retention also returns it for a write to a broken room (one that lost
// a live event; see "Retention").
var ErrTooOld = errors.New("logstore: events are no longer stored")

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

// ErrBrokenSnapshot is returned by ReadSnapshotBefore, with the snapshot's room_seq, when the snapshot is there
// but not all of it: a store that keeps a big one in parts (see Compaction, "Snapshots") misses one. Definite. The
// reader goes on to the snapshot before it, as with one whose bytes make no sense.
var ErrBrokenSnapshot = errors.New("logstore: a part of the snapshot is missing")

// Compaction is the part of LogStore that keeps a room's storage bounded: several snapshots per
// room, a log floor, compaction below it, and retention. It is declared apart only to keep its contract in one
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
// PruneSnapshots removes them or retention expires them; Compact never removes one.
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
// Each room has a floor, 0 until the room's first Compact, which Compact raises. Read(fromSeq) with
// fromSeq >= floor returns every event above fromSeq, as before. With fromSeq < floor nobody may count
// on it: it fails with ErrTooOld, or, in a store that still has all those events, returns every one of
// them. (To refuse it in any case, dynamolog would have to read META with every Read, which doubles
// what the streams of a class cost.)
//
// Compact deletes nothing and marks nothing. The events at or below the floor stay until the store
// frees them (Memory does at once) or retention expires them, and from then on they may go at any
// time. Events ABOVE the floor go only by retention, and while the room is live, never (see
// "Retention"). So a Read never returns a short run: a store that cannot rule out a missing event
// above fromSeq — deleted below the floor between its checks, or expired — returns ErrTooOld. It
// checks that what it returns starts at fromSeq+1, has no gap, and reaches the head it read, and it
// returns no event above that head.
//
// Compaction never moves the head: Head, and therefore the next Append, are exactly what they would
// have been, even when every event is below the floor.
//
// While a room is live, it is recoverable at every instant, whatever crashes in between: some
// snapshot is at or above the floor (Compact refuses otherwise, and PruneSnapshots always keeps the
// newest), and every event above the floor is readable. A snapshot below the floor is still
// returned by ReadSnapshot and ReadSnapshotBefore until PruneSnapshots removes it, but cannot be
// restored from (the events just above it are gone); callers skip it. The store guarantees one
// usable snapshot, the newest. Older kept snapshots are fallbacks that retention may expire (only
// the newest is refreshed), so the owner compacts only below the OLDEST snapshot it keeps, and
// treats a fallback that has gone as absent.
//
// # Retention
//
// A store may expire whole rooms (the class log retention, D-RET: 15 days by default, 0 = never).
// Every item it writes — each event, META, each snapshot manifest and part — carries an expiry of
// the writer's clock plus the retention, set in the same write as the item, so it costs nothing:
//   - META's expiry only moves forward (a writer whose clock is behind never shortens it) and is
//     never earlier than any other item's.
//   - Every write that stores something (Append, WriteSnapshot; a store's keep-alive counts as one)
//     refreshes the room's live items: each event above the floor, and the newest snapshot with its
//     manifest and every part. Fence, PruneSnapshots and Compact move no expiry: a room that is only
//     opened, or tidied up, does not stay for it. After the write none of them expires
//     before the write's time plus the retention less the store's refresh lag. dynamolog's lag is
//     2 days: it refreshes once the oldest of them is more than 2 days behind a fresh stamp. Memory
//     refreshes at every write, a lag of 0. A store may refresh more often. So a room whose owner
//     writes at least once every retention less the lag (13 days for dynamolog) loses nothing above
//     its floor: that is a live room.
//   - Events at or below the floor, and snapshots other than the newest, may expire freely.
//   - Nothing outlives the last write by more than the retention: a room nobody writes is gone,
//     every item of it, a retention after its last write (by a clock that was not ahead).
//
// A room that lost a live event anyway (it stayed quiet past its retention with META kept alive) is
// broken: its reads and writes return ErrTooOld until it expires.
//
// Every "never" and "only rises" in this contract — the head and the floor never fall, the fencing
// epoch only rises, ReadSnapshot's "highest written so far" — holds within one lifetime of a room.
// Once META has expired the room is gone (Head 0, Read empty), and the next owner write under the
// same id starts a new room: head 0, floor 0, epoch the writer's, no snapshots. Items of the old
// lifetime that the store has not deleted yet (DynamoDB's TTL deletes lag by up to days) are
// invisible: ReadSnapshot and ReadSnapshotBefore never return one, PruneSnapshots neither counts
// nor keeps one, Compact's cover ignores them, and Read returns no event above the new head.
// Otherwise a stale snapshot @500 above a reused room's head 10 would restore a state its log never
// had, or a prune with keep 1 would keep the stale @500 and delete the live @5.
//
// The epoch reset is safe because fencing epochs are coord lease tokens, which are never expired
// and only rise: every new owner's epoch is above every old owner's. An old owner that writes keeps
// the room alive, so the room can expire under it only if it was silent for the whole retention;
// it can then land a write only in the new, empty room, and only before the new owner's Fence.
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
// and the fencing epoch) and no Scan, but these points are easy to get wrong:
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
//     ReadSnapshot reads the snapshots table itself, so the two must agree, and both must ignore
//     items of an expired lifetime.
//   - Read checks that the run starts at fromSeq+1, has no gap, and reaches the head or started at a cursor
//     whose own event is there; otherwise a concurrent physical delete can return a gap.
//   - The snapshots table's sort key is snap_seq, a number. Parts must not share the manifests'
//     key range, because a Query bills on every item it reads, not on what it projects: a
//     ReadSnapshotBefore or a prune listing would pay for every part. dynamolog keys a manifest at
//     snap_seq = seq (>= 0) and part i of a write at -(wid·10^7 + i), where wid is a random number
//     drawn per write. Snapshot Queries are then BETWEEN 0 AND seq and never read a part, one
//     write's parts are one key range in the room's own partition, and an interrupted overwrite
//     cannot mix parts. A string sort key or a parts table would do the same, but each needs a new
//     table.
//   - Retention: expires_at is set on every Put and Update, in the same write. META's "only moves
//     forward" has Compact's no-max() problem: condition expires_at <= :x, and on a failure re-issue
//     with the stored value from ALL_OLD, so a skewed clock never shortens it. Compact cannot know event
//     floor+1's expiry without a read, so META's "oldest live expiry" is kept conservative: never later
//     than the true one. Compact itself stamps nothing on events.
//
// Infra follow-ups: PruneSnapshots needs dynamodb:DeleteItem on the snapshots table (#129); TTL on
// expires_at in the snapshots table (#62 has ttl = null); docs/09-cost.md §3.1 and §4 #7 updated to
// D-RET; the node's AETHER_LOG_RETENTION, default 360h. An interrupted overwrite leaves parts that no
// manifest names (write-unique part keys); the next prune that can prove them dead sweeps them.
type Compaction interface {
	// ReadSnapshotBefore returns the newest snapshot with room_seq strictly below beforeSeq, and
	// that room_seq; ok is false if there is none. ReadSnapshot is ReadSnapshotBefore past every
	// seq; walking ReadSnapshotBefore(previous seq) visits the snapshots newest-first. A snapshot of
	// an expired lifetime of the room is never returned. One that is not all there is ErrBrokenSnapshot, with its
	// room_seq, so that the walk can go on below it.
	ReadSnapshotBefore(ctx context.Context, roomID string, beforeSeq uint64) (data []byte, seq uint64, ok bool, err error)

	// PruneSnapshots deletes every snapshot of the room but the keep newest (by room_seq), on
	// behalf of a writer at epoch, and returns the room_seqs of the snapshots it kept, newest-first
	// — so the caller learns the oldest kept snapshot without reading any blob. keep < 1 is
	// ErrInvalidArgument: PruneSnapshots never deletes the newest snapshot. Pruning a room with keep
	// or fewer snapshots deletes nothing (and still raises the epoch). Snapshots of an expired
	// lifetime are neither counted nor kept.
	PruneSnapshots(ctx context.Context, roomID string, keep int, epoch uint64) (kept []uint64, err error)

	// Floor returns the room's log floor: the lowest fromSeq that Read is sure to take (0 for a room
	// never compacted).
	Floor(ctx context.Context, roomID string) (uint64, error)

	// Compact raises the room's floor to floor on behalf of a writer at epoch: from then on the events
	// with room_seq <= floor may be dropped, and Read below floor is ErrTooOld once one is. It fails with
	// ErrNotCovered if floor is above the room's newest snapshot or above its head, and on a room
	// with no snapshot even for a floor at or below the current one: no event above every snapshot
	// is ever removed, and the floor never passes an event not yet appended. The cover ignores
	// snapshots of an expired lifetime. The floor never falls in the room's lifetime: on a room with
	// a snapshot, a Compact at or below the current floor succeeds and changes nothing but the
	// fencing epoch. Compact never deletes a snapshot, and deletes or marks no event.
	Compact(ctx context.Context, roomID string, floor, epoch uint64) error
}
