package roomruntime

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"time"

	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	storagev1 "github.com/SamarthParnami/aether/go/gen/aether/storage/v1"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/roomcore"
)

// Snapshots and compaction keep a room's log bounded and its rebuild fast. The owner writes a
// snapshot of the room every defaultSnapshotEvery events or defaultSnapshotBytes of events,
// whichever comes first, and on Release/Shutdown. Once the snapshot is durable it prunes to the
// newest defaultSnapshotKeep and, once it keeps that many, compacts the log below the OLDEST one
// kept. So every kept snapshot stays a usable fallback, and the log normally holds two to three
// snapshot intervals of history (~200–300 events): a client a little behind resumes from the log,
// and a young room keeps its whole log. (Release/Shutdown snapshots can sit closer together, which
// narrows that window; it never breaks a fallback.) A rebuild (takeover, or a conflict) restores
// from the newest readable snapshot and replays the log above it, falling back to the next older
// one if the newest is corrupt (01 §Q15). A reader whose cursor falls below the floor gets
// logstore.ErrTooOld, which the owner RPC reports as OUT_OF_RANGE and the gateway answers with a
// snapshot Join (deep resume).
//
// COST (docs/09-cost.md §1, §3.1, §4 #6; DynamoDB on-demand, Mumbai list price ≈ $0.71 per million
// write units). A 31-student class commits ~600 events an hour, so every 100 events is ~7 snapshot
// passes an hour. Each pass is a WriteSnapshot transaction (≈ 2 × (1 + blob KB) WRU: ~10 for today's
// ~4 KB state), a prune (a keys-only Query plus one DeleteItem per dropped snapshot, ~4 WRU) and a
// Compact (one META update, ~1 WRU) — ≈ 15 WRU, ≈ $0.00008 per class-hour, ≈ $18/month at 1,000
// classes 8 h a day. What it buys: a takeover replays at most ~300 events (one Query page) instead
// of the whole class, and the log stops growing. Every 50 would double that for a 100-event rebuild
// nobody can see; every 500 saves ~$15/month and makes each rebuild five times longer (decision #6:
// pick by rebuild latency, the cost is noise). The byte trigger caps the replay of a room with big
// events: 1 MiB of events is ≈ 256 RRU strongly consistent, a couple of Query pages.
//
// Keeping 3 snapshots costs ≈ 3 × 4 KB per live room in storage (noise) and buys two fallbacks.
const (
	defaultSnapshotEvery = 100
	defaultSnapshotBytes = 1 << 20
	defaultSnapshotKeep  = 3
)

// ErrRoomUnrecoverable is returned when a room cannot be rebuilt: its log has been compacted, and
// no snapshot at or above the floor is readable. The room is never served from an empty or partial
// state instead — that would silently lose every event below the floor. It needs an operator.
var ErrRoomUnrecoverable = errors.New("roomruntime: no readable snapshot at or above the log floor")

// WithSnapshotEvery makes the owner snapshot a room after n committed events. n <= 0 turns the
// count trigger off (the byte trigger and Release/Shutdown still snapshot).
func WithSnapshotEvery(n int) Option { return func(r *Runtime) { r.snaps.every = n } }

// WithSnapshotBytes makes the owner snapshot a room after b bytes of committed events (protobuf
// size). b <= 0 turns the byte trigger off.
func WithSnapshotBytes(b int) Option { return func(r *Runtime) { r.snaps.bytes = b } }

// WithSnapshotKeep sets how many snapshots per room survive a prune; the log is compacted below the
// oldest of them. Values below 1 are ignored. 1 leaves no fallback if the newest is unreadable.
func WithSnapshotKeep(k int) Option {
	return func(r *Runtime) {
		if k >= 1 {
			r.snaps.keep = k
		}
	}
}

// snapshotter is the Runtime's snapshot bookkeeping. Guarded by Runtime.mu.
type snapshotter struct {
	every, bytes, keep int
	rooms              map[string]*snapTrack
}

func newSnapshotter() snapshotter {
	return snapshotter{
		every: defaultSnapshotEvery,
		bytes: defaultSnapshotBytes,
		keep:  defaultSnapshotKeep,
		rooms: map[string]*snapTrack{},
	}
}

// snapTrack is what this node knows about one room's snapshots.
type snapTrack struct {
	seq      uint64 // room_seq of the newest snapshot known durable (0: none, or the empty room)
	bytes    int    // bytes of events committed since seq, roughly
	retryAt  uint64 // after a failed write, do not try again before this room_seq
	inflight bool   // a snapshot of this room is being written; never two at once
}

func (r *Runtime) snapTrackLocked(roomID string) *snapTrack {
	t := r.snaps.rooms[roomID]
	if t == nil {
		if len(r.snaps.rooms) > 2*len(r.rooms)+16 {
			for id, tr := range r.snaps.rooms { // drop tracks of rooms no longer materialized here
				if _, ok := r.rooms[id]; !ok && !tr.inflight {
					delete(r.snaps.rooms, id)
				}
			}
		}
		t = &snapTrack{}
		r.snaps.rooms[roomID] = t
	}
	return t
}

// writeEpochLocked is the fencing epoch this node writes the room's log at. It is 0, like Append
// today; when the runtime threads the lease token into Append it must return the same token here,
// so a deposed owner's snapshot, prune and compact are fenced exactly like its appends.
func (r *Runtime) writeEpochLocked(string) uint64 { return 0 }

// pendingSnapshot is a snapshot taken under the lock and written outside it.
type pendingSnapshot struct {
	roomID string
	snap   roomcore.Snapshot
	epoch  uint64
	bytes  int // the track's byte count it accounts for
}

// takeSnapshotLocked claims the room's snapshot slot and clones its state, if the room is
// materialized, ahead of its last snapshot, held, and not already being snapshotted. Caller holds
// r.mu. The clone is taken here, between commits, so it is exactly the fold of the durable log up
// to its room_seq: Apply and Append happen under one hold of r.mu, and a failed Append drops the
// room before the lock is released.
func (r *Runtime) takeSnapshotLocked(roomID string, force bool) (pendingSnapshot, bool) {
	room := r.rooms[roomID]
	if room == nil || !r.holdsLocked(roomID, r.now()) {
		return pendingSnapshot{}, false
	}
	t := r.snapTrackLocked(roomID)
	seq := room.Seq()
	if t.inflight || seq <= t.seq || (seq == 0) {
		return pendingSnapshot{}, false
	}
	if !force {
		due := (r.snaps.every > 0 && seq-t.seq >= uint64(r.snaps.every)) ||
			(r.snaps.bytes > 0 && t.bytes >= r.snaps.bytes)
		if !due || seq < t.retryAt {
			return pendingSnapshot{}, false
		}
	}
	t.inflight = true
	return pendingSnapshot{roomID: roomID, snap: room.Snapshot(), epoch: r.writeEpochLocked(roomID), bytes: t.bytes}, true
}

// afterCommit is Commit's hook: count the event, and write a snapshot if one is due. Runs outside
// the lock, after the fan-out, so the commit's ack is never delayed by it; it adds the snapshot's
// round trips to this one Commit call. Best effort: a failure is retried after more commits.
func (r *Runtime) afterCommit(ctx context.Context, roomID string, ev *aetherv1.Event) {
	r.mu.Lock()
	r.snapTrackLocked(roomID).bytes += proto.Size(ev)
	p, ok := r.takeSnapshotLocked(roomID, false)
	r.mu.Unlock()
	if ok {
		r.persistSnapshot(ctx, p)
	}
}

// snapshotBeforeRelease writes a final snapshot of roomID before its lease is handed back, so the
// next owner restores from it instead of replaying. Best effort; it never blocks the release.
func (r *Runtime) snapshotBeforeRelease(ctx context.Context, roomID string) {
	r.mu.Lock()
	p, ok := r.takeSnapshotLocked(roomID, true)
	r.mu.Unlock()
	if ok {
		r.persistSnapshot(ctx, p)
	}
}

// snapshotAllBeforeShutdown writes a final snapshot of every room this node holds, within half of
// ctx's remaining time (the rest is left for the lease releases, which matter more: a stranded
// lease freezes a room for a TTL, a missing snapshot only lengthens its replay). Serial: at ~10 ms a
// write, 500 rooms take ~5 s of a 25 s drain budget.
func (r *Runtime) snapshotAllBeforeShutdown(ctx context.Context) {
	if dl, ok := ctx.Deadline(); ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Until(dl)/2)
		defer cancel()
	}
	r.mu.Lock()
	var pending []pendingSnapshot
	for roomID := range r.rooms {
		if p, ok := r.takeSnapshotLocked(roomID, true); ok {
			pending = append(pending, p)
		}
	}
	r.mu.Unlock()
	for _, p := range pending {
		if ctx.Err() != nil {
			r.finishSnapshot(p, false) // out of budget: release the slot, write nothing
			continue
		}
		r.persistSnapshot(ctx, p)
	}
}

// persistSnapshot writes p, then prunes to the newest keep snapshots and, once keep of them exist,
// compacts the log below the oldest one. Only a durable snapshot is pruned and compacted around: if
// the write fails, nothing is deleted. Runs outside the lock.
func (r *Runtime) persistSnapshot(ctx context.Context, p pendingSnapshot) {
	err := r.log.WriteSnapshot(ctx, p.roomID, p.snap.RoomSeq, p.epoch, encodeSnapshot(p.snap))
	r.finishSnapshot(p, err == nil)
	if err != nil {
		return
	}
	kept, err := r.log.PruneSnapshots(ctx, p.roomID, r.snaps.keep, p.epoch) // newest-first
	if err != nil || len(kept) < r.snaps.keep {
		// A failed prune leaves the snapshot durable; the next pass prunes and compacts. Fewer
		// than keep snapshots: the room is young, and its log is the retention window.
		return
	}
	_ = r.log.Compact(ctx, p.roomID, kept[len(kept)-1], p.epoch)
}

// finishSnapshot releases p's slot and, if it was written, records it.
func (r *Runtime) finishSnapshot(p pendingSnapshot, written bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	t := r.snapTrackLocked(p.roomID)
	t.inflight = false
	if !written {
		t.retryAt = p.snap.RoomSeq + uint64(max(1, r.snaps.every/4))
		return
	}
	if p.snap.RoomSeq > t.seq {
		t.seq = p.snap.RoomSeq
	}
	t.bytes = max(0, t.bytes-p.bytes)
}

// restoreRoom rebuilds roomID from its newest readable snapshot at or above the log floor plus the
// log above it, falling back to older snapshots if the newest is corrupt, and to a full replay only
// while nothing has been compacted. Caller holds r.mu (ensureRoom).
func (r *Runtime) restoreRoom(ctx context.Context, roomID string) (*roomcore.Room, error) {
	for range 3 {
		room, snapSeq, err := r.restoreOnce(ctx, roomID)
		if errors.Is(err, logstore.ErrTooOld) {
			continue // the floor rose between our reads (a deposed owner still compacting): start over
		}
		if err != nil {
			return nil, err
		}
		t := r.snapTrackLocked(roomID)
		t.seq, t.bytes, t.retryAt = snapSeq, 0, 0
		return room, nil
	}
	return nil, fmt.Errorf("%w: room %q: the floor kept rising during the rebuild", ErrRoomUnrecoverable, roomID)
}

func (r *Runtime) restoreOnce(ctx context.Context, roomID string) (*roomcore.Room, uint64, error) {
	floor, err := r.log.Floor(ctx, roomID)
	if err != nil {
		return nil, 0, err
	}
	data, seq, ok, err := r.log.ReadSnapshot(ctx, roomID)
	for ; err == nil && ok && seq >= floor; data, seq, ok, err = r.log.ReadSnapshotBefore(ctx, roomID, seq) {
		snap, derr := decodeSnapshot(data, seq)
		if derr != nil {
			continue // unreadable: fall back to the next older snapshot
		}
		tail, err := r.log.Read(ctx, roomID, seq)
		if err != nil {
			return nil, 0, err
		}
		return roomcore.RestoreAndReplay(snap, tail), seq, nil
	}
	if err != nil {
		return nil, 0, err
	}
	if floor > 0 {
		return nil, 0, fmt.Errorf("%w: room %q, floor %d", ErrRoomUnrecoverable, roomID, floor)
	}
	events, err := r.log.Read(ctx, roomID, 0) // never compacted: the whole log is there
	if err != nil {
		return nil, 0, err
	}
	return roomcore.RestoreAndReplay(roomcore.Snapshot{}, events), 0, nil
}

// The snapshot blob: a 9-byte header — "AS", format version 1, 2 reserved bytes, the CRC-32C of the
// payload (big-endian) — then a protobuf aether.storage.v1.RoomSnapshot. The checksum turns a torn
// or bit-rotted blob into a detected one, so the restore falls back instead of serving it.
const (
	snapMagic0, snapMagic1 = 'A', 'S'
	snapVersion            = 1
	snapHeaderLen          = 9
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

func encodeSnapshot(s roomcore.Snapshot) []byte {
	payload, err := proto.MarshalOptions{Deterministic: true}.Marshal(&storagev1.RoomSnapshot{
		RoomSeq: s.RoomSeq,
		State:   s.State,
		Dedup:   s.Dedup,
	})
	if err != nil {
		// Marshal of a message built from our own types cannot fail; a nil blob would be refused
		// on restore (bad header) rather than served.
		return nil
	}
	out := make([]byte, snapHeaderLen, snapHeaderLen+len(payload))
	out[0], out[1], out[2] = snapMagic0, snapMagic1, snapVersion
	binary.BigEndian.PutUint32(out[5:9], crc32.Checksum(payload, castagnoli))
	return append(out, payload...)
}

func decodeSnapshot(blob []byte, seq uint64) (roomcore.Snapshot, error) {
	if len(blob) < snapHeaderLen || blob[0] != snapMagic0 || blob[1] != snapMagic1 {
		return roomcore.Snapshot{}, errors.New("snapshot: bad header")
	}
	if blob[2] != snapVersion {
		return roomcore.Snapshot{}, fmt.Errorf("snapshot: unknown format version %d", blob[2])
	}
	payload := blob[snapHeaderLen:]
	if crc32.Checksum(payload, castagnoli) != binary.BigEndian.Uint32(blob[5:9]) {
		return roomcore.Snapshot{}, errors.New("snapshot: checksum mismatch")
	}
	var m storagev1.RoomSnapshot
	if err := proto.Unmarshal(payload, &m); err != nil {
		return roomcore.Snapshot{}, fmt.Errorf("snapshot: %w", err)
	}
	if m.GetRoomSeq() != seq {
		return roomcore.Snapshot{}, fmt.Errorf("snapshot: stored at %d but taken at %d", seq, m.GetRoomSeq())
	}
	state := m.GetState()
	if state == nil {
		state = &aetherv1.RoomState{}
	}
	return roomcore.Snapshot{RoomSeq: m.GetRoomSeq(), State: state, Dedup: m.GetDedup()}, nil
}
