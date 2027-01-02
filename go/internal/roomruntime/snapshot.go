package roomruntime

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"sync"

	"google.golang.org/protobuf/proto"

	storagev1 "github.com/SamarthParnami/aether/go/gen/aether/storage/v1"
	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/roomcore"
)

// Snapshots keep a room's log short and make it quick to rebuild. The owner writes one every
// defaultSnapshotEvery events or defaultSnapshotBytes of events, whichever comes first. Once it is durable,
// the newest defaultSnapshotKeep are kept, and the log is compacted below the OLDEST of them, so each of them
// can still be restored from. The log of a busy room then holds its last 200 to 300 events. A client whose
// cursor is older than that gets a snapshot, as it does when a room started over (Reaches).
//
// It happens after the commit, outside the room's lock, and nobody waits for it. Nothing depends on it either:
// a snapshot that is not written, or only in part, leaves a longer log and no more. So nothing is written when
// a room is handed over: its next owner replays at most what this one would have.
//
// COST (docs/09-cost.md; DynamoDB on-demand, list price of about $0.71 per million write units). A class
// of 31 commits some 600 events an hour: 6 snapshots. With a state of 4 KB, writing one is 12 units, the prune
// as many, and the compaction 1. That is about $0.0001 per class and hour, $19 a month for 1,000 classes.
const (
	defaultSnapshotEvery = 100
	defaultSnapshotBytes = 1 << 20
	defaultSnapshotKeep  = 3
	// snapshotParallelism is how many rooms of a node may have one being written. With more due than that,
	// the others try again at their next commit, and their state is not copied for nothing.
	snapshotParallelism = 4
)

// ErrRoomUnrecoverable says that the room's log is compacted, and no snapshot that could take its place can be read.
// The room is not served from what is left, which would lose everything below the floor without a word. It
// needs an operator.
var ErrRoomUnrecoverable = errors.New("roomruntime: the room has neither its whole log nor a snapshot that can be read")

// WithSnapshotEvery sets after how many events the owner writes a snapshot of a room. 0 means never by their
// number (WithSnapshotBytes still counts).
func WithSnapshotEvery(events uint64) Option { return func(r *Runtime) { r.snaps.every = events } }

// WithSnapshotBytes sets after how many bytes of events the owner writes a snapshot of a room. 0 means never by
// their size.
func WithSnapshotBytes(n int) Option { return func(r *Runtime) { r.snaps.bytes = n } }

// WithSnapshotKeep sets how many snapshots a room keeps. Less than 1 is ignored. With 1 there is no older one
// to fall back on.
func WithSnapshotKeep(n int) Option {
	return func(r *Runtime) {
		if n >= 1 {
			r.snaps.keep = n
		}
	}
}

// snapshotter is the node's part of it. What belongs to one room is in its leaseRecord, for one term.
type snapshotter struct {
	every uint64
	bytes int
	keep  int

	slots chan struct{} // snapshotParallelism of them
	// run starts the writing. A seeded simulator has it run at once (export_test.go).
	run    func(write func())
	out    sync.WaitGroup  // those taken and not done with. Added to under Runtime.mu, before closed is set
	ctx    context.Context // ends with Shutdown
	cancel context.CancelFunc

	totals SnapshotCounters // guarded by Runtime.mu
}

// SnapshotCounters count since New, for the node's metrics.
type SnapshotCounters struct {
	Written uint64
	// Failed: the store did not take it, or not answer. It is tried again after more events.
	Failed uint64
	// Withheld: it was due, and the room has something in it that this version does not know (roomcore
	// Room.Partial). Its log grows until a newer version owns it.
	Withheld uint64
	// Untidied: one that was written, but the log could not be shortened after it, or the older ones not deleted.
	// The next one does that too. If this goes up with every one written, the node may not delete in the store.
	Untidied uint64
}

func (r *Runtime) initSnapshots() {
	s := &r.snaps
	s.every, s.bytes, s.keep = defaultSnapshotEvery, defaultSnapshotBytes, defaultSnapshotKeep
	s.slots = make(chan struct{}, snapshotParallelism)
	s.ctx, s.cancel = context.WithCancel(context.Background())
	s.run = func(write func()) { go write() }
}

// stopSnapshots gives up on those being written, and waits for that until ctx ends. Nobody takes a new one
// once closed is set. The next owner writes them: it finds as many events after the last one as there were here.
func (r *Runtime) stopSnapshots(ctx context.Context) {
	r.snaps.cancel()
	done := make(chan struct{})
	go func() { r.snaps.out.Wait(); close(done) }()
	select {
	case <-done:
	case <-ctx.Done():
	}
}

// SnapshotCounters returns what was written since New.
func (r *Runtime) SnapshotCounters() SnapshotCounters {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.snaps.totals
}

// snapRecord is what this node knows about the snapshots of a room it owns.
type snapRecord struct {
	seq     uint64 // of the newest one known to be durable; 0 for none
	bytes   int    // of the events after seq
	retryAt uint64 // not before the room has got this far: one failed
	writing bool   // one is being written. Never two at once
}

// count adds an event that came after the newest snapshot.
func (s *snapRecord) count(ev *aetherv1.Event) { s.bytes += proto.Size(ev) }

// snapshot is one on its way to the store.
type snapshot struct {
	roomID string
	token  uint64 // of the term it was taken in
	state  roomcore.Snapshot
	bytes  int // what the record counted when it was taken
}

// snapshotIfDue counts the event that was just appended to the room, and takes a snapshot if it is time.
// Between an Append that succeeded and the release of the room's lock the copy of the room is exactly what its
// log holds; the caller must be there, and not hold r.mu. What it returns, if anything, must be passed to
// writeSnapshot, once the room's lock is free.
func (r *Runtime) snapshotIfDue(roomID string, token uint64, room *roomcore.Room, ev *aetherv1.Event) *snapshot {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.servesLocked(roomID, token) {
		return nil
	}
	rec, seq := &r.owned[roomID].snap, ev.GetRoomSeq()
	rec.count(ev)
	s := &r.snaps
	due := s.every > 0 && seq-rec.seq >= s.every || s.bytes > 0 && rec.bytes >= s.bytes
	if !due || rec.writing || seq < rec.retryAt {
		return nil
	}
	if room.Partial() {
		s.totals.Withheld++
		rec.retryAt = seq + defaultSnapshotEvery
		r.logger.Warn("no snapshot of the room: this version does not know everything in it", "room", roomID, "room_seq", seq)
		return nil
	}
	select {
	case s.slots <- struct{}{}:
	default:
		return nil
	}
	rec.writing = true
	s.out.Add(1)
	return &snapshot{roomID: roomID, token: token, state: room.Snapshot(), bytes: rec.bytes}
}

// writeSnapshot writes it in the background.
func (r *Runtime) writeSnapshot(snap *snapshot) {
	if snap == nil {
		return
	}
	r.snaps.run(func() {
		defer r.snaps.out.Done()
		defer func() { <-r.snaps.slots }()
		tidy, err := r.storeSnapshot(r.snaps.ctx, snap)
		if err != nil && r.snaps.ctx.Err() != nil {
			return // Shutdown
		}
		r.mu.Lock()
		defer r.mu.Unlock()
		seq := snap.state.RoomSeq
		if err != nil {
			r.snaps.totals.Failed++
			r.logger.Warn("a snapshot of the room was not written", "room", snap.roomID, "room_seq", seq, "err", err)
		} else {
			r.snaps.totals.Written++
			if !tidy {
				r.snaps.totals.Untidied++
			}
		}
		rec := r.owned[snap.roomID]
		if rec == nil || rec.token != snap.token {
			return // another term, with a record of its own
		}
		rec.snap.writing = false
		switch {
		case err != nil:
			rec.snap.retryAt = seq + max(r.snaps.every/4, 1)
		case seq > rec.snap.seq: // not if the room was rebuilt meanwhile, from this very one
			rec.snap.seq, rec.snap.bytes = seq, max(rec.snap.bytes-snap.bytes, 0)
		}
	})
}

// storeSnapshot makes the snapshot durable, and only then drops what it stands for. Each step is fenced with
// the token of the term, like an Append, so that a deposed owner drops nothing. An error is about the snapshot:
// if only the tidying up after it fails, it says so, and the next one does that too.
func (r *Runtime) storeSnapshot(ctx context.Context, snap *snapshot) (tidy bool, err error) {
	blob, err := encodeSnapshot(snap.state)
	if err != nil {
		return false, err
	}
	if err := r.log.WriteSnapshot(ctx, snap.roomID, snap.state.RoomSeq, snap.token, blob); err != nil {
		return false, err
	}
	kept, err := r.log.PruneSnapshots(ctx, snap.roomID, r.snaps.keep, snap.token)
	if err == nil && len(kept) == r.snaps.keep { // newest first. With fewer, the room is young and keeps its log
		err = r.log.Compact(ctx, snap.roomID, kept[len(kept)-1], snap.token)
	}
	if err != nil && ctx.Err() == nil {
		r.logger.Warn("the room's log was not shortened", "room", snap.roomID, "room_seq", snap.state.RoomSeq, "err", err)
	}
	return err == nil, nil
}

// restore rebuilds a room from its newest snapshot and the log after it. A snapshot that is broken is
// passed over for the one before it, and in the end for the whole log, if that is still there. It returns
// what it restored from, with the bytes of the events after it.
//
// The caller has fenced the log: nobody else compacts it in the meantime.
func (r *Runtime) restore(ctx context.Context, roomID string) (*roomCopy, snapRecord, error) {
	var broken error
	for before := uint64(math.MaxUint64); ; {
		blob, seq, ok, err := r.log.ReadSnapshotBefore(ctx, roomID, before)
		if err != nil && !errors.Is(err, logstore.ErrBrokenSnapshot) {
			return nil, snapRecord{}, err
		}
		var from roomcore.Snapshot
		if ok {
			from, err = decodeSnapshot(blob, seq)
		}
		if err != nil {
			r.logger.Error("a snapshot of the room is broken", "room", roomID, "room_seq", seq, "err", err)
			broken, before = err, seq
			continue
		}
		events, err := r.log.Read(ctx, roomID, from.RoomSeq)
		if errors.Is(err, logstore.ErrTooOld) && broken != nil {
			return nil, snapRecord{}, fmt.Errorf("%w: room %q from %d: %w: %w", ErrRoomUnrecoverable, roomID, from.RoomSeq, err, broken)
		}
		if err != nil {
			return nil, snapRecord{}, err
		}
		rec := snapRecord{seq: from.RoomSeq}
		for _, ev := range events {
			rec.count(ev)
		}
		var last *aetherv1.Event
		if len(events) > 0 {
			last = events[len(events)-1]
		}
		return copyOf(roomcore.RestoreAndReplay(from, events), last), rec, nil
	}
}

// A stored snapshot is a header of 9 bytes and an aether.storage.v1.RoomSnapshot. The header is "AS", the
// version of the format, two bytes of 0, and the CRC-32C of the rest, big-endian: what was torn or has rotted
// in the store is then noticed, and not served.
const (
	snapshotMagic   = "AS\x01\x00\x00"
	snapshotHeader  = len(snapshotMagic) + crc32.Size
	snapshotVersion = 2 // its place in the magic
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

func encodeSnapshot(s roomcore.Snapshot) ([]byte, error) {
	out := append([]byte(snapshotMagic), 0, 0, 0, 0)
	out, err := proto.MarshalOptions{Deterministic: true}.MarshalAppend(out, &storagev1.RoomSnapshot{
		RoomSeq: s.RoomSeq, State: s.State, Dedup: s.Dedup, Calls: s.Calls,
	})
	if err != nil {
		return nil, fmt.Errorf("encode a snapshot: %w", err)
	}
	binary.BigEndian.PutUint32(out[len(snapshotMagic):], crc32.Checksum(out[snapshotHeader:], castagnoli))
	return out, nil
}

func decodeSnapshot(blob []byte, seq uint64) (roomcore.Snapshot, error) {
	none := roomcore.Snapshot{}
	if len(blob) < snapshotHeader || string(blob[:snapshotVersion]) != snapshotMagic[:snapshotVersion] {
		return none, errors.New("it has no header of a snapshot")
	}
	if string(blob[:len(snapshotMagic)]) != snapshotMagic {
		return none, fmt.Errorf("its format, version %d, is not one this version of the code knows", blob[snapshotVersion])
	}
	payload := blob[snapshotHeader:]
	if crc32.Checksum(payload, castagnoli) != binary.BigEndian.Uint32(blob[len(snapshotMagic):]) {
		return none, errors.New("its checksum is wrong")
	}
	var m storagev1.RoomSnapshot
	if err := proto.Unmarshal(payload, &m); err != nil {
		return none, err
	}
	if m.GetRoomSeq() != seq {
		return none, fmt.Errorf("it is of room_seq %d, and stored under %d", m.GetRoomSeq(), seq)
	}
	return roomcore.Snapshot{
		RoomSeq: seq, State: m.GetState(), Dedup: m.GetDedup(), Calls: m.GetCalls(),
		Partial: len(m.ProtoReflect().GetUnknown()) > 0,
	}, nil
}
