package main

import (
	"cmp"
	"context"
	"encoding/base32"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"

	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/logstore"
)

// fileLog is a logstore.LogStore that survives kill -9. Every accepted write goes to the room's
// journal and is fsynced before the call returns; reads come from a logstore.Memory, which open
// rebuilds from the journals.
type fileLog struct {
	*logstore.Memory
	dir  string
	lock *os.File // held for life; the system lets go of it when the process dies

	mu    sync.Mutex
	rooms map[string]*journal
	top   uint64 // highest epoch in any room
}

// journal is one room's file, and what a write is checked against before it is stored.
type journal struct {
	f     *os.File
	head  uint64
	epoch uint64
	err   error // set by a failed write: what the file holds is then unknown, so nothing may follow
}

type recordKind byte

const (
	recordFence recordKind = iota + 1
	recordEvent
	recordSnapshot
	recordPrune   // seq holds keep
	recordCompact // seq holds the floor
)

// record is one accepted write. On disk: crc32 of the body (4 bytes), length of the body (4), crc32
// of those eight (4), then the body: kind (1), epoch (8), seq (8), data. Little endian. The header
// has its own checksum, or a damaged length would look like a write that was cut short.
type record struct {
	kind  recordKind
	epoch uint64
	seq   uint64
	data  []byte
}

const (
	headerSize = 12
	fixedSize  = 17
)

func (r record) encode() []byte {
	b := make([]byte, headerSize)
	b = append(b, byte(r.kind))
	b = binary.LittleEndian.AppendUint64(b, r.epoch)
	b = binary.LittleEndian.AppendUint64(b, r.seq)
	b = append(b, r.data...)
	binary.LittleEndian.PutUint32(b[4:], uint32(len(b)-headerSize)) //nolint:gosec // a client frame is far below 4 GiB
	binary.LittleEndian.PutUint32(b, crc32.ChecksumIEEE(b[headerSize:]))
	binary.LittleEndian.PutUint32(b[8:], crc32.ChecksumIEEE(b[:8]))
	return b
}

// errTorn is a record whose write was cut short: the file ends inside it.
var errTorn = errors.New("torn record")

// decode reads the record at the start of b and says how long it is.
func decode(b []byte) (r record, size int, err error) {
	if len(b) < headerSize {
		return record{}, 0, errTorn
	}
	n := uint64(binary.LittleEndian.Uint32(b[4:]))
	if crc32.ChecksumIEEE(b[:8]) != binary.LittleEndian.Uint32(b[8:]) || n < fixedSize {
		return record{}, 0, errors.New("damaged header")
	}
	if n > uint64(len(b)-headerSize) {
		return record{}, 0, errTorn
	}
	size = headerSize + int(n) //nolint:gosec // bounded by len(b) above
	if crc32.ChecksumIEEE(b[headerSize:size]) != binary.LittleEndian.Uint32(b) {
		return record{}, 0, errors.New("damaged record")
	}
	body := b[headerSize:size]
	return record{
		kind:  recordKind(body[0]),
		epoch: binary.LittleEndian.Uint64(body[1:]),
		seq:   binary.LittleEndian.Uint64(body[9:]),
		data:  body[fixedSize:],
	}, size, nil
}

// fileNames turns room ids into file names: one case only, because some file systems ignore case, and
// short enough for the longest id (128 bytes).
var fileNames = base32.StdEncoding.WithPadding(base32.NoPadding)

// openFileLog takes dir for this process alone and reads every journal in it.
func openFileLog(dir string) (*fileLog, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	lock, err := os.OpenFile(filepath.Join(dir, "lock"), os.O_CREATE|os.O_RDWR, 0o600) //nolint:gosec // our own directory
	if err != nil {
		return nil, err
	}
	l := &fileLog{Memory: logstore.NewMemory(), dir: dir, lock: lock, rooms: map[string]*journal{}}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil { //nolint:gosec // a file descriptor fits an int
		return nil, errors.Join(fmt.Errorf("%s is in use by another server: %w", dir, err), l.Close())
	}
	files, err := os.ReadDir(dir)
	if err != nil {
		return nil, errors.Join(err, l.Close())
	}
	for _, f := range files {
		name, ok := strings.CutSuffix(f.Name(), ".log")
		if !ok {
			continue
		}
		if err := l.load(name); err != nil {
			return nil, errors.Join(fmt.Errorf("%s: %w", filepath.Join(dir, f.Name()), err), l.Close())
		}
	}
	return l, nil
}

func (l *fileLog) load(name string) error {
	room, err := fileNames.DecodeString(name)
	if err != nil {
		return err
	}
	if fileNames.EncodeToString(room) != name { // else the room would open under another name, empty
		return errors.New("not the name of a room")
	}
	j, err := l.journal(string(room))
	if err != nil {
		return err
	}
	b, err := io.ReadAll(j.f)
	if err != nil {
		return err
	}
	good := 0
	for good < len(b) {
		r, size, err := decode(b[good:])
		if errors.Is(err, errTorn) {
			// A kill in mid-write leaves this. It was never acknowledged, so dropping it loses nothing.
			return j.f.Truncate(int64(good))
		}
		if err != nil {
			return fmt.Errorf("record at byte %d: %w", good, err)
		}
		if _, err := l.apply(context.Background(), string(room), j, r); err != nil {
			return fmt.Errorf("record at byte %d: %w", good, err)
		}
		good += size
	}
	return nil
}

func (l *fileLog) journal(room string) (*journal, error) {
	if j := l.rooms[room]; j != nil {
		return j, nil
	}
	name := filepath.Join(l.dir, fileNames.EncodeToString([]byte(room))+".log")
	f, err := os.OpenFile(name, os.O_CREATE|os.O_APPEND|os.O_RDWR, 0o600) //nolint:gosec // dir is ours, the name is encoded
	if err != nil {
		return nil, err
	}
	j := &journal{f: f}
	l.rooms[room] = j
	return j, nil
}

// apply takes a record that is safely stored into memory. For a prune it returns the kept seqs.
func (l *fileLog) apply(ctx context.Context, room string, j *journal, r record) ([]uint64, error) {
	var (
		kept []uint64
		err  error
	)
	switch r.kind {
	case recordFence:
		err = l.Memory.Fence(ctx, room, r.epoch)
	case recordEvent:
		e := &aetherv1.Event{}
		if err = proto.Unmarshal(r.data, e); err == nil {
			err = l.Memory.Append(ctx, room, r.seq, r.epoch, e)
		}
	case recordSnapshot:
		err = l.Memory.WriteSnapshot(ctx, room, r.seq, r.epoch, r.data)
	case recordPrune:
		if r.seq < 1 || r.seq > math.MaxInt32 {
			return nil, fmt.Errorf("prune record keeps %d snapshots", r.seq)
		}
		kept, err = l.Memory.PruneSnapshots(ctx, room, int(r.seq), r.epoch)
	case recordCompact:
		err = l.Memory.Compact(ctx, room, r.seq, r.epoch)
	default:
		err = fmt.Errorf("unknown record kind %d", r.kind)
	}
	if err != nil {
		return nil, err
	}
	if r.kind == recordEvent {
		j.head = r.seq
	}
	j.epoch = r.epoch
	l.top = max(l.top, r.epoch)
	return kept, nil
}

// covered reports whether the room's newest snapshot covers floor, as Compact requires. Reads go
// straight to the embedded Memory: fileLog journals writes only.
func (l *fileLog) covered(room string, j *journal, floor uint64) bool {
	_, newest, ok, err := l.ReadSnapshot(context.Background(), room)
	return err == nil && ok && floor <= newest && floor <= j.head
}

// write checks a record, stores it, and only then lets anyone see it. Every refusal the store can
// give is checked here, before the journal: a record that apply then refused would stop the next
// start. For a prune it returns the kept seqs.
func (l *fileLog) write(ctx context.Context, room string, r record) ([]uint64, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	j, err := l.journal(room)
	if err != nil {
		return nil, err
	}
	switch {
	case j.err != nil:
		return nil, j.err
	case r.epoch < j.epoch:
		return nil, logstore.ErrFenced
	case r.kind == recordEvent && r.seq != j.head+1:
		return nil, logstore.ErrConflict
	case r.kind == recordSnapshot && r.seq > j.head:
		return nil, logstore.ErrInvalidArgument // a snapshot of events that do not exist yet
	case r.kind == recordCompact && !l.covered(room, j, r.seq):
		return nil, logstore.ErrNotCovered
	}
	if _, err := j.f.Write(r.encode()); err != nil {
		j.err = fmt.Errorf("journal of room %q is broken: %w", room, err)
		return nil, j.err
	}
	if err := j.f.Sync(); err != nil {
		j.err = fmt.Errorf("journal of room %q is broken: %w", room, err)
		return nil, j.err
	}
	// Stored, so it counts, even if the caller gave up while it was being written.
	return l.apply(context.WithoutCancel(ctx), room, j, r)
}

// Fence implements logstore.LogStore.
func (l *fileLog) Fence(ctx context.Context, room string, epoch uint64) error {
	_, err := l.write(ctx, room, record{kind: recordFence, epoch: epoch})
	return err
}

// Append implements logstore.LogStore.
func (l *fileLog) Append(ctx context.Context, room string, seq, epoch uint64, e *aetherv1.Event) error {
	if e.GetRoomSeq() != seq { // before the fence: a caller bug, not lost ownership
		return cmp.Or(ctx.Err(), logstore.ErrInvalidEvent)
	}
	if n := proto.Size(e); n > logstore.MaxEventBytes { // before the fence too, like Memory
		return cmp.Or(ctx.Err(), fmt.Errorf("event is %d bytes, over MaxEventBytes (%d): %w",
			n, logstore.MaxEventBytes, logstore.ErrTooLarge))
	}
	data, err := proto.Marshal(e)
	if err != nil {
		return err
	}
	_, err = l.write(ctx, room, record{kind: recordEvent, epoch: epoch, seq: seq, data: data})
	return err
}

// WriteSnapshot implements logstore.LogStore. A blob of any size is one record.
func (l *fileLog) WriteSnapshot(ctx context.Context, room string, seq, epoch uint64, data []byte) error {
	_, err := l.write(ctx, room, record{kind: recordSnapshot, epoch: epoch, seq: seq, data: data})
	return err
}

// PruneSnapshots implements logstore.LogStore.
func (l *fileLog) PruneSnapshots(ctx context.Context, room string, keep int, epoch uint64) ([]uint64, error) {
	if keep < 1 { // before the fence: an argument invalid on its own
		return nil, cmp.Or(ctx.Err(), logstore.ErrInvalidArgument)
	}
	return l.write(ctx, room, record{kind: recordPrune, epoch: epoch, seq: uint64(keep)})
}

// Compact implements logstore.LogStore.
func (l *fileLog) Compact(ctx context.Context, room string, floor, epoch uint64) error {
	_, err := l.write(ctx, room, record{kind: recordCompact, epoch: epoch, seq: floor})
	return err
}

// events returns every event that the room was ever given, as it was stored. The journal is never shortened, so
// the ones that the room itself has dropped since (Compact) are in there too.
func (l *fileLog) events(room string) ([][]byte, error) {
	l.mu.Lock() // no write is half done
	defer l.mu.Unlock()
	j := l.rooms[room]
	if j == nil {
		return nil, nil
	}
	b, err := os.ReadFile(j.f.Name())
	if err != nil {
		return nil, err
	}
	var events [][]byte
	for len(b) > 0 {
		r, size, err := decode(b)
		if err != nil {
			return nil, err
		}
		if r.kind == recordEvent {
			events = append(events, r.data)
		}
		b = b[size:]
	}
	return events, nil
}

// TopEpoch is the highest epoch any room was written under.
func (l *fileLog) TopEpoch() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.top
}

// Close closes the journals and lets go of the directory.
func (l *fileLog) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	var err error
	for _, j := range l.rooms {
		err = errors.Join(err, j.f.Close())
	}
	return errors.Join(err, l.lock.Close())
}
