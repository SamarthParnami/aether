package chaostest

import (
	"context"
	"errors"
	"sync"
	"time"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/logstore"
)

// AppendRecord is one append that LANDED in the shared log: which node wrote which room_seq, the
// fencing epoch it wrote at, and the lease that node had been granted when it did.
type AppendRecord struct {
	Room string
	Seq  uint64
	Node string
	// Epoch is the fencing epoch the writer passed with this Append: what the log saw and stored.
	// 0 is an unfenced write (a runtime that does not fence writes everything at 0).
	Epoch uint64
	// GrantToken is the fencing token of the writer's latest grant on the room when the append
	// landed (0 = never granted), read atomically with the landing.
	GrantToken uint64
	// Token is the writer's TERM for the at-most-one-owner check: the Epoch it passed, when it passed
	// one. An unfenced write carries no term, so for it the only evidence is the writer's latest grant
	// — which cannot see a stale write by a node that has since re-claimed the room under a newer
	// token (that is exactly what an epoch on the write closes).
	Token    uint64
	Unfenced bool      // Epoch == 0
	Expiry   time.Time // the writer's latest grant's expiry, on the writer's clock
	NodeNow  time.Time // the writer's clock at the append
	TrueNow  time.Time
	// Superseded marks a zombie write: the writer's term was already over when it landed. For a
	// fenced write, a higher epoch had already been written or fenced into the room's log (the log
	// must refuse such a write with ErrFenced, so this is a fencing bug). For an unfenced write, a
	// higher token had already been granted on the room (a deposed owner's write the log let through
	// because nothing fenced it). Atomic with the landing: no grant, fence or append interleaves.
	Superseded bool
}

// LogStats counts what the log wrappers injected and observed.
type LogStats struct {
	Appends, Conflicts, Throttled, Refused, Ambiguous, AmbiguousLost, ReadErrs, Cut int
	KilledMidWrite, KilledLanded, KilledInRebuild, Fences, Fenced, Unfenced, Zombie int
}

// AppendBook is the shared record of every landed append, across every node of a cluster.
type AppendBook struct {
	// land serialises every landing (an append or a fence reaching the inner store) with its record,
	// so the record's view of "what had already landed" is the store's own order.
	land sync.Mutex

	mu       sync.Mutex
	recs     []AppendRecord
	stats    LogStats
	maxEpoch map[string]uint64 // room -> highest epoch written or fenced so far
}

// NewAppendBook returns an empty book.
func NewAppendBook() *AppendBook { return &AppendBook{maxEpoch: map[string]uint64{}} }

// Records returns every landed append, in landing order.
func (b *AppendBook) Records() []AppendRecord {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]AppendRecord(nil), b.recs...)
}

// Stats returns the counters.
func (b *AppendBook) Stats() LogStats {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.stats
}

func (b *AppendBook) count(fn func(*LogStats)) { b.mu.Lock(); fn(&b.stats); b.mu.Unlock() }

// add records r, deciding its term and whether it was a zombie. Call it with b.land held, inside the
// same critical section as the landing (and, for an unfenced write, with maxTok read there too).
func (b *AppendBook) add(r AppendRecord, maxGranted uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if r.Epoch > 0 {
		r.Token = r.Epoch
		r.Superseded = r.Epoch < b.maxEpoch[r.Room]
		b.maxEpoch[r.Room] = max(b.maxEpoch[r.Room], r.Epoch)
	} else {
		r.Token = r.GrantToken
		r.Unfenced = true
		r.Superseded = r.GrantToken < maxGranted
		b.stats.Unfenced++
	}
	if r.Superseded {
		b.stats.Zombie++
	}
	b.recs = append(b.recs, r)
	b.stats.Appends++
}

func (b *AppendBook) fenced(room string, epoch uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.maxEpoch[room] = max(b.maxEpoch[room], epoch)
	b.stats.Fences++
}

// LogOp names the operation a Log hook is called for.
type LogOp struct {
	Kind    string // "append" | "fence" | "read" | "head" | "floor" | "write-snapshot" | "read-snapshot" | "prune-snapshots" | "compact"
	Room    string
	Seq     uint64 // append: expected seq; read: fromSeq
	Rebuild bool   // read from 0: a node materialising a room from the log
}

// Log is one node INCARNATION's view of the shared durable log. Kill it with the process; a restart
// gets a fresh Log over the same inner store. Faults are fast (see the package doc); SetHook lets a
// single-threaded harness park a call instead.
type Log struct {
	inner  logstore.LogStore
	node   string
	co     *CheckedCoord
	clocks *Clocks
	book   *AppendBook
	rng    *Rand
	prof   *Profile

	mu          sync.Mutex
	dead        bool
	cut         bool    // partitioned from the store
	killAppend  func()  // armed: kill this node at its next Append
	landProb    float64 // ...landing the write first with this probability
	killRebuild func()  // armed: kill this node at its next rebuild read
	hook        func(LogOp) error
}

// NewLog returns node's view of inner. co and clocks stamp each append with the writer's lease.
func NewLog(
	inner logstore.LogStore, node string, co *CheckedCoord, clocks *Clocks, book *AppendBook, rng *Rand, prof *Profile,
) *Log {
	return &Log{inner: inner, node: node, co: co, clocks: clocks, book: book, rng: rng, prof: prof}
}

// Kill makes every later call fail with ErrNodeDead.
func (l *Log) Kill() { l.mu.Lock(); l.dead = true; l.mu.Unlock() }

// SetCut partitions this node from the store (every call fails fast with ErrUnreachable) or heals it.
func (l *Log) SetCut(cut bool) { l.mu.Lock(); l.cut = cut; l.mu.Unlock() }

// Dead reports whether the node is dead.
func (l *Log) Dead() bool { l.mu.Lock(); defer l.mu.Unlock(); return l.dead }

// ArmKillAtAppend kills this node at its next Append — "killed in the middle of a write". With
// probability landProb the write reaches the store first (the process died after the store
// committed but before it saw the reply); otherwise it never lands. kill runs synchronously and must
// not block (it is called under the runtime mutex).
func (l *Log) ArmKillAtAppend(landProb float64, kill func()) {
	l.mu.Lock()
	l.killAppend, l.landProb = kill, landProb
	l.mu.Unlock()
}

// ArmKillAtRebuild kills this node at its next rebuild read (Read from 0) — "killed while
// recovering" the room it just took over.
func (l *Log) ArmKillAtRebuild(kill func()) { l.mu.Lock(); l.killRebuild = kill; l.mu.Unlock() }

// Disarm clears any armed kill.
func (l *Log) Disarm() { l.mu.Lock(); l.killAppend, l.killRebuild = nil, nil; l.mu.Unlock() }

// DisarmRebuild cancels a pending ArmKillAtRebuild only, leaving a kill-at-append armed.
func (l *Log) DisarmRebuild() { l.mu.Lock(); l.killRebuild = nil; l.mu.Unlock() }

// SetHook installs a function called before every operation; a non-nil error is returned instead of
// performing it. The sim harness uses it to park a call mid-write. It must not block under synctest.
func (l *Log) SetHook(h func(LogOp) error) { l.mu.Lock(); l.hook = h; l.mu.Unlock() }

func (l *Log) before(op LogOp) (kill func(), land bool, err error) {
	l.mu.Lock()
	dead, cut, hook := l.dead, l.cut, l.hook
	if !dead && !cut {
		switch {
		case op.Kind == "append" && l.killAppend != nil:
			kill, l.killAppend = l.killAppend, nil
			land = l.rng.Chance(l.landProb)
			l.dead = true
		case op.Rebuild && l.killRebuild != nil:
			kill, l.killRebuild = l.killRebuild, nil
			l.dead = true
		}
	}
	l.mu.Unlock()
	if dead {
		return nil, false, ErrNodeDead
	}
	if cut {
		l.book.count(func(s *LogStats) { s.Cut++ })
		return nil, false, ErrUnreachable
	}
	if kill != nil {
		return kill, land, nil
	}
	if hook != nil {
		if err := hook(op); err != nil {
			return nil, false, err
		}
	}
	return nil, false, nil
}

// landed runs land — one call to the inner store — atomically with the coordinator and every other
// landing, and records the append if it landed. Nothing here blocks: the inner store is in-process.
func (l *Log) landAppend(ctx context.Context, roomID string, seq, epoch uint64, event *aetherv1.Event) error {
	var err error
	do := func(latest Grant, granted bool, maxTok uint64) {
		l.book.land.Lock()
		defer l.book.land.Unlock()
		if err = l.inner.Append(ctx, roomID, seq, epoch, event); err != nil {
			return
		}
		r := AppendRecord{Room: roomID, Seq: seq, Node: l.node, Epoch: epoch}
		if l.clocks != nil {
			r.NodeNow, r.TrueNow = l.clocks.Now(l.node), l.clocks.True()
		}
		if granted {
			r.GrantToken, r.Expiry = latest.Token, latest.Expiry
		}
		l.book.add(r, maxTok)
	}
	if l.co == nil {
		do(Grant{}, false, 0)
	} else {
		l.co.Atomically(roomID, l.node, do)
	}
	return err
}

// Append implements logstore.LogStore.
func (l *Log) Append(ctx context.Context, roomID string, expectedSeq, epoch uint64, event *aetherv1.Event) error {
	kill, land, err := l.before(LogOp{Kind: "append", Room: roomID, Seq: expectedSeq})
	if err != nil {
		return err
	}
	if kill != nil {
		l.book.count(func(s *LogStats) { s.KilledMidWrite++ })
		if land && l.landAppend(ctx, roomID, expectedSeq, epoch, event) == nil {
			l.book.count(func(s *LogStats) { s.KilledLanded++ })
		}
		kill()
		return ErrNodeDead
	}
	f := l.prof.Log()
	switch {
	case f.RefuseWrites:
		l.book.count(func(s *LogStats) { s.Refused++ })
		return ErrRefused
	case l.rng.Chance(f.ThrottleProb):
		l.book.count(func(s *LogStats) { s.Throttled++ })
		return ErrThrottled
	case l.rng.Chance(f.AmbiguousLostProb):
		l.book.count(func(s *LogStats) { s.AmbiguousLost++ })
		return ErrAmbiguous // it did NOT land; the writer cannot tell this from the landed kind
	}
	if err := l.landAppend(ctx, roomID, expectedSeq, epoch, event); err != nil {
		switch {
		case errors.Is(err, logstore.ErrConflict):
			l.book.count(func(s *LogStats) { s.Conflicts++ })
		case errors.Is(err, logstore.ErrFenced):
			l.book.count(func(s *LogStats) { s.Fenced++ })
		}
		return err
	}
	if l.rng.Chance(f.AmbiguousProb) {
		l.book.count(func(s *LogStats) { s.Ambiguous++ })
		return ErrAmbiguous // it landed; the writer is told it might not have
	}
	return nil
}

// Read implements logstore.LogStore.
func (l *Log) Read(ctx context.Context, roomID string, fromSeq uint64) ([]*aetherv1.Event, error) {
	kill, _, err := l.before(LogOp{Kind: "read", Room: roomID, Seq: fromSeq, Rebuild: fromSeq == 0})
	if err != nil {
		return nil, err
	}
	if kill != nil {
		l.book.count(func(s *LogStats) { s.KilledInRebuild++ })
		kill()
		return nil, ErrNodeDead
	}
	if l.rng.Chance(l.prof.Log().ReadErrProb) {
		l.book.count(func(s *LogStats) { s.ReadErrs++ })
		return nil, ErrThrottled
	}
	return l.inner.Read(ctx, roomID, fromSeq)
}

// Head implements logstore.LogStore.
func (l *Log) Head(ctx context.Context, roomID string) (uint64, error) {
	if _, _, err := l.before(LogOp{Kind: "head", Room: roomID}); err != nil {
		return 0, err
	}
	return l.inner.Head(ctx, roomID)
}

// WriteSnapshot implements logstore.LogStore.
func (l *Log) WriteSnapshot(ctx context.Context, roomID string, seq, epoch uint64, data []byte) error {
	if _, _, err := l.before(LogOp{Kind: "write-snapshot", Room: roomID, Seq: seq}); err != nil {
		return err
	}
	if l.prof.Log().RefuseWrites {
		return ErrRefused
	}
	return l.inner.WriteSnapshot(ctx, roomID, seq, epoch, data)
}

// ReadSnapshotBefore implements logstore.LogStore. It fails like a read: a rebuild begins with it.
func (l *Log) ReadSnapshotBefore(ctx context.Context, roomID string, beforeSeq uint64) ([]byte, uint64, bool, error) {
	if _, _, err := l.before(LogOp{Kind: "read-snapshot", Room: roomID}); err != nil {
		return nil, 0, false, err
	}
	if l.rng.Chance(l.prof.Log().ReadErrProb) {
		l.book.count(func(s *LogStats) { s.ReadErrs++ })
		return nil, 0, false, ErrThrottled
	}
	return l.inner.ReadSnapshotBefore(ctx, roomID, beforeSeq)
}

// PruneSnapshots implements logstore.LogStore.
func (l *Log) PruneSnapshots(ctx context.Context, roomID string, keep int, epoch uint64) ([]uint64, error) {
	if _, _, err := l.before(LogOp{Kind: "prune-snapshots", Room: roomID}); err != nil {
		return nil, err
	}
	if l.prof.Log().RefuseWrites {
		return nil, ErrRefused
	}
	return l.inner.PruneSnapshots(ctx, roomID, keep, epoch)
}

// Floor implements logstore.LogStore.
func (l *Log) Floor(ctx context.Context, roomID string) (uint64, error) {
	if _, _, err := l.before(LogOp{Kind: "floor", Room: roomID}); err != nil {
		return 0, err
	}
	return l.inner.Floor(ctx, roomID)
}

// Compact implements logstore.LogStore, but drops nothing: the oracle judges a run by the room's whole
// log. So no client of these harnesses is ever told that its cursor is too old; the tests of compaction
// are roomruntime's and the log adapters'.
func (l *Log) Compact(_ context.Context, roomID string, floor, _ uint64) error {
	if _, _, err := l.before(LogOp{Kind: "compact", Room: roomID, Seq: floor}); err != nil {
		return err
	}
	if l.prof.Log().RefuseWrites {
		return ErrRefused
	}
	return nil
}

// Fence implements logstore.LogStore. It is a write, so it fails like one: on a dead or cut node,
// and while writes are refused.
func (l *Log) Fence(ctx context.Context, roomID string, epoch uint64) error {
	if _, _, err := l.before(LogOp{Kind: "fence", Room: roomID, Seq: epoch}); err != nil {
		return err
	}
	if l.prof.Log().RefuseWrites {
		return ErrRefused
	}
	l.book.land.Lock()
	defer l.book.land.Unlock()
	if err := l.inner.Fence(ctx, roomID, epoch); err != nil {
		if errors.Is(err, logstore.ErrFenced) {
			l.book.count(func(s *LogStats) { s.Fenced++ })
		}
		return err
	}
	l.book.fenced(roomID, epoch)
	return nil
}

// ReadSnapshot implements logstore.LogStore.
func (l *Log) ReadSnapshot(ctx context.Context, roomID string) ([]byte, uint64, bool, error) {
	if _, _, err := l.before(LogOp{Kind: "read-snapshot", Room: roomID}); err != nil {
		return nil, 0, false, err
	}
	return l.inner.ReadSnapshot(ctx, roomID)
}

var _ logstore.LogStore = (*Log)(nil)
