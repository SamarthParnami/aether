package chaostest

import (
	"context"
	"errors"
	"sync"
	"time"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/logstore"
)

// AppendRecord is one append that LANDED in the shared log: which node wrote which room_seq, and the
// lease that node believed it held when it did.
type AppendRecord struct {
	Room    string
	Seq     uint64
	Node    string
	Token   uint64    // fencing token of the writer's latest grant on the room (0 = never granted)
	Expiry  time.Time // that grant's expiry, on the writer's clock
	NodeNow time.Time // the writer's clock at the append
	TrueNow time.Time
	// Superseded: a newer token had already been granted to another node when this append landed —
	// a zombie write. Durable and harmless today (the conditional append still serialised it); once
	// the log is fenced by epoch it must be impossible.
	Superseded bool
}

// LogStats counts what the log wrappers injected and observed.
type LogStats struct {
	Appends, Conflicts, Throttled, Refused, Ambiguous, ReadErrs, Cut, KilledMidWrite, KilledLanded, KilledInRebuild int
}

// AppendBook is the shared record of every landed append, across every node of a cluster.
type AppendBook struct {
	mu    sync.Mutex
	recs  []AppendRecord
	stats LogStats
}

// NewAppendBook returns an empty book.
func NewAppendBook() *AppendBook { return &AppendBook{} }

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

func (b *AppendBook) add(r AppendRecord) {
	b.mu.Lock()
	b.recs = append(b.recs, r)
	b.stats.Appends++
	b.mu.Unlock()
}

// LogOp names the operation a Log hook is called for.
type LogOp struct {
	Kind    string // "append" | "read" | "head" | "write-snapshot" | "read-snapshot"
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

func (l *Log) record(roomID string, seq uint64) {
	r := AppendRecord{Room: roomID, Seq: seq, Node: l.node}
	if l.clocks != nil {
		r.NodeNow, r.TrueNow = l.clocks.Now(l.node), l.clocks.True()
	}
	if l.co != nil {
		if g, ok := l.co.LatestGrant(roomID, l.node); ok {
			r.Token, r.Expiry = g.Token, g.Expiry
		}
		r.Superseded = r.Token < l.co.MaxToken(roomID)
	}
	l.book.add(r)
}

// Append implements logstore.LogStore.
func (l *Log) Append(ctx context.Context, roomID string, expectedSeq, epoch uint64, event *aetherv1.Event) error {
	kill, land, err := l.before(LogOp{Kind: "append", Room: roomID, Seq: expectedSeq})
	if err != nil {
		return err
	}
	if kill != nil {
		l.book.count(func(s *LogStats) { s.KilledMidWrite++ })
		if land && l.inner.Append(ctx, roomID, expectedSeq, epoch, event) == nil {
			l.record(roomID, expectedSeq)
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
	}
	if err := l.inner.Append(ctx, roomID, expectedSeq, epoch, event); err != nil {
		if errors.Is(err, logstore.ErrConflict) {
			l.book.count(func(s *LogStats) { s.Conflicts++ })
		}
		return err
	}
	l.record(roomID, expectedSeq)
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

// Fence implements logstore.LogStore. It is a write, so it fails like one: on a dead or cut node,
// and while writes are refused.
func (l *Log) Fence(ctx context.Context, roomID string, epoch uint64) error {
	if _, _, err := l.before(LogOp{Kind: "fence", Room: roomID, Seq: epoch}); err != nil {
		return err
	}
	if l.prof.Log().RefuseWrites {
		return ErrRefused
	}
	return l.inner.Fence(ctx, roomID, epoch)
}

// ReadSnapshot implements logstore.LogStore.
func (l *Log) ReadSnapshot(ctx context.Context, roomID string) ([]byte, uint64, bool, error) {
	if _, _, err := l.before(LogOp{Kind: "read-snapshot", Room: roomID}); err != nil {
		return nil, 0, false, err
	}
	return l.inner.ReadSnapshot(ctx, roomID)
}

var _ logstore.LogStore = (*Log)(nil)
