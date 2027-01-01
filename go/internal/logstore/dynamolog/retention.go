package dynamolog

// # Retention (D-RET)
//
// A room's log is kept for a retention period (WithRetention, default 15 days; 0 keeps new rooms
// for ever) after the room was last in use, and then DynamoDB's TTL deletes it, for free. Every
// item (each event, META, each snapshot) carries the TTL attribute expires_at, in epoch seconds,
// set in the same Put or Update that writes the item, so stamping costs nothing extra.
//
// META keeps:
//
//	expires_at  META's own expiry. It only moves forward (a write sets max(clock+retention, stored)),
//	            and every other item of the room expires no later, so META outlives them all.
//	ret_s       the retention, in seconds, the room was last stamped with. A store configured with
//	            retention 0 keeps stamping a room that already has an expiry with this value,
//	            rather than letting it expire under a writer that stopped refreshing it.
//	live_exp    a lower bound on the expiry of every event above the floor: the oldest live expiry.
//	ref_to,     a refresh pass in progress: the expiry being stamped, and the next room_seq to
//	ref_next    stamp (the pass walks down from the head).
//
// # Writing keeps a room; opening it does not
//
// The retention period runs from the last WRITE (decided Dec 31 2026). Taking a room (Fence) raises
// its epoch and moves no expiry, so somebody who only opens an old class neither keeps it longer nor
// waits while its log is re-stamped. (A Fence of a room that does not exist creates its META, with an
// expiry like any other item.)
//
// Each event gets expires_at = max(clock+retention, META.expires_at), so expiries never decrease
// along a log, and the expired part of a log is always a prefix of it. An Append or a WriteSnapshot
// checks, for free, in its own condition, that live_exp is no more than the
// refresh lag (WithRefreshLag, default 2 days) behind a fresh stamp. When it is, the write first
// re-stamps the room's events, newest first, in transactions of up to WithRefreshChunk events, each
// together with META's progress and, on the last one, the newest live snapshot. Newest first, and
// each chunk atomic, keeps the expired part a prefix even if a pass stops half way.
//
// The pass ends at the floor (compaction.go). What is below it keeps the expiry it has, and so goes
// while the room is in use: that is what keeps the table of a class that meets every week from growing.
//
// An Append does at most refreshChunksPerWrite of them, so a commit is never held up for long, and the
// next Append continues the pass. But it may be the only write for weeks (one message in an old
// class), and a pass left half done is worse than none: it has raised META's expiry, while its oldest
// events keep theirs. So the store finishes the pass itself, in the background, once no Append has
// touched it for a few seconds (finishLater). A Fence that finds a pass half done, left by an owner
// that stopped, has it finished the same way. WriteSnapshot finishes the whole pass before it returns.
//
// So once a pass has completed, live_exp is within the refresh lag of META's expiry, and every item of
// the room expires within that lag of META. What remains is a process that stops in the seconds before
// its background work is done, or a store that takes no writes for finishFor, when nobody then opens
// or writes to the room before its oldest events expire. Such a room is broken (ErrTooOld, never a
// short read) until META expires, and then it starts over.
//
// This deliberately refreshes earlier than "when the oldest expiry is within a 2-day margin of
// now" (the D-RET text; the contract allows earlier): with that margin META could outlive the
// room's oldest events by up to 13 days, and in that window the room can be neither replayed (its
// first events are gone) nor restarted (its META is live) — a weekly class that skipped one week
// would be locked out for about 6 days. The price is one pass per 2 days of a room's life instead
// of one per 13: nothing for a class that lasts hours.
//
// # Lifetimes
//
// A room whose META has expired (expires_at < now) is gone, whether or not DynamoDB has deleted
// its items yet: Head is 0, Read finds nothing, and the next Append(seq 1), Fence or
// WriteSnapshot(seq 0) starts a new lifetime at head 0 that ignores the expired epoch (deleting
// META would reset it too, so the outcome must not depend on when DynamoDB gets round to it).
// While META is live the epoch condition is as strict as ever. The epoch reset is safe because
// lease tokens are never TTL'd and keep rising, so a new owner's epoch is above every old owner's.
//
// Items of an expired lifetime that DynamoDB has not deleted yet must be invisible. Every reader
// treats an item whose expiry is less than its clock plus the clock skew allowance (WithClockSkew,
// default 1h) as already deleted: a stale item expired no later than the old META did, and the old
// META had expired by the clock of the writer that reused the room, so the item is invisible to
// any reader whose clock is within the allowance of that writer's. Read also reads META first
// (for the floor, compaction.go) and Queries no further than its head, so it never sees an item of
// an expired lifetime above the new head, whatever its clock. Snapshot manifests have no such
// bound and rely on the skew allowance alone. (An incarnation id copied into every item would not
// depend on clocks, but then every writer would have to read META before every Append.)
//
// A room whose META is live but whose oldest events may have expired is broken: it went quiet for
// longer than the retention period minus the refresh lag without a write (after a completed
// pass), or a pass was never finished. A write to it returns logstore.ErrTooOld
// and writes nothing, and a Read returns ErrTooOld, never a short read. Its META expires, and it
// becomes reusable, at most the refresh lag later after a completed pass, and at most the
// retention period later after an interrupted one.

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/SamarthParnami/aether/go/internal/logstore"
)

// Attribute names (NODE-CONTRACT). expires_at is the TTL attribute the Terraform tables enable
// (infra/terraform/modules/dynamodb).
const (
	attrExp     = "expires_at"
	attrRet     = "ret_s"
	attrLive    = "live_exp"
	attrRefTo   = "ref_to"
	attrRefNext = "ref_next"
)

// Retention defaults.
const (
	DefaultRetention  = 15 * 24 * time.Hour // D-RET: 15 days
	DefaultRefreshLag = 48 * time.Hour
	DefaultClockSkew  = time.Hour

	// maxRefreshChunk is the most events one refresh transaction stamps: DynamoDB allows
	// maxTransactItems actions in a transaction, and the chunk also carries META and the newest
	// snapshot (its manifest, and its parts when it has any: the last chunk is then smaller).
	maxRefreshChunk  = 98
	maxTransactItems = 100
	// refreshChunksPerWrite bounds the refresh work one Append does before its own write.
	// WriteSnapshot, KeepAlive and the background work (finishLater) finish the pass.
	refreshChunksPerWrite = 4
	// defaultFinishAfter is how long a half-done pass is left to the room's own Appends before the
	// store finishes it in the background, and the pause between tries when the store does not answer.
	// Long enough that a busy class finishes its pass itself: the two would contend for META.
	defaultFinishAfter = 5 * time.Second
	// finishFor is how long the background work keeps trying.
	finishFor = 5 * time.Minute
	// maxReplans bounds how often one write re-issues itself after learning META's state.
	maxReplans = 8
)

// WithRetention sets how long a room's items are kept after they were last written or refreshed
// (default DefaultRetention, 15 days). 0 keeps new rooms for ever: no expiry is written. A room
// already stamped keeps being stamped, with its own stored retention. d < 0 is treated as 0; a
// positive d is rounded up to whole seconds.
func WithRetention(d time.Duration) Option {
	return func(s *Store) { s.retention = max(d, 0) }
}

// WithClock sets the clock expiries are computed from (default time.Now). Tests use a fake one.
func WithClock(now func() time.Time) Option {
	return func(s *Store) {
		if now != nil {
			s.now = now
		}
	}
}

// WithRefreshLag sets how far the oldest live expiry of a room may fall behind a fresh stamp
// (clock + retention) before an owner write or KeepAlive re-stamps the room's events (default
// DefaultRefreshLag, 2 days). It is capped at half the retention. d <= 0 is ignored.
func WithRefreshLag(d time.Duration) Option {
	return func(s *Store) {
		if d > 0 {
			s.refreshLag = d
		}
	}
}

// WithClockSkew sets how far apart the clocks of the store's users (and DynamoDB's) may be
// (default DefaultClockSkew, 1h): a reader treats an item that expires within this of its clock
// as already deleted, and a room whose oldest event does as broken. d < 0 is ignored.
func WithClockSkew(d time.Duration) Option {
	return func(s *Store) {
		if d >= 0 {
			s.skew = d
		}
	}
}

// WithRefreshChunk sets how many events one refresh transaction stamps (default and maximum 98).
// Tests use small chunks so that a pass spans several writes. n < 1 is ignored.
func WithRefreshChunk(n int) Option {
	return func(s *Store) {
		if n >= 1 {
			s.refreshChunk = min(n, maxRefreshChunk)
		}
	}
}

func seconds(d time.Duration) uint64 {
	if d <= 0 {
		return 0
	}
	return uint64((d + time.Second - 1) / time.Second)
}

func (s *Store) nowSec() uint64 {
	if u := s.now().Unix(); u > 0 {
		return uint64(u)
	}
	return 0
}

// lagFor is the refresh lag, in seconds, for a room stamped with retention ret (seconds).
func (s *Store) lagFor(ret uint64) uint64 { return min(seconds(s.refreshLag), ret/2) }

// meta is a decoded META item.
type meta struct {
	exists  bool
	hasHead bool
	head    uint64
	epoch   uint64
	stamped bool   // has an expiry
	exp     uint64 // META's expiry, epoch seconds
	ret     uint64 // retention the room is stamped with, seconds
	hasLive bool
	live    uint64 // the oldest live expiry
	inPass  bool   // a refresh pass is in progress
	refTo   uint64
	refNext uint64
	// compaction.go
	hasFloor bool
	floor    uint64
	hasSnap  bool
	snapMax  uint64 // the newest snapshot's seq: Compact's cover
}

func decodeMeta(item map[string]types.AttributeValue) (meta, error) {
	m := meta{exists: len(item) > 0}
	if !m.exists {
		return m, nil
	}
	var errs []error
	field := func(name string, present *bool) uint64 {
		v, err := uintAttr(item, name)
		errs = append(errs, err)
		if present != nil {
			_, *present = item[name]
		}
		return v
	}
	m.head = field(attrHead, &m.hasHead)
	m.epoch = field(attrEpoch, nil)
	m.exp = field(attrExp, &m.stamped)
	m.ret = field(attrRet, nil)
	m.live = field(attrLive, &m.hasLive)
	m.refTo = field(attrRefTo, &m.inPass)
	m.refNext = field(attrRefNext, nil)
	m.floor = field(attrFloor, &m.hasFloor)
	m.snapMax = field(attrSnapMax, &m.hasSnap)
	return m, errors.Join(errs...)
}

// gone reports whether META has expired: the room's lifetime is over.
func (m meta) gone(now uint64) bool { return m.stamped && m.exp < now }

// broken reports whether a live room's oldest events may already have been deleted.
func (s *Store) broken(m meta, now uint64) bool {
	return m.stamped && m.hasHead && (!m.hasLive || m.live < now+seconds(s.skew))
}

// due reports whether a live room's events need re-stamping (or a pass is under way).
func (s *Store) due(m meta, now uint64) bool {
	if !m.stamped || !m.hasHead {
		return false
	}
	return m.inPass || !m.hasLive || m.live < now+m.ret-s.lagFor(m.ret)
}

// expiryOf returns an item's expiry and whether it has one.
func expiryOf(item map[string]types.AttributeValue) (uint64, bool, error) {
	if _, ok := item[attrExp]; !ok {
		return 0, false, nil
	}
	v, err := uintAttr(item, attrExp)
	return v, true, err
}

// dead reports whether a reader must treat item as deleted: it expires before cut (the reader's
// clock plus the skew allowance).
func dead(item map[string]types.AttributeValue, cut uint64) (bool, error) {
	exp, ok, err := expiryOf(item)
	return ok && exp < cut, err
}

// ---- plans ---------------------------------------------------------------------------------

type planKind int

const (
	kindStamped planKind = iota // META absent, or live with an expiry: stamp everything written
	kindPerm                    // META absent, or live without an expiry: stamp nothing
	kindReset                   // META expired: start a new lifetime
)

// plan is how one attempt of a write treats the room's lifetime.
type plan struct {
	kind  planKind
	ret   uint64 // retention stamped, seconds; 0: no expiry written
	exp   uint64 // expires_at for every item written
	relax bool   // a refresh pass is in progress and this write has done its share of it
}

// optimistic is the first attempt's plan, made without reading META: what the store's own
// retention implies for a new room or for a live one with nothing due. Its condition fails, and
// returns the stored META, whenever that guess is wrong.
func (s *Store) optimistic(now uint64) plan {
	ret := seconds(s.retention)
	if ret == 0 {
		return plan{kind: kindPerm}
	}
	return plan{kind: kindStamped, ret: ret, exp: now + ret}
}

// stampedPlan is the plan for a live, stamped room whose META is m. The expiry is never below the
// stored one, so a writer whose clock is behind never shortens it.
func (s *Store) stampedPlan(m meta, now uint64) plan {
	ret := m.ret
	if ret == 0 {
		ret = max(seconds(s.retention), seconds(DefaultRetention))
	}
	return plan{kind: kindStamped, ret: ret, exp: max(now+ret, m.exp), relax: m.inPass}
}

// resetPlan starts a new lifetime with the store's own retention.
func (s *Store) resetPlan(now uint64) plan {
	ret := seconds(s.retention)
	if ret == 0 {
		return plan{kind: kindReset}
	}
	return plan{kind: kindReset, ret: ret, exp: now + ret}
}

// ---- expressions ---------------------------------------------------------------------------

// expr builds one item's update and condition expressions. It registers only the names and
// values it uses, as DynamoDB requires.
type expr struct {
	names  map[string]string
	values map[string]types.AttributeValue
	set    []string
	remove []string
	cond   []string // ANDed
}

func newExpr() *expr {
	return &expr{names: map[string]string{}, values: map[string]types.AttributeValue{}}
}

func (x *expr) n(pairs ...string) *expr { // placeholder, attribute, placeholder, attribute, ...
	for i := 0; i+1 < len(pairs); i += 2 {
		x.names[pairs[i]] = pairs[i+1]
	}
	return x
}

func (x *expr) v(name string, v uint64) *expr { x.values[name] = num(v); return x }

func (x *expr) update() *string {
	var parts []string
	if len(x.set) > 0 {
		parts = append(parts, "SET "+strings.Join(x.set, ", "))
	}
	if len(x.remove) > 0 {
		parts = append(parts, "REMOVE "+strings.Join(x.remove, ", "))
	}
	return aws.String(strings.Join(parts, " "))
}

func (x *expr) condition() *string {
	if len(x.cond) == 0 {
		return nil
	}
	return aws.String(strings.Join(x.cond, " AND "))
}

type opKind int

const (
	opFence opKind = iota // also PruneSnapshots' META half
	opAppend
	opSnapshot
	opCompact
)

// keepsExpiry says that the operation stores nothing new in the room, so it does not keep it either: it
// moves no expiry and re-stamps nothing.
func (op opKind) keepsExpiry() bool { return op == opFence || op == opCompact }

// metaExpr is the META half of a write under plan p at clock now (seconds).
func (s *Store) metaExpr(op opKind, seq, epoch uint64, p plan, now uint64) *expr {
	x := newExpr().n("#e", attrEpoch).v(":e", epoch)
	x.set = append(x.set, "#e = :e")
	if op == opAppend {
		x.n("#h", attrHead).v(":seq", seq)
		x.set = append(x.set, "#h = :seq")
	}
	if p.kind == kindReset {
		// The expired lifetime's head, epoch and refresh state do not count: start over.
		x.n("#x", attrExp, "#l", attrLive, "#rt", attrRefTo, "#rn", attrRefNext).v(":now", now)
		x.cond = []string{"#x < :now"}
		// So do its floor and cover (compaction.go): a new lifetime has neither.
		x.n("#fl", attrFloor, "#sm", attrSnapMax)
		x.remove = append(x.remove, "#rt", "#rn", "#fl", "#sm")
		if op != opAppend {
			x.n("#h", attrHead)
			x.remove = append(x.remove, "#h")
		}
		if p.ret == 0 {
			x.n("#ret", attrRet)
			x.remove = append(x.remove, "#x", "#ret", "#l")
			return x
		}
		x.n("#ret", attrRet).v(":x", p.exp).v(":ret", p.ret)
		x.set = append(x.set, "#x = :x", "#ret = :ret")
		if op == opAppend {
			x.set = append(x.set, "#l = :x")
		} else {
			x.remove = append(x.remove, "#l")
		}
		return x
	}
	x.cond = append(x.cond, "(attribute_not_exists(#e) OR #e <= :e)")
	if op == opAppend {
		if seq == 1 {
			x.cond = append(x.cond, "attribute_not_exists(#h)")
		} else {
			x.v(":prev", seq-1)
			x.cond = append(x.cond, "#h = :prev")
		}
	}
	x.n("#r", attrRoom, "#x", attrExp)
	if p.kind == kindPerm {
		x.cond = append(x.cond, "(attribute_not_exists(#r) OR attribute_not_exists(#x))")
		return x
	}
	if op.keepsExpiry() {
		// Whatever expiry the room has stays; only a META this Fence creates gets one. The room must be
		// live and not broken, but its events may be due: that is the next write's business.
		x.n("#h", attrHead, "#l", attrLive, "#ret", attrRet).
			v(":now", now).v(":safe", now+seconds(s.skew)).v(":x", p.exp).v(":ret", p.ret)
		x.set = append(x.set, "#x = if_not_exists(#x, :x)", "#ret = if_not_exists(#ret, :ret)")
		x.cond = append(x.cond,
			"(attribute_not_exists(#r) OR (#x >= :now AND (attribute_not_exists(#h) OR #l >= :safe)))")
		return x
	}
	x.n("#h", attrHead, "#l", attrLive, "#ret", attrRet).
		v(":now", now).v(":x", p.exp).v(":ret", p.ret).v(":due", now+p.ret-s.lagFor(p.ret))
	x.set = append(x.set, "#x = :x", "#ret = :ret")
	if op == opAppend {
		x.set = append(x.set, "#l = if_not_exists(#l, :x)")
	}
	live := "#l >= :due"
	if p.relax {
		x.n("#rn", attrRefNext).v(":safe", now+seconds(s.skew))
		live = "(#l >= :safe AND (#l >= :due OR attribute_exists(#rn)))"
	}
	// Live (not expired), the expiry only moves forward, and the room's events are not due.
	x.cond = append(x.cond,
		"(attribute_not_exists(#r) OR (#x >= :now AND #x <= :x AND (attribute_not_exists(#h) OR "+live+")))")
	return x
}

// stamp adds the plan's expiry to an item being put.
func stamp(item map[string]types.AttributeValue, p plan) map[string]types.AttributeValue {
	if p.ret > 0 {
		item[attrExp] = num(p.exp)
	}
	return item
}

// ---- the write loop ------------------------------------------------------------------------

// writeReq is one owner write.
type writeReq struct {
	op    opKind
	room  string
	seq   uint64 // Append: expectedSeq; WriteSnapshot: the snapshot's seq
	epoch uint64
	name  string // for errors
	// empty, if set, is the refusal for a room with no live META (none, or expired), for a write
	// that needs one: a snapshot above head 0, a Compact.
	empty error
	// check, if set, runs on the stored META of a live room once the writer is known not to be
	// fenced and the room not broken: the write's own refusals (a snapshot above the head, a
	// Compact without cover). It may also change what try does next (a snapshot's raise).
	check func(m meta) error
	// try issues one attempt under p. It returns the old META item and failed=true when META's
	// condition failed, failed=false when the write landed, or an error.
	try func(ctx context.Context, p plan, now uint64) (old map[string]types.AttributeValue, failed bool, err error)
}

// write runs w: first optimistically, then, each time META's condition fails, re-planned from the
// META the failure returned, which also tells which definite error applies.
func (s *Store) write(ctx context.Context, w writeReq) error {
	now := s.nowSec()
	p := s.optimistic(now)
	quota := math.MaxInt
	if w.op == opAppend {
		quota = refreshChunksPerWrite
	}
	halfDone := false // whether the last META seen has a pass under way, whatever became of w itself
	defer func() {
		if halfDone {
			s.finishLater(w.room)
		}
	}()
	for attempt := 1; ; attempt++ {
		old, failed, err := w.try(ctx, p, now)
		if err != nil || !failed {
			return err
		}
		m, err := decodeMeta(old)
		if err != nil {
			return fmt.Errorf("dynamolog: %s: %w", w.name, err)
		}
		p, halfDone, err = s.replan(ctx, w, m, now, &quota)
		if err != nil {
			return err
		}
		if attempt >= maxReplans {
			return fmt.Errorf("dynamolog: %s: META kept changing (%d attempts): %w", w.name, attempt, logstore.ErrUnavailable)
		}
	}
}

// replan decides, from the stored META m, whether w is refused (and with which error) or how to
// try it again. It first runs the refresh chunks a due room needs, within the write's quota, and
// reports whether that leaves a pass under way (halfDone). A Fence or a Compact runs none.
func (s *Store) replan(
	ctx context.Context, w writeReq, m meta, now uint64, quota *int,
) (p plan, halfDone bool, err error) {
	for {
		p, again, err := s.replanOnce(w, m, now, *quota)
		if err != nil || !again {
			return p, m.inPass, err
		}
		*quota--
		if m, err = s.refreshChunkOnce(ctx, w.room, m, now); err != nil {
			// The chunk may have landed all the same, and it may be the one that starts the pass.
			return plan{}, true, err
		}
	}
}

// replanOnce is one round of replan: the plan, or a refusal, or that a refresh chunk is needed first.
func (s *Store) replanOnce(w writeReq, m meta, now uint64, quota int) (p plan, chunk bool, err error) {
	if !m.exists {
		if w.op == opAppend && w.seq != 1 {
			return plan{}, false, fmt.Errorf("dynamolog: %s: head 0: %w", w.name, logstore.ErrConflict)
		}
		if w.empty != nil {
			return plan{}, false, w.empty
		}
		return s.optimistic(now), false, nil
	}
	if m.gone(now) {
		if w.empty != nil {
			return plan{}, false, w.empty
		}
		switch {
		case w.op == opFence, w.op == opAppend && w.seq == 1, w.op == opSnapshot && w.seq == 0:
			return s.resetPlan(now), false, nil
		case w.op == opAppend:
			return plan{}, false, fmt.Errorf("dynamolog: %s: the room expired, head 0: %w", w.name, logstore.ErrConflict)
		default:
			// A snapshot above the head (0) of the room's new lifetime: the writer holds state
			// of a lifetime that is over. (WriteSnapshot sets empty to this.)
			return plan{}, false, fmt.Errorf("dynamolog: %s: the room expired, head 0: %w", w.name, logstore.ErrInvalidArgument)
		}
	}
	if m.epoch > w.epoch {
		return plan{}, false, fmt.Errorf("dynamolog: %s: stored epoch %d: %w", w.name, m.epoch, logstore.ErrFenced)
	}
	if w.op == opAppend && ((w.seq == 1 && m.hasHead) || (w.seq > 1 && m.head != w.seq-1)) {
		return plan{}, false, fmt.Errorf("dynamolog: %s: head %d: %w", w.name, m.head, logstore.ErrConflict)
	}
	if s.broken(m, now) { // only a stamped room can be
		return plan{}, false, fmt.Errorf("dynamolog: %s: the room's oldest events expired (oldest expiry %d, now %d): %w",
			w.name, m.live, now, logstore.ErrTooOld)
	}
	if w.check != nil {
		if err := w.check(m); err != nil {
			return plan{}, false, err
		}
	}
	if !m.stamped {
		return plan{kind: kindPerm}, false, nil
	}
	if !w.op.keepsExpiry() && s.due(m, now) && quota > 0 {
		return plan{}, true, nil
	}
	return s.stampedPlan(m, now), false, nil
}

// ---- refresh -------------------------------------------------------------------------------

// refreshChunkOnce stamps the next chunk of a due room's events (starting a pass if none is under
// way) in one transaction with META's progress, and returns META as it now is: computed when the
// chunk landed, or the stored item when META's condition failed (the caller re-plans from it).
func (s *Store) refreshChunkOnce(ctx context.Context, room string, m meta, now uint64) (meta, error) {
	op := fmt.Sprintf("refresh %q", room)
	safe := now + seconds(s.skew)
	to, hi := m.refTo, m.refNext
	mx := newExpr().n("#x", attrExp, "#l", attrLive, "#rn", attrRefNext).v(":now", now).v(":safe", safe)
	mx.cond = []string{"#x >= :now", "#l >= :safe"} // live, and not broken
	if !m.inPass {
		// Start a pass: raise META's expiry in this same transaction, so META outlives every
		// event the pass stamps. The head must not have moved, so the pass covers the whole log
		// (events appended later are stamped at least META's expiry anyway).
		to, hi = max(now+m.ret, m.exp), m.head
		mx.n("#h", attrHead).v(":t", to).v(":hi", hi)
		mx.set = append(mx.set, "#x = :t")
		mx.cond = append(mx.cond, "attribute_not_exists(#rn)", "#x <= :t", "#h = :hi")
	} else {
		mx.n("#rt", attrRefTo).v(":t", to).v(":rn", hi)
		mx.cond = append(mx.cond, "#rn = :rn", "#rt = :t")
	}
	// What is below the floor is let go. The floor may have passed hi since the pass began: then only META
	// and the snapshot are left to stamp.
	first := m.floor + 1
	lo := first
	if hi >= first+uint64(s.refreshChunk) {
		lo = hi - uint64(s.refreshChunk) + 1
	}
	var keys []map[string]types.AttributeValue
	if lo == first {
		// The last chunk also stamps the newest live snapshot, its manifest and every part it
		// names, all within one transaction's maxTransactItems: META, the events, the snapshot.
		var err error
		if keys, err = s.snapshotRefresh(ctx, room, safe); err != nil {
			return m, err
		}
		fit := maxTransactItems - 1 - len(keys)
		if fit < 1 {
			// TODO(retention): stamp a snapshot of more than 98 parts (≈ 37 MiB) in transactions
			// of its own. A class's snapshot is ≈ 4 KB.
			return m, fmt.Errorf("dynamolog: %s: the newest snapshot has %d items, too many to refresh", op, len(keys))
		}
		if hi >= first+uint64(fit) {
			lo, keys = hi-uint64(fit)+1, nil // the snapshot goes with the next chunk
		}
	}
	done := lo == first
	switch {
	case done && m.inPass:
		mx.set = append(mx.set, "#l = :t")
		mx.remove = append(mx.remove, "#rt", "#rn")
	case done:
		mx.set = append(mx.set, "#l = :t")
	case m.inPass:
		mx.v(":next", lo-1)
		mx.set = append(mx.set, "#rn = :next")
	default:
		mx.n("#rt", attrRefTo).v(":next", lo-1)
		mx.set = append(mx.set, "#rt = :t", "#rn = :next")
	}
	items := []types.TransactWriteItem{{Update: &types.Update{
		TableName:                           &s.tables.Log,
		Key:                                 metaKey(room),
		UpdateExpression:                    mx.update(),
		ConditionExpression:                 mx.condition(),
		ExpressionAttributeNames:            mx.names,
		ExpressionAttributeValues:           mx.values,
		ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureAllOld,
	}}}
	stampExisting := func(table string, k map[string]types.AttributeValue) types.TransactWriteItem {
		return types.TransactWriteItem{Update: &types.Update{
			TableName:                 aws.String(table),
			Key:                       k,
			UpdateExpression:          aws.String("SET #x = :t"),
			ConditionExpression:       aws.String("attribute_exists(#r)"), // never create an item
			ExpressionAttributeNames:  map[string]string{"#x": attrExp, "#r": attrRoom},
			ExpressionAttributeValues: map[string]types.AttributeValue{":t": num(to)},
		}}
	}
	for seq := hi; seq >= lo; seq-- {
		items = append(items, stampExisting(s.tables.Log, key(room, attrSeq, seq)))
	}
	for _, k := range keys {
		items = append(items, stampExisting(s.tables.Snapshots, k))
	}
	reasons, err := s.tx(ctx, op, items)
	if err != nil {
		return m, err
	}
	if reasons != nil {
		if reasonCode(reasons, 0) == codeConditionalCheckFailed {
			return decodeMeta(reasons[0].Item)
		}
		for seq, i := hi, 1; seq >= lo && i < len(reasons); seq, i = seq-1, i+1 {
			if reasonCode(reasons, i) == codeConditionalCheckFailed {
				return m, fmt.Errorf("dynamolog: %s: event %d is missing: %w", op, seq, logstore.ErrTooOld)
			}
		}
		return m, nil // the snapshot went away in between: the caller tries again
	}
	m.exp = max(m.exp, to)
	if done {
		m.live, m.hasLive, m.inPass, m.refTo, m.refNext = to, true, false, 0, 0
	} else {
		m.inPass, m.refTo, m.refNext = true, to, lo-1
	}
	return m, nil
}

// snapshotRefresh returns the keys of the snapshot items a refresh pass keeps alive with the
// events: the newest live manifest and every part it names (snapshots.go). A dead one may belong
// to an expired lifetime and must not be revived.
func (s *Store) snapshotRefresh(ctx context.Context, room string, cut uint64) ([]map[string]types.AttributeValue, error) {
	ms, err := s.manifests(ctx, room, math.MaxUint64, 1, cut)
	if err != nil || len(ms) == 0 {
		return nil, err
	}
	m := ms[0]
	keys := []map[string]types.AttributeValue{key(room, attrSnapSeq, m.seq)}
	for i := range m.parts {
		keys = append(keys, map[string]types.AttributeValue{attrRoom: str(room), attrSnapSeq: partKey(m.wid, i)})
	}
	return keys, nil
}

// finishLater has the store finish roomID's refresh pass in the background once nobody has asked for
// it for finishAfter (see the package comment on retention). One timer, then one goroutine, per room
// with a pass left half done, and none otherwise. It is best effort: a process that stops takes it
// along, and the room's next write, or whoever opens it next, has it done again.
func (s *Store) finishLater(roomID string) {
	if s.finishAfter <= 0 {
		return
	}
	s.finishMu.Lock()
	defer s.finishMu.Unlock()
	switch f := s.finishing[roomID]; {
	case f == nil:
		s.startFinishLocked(roomID)
	case f.started:
		f.again = true // it may be about to give up, or have looked just before this pass began: another go
	default:
		f.timer.Reset(s.finishAfter) // the room is still being written to, and those writes do the work
	}
}

func (s *Store) startFinishLocked(roomID string) {
	f := &finish{}
	f.timer = time.AfterFunc(s.finishAfter, func() { s.finish(roomID, f) })
	s.finishing[roomID] = f
}

// finish is the background work: it runs what is left of the pass, if there is one. It never starts a
// pass: that would keep a room nobody has written to.
func (s *Store) finish(roomID string, f *finish) {
	s.finishMu.Lock()
	if f.started { // a Reset that came after the timer had fired
		s.finishMu.Unlock()
		return
	}
	f.started = true
	s.finishMu.Unlock()
	defer func() {
		s.finishMu.Lock()
		defer s.finishMu.Unlock()
		delete(s.finishing, roomID)
		if f.again {
			s.startFinishLocked(roomID)
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), finishFor)
	defer cancel()
	for {
		err := s.refresh(ctx, roomID, true)
		if err == nil || errors.Is(err, logstore.ErrTooOld) {
			return // done, or too late
		}
		if sleep(ctx, s.finishAfter) != nil {
			return // for now: see finishLater
		}
	}
}

// KeepAlive keeps a room with no writes from expiring. When its events are due for re-stamping
// it runs the whole refresh pass, each chunk bounded by the call timeout; otherwise it costs one
// strongly consistent read of META (1 RRU). Nothing calls it for a room that is only being watched:
// the retention period runs from the last write. A room with no events, no expiry, or an expired META needs
// nothing; a broken room (its oldest events may have expired) is logstore.ErrTooOld.
func (s *Store) KeepAlive(ctx context.Context, roomID string) error {
	return s.refresh(ctx, roomID, false)
}

// refresh runs the refresh pass a room needs; with passOnly, only what is left of one under way.
func (s *Store) refresh(ctx context.Context, roomID string, passOnly bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	name := "keepalive " + roomID
	for attempt := 1; ; attempt++ {
		again, err := s.refreshOnce(ctx, roomID, passOnly)
		if err != nil || !again {
			return err
		}
		if attempt >= maxReplans {
			return fmt.Errorf("dynamolog: %s: META kept changing: %w", name, logstore.ErrUnavailable)
		}
	}
}

// refreshOnce reads META and runs the pass it needs. again is true when META changed under the
// pass in a way that needs a fresh read.
func (s *Store) refreshOnce(ctx context.Context, roomID string, passOnly bool) (again bool, err error) {
	name := "keepalive " + roomID
	rctx, cancel := s.bounded(ctx)
	item, err := s.getItem(rctx, metaKey(roomID))
	if err != nil {
		err = fail(rctx, name, err)
	}
	cancel()
	if err != nil {
		return false, err
	}
	m, err := decodeMeta(item)
	if err != nil {
		return false, fmt.Errorf("dynamolog: %s: %w", name, err)
	}
	for {
		now := s.nowSec()
		switch {
		case !m.exists || m.gone(now) || !s.due(m, now) || (passOnly && !m.inPass):
			return false, nil
		case s.broken(m, now):
			return false, fmt.Errorf("dynamolog: %s: the room's oldest events expired: %w", name, logstore.ErrTooOld)
		}
		before := m
		cctx, cancel := s.bounded(ctx)
		m, err = s.refreshChunkOnce(cctx, roomID, m, now)
		cancel()
		if err != nil {
			return false, err
		}
		if m == before {
			return true, nil // nothing moved (a snapshot went away in between): read again
		}
	}
}

func conditionFailed(r types.CancellationReason) bool {
	return aws.ToString(r.Code) == codeConditionalCheckFailed
}

// tx runs one transaction, retrying transient cancellations with backoff. It returns the
// cancellation reasons when an item's condition failed (and nil when the transaction landed).
func (s *Store) tx(ctx context.Context, op string, items []types.TransactWriteItem) ([]types.CancellationReason, error) {
	for attempt := 1; ; attempt++ {
		_, err := s.db.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: items}) // fresh token
		if err == nil {
			return nil, nil
		}
		var tce *types.TransactionCanceledException
		if !errors.As(err, &tce) {
			return nil, fail(ctx, op, err)
		}
		reasons := tce.CancellationReasons
		switch meta := reasonCode(reasons, 0); {
		case meta == codeConditionalCheckFailed:
			return reasons, nil
		case transientCode(meta):
			// META was not evaluated (contended or throttled), so nothing is known yet about
			// fencing or the head, whatever the other items say: retry. In particular a failed
			// item next to it must not be read as a conflict, which would answer a deposed writer
			// ErrConflict where its due is ErrFenced.
		case (meta == "" || meta == "None") && len(reasons) > 1 && slices.ContainsFunc(reasons[1:], conditionFailed):
			// META passed its condition and another item's failed: the caller says what that
			// means. Only when META passed: had META failed validation, say, nothing would be
			// known about the head, and the answer is a plain error (below).
			return reasons, nil
		case !transient(reasons):
			return nil, fmt.Errorf("dynamolog: %s: %w", op, err) // e.g. a validation reason: not retryable
		}
		if attempt >= s.maxAttempts {
			// Still contended or throttled after every attempt: nothing was written (a cancelled
			// transaction writes nothing), and the store is, for now, unavailable to this write.
			return nil, fmt.Errorf("dynamolog: %s (attempt %d): %w: %w", op, attempt, logstore.ErrUnavailable, err)
		}
		if err := sleep(ctx, backoff(attempt)); err != nil {
			return nil, fail(ctx, op, err)
		}
	}
}
