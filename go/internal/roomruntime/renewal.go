package roomruntime

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/SamarthParnami/aether/go/internal/coord"
)

// Ticker is the seam for the package's two timers: the background renewal loop (Start) and Tail's
// log-poll backstop. The default wraps time.Ticker; a test or simulator injects its own with
// WithTicker so neither timer has to be waited out in real time.
//
// It is an interface rather than func(time.Duration) *time.Ticker on purpose: a fake *time.Ticker
// has to be built as &time.Ticker{C: ch}, outside NewTicker, and on go1.26 that accepts Stop but
// panics on Reset — which Tail calls on every fan-out wake. Such a fake would survive construction
// and teardown and die on the first commit into the room.
type Ticker interface {
	C() <-chan time.Time
	Reset(d time.Duration)
	Stop()
}

type realTicker struct{ t *time.Ticker }

func newRealTicker(d time.Duration) Ticker { return realTicker{time.NewTicker(d)} }

func (t realTicker) C() <-chan time.Time   { return t.t.C }
func (t realTicker) Reset(d time.Duration) { t.t.Reset(d) }
func (t realTicker) Stop()                 { t.t.Stop() }

// WithTicker replaces the ticker factory used by the renewal loop and by Tail's poll. Tests use it
// to fire ticks by hand; production keeps the default.
func WithTicker(newTicker func(time.Duration) Ticker) Option {
	return func(r *Runtime) {
		if newTicker != nil {
			r.newTicker = newTicker
		}
	}
}

// WithLeaseParallelism bounds how many coord calls a renewal pass and Shutdown keep in flight at
// once (default defaultLeaseParallelism). 1 runs them one at a time, in room-id order, on the
// calling goroutine — what a seeded simulator wants, since then no goroutine is started at all and
// a fault schedule drawn from the seed is consumed in a fixed order. A non-positive n keeps the
// default.
func WithLeaseParallelism(n int) Option {
	return func(r *Runtime) {
		if n > 0 {
			r.leaseParallelism = n
		}
	}
}

// WithLogger sets where the runtime reports what an operator must act on. Defaults to
// slog.Default(); nil keeps the default.
func WithLogger(l *slog.Logger) Option {
	return func(r *Runtime) {
		if l != nil {
			r.logger = l
		}
	}
}

// RenewStats reports what one RenewOwned pass did — for tests and the simulator's teeth checks.
// RenewCounters sums them for the node's metrics.
type RenewStats struct {
	Renewed int // leases the store extended
	Lost    int // the store said we do not hold it: the room was dropped and its streams ended
	Unknown int // the store did not answer: kept, served on the lease already confirmed
	Expired int // records no lease of ours can still be behind: dropped with their rooms
	// Ended counts rooms whose streams were ended because the directory, asked about a room this
	// node streams but no longer holds, named another owner or none.
	Ended int
}

// RenewCounters is every RenewStats since New, summed, plus the number of passes run: monotonic
// counters for the node's /metrics. A renewal that never succeeds (coord down, or every answer
// unknown) is otherwise invisible — its only symptom is rooms lapsing and re-homing, a graph that
// stopped moving — so the binary exports these as
//
//	aether_lease_renew_passes_total
//	aether_lease_renewals_total{outcome="renewed"|"lost"|"unknown"|"expired"|"ended"}
//
// next to the gauge aether_lease_renewal_loop_running (RenewalRunning). An alert on "passes not
// rising" or "unknown rising while renewed is flat" catches a dead loop or a coord outage before the
// rooms move.
type RenewCounters struct {
	Passes                                 uint64
	Renewed, Lost, Unknown, Expired, Ended uint64
}

func (c *RenewCounters) add(s RenewStats) {
	c.Passes++
	c.Renewed += uint64(s.Renewed)
	c.Lost += uint64(s.Lost)
	c.Unknown += uint64(s.Unknown)
	c.Expired += uint64(s.Expired)
	c.Ended += uint64(s.Ended)
}

// RenewCounters returns the renewal counters summed since New (see RenewCounters, the type).
func (r *Runtime) RenewCounters() RenewCounters {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.renewTotals
}

// RenewalRunning reports whether the background renewal loop is running: Start has been called and
// neither Stop nor Shutdown has ended it since. The node binary keeps /readyz false while it is not —
// a node that serves readers without renewing their rooms loses each one a TTL after its last write —
// and exports it as the gauge aether_lease_renewal_loop_running.
func (r *Runtime) RenewalRunning() bool { return r.loopRunning.Load() }

// Start begins the background renewal loop: every TTL/3 it runs RenewOwned. It is a no-op if the
// loop is already running or the node has been shut down. Shutdown stops it; so does Stop.
//
// The loop is what keeps a room with readers and no writers owned. Without it ownership is renewed
// only by claim-on-serve on the request paths, so such a room lapses one TTL after its last write
// while this node keeps streaming it — and the capacity cap stops seeing it. The binary must call
// Start; a simulator calls RenewOwned on its own schedule instead (and says so with a test-only
// option, so production code cannot opt out of the report below).
//
// Forgetting Start is loud, not quiet: the first stream opened on a runtime whose loop is not
// running, and whose caller has not said it drives RenewOwned itself, is reported once at ERROR on
// the logger (WithLogger), and RenewalRunning stays false, which the binary turns into /readyz false
// and the gauge aether_lease_renewal_loop_running = 0. Nothing is refused here — the node still
// serves, and claim-on-serve still renews rooms that are written to — because refusing reads in the
// runtime would turn a deploy mistake into an outage; keeping a not-ready node out of the load
// balancer is the binary's call.
//
// TTL/3 leaves room for two missed renewals before a held lease lapses, and the ticker reads the
// monotonic clock, as the coord package note asks of renewal scheduling. It costs one coord write per
// read-held room per interval: see defaultLeaseTTL for the numbers and the trade against failover.
func (r *Runtime) Start() {
	r.loopMu.Lock()
	defer r.loopMu.Unlock()
	if r.loopStop != nil {
		return
	}
	r.mu.Lock()
	closed := r.closed
	r.mu.Unlock()
	if closed {
		return
	}

	interval := max(r.ttl/3, 1) // ttl > 0: WithLeaseTTL ignores anything else
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	tick := r.newTicker(interval)
	r.loopStop, r.loopDone = cancel, done
	r.loopRunning.Store(true)

	go func() {
		defer close(done)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C():
				// The checks get at most TTL/6: half of the time between two ticks, so whatever they
				// meet, the next pass's Renews go out on time.
				r.renewOwned(ctx, max(r.ttl/6, 1))
			}
		}
	}()
}

// Stop ends the background renewal loop and waits for an in-flight pass to finish (its coord calls
// see a cancelled context, so it finishes promptly — an unanswered Renew is "unknown", never a
// loss). Idempotent; safe if Start was never called. A stopped loop can be started again.
func (r *Runtime) Stop() {
	r.loopMu.Lock()
	defer r.loopMu.Unlock()
	if r.loopStop == nil {
		return
	}
	r.loopStop()
	<-r.loopDone
	r.loopStop, r.loopDone = nil, nil
	r.loopRunning.Store(false)
}

// RenewOwned runs one renewal pass, synchronously: it extends, via coord.Renew, the lease of every
// room this node holds that has a live stream on it or is being read from the log, and drops every
// record no lease of ours can still be behind. The background loop calls it every TTL/3; a single-threaded simulator calls it
// directly on its own clock, which is why it is exported.
//
// Renew rather than Claim, because Renew CANNOT TAKE a room: it extends a lease this node holds and
// fails otherwise. A renewal driven by Claim would re-take a room the moment it was released or
// lapsed, so a reader would undo a graceful Release within one interval, and a node that lost a room
// would grab it back just for having a reader on it.
//
// Per room, never per subscriber: one Renew per held room per pass, however many students are
// watching it. And under no lock: the work list is copied under r.mu, the Renews go out without it
// (WithLeaseParallelism at a time), and the answers are written back under it. Nor does a pass take
// the rooms' own locks: a room whose commit is stuck in the log would then lose its lease for want of
// a renewal. So a pass runs side by side with the requests on its rooms, Claims included.
//
// What each answer means:
//   - renewed: the confirmed expiry moves to now+ttl.
//   - false: the store says this node does not hold it — the room is dropped (record and
//     materialized state) and its streams are ended with ErrNotOwner, so each gateway re-resolves
//     and re-subscribes at the new owner instead of trailing it through the log poll (and losing
//     its ephemerals for good, which have no log to fall back on).
//   - error: the store did not answer. We do NOT know we lost it, so nothing is dropped and serving
//     continues on the expiry already confirmed — ambiguity freezes, it does not cut. The record
//     notes the lease might now run to now+ttl, so Shutdown still releases it.
//
// Whatever the answer, a Renew that reached the store (or may have) caps the confirmed expiry at
// the now+ttl it asked for — even on a record re-granted while it was in flight — because it may
// have moved the stored expiry back below a later Claim's. And a Renew that may have landed on a
// record that was dropped meanwhile re-notes the room as possibly ours, so Shutdown releases it.
//
// Passes take turns: a RenewOwned called while another is in flight waits for it. The cap above
// relies on it — with two passes in flight, the later pass's Renew could land first, the earlier
// one's land after it and move the store back, and the later pass's answer, applied last, then
// raise the belief past what the store holds.
//
// A room with no stream is not renewed once it is loaded: it stays owned for the rest of the lease its last request
// claimed, then lapses. That is deliberate — the class is over — and it is what bounds owned (and
// with it the materialized rooms) on a long-lived node.
//
// A room that HAS streams but whose lease this node no longer holds (it lapsed while renewals went
// unanswered, or the node froze past it) is asked about instead: one coord.Current, a read. If the
// directory answers and names another node, or nobody, the term is over and the streams are ended,
// so their gateways re-home them — within one pass of a takeover. If it does not answer, nothing is
// ended: ambiguity freezes. If it names this node, the streams are left alone.
//
// That holds for a store that answers nothing. One that refuses writes and still answers reads
// (throttling) says "nobody" about every room whose Renews it refused, so those readers ARE sent
// away, and each comes back with a Claim that fails until the store takes writes again. Nothing is
// lost, since nobody can commit then either; the relays' backoff (up to 5 s) bounds the retries.
//
// The checks come after the Renews have been sent and applied, and the background loop bounds them in
// time: a part of the table that does not answer must not cost the healthy rooms their leases. Rooms
// a pass had no time to ask about come first in the next one.
func (r *Runtime) RenewOwned(ctx context.Context) RenewStats { return r.renewOwned(ctx, 0) }

// renewOwned is RenewOwned with a bound on the time its directory checks may take; 0 is none, which is
// what a simulator needs, since the bound runs on real time.
func (r *Runtime) renewOwned(ctx context.Context, checkFor time.Duration) RenewStats {
	var stats RenewStats

	r.passMu.Lock() // one pass at a time, whoever calls it (the loop, a simulator, both)
	defer r.passMu.Unlock()

	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return stats
	}
	now := r.now()
	stats.Expired = r.pruneLocked(now)
	type job struct {
		roomID string
		token  uint64    // the grant being renewed
		limit  time.Time // the answer may raise held no further; zero is no limit (leaseRecord.asked)
	}
	var jobs []job
	var checks []check
	for _, roomID := range r.inUseLocked() {
		if r.holdsLocked(roomID, now) {
			rec := r.owned[roomID]
			j := job{roomID: roomID, token: rec.token}
			if rec.claiming {
				j.limit = rec.asked
			}
			jobs = append(jobs, j)
		} else if set := r.active[roomID]; set != nil {
			checks = append(checks, check{roomID, set})
		}
	}
	r.mu.Unlock()

	type answer struct {
		lease coord.Lease
		ok    bool
		err   error
	}
	answers := make([]answer, len(jobs))
	r.forEachBounded(len(jobs), func(i int) {
		lease, ok, err := r.coord.Renew(ctx, jobs[i].roomID, r.nodeID, now, r.ttl)
		answers[i] = answer{lease, ok, err}
	})

	r.mu.Lock()
	until := now.Add(r.ttl) // what each of this pass's Renews asked the store to write
	for i, j := range jobs {
		a := answers[i]
		landed := a.err != nil || a.ok // the Renew reached the store, or may have
		rec := r.owned[j.roomID]
		if rec == nil {
			// Pruned, released or lost while the Renew was in flight. A Renew that may have landed
			// can have left a lease of ours at the store until `until`, so the room is noted as
			// possibly ours again — not held, nothing is served on it — and Shutdown releases it
			// instead of stranding it.
			if landed && !r.closed {
				r.recordLocked(j.roomID).extendMaybe(until)
			}
			continue
		}
		// Cap the belief at what this Renew may have written, BEFORE the token check. A Renew
		// overwrites the store's expiry with ITS now+ttl, on whichever grant of ours is current when
		// it lands, so a slow one can land after a later request-path Claim (or a re-take after a
		// lapse, under a new token) and move the stored expiry back below what that Claim told us.
		// Believing the Claim would then let the fast path in acquire serve a room another node has
		// already legally taken. #100 makes the store refuse to shorten a lease (coord.go,
		// "A RENEW OR RE-CLAIM NEVER SHORTENS"), which closes it at the source; this keeps the node
		// safe against a store that does not, at the price of one extra Claim when the cap was not
		// needed. It cannot cover a write that lands only AFTER its error answer has been handled
		// here — that case rests on the store's rule, and behind it on the log's epoch fence.
		//
		// A Claim still in flight has not told us its expiry yet, and the store may have taken it
		// first and this Renew second. So the cap is left on the record for its answer too (claimed).
		if landed {
			if until.Before(rec.held) {
				rec.held = until
			}
			if rec.claiming && (rec.ceil.IsZero() || until.Before(rec.ceil)) {
				rec.ceil = until
			}
			rec.extendMaybe(until)
		}
		if rec.token != j.token {
			// Released, lost or re-granted while the Renew was in flight: the newer record is the
			// truth and this answer is about a lease it has already replaced.
			continue
		}
		if a.err == nil && a.ok && a.lease.Token != j.token {
			// The store renewed a LATER grant of ours than the one we know: a Claim that landed and
			// whose answer was lost, after the lease lapsed and maybe served another node in between.
			// That is a new term, and this node has not fenced or rebuilt the room under it. So the old
			// one stops being served here, and the next request's Claim starts the new one properly.
			rec.held = time.Time{}
			stats.Unknown++
			continue
		}
		switch {
		case a.err != nil:
			stats.Unknown++ // maybe already widened to until above; held stays as confirmed
		case !a.ok:
			stats.Lost++
			r.dropTermLocked(j.roomID)
		default:
			stats.Renewed++
			rec.pauses[claims] = pause{} // the table answers
			held := a.lease.Expiry       // the caller's own now+ttl (requirement 3 on coord.Coordinator)
			if !j.limit.IsZero() && j.limit.Before(held) {
				held = j.limit
			}
			if held.After(rec.held) {
				rec.held = held
			}
			rec.extendMaybe(a.lease.Expiry)
		}
	}
	r.mu.Unlock()

	stats.Ended = r.checkOwners(ctx, checks, now, checkFor)

	r.mu.Lock()
	defer r.mu.Unlock()
	r.renewTotals.add(stats)
	return stats
}

// inUseLocked is the rooms a renewal pass is for, sorted: those with a live stream, and those that are being read from
// the log. A read that takes longer than the lease would otherwise end with a term that is over, and be for nothing.
// Caller must hold r.mu.
func (r *Runtime) inUseLocked() []string {
	rooms := sortedKeys(r.active)
	for roomID, rec := range r.owned {
		if rec.loading && r.active[roomID] == nil {
			rooms = append(rooms, roomID)
		}
	}
	slices.Sort(rooms)
	return rooms
}

// check is a room this node streams but no longer holds, and the streams the question is about.
type check struct {
	roomID string
	set    *streamSet
}

// checkOwners asks the directory about each room and ends the streams of those that are not this
// node's any more (see RenewOwned), returning how many. It spends at most bound on asking, if that is
// not 0. Caller holds passMu.
func (r *Runtime) checkOwners(ctx context.Context, checks []check, now time.Time, bound time.Duration) int {
	if len(checks) == 0 {
		return 0
	}
	if bound > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, bound)
		defer cancel()
	}
	// Start where the last pass ran out of time, or rooms late in the order would never be asked about
	// while earlier ones do not answer.
	first, _ := slices.BinarySearchFunc(checks, r.checkFrom, func(c check, from string) int {
		return strings.Compare(c.roomID, from)
	})
	checks = slices.Concat(checks[first:], checks[:first])

	over := make([]bool, len(checks)) // the directory answered, and it is not this node's
	skipped := make([]bool, len(checks))
	r.forEachBounded(len(checks), func(i int) {
		if ctx.Err() != nil {
			skipped[i] = true
			return
		}
		lease, ok, err := r.coord.Current(ctx, checks[i].roomID, now)
		over[i] = err == nil && (!ok || lease.Owner != r.nodeID)
	})
	r.checkFrom = ""
	if i := slices.Index(skipped, true); i >= 0 {
		r.checkFrom = checks[i].roomID
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	ended := 0
	for i, c := range checks {
		// Skip a stale question too: the room re-taken meanwhile (a request claimed it, or has a
		// Claim in flight whose answer settles whose room it is), or the streams it was about
		// already gone.
		rec := r.owned[c.roomID]
		claiming := rec != nil && rec.claiming
		if over[i] && !claiming && !r.holdsLocked(c.roomID, now) && r.active[c.roomID] == c.set {
			r.endStreamsLocked(c.roomID)
			ended++
		}
	}
	return ended
}

// streamSet is the live Tail/TailEphemeral streams on one room, from the first one opened until none
// is left or this node learns that its ownership has ended. ended is closed then; every stream in the
// set returns why (ErrNotOwner, mostly), and streams opened later join a fresh set.
type streamSet struct {
	n     int
	ended chan struct{}
	why   error         // what each stream returns; set before ended is closed
	given atomic.Uint64 // the furthest any Tail in the set has read; see ensureRoom
}

// gave records that a Tail read up to room_seq seq.
func (s *streamSet) gave(seq uint64) {
	for {
		was := s.given.Load()
		if seq <= was || s.given.CompareAndSwap(was, seq) {
			return
		}
	}
}

// openStream admits a Tail/TailEphemeral stream: it confirms ownership exactly like a write and
// registers the stream, so renewal passes keep the room's lease while it is open. The stream must
// return the set's why when its ended channel closes, and every successful openStream must be paired
// with closeStream.
func (r *Runtime) openStream(ctx context.Context, roomID string) (*streamSet, error) {
	var set *streamSet
	err := r.patiently(ctx, func() error {
		return r.confirm(ctx, roomID, func() {
			set = r.active[roomID]
			if set == nil {
				set = &streamSet{ended: make(chan struct{})}
				r.active[roomID] = set
			}
			set.n++
			r.reportMissingRenewalLocked(roomID)
		})
	})
	return set, err
}

// reportMissingRenewalLocked reports, once per runtime, a stream opened while nothing renews the
// leases of rooms that only readers hold: the renewal loop is not running and the caller has not
// said it drives RenewOwned itself. Without it such a room lapses one lease TTL after its last write,
// and another node can take it while this one keeps streaming it. Caller must hold r.mu.
func (r *Runtime) reportMissingRenewalLocked(roomID string) {
	if r.manualRenewal || r.renewalReported || r.loopRunning.Load() {
		return
	}
	r.renewalReported = true
	r.logger.Error("roomruntime: a stream opened but the lease renewal loop is not running; "+
		"call Start after New. "+
		"Rooms held only by readers will lapse one lease TTL after their last write",
		slog.String("node", r.nodeID), slog.String("room", roomID), slog.Duration("lease_ttl", r.ttl))
}

func (r *Runtime) closeStream(roomID string, set *streamSet) {
	r.mu.Lock()
	defer r.mu.Unlock()
	set.n--
	if set.n == 0 && r.active[roomID] == set {
		delete(r.active, roomID)
	}
}

// endStreamsLocked ends every stream on the room: this node's ownership of it is over (the store
// said so, the log refused it, it was released, or the node is shutting down). Each stream returns
// ErrNotOwner, which the gateway answers by re-resolving the owner and re-subscribing from its
// cursor — rather than trailing the new owner through the log poll, up to a poll late, with its
// ephemerals silently gone. A lapse alone, with the store unreachable, does NOT end them (see
// RenewOwned). Caller must hold r.mu.
func (r *Runtime) endStreamsLocked(roomID string) { r.endStreamsForLocked(roomID, termEnded(roomID)) }

// endStreamsForLocked is endStreamsLocked with another reason: every stream returns why.
func (r *Runtime) endStreamsForLocked(roomID string, why error) {
	if set := r.active[roomID]; set != nil {
		set.why = why
		close(set.ended)
		delete(r.active, roomID)
	}
}

// termEnded is what a stream returns when this node's ownership of its room ends under it.
func termEnded(roomID string) error {
	return fmt.Errorf("%w: this node's ownership of %q ended", ErrNotOwner, roomID)
}

// forEachBounded calls fn(0..n-1) with at most leaseParallelism calls in flight, returning when all
// have. With a parallelism of 1 it runs them in order on the caller's goroutine.
func (r *Runtime) forEachBounded(n int, fn func(i int)) {
	p := min(r.leaseParallelism, n)
	if p <= 1 {
		for i := range n {
			fn(i)
		}
		return
	}
	next := make(chan int)
	var wg sync.WaitGroup
	for range p {
		wg.Go(func() {
			for i := range next {
				fn(i)
			}
		})
	}
	for i := range n {
		next <- i
	}
	close(next)
	wg.Wait()
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}
