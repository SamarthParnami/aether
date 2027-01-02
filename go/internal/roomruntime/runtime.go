// Package roomruntime is the room owner: it wires the pure roomcore reducer to the durable
// log (logstore) and the delivery bus (fanout) to serve the write journey.
//
// The journey for a durable commit is: confirm ownership → dedup → assign room_seq → APPEND
// to the log and only then ("ack-after-persist") → fan out the committed event. The fan-out
// IS the ack: the event carries the originator's client_seq, so the sender recognizes its own
// commit coming back. A room's state is reconstructed by replaying its log, so any node can
// rebuild it — the basis of failover.
//
// Ownership (two layered guards):
//   - Soft: before serving a room a Runtime confirms a coord lease (claim-or-renew). A node
//     that cannot hold the lease refuses to act as owner (ErrNotOwner) and drops its in-memory
//     copy of the room. This avoids wasted work and lets a survivor take over once the dead
//     owner's lease lapses, rebuilding state from the log.
//   - Hard: the durable log refuses a deposed owner's writes even if its lease belief is wrong.
//     Every grant carries a fencing token that rises on each takeover. Before a node serves a room
//     under a new token it raises the log's fencing epoch to it (logstore.Fence), and every Append
//     carries the token, so once the new owner has fenced, the old one can write NOTHING
//     (logstore.ErrFenced) — not even the next room_seq, which the conditional Append
//     (logstore.ErrConflict) alone would still accept while the new owner has not written yet.
//     A frozen owner that wakes mid-commit after a takeover is the case this exists for.
//
// Lease renewal has two halves. Every Commit/Join/Broadcast/stream open claims-or-renews the lease
// on the request path ("claim-on-serve"), and a per-ROOM background loop (Start, or RenewOwned
// driven by a simulator) extends the lease of every held room that has a live stream on it, via
// coord.Renew — which cannot take a room. So a room is pinned while anyone is reading it, and a room
// nobody reads or writes lets its lease lapse (the log is the truth; whoever next touches the room
// re-homes it): rooms are classes, and classes end.
package roomruntime

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/fanout"
	"github.com/SamarthParnami/aether/go/internal/logstore"
)

// defaultLeaseTTL is the lease lifetime used when WithLeaseTTL is not supplied: 6s, renewed every
// TTL/3 = 2s by the background loop (Start). That is 01-design-backbone.md §6.4's "renew ~2s, expire
// ~6s", and the node binary's AETHER_LEASE_TTL default, so a runtime built without options agrees
// with the one the binary builds.
//
// It must stay comfortably above the renewal interval plus the worst inter-node clock skew and pause:
// a lease survives two missed renewals with 2s of absolute slack left, and skew and GC pauses consume
// absolute time, not a fraction of the TTL.
//
// CLOCK-SKEW SLO: every node's wall clock within 250ms of its time source, so any two nodes within
// 500ms of each other. Two bounds set it (07-design-placement.md §11.3, point 11): the soft guard
// holds only while skew < TTL/2 (3s; past that a deposed owner can serve from acquire's fast path
// until the log refuses it), and a single missed renewal costs no failover only while skew plus the
// coord call bound < TTL/3 (2s). Alert on the node's NTP offset (node_exporter
// node_timex_offset_seconds, or chrony's): warn above 100ms, page above 250ms or when unsynchronised,
// and drain the node rather than keep it serving. The bounds scale with the TTL; raise it before
// tolerating more skew.
//
// COST AND FAILOVER pull opposite ways. Each read-held room costs one conditional coord write per
// renewal interval whether or not anyone writes — at 6s, 0.5 writes/s, ≈$0.0011 per class-hour at
// DynamoDB on-demand's ≈$0.625 per million writes (list price, to verify per region) — and a crashed
// owner's rooms stay unroutable for up to one TTL. docs/09-cost.md (#70) prices the choice at its
// 1,000-class load: 6s ≈$230/month, 10s ≈$138, 4s ≈$345. $92/month for 4s less freeze on every crash
// is the cheap side of that trade, so 6s it is.
//
// The renewal is per ROOM, which is what keeps that line small. The per-subscriber Tail tick it
// replaced claimed once per READER per 3s poll: 500 rooms × 30 watchers is 15,000 Claims every 3s,
// ≈$8.1k/month around the clock, against ≈$400 for this loop on the same 500 rooms (≈$270 at a 3s
// interval). And a request on a held room skips the store while more than TTL/2 is left (acquire), so
// the hot paths — a cursor Broadcast above all — cost no lease writes. A per-NODE lease would make the
// cost O(nodes) rather than O(rooms); not taken here, since it needs a way to hand ONE room over.
const defaultLeaseTTL = 6 * time.Second

// defaultTailPollInterval is the coarse backstop at which Tail re-reads the durable log even with
// no fan-out wake. It is the correctness FLOOR beneath the wake buses (the local in-memory bus now;
// a shared Redis fan-out later): re-reading the log — which is independent of any bus — keeps a
// reader correct, with bounded staleness, whenever wakes don't arrive: a re-home (the new owner's
// commits fire ITS bus), a cross-node subscriber, a dropped pub/sub message, or a full Redis
// outage. The wake is the fast path; the poll only governs the degraded case, so it is deliberately
// coarse.
//
// COST: it is still per stream. Every poll and every commit wake is one strongly consistent log Query
// PER SUBSCRIBER, and docs/09-cost.md (#70) puts that at ≈$1,213/month at its 1,000-class load. One
// shared reader per (node, room), handing events to every local stream, reads once per wake or tick
// instead — ≈$39/month, same events, same order. That is the next change to Tail.
//
// It is kept below the lease TTL (New caps it at TTL/3): after a re-home this poll is how a reader on
// the old node learns of the new owner's writes, and it should never be the slowest step of recovery.
const defaultTailPollInterval = 3 * time.Second

// ErrNotOwner is returned by Commit/Join when this node does not hold the room's ownership
// lease — another node is the live owner. The caller (gateway) should route to the real owner
// or retry after the lease lapses; it must not treat the operation as applied.
var ErrNotOwner = errors.New("roomruntime: not the room owner")

// ErrCoordUnavailable wraps a failure to READ OR WRITE the coordinator — the store did not answer,
// so ownership is unknown (see coord.Coordinator). It exists so the RPC layer can render it as
// UNAVAILABLE (transient, retryable) rather than INTERNAL (a bug): #51 made the distinction
// available at the coord interface, and without a sentinel it is lost again one layer up, leaving
// every store brownout reported to clients as an internal error.
var ErrCoordUnavailable = errors.New("roomruntime: coordinator unavailable")

// ErrZeroToken is returned when the coordinator grants a lease at token 0. The token is the log's
// fencing epoch, and 0 is the epoch of a log nobody has fenced: a term at 0 would fence nothing.
// Tokens start at 1 (coord.Lease), so this is a broken coordinator adapter — a bug, reported as
// such (INTERNAL), and nothing is served under that grant.
var ErrZeroToken = errors.New("roomruntime: coordinator granted token 0")

// ErrDraining and ErrAtCapacity are REFUSALS, not ownership verdicts: this node could serve the
// room and is choosing not to. They are distinct from ErrNotOwner because the caller must do
// something different with them — ErrNotOwner says "go find the owner", these say "go find ANOTHER
// node", and once placement exists that means advancing to the next-ranked candidate rather than
// re-resolving the directory and arriving back here.
//
// Both gate ADMISSION only. A room this node already owns keeps being served until it is explicitly
// Released, or draining would cut live sessions the instant preStop fired instead of handing them
// over, and a capacity limit would evict rooms rather than decline new ones.
var (
	// ErrDraining is returned when this node is shutting down and no longer accepts new rooms. Set
	// by preStop BEFORE the rooms are released — the ordering is load-bearing (see SetDraining).
	ErrDraining = errors.New("roomruntime: node is draining")

	// ErrAtCapacity is returned when this node already owns WithMaxRooms rooms. A genuine
	// load-shedding valve: without it the placement function's opinion is the only thing bounding a
	// node's room count, and a hash is not aware of load.
	ErrAtCapacity = errors.New("roomruntime: node is at room capacity")
)

// defaultLeaseParallelism bounds how many coord calls a renewal pass or Shutdown keeps in flight at
// once. Serial is too slow at node scale (500 rooms at 5ms is 2.5s — most of a renewal interval, and
// all of a drain budget); unbounded would aim a burst of one request per room at a store that may
// be the thing struggling.
const defaultLeaseParallelism = 16

// defaultRebuildParallelism bounds how many rooms a node reads from the log at once (ensureRoom). A node that is
// handed the rooms of one that died gets them all within seconds, and without a bound holds all their logs in
// memory at the same time, on top of its own rooms, until it dies too and hands on both. A rebuild reads the newest
// snapshot and the events after it, about 100 or 1 MiB of them: mostly some 100 KB, and a few MB where the events are
// big. Nothing bounds the state of a room, though.
//
// Here rooms do wait for each other, which pause.go avoids for the calls that need no memory: if reads hang, a healthy
// room can wait for a place for as long as they do. With 64 rooms hanging for 2 s at a time it waited up to 2 s, with 128
// up to 5 s. It is not lower because a takeover waits for it too. At 10 ms a room, 32 at once are 3,000 rooms a second.
// On a store that takes 400 ms a call they are 40, and 250 rooms take 6 s.
const defaultRebuildParallelism = 32

// leaseRecord is what this node knows about its lease on one room. Two instants rather than one,
// because an unanswered coord call leaves the truth between them:
//
//   - held: CONFIRMED — the store granted (Claim/Renew returned true) a lease to this node that runs
//     until here. Only this makes the node act as owner (holdsLocked) and count toward the cap.
//   - maybe: the lease MIGHT run until here (>= held), because a Claim or Renew that did not answer
//     may still have landed. Shutdown releases every record with now < maybe — a no-op at the store
//     if we never got it, and the only way to hand it back at once if we did — and the record is
//     dropped once now passes maybe, since then no lease of ours can be left.
type leaseRecord struct {
	token uint64 // fencing token of the last confirmed grant; 0 if never confirmed
	// fenced is the token the log was last fenced at by this node. The room is served only while
	// fenced == token: a new grant (another term) must raise the log's epoch before anything is
	// read or written under it. Zero after ErrFenced, so a term the log refused is never served.
	fenced uint64
	// was is how far the copy of the room had got that this node dropped last, until the next one is
	// built: a log shorter than that has started over.
	was   uint64
	held  time.Time // confirmed expiry; zero if never confirmed
	maybe time.Time // latest instant a lease of ours could still be live
	// releasing: a Release is in flight or did not answer. The node has stopped serving the room, so it
	// is never treated as held or renewed again until a new Claim wins, and Shutdown retries the release.
	releasing bool
	// claiming: a Claim is in flight (acquire), sent under the room's lock but not under r.mu. The
	// record stays put until it answers: it is what counts the claim against WithMaxRooms and what
	// makes Shutdown wait for it, so a lease it may be about to win is never stranded.
	claiming bool
	// The next three are about that Claim only; admit sets them afresh for each one.
	//
	// The Claim and a pass's Renews race at the store, and where the last write wins either may be the
	// one that stuck. So while both are out, neither answer may raise held past the EARLIER of the two
	// expiries they asked for, whichever answer comes first. asked is what the Claim asked for: it caps
	// a Renew of a pass that began after it (renewOwned). ceil is the earliest expiry asked for by a
	// Renew that landed, or may have, while the Claim was out: it caps the Claim's answer (claimed).
	asked, ceil time.Time
	// lost is the token of a term a pass has learned is over while the Claim was out. If the Claim's
	// answer names that term (or an older one), it was granted before the loss, and is worth nothing.
	lost uint64
	// snap is what is known of the room's snapshots (snapshot.go). Set with each copy of the room.
	snap snapRecord
	// pauses: the room's requests do not ask a store again for a moment when it does not answer (pause.go).
	pauses [storeCalls]pause
}

// Runtime owns a set of rooms on this node. Ownership is enforced per room via the coord
// lease; a Runtime serves only rooms whose lease it currently holds.
type Runtime struct {
	nodeID   string
	addr     string // this node's dialable RPC address, published with each lease claim
	log      logstore.LogStore
	fanout   fanout.Fanout
	efanout  fanout.EphemeralFanout // best-effort ephemeral tier (cursors/presence/…), separate bus
	coord    coord.Coordinator
	now      func() time.Time
	ttl      time.Duration
	tailPoll time.Duration // Tail log re-read interval (bounded staleness when wakeups are missing)

	// mu guards every map and flag below. It is held for map work only, NEVER across a store call:
	// one slow call would otherwise stall every room on the node, and cap the whole node's commits at
	// one per round trip to the log.
	//
	// What serializes a room is its own lock (lockRoom), held across that room's store calls. The
	// order is room lock, then mu. Two things follow for anyone changing this file:
	//   - state read under mu may be stale by the time the store has answered. Under the room lock only
	//     a renewal pass, a prune and Shutdown's flags can have changed it, so the paths below check
	//     again where that matters (servesLocked);
	//   - a *roomcore.Room is touched only under its room's lock; mu guards the map, not the room.
	mu    sync.Mutex
	locks map[string]*roomLock // rooms somebody is working on or waiting for; see roomlock.go
	rooms map[string]*roomCopy

	// owned maps a room to what this node knows about its lease on it. It is NOT the same as rooms:
	// a conflicted append drops the in-memory room while the lease may still be held, so tracking
	// ownership separately is what lets Shutdown release everything it actually owns. Invariant:
	// every key of rooms is a key of owned, so pruning owned bounds rooms too.
	//
	// The expiries, rather than a bare set, are what make it mean "currently owns". A lease that
	// simply LAPSES from inactivity must stop counting, or WithMaxRooms becomes a lifetime counter:
	// rooms are classes and classes end, so a node serving 500 rooms one after another (never more
	// than one at a time) would refuse everything afterwards, holding zero live leases. Lapsed
	// records are dropped by every renewal pass (RenewOwned) and on the capped admission path.
	owned map[string]*leaseRecord
	// active holds the live Tail/TailEphemeral streams per room (see streamSet). It is what a renewal pass renews
	// for: a room with a reader is being served even if nobody writes, and a room with neither
	// readers nor writers is a class that has ended. Kept apart from owned because a stream can
	// outlive ownership (a placement loser keeps reading the shared log correctly).
	active map[string]*streamSet

	// startedOver holds when this node saw a room's log start over (noteStartedOverLocked), for
	// startOverMemory. The readers it sends away come back with cursors of the old log, and by then the
	// new one may have passed them, so the numbers alone would not tell.
	startedOver map[string]time.Time

	newTicker        func(time.Duration) Ticker
	leaseParallelism int
	logger           *slog.Logger

	// loopRunning mirrors "the renewal loop is started" for readers that hold mu but not loopMu.
	// manualRenewal says the caller drives RenewOwned itself (the test-only WithManualRenewal), on a clock that
	// stands still while a request runs, so that none may wait for it (patiently); and
	// renewalReported that the missing loop has been reported (see reportMissingRenewalLocked).
	loopRunning     atomic.Bool
	manualRenewal   bool
	renewalReported bool
	renewTotals     RenewCounters // every pass's RenewStats, summed (guarded by mu)

	// passMu makes renewal passes take turns (RenewOwned). Two passes in flight at once could land
	// their Renews in one order and apply the answers in the other, which defeats the cap on belief.
	// Taken before mu, never while holding it.
	passMu sync.Mutex
	// checkFrom is the room the next pass's directory checks start at (checkOwners); guarded by passMu.
	checkFrom string

	// loopMu guards the background renewal loop's lifecycle. Separate from mu because Stop waits for
	// the loop, and the loop's pass takes mu.
	loopMu   sync.Mutex
	loopStop context.CancelFunc
	loopDone chan struct{}
	// closed is set by Shutdown. It makes acquire refuse, which is load-bearing: acquire CLAIMS,
	// so without it any request still in flight would instantly re-take a room we just released.
	closed bool
	// draining is set by SetDraining (preStop). Unlike closed it is reversible and refuses only NEW
	// rooms, so a node keeps serving what it owns while it hands them over one at a time.
	draining bool
	// maxRooms caps how many rooms this node will take on; 0 means unlimited.
	maxRooms int
	// presence is the owner's presence table and its timers (presence.go).
	presence presenceState
	// snaps writes the rooms' snapshots (snapshot.go).
	snaps snapshotter
	// rebuilds has one place for each room that is being read from the log (ensureRoom).
	rebuilds chan struct{}
	// stopping is closed when closed is set, for those who wait for something else than a lock.
	stopping    chan struct{}
	storeTotals StoreCounters // guarded by mu
}

// Option configures a Runtime. Unset options fall back to single-node defaults: a private
// in-memory coordinator, node id "local", the wall clock, and defaultLeaseTTL.
type Option func(*Runtime)

// WithNodeID sets this node's lease-owner identity. Each node in a cluster needs a distinct id, and
// so does each START of a process: the binary suffixes the pod name with a random per-start id.
// Reusing an id across a restart defeats fencing. A holder's re-claim keeps the lease token, so the
// restarted process would serve under its predecessor's token, and a predecessor that froze and then
// woke up would write at an epoch the log still accepts (see coord's package doc).
func WithNodeID(id string) Option { return func(r *Runtime) { r.nodeID = id } }

// WithAddr sets this node's dialable RPC address, published into the lease on each claim so the
// directory can route gateways to the owner. Defaults to "" (single-node / tests don't route): an
// empty addr is a deliberately NON-routable owner, so the gateway's router must treat an empty
// Lease.Addr as "no owner" and re-resolve, turning a misconfigured node (forgot WithAddr) into a
// fast re-resolve rather than a silent black hole.
func WithAddr(addr string) Option { return func(r *Runtime) { r.addr = addr } }

// WithCoordinator injects the shared ownership coordinator. Nodes that can contend for the
// same room must share one coordinator (in prod, the DynamoDB-backed impl).
func WithCoordinator(co coord.Coordinator) Option { return func(r *Runtime) { r.coord = co } }

// WithEphemeralFanout injects the bus for the best-effort ephemeral tier (Broadcast /
// TailEphemeral). Defaults to a private in-memory bus. In a cluster every node serving a given
// room must reach the same ephemeral bus (the shared Redis pub/sub impl) for cross-node delivery,
// exactly as the durable fan-out does.
func WithEphemeralFanout(ef fanout.EphemeralFanout) Option {
	return func(r *Runtime) { r.efanout = ef }
}

// WithClock injects the clock used to drive lease expiry. Defaults to time.Now; tests pass a
// virtual clock so failover timing is deterministic.
func WithClock(now func() time.Time) Option { return func(r *Runtime) { r.now = now } }

// WithLeaseTTL sets the lease lifetime acquired on each claim/renew. A non-positive ttl is IGNORED:
// every lease would be born expired, and the renewal loop's TTL/3 ticker would panic.
func WithLeaseTTL(ttl time.Duration) Option {
	return func(r *Runtime) {
		if ttl > 0 {
			r.ttl = ttl
		}
	}
}

// WithMaxRooms caps the number of rooms this node will own at once; beyond it, acquiring a NEW room
// returns ErrAtCapacity while rooms already owned keep being served. Zero (the default) is
// unlimited, which is the Phase-1 behaviour, and so is any NEGATIVE n — the gate is "n > 0", so a
// computed cap that comes out below zero disables the cap rather than refusing everything. Stated
// because refusing everything is the other plausible reading, and WithTailPollInterval documents
// its own non-positive case.
//
// This is the only backpressure a node has against placement. The placement function distributes by
// hash, which knows nothing about load — so a room that is unusually expensive, or a fleet that has
// just lost half its nodes, would otherwise pile onto whoever the hash names with no way to say no.
func WithMaxRooms(n int) Option { return func(r *Runtime) { r.maxRooms = n } }

// WithTailPollInterval sets how often Tail re-reads the log absent a fan-out wakeup — the bound on
// read staleness when the room is served by a node that isn't being woken (e.g. after a re-home).
// Defaults to defaultTailPollInterval. A non-positive d is IGNORED: the poll is the correctness
// floor and must not be disabled, and time.NewTicker would panic on it. A d at or above the lease
// TTL is capped at TTL/3 (see defaultTailPollInterval) — the default too, under a short TTL.
func WithTailPollInterval(d time.Duration) Option {
	return func(r *Runtime) {
		if d > 0 {
			r.tailPoll = d
		}
	}
}

// WithRebuildParallelism bounds how many rooms the node reads from the log at once. Less than 1 is ignored.
// Defaults to defaultRebuildParallelism.
func WithRebuildParallelism(n int) Option {
	return func(r *Runtime) {
		if n >= 1 {
			r.rebuilds = make(chan struct{}, n)
		}
	}
}

// New returns a Runtime backed by the given log and fan-out bus. Without options it is a
// self-contained single-node owner (private coordinator) — every room it touches is its own.
func New(log logstore.LogStore, fo fanout.Fanout, opts ...Option) *Runtime {
	r := &Runtime{
		nodeID:   "local",
		log:      log,
		fanout:   fo,
		efanout:  fanout.NewMemoryEphemeral(),
		coord:    coord.NewMemory(),
		now:      time.Now,
		ttl:      defaultLeaseTTL,
		tailPoll: defaultTailPollInterval,
		locks:    map[string]*roomLock{},
		rooms:    map[string]*roomCopy{},
		owned:    map[string]*leaseRecord{},
		active:   map[string]*streamSet{},

		startedOver:      map[string]time.Time{},
		newTicker:        newRealTicker,
		leaseParallelism: defaultLeaseParallelism,
		rebuilds:         make(chan struct{}, defaultRebuildParallelism),
		stopping:         make(chan struct{}),
		logger:           slog.Default(),
	}
	r.initSnapshots()
	for _, opt := range opts {
		opt(r)
	}
	if r.tailPoll >= r.ttl {
		r.tailPoll = max(r.ttl/3, 1)
	}
	r.initPresence()
	return r
}

// Commit processes a durable commit and returns the committed Event.
//
//   - applied:  a new commit — assigned room_seq, persisted, and fanned out (event != nil).
//   - !applied: a duplicate (replayed) commit — ignored, exactly-once (event == nil, err == nil).
//   - err:      ErrNotOwner if this node does not hold the room lease, or if the log has fenced it
//     out (a newer owner took over; the error then also matches logstore.ErrFenced and nothing
//     was written). Otherwise persistence failed: on a sequence conflict the in-memory room is
//     dropped so it rebuilds from the log, and on an unknown outcome the next request looks there
//     whether the event landed. While a store does not answer, a request may get the error of an
//     earlier one, or wait a moment before it makes its call (pause.go).
//   - ErrEventBodyTooLarge: the body is over protocol.MaxEventBodyBytes. Definite, and refused
//     before anything is touched, the room's lock included (see limits.go).
//
// Error precedence, in logstore.Append's order: a dead ctx first (its error, whatever else is wrong
// with the commit), then the definite refusal of the commit itself (ErrEventBodyTooLarge), then the
// ownership guards — ErrNotOwner from the lease, then the log's ErrFenced before ErrConflict.
func (r *Runtime) Commit(
	ctx context.Context, roomID, clientID string, clientSeq uint64, body *aetherv1.EventBody, opts ...CommitOption,
) (*aetherv1.Event, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if err := checkEventBody(body); err != nil {
		return nil, false, err
	}
	var co commitOptions
	for _, opt := range opts {
		opt(&co)
	}
	var ev *aetherv1.Event
	var snap *snapshot
	err := r.patiently(ctx, func() (err error) {
		ev, snap, err = r.persist(ctx, roomID, clientID, clientSeq, body, co)
		return err
	})
	applied := ev != nil
	if applied {
		// Fan-out is the ack — published OUTSIDE the room's lock on purpose. Subscriber handlers run
		// synchronously, so publishing under it would let a slow subscriber stall the room, and would
		// deadlock a subscriber that calls back into Commit/Join (the lock is non-reentrant).
		r.fanout.Publish(roomID, ev)
		r.leaveForRemoved(roomID, body)
		r.writeSnapshot(snap)
	}
	return ev, applied, err
}

// persist runs the durable critical section under the room's lock and returns the committed event
// without publishing it (the caller publishes after unlocking), or nil for a duplicate. With it comes a
// snapshot of the room if one is due, which the caller writes.
func (r *Runtime) persist(
	ctx context.Context, roomID, clientID string, clientSeq uint64, body *aetherv1.EventBody, co commitOptions,
) (*aetherv1.Event, *snapshot, error) {
	unlock, err := r.lockRequest(ctx, roomID)
	if err != nil {
		return nil, nil, err
	}
	defer unlock()

	token, err := r.acquire(ctx, roomID)
	if err != nil {
		return nil, nil, err
	}
	room, err := r.ensureRoom(ctx, roomID, token)
	if err != nil {
		return nil, nil, err
	}

	if err := admitted(room, roomID, co.participantID); err != nil {
		return nil, nil, err
	}
	ev, ok := room.Next(clientID, clientSeq, body)
	if !ok {
		return nil, nil, nil // duplicate — already applied
	}
	// roomcore is room-agnostic, so the Event it builds has no room_id. Stamp it here, before the
	// append, so the stored event — and therefore every replay, Tail and client delivery — names its
	// room. A connection may join several rooms; a client must not have to guess. (~room-id bytes
	// per stored event; negligible next to the 1 KB write-unit rounding.)
	ev.RoomId = roomID

	// Ack-after-persist: the event is real only once the durable, conditional append wins. It is
	// written at this term's token, so a successor that has fenced the log refuses it. That is the
	// token acquire returned, not whatever the record says now: a renewal pass may have learned
	// meanwhile that the term is over, and the log is what decides whether this write still counts.
	if err := r.paused(roomID, logWrites); err != nil {
		return nil, nil, err
	}
	if err := r.log.Append(ctx, roomID, ev.GetRoomSeq(), token, ev); err != nil {
		return nil, nil, r.appendFailed(ctx, roomID, ev, err)
	}
	r.mu.Lock()
	r.noteLocked(ctx, roomID, logWrites, nil)
	room.follow(ev)
	r.mu.Unlock()
	return ev, r.snapshotIfDue(roomID, token, room.Room, ev), nil
}

// Join returns the room's current materialized state for catch-up: the latest room_seq and a
// snapshot a joining client adopts before applying any newer events. (Client-id assignment
// and the gap replay belong to the gateway/SDK, layered on later.)
//
// Join takes the ownership lease exactly like a write (claim-on-serve: a node can only
// materialize a room it owns). Two consequences for the caller: a gateway MUST route Join to
// the room's current owner (coord.Current) and never fan a join to an arbitrary node, or an
// idle bystander would seize ownership just by being asked to read; and concurrent joins to a
// quiet (unowned) room can briefly bounce ownership — each re-claims, the loser gets
// ErrNotOwner and retries. Acceptable for Phase 1; the gateway's owner-routing makes it a
// non-issue in practice.
//
// With ForClient, the result also carries that client's dedup mark (Joined.LastClientSeq).
func (r *Runtime) Join(ctx context.Context, roomID string, opts ...JoinOption) (joined *aetherv1.Joined, err error) {
	err = r.patiently(ctx, func() (err error) {
		joined, err = r.join(ctx, roomID, opts...)
		return err
	})
	return joined, err
}

func (r *Runtime) join(ctx context.Context, roomID string, opts ...JoinOption) (*aetherv1.Joined, error) {
	unlock, err := r.lockRequest(ctx, roomID)
	if err != nil {
		return nil, err
	}
	defer unlock()

	token, err := r.acquire(ctx, roomID)
	if err != nil {
		return nil, err
	}
	var jo joinOptions
	for _, opt := range opts {
		opt(&jo)
	}
	if jo.checkCopy {
		if err := r.dropStaleCopy(ctx, roomID, jo.head); err != nil {
			return nil, err
		}
	}
	room, err := r.ensureRoom(ctx, roomID, token)
	if err != nil {
		return nil, err
	}
	if err := admitted(room, roomID, jo.participantID); err != nil {
		return nil, err
	}
	// A COPY of the state — never hand out the room's live, mutable one, or a later
	// Commit's fold would race (fatal concurrent map read/write) a caller still reading it, and
	// the snapshot wouldn't actually be pinned at CurrentSeq.
	seq := room.Seq()
	joined := &aetherv1.Joined{
		RoomId:     roomID,
		CurrentSeq: seq,
		Snapshot:   &aetherv1.Snapshot{RoomSeq: seq, State: room.CopyState()},
	}
	if jo.clientID != "" {
		// Read together with the state, under the room's lock (held across Apply+Append), so the
		// mark counts exactly the commits folded into it.
		joined.LastClientSeq = room.Mark(jo.clientID)
	}
	return joined, nil
}

// JoinOption configures a single Join.
type JoinOption func(*joinOptions)

type joinOptions struct {
	clientID      string
	participantID string
	checkCopy     bool
	head          uint64 // with checkCopy
}

// ForClient makes Join report clientID's dedup high-water mark as of the snapshot. The caller must
// pass an id it derived itself (the gateway's HMAC id), never one a client supplied: the mark tells
// the client which of its commits are already durable. An empty id reports 0.
func ForClient(clientID string) JoinOption { return func(o *joinOptions) { o.clientID = clientID } }

// CheckCopy makes Join compare this node's copy of the room with the log first, one small read more at most. A
// copy is normally as good as the log, because only the owner writes; but a room that expired while it
// was open is gone from the log and still in the copy, until the next write finds out.
//
// It is for the Join of a client whose cursor Reaches says no to, and head is what Reaches said. The log is
// asked again only if the copy is ahead of that, which it may well be: others have written since. So a
// class that comes back after a start-over does not queue for one read each in the room's lock.
func CheckCopy(head uint64) JoinOption {
	return func(o *joinOptions) { o.checkCopy, o.head = true, head }
}

// dropStaleCopy drops this node's copy of the room if the log, last seen at head, is shorter than it.
// Caller must hold the room's lock, and not r.mu.
func (r *Runtime) dropStaleCopy(ctx context.Context, roomID string, head uint64) error {
	r.mu.Lock()
	room := r.rooms[roomID]
	r.mu.Unlock()
	if room == nil || head >= room.Seq() {
		return nil
	}
	head, err := r.log.Head(ctx, roomID)
	if err != nil {
		return err
	}
	if head < room.Seq() {
		r.mu.Lock()
		delete(r.rooms, roomID)
		r.noteStartedOverLocked(roomID, room.Seq(), head)
		r.mu.Unlock()
	}
	return nil
}

// Reaches says whether a client can go on from its cursor in the room's log, and how far the log is. It
// cannot if the events after the cursor are no longer kept (the log is compacted below its snapshots). It
// cannot if the log is shorter, nor if this node has seen the room start over lately: the cursor may
// then be of the old log, however far the new one has got. Only a snapshot is safe then. It asks the
// log, not this node's copy, so it needs no ownership and does not wait for the room.
func (r *Runtime) Reaches(ctx context.Context, roomID string, cursor uint64) (head uint64, ok bool, err error) {
	head, err = r.log.Head(ctx, roomID)
	if err != nil {
		return 0, false, err
	}
	if cursor < head { // at the head, where most are, there is nothing to read and so nothing to ask
		floor, err := r.log.Floor(ctx, roomID)
		if err != nil {
			return 0, false, err
		}
		if cursor < floor {
			return head, false, nil
		}
	}
	// After the read: this node notes a start-over before it writes to the new log, so a head that has
	// anything of its writing in it comes with the note.
	r.mu.Lock()
	defer r.mu.Unlock()
	if at, noted := r.startedOver[roomID]; noted && r.now().Before(at.Add(startOverMemory)) {
		return head, false, nil
	}
	return head, head >= cursor, nil
}

// LogMark stands for the log the room has now, as far as this node can tell: 0 until it sees the room start
// over, and then another number for each time. Ask before you read what the mark is to be of: a stream from
// there is then refused if the room started over at any time in between (WithLogMark).
func (r *Runtime) LogMark(roomID string) uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	if at, noted := r.startedOver[roomID]; noted && r.now().Before(at.Add(startOverMemory)) {
		return uint64(at.UnixNano()) //nolint:gosec // only ever compared
	}
	return 0
}

// startOverMemory is how long a node remembers that a room started over. Readers who were connected are
// back within seconds. It is longer for those whose device was asleep, at the price of a snapshot for
// every resume of that one room in the meantime.
const startOverMemory = time.Hour

// noteStartedOverLocked records that the room's log, which had reached had, is at has now, and ends the
// room's streams: their cursors are of the log that is gone. It comes before this node writes anything
// to the new log. Caller must hold r.mu.
func (r *Runtime) noteStartedOverLocked(roomID string, had, has uint64) {
	r.startedOver[roomID] = r.now()
	r.endStreamsForLocked(roomID, fmt.Errorf("room %q was at %d, its log is at %d: %w",
		roomID, had, has, logstore.ErrCursorAhead))
}

// SetDraining marks this node as accepting no NEW rooms (or clears that). Rooms already owned are
// unaffected and keep being served until Released, so a drain is a handover rather than a cut.
//
// Reversible on purpose, unlike Shutdown's closed: a preStop that is cancelled (a rolling deploy
// aborted, a failed health check that recovers) must be able to put the node back into service
// without restarting it.
//
// The preStop ORDER is load-bearing and silently wrong if reversed:
//
//	cancel and wait for any in-flight Register → stop the heartbeat loop → Deregister →
//	  wait 4× view refresh → SetDraining(true) → Release each room → exit
//
// A heartbeat can no longer undo the drain: membership.Registry.Heartbeat only extends a live,
// undrained epoch, so one that lands after Deregister — and one is in flight by construction,
// because Deregister is mandated to run while the node still serves — is refused by the store.
// Reviving a node is Register's job alone, which is why an in-flight Register must be cancelled
// AND waited for before Deregister: one that lands afterwards publishes the node again. Stopping
// the heartbeat loop before Deregister is still the order, so the loop does not report the drain
// it is about to see (ErrNotRegistered) as a lost registration. If Deregister itself returns
// membership.ErrSuperseded, look at the registration it carries: at this node's own address, a
// Register the lifecycle gave up on still landed, so deregister the epoch it names; at any other
// address, another process holds the id and the drain must touch nothing. Never "Register again
// to learn the epoch" — that would overwrite another process's row. See membership.Registry.
//
// Deregistering first is what makes the drain converge. Because a node is gateway + owner in one
// binary, a gateway holding a slightly stale fleet view can still rank this pod first — and if the
// rooms were released before the view caught up, that gateway would place them straight back onto
// the pod that is exiting. The wait covers the staleness; draining covers whatever slips through it.
//
// A room whose Claim was already on its way to the store when this is called may still be admitted.
// It is owned like any other from then on, and Shutdown hands it back.
func (r *Runtime) SetDraining(draining bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.draining = draining
}

// Release gracefully relinquishes ownership of a room (e.g. on a planned shutdown) so a
// survivor can take over immediately instead of waiting out the lease TTL. The in-memory room
// is dropped; a later request re-homes it (re-claiming if the room is still free).
//
// A non-nil error means the lease may still be held: the room stays unroutable until the TTL
// lapses rather than re-homing at once. Worth logging at the call site — silently discarding it
// is how a rolling deploy quietly turns into a TTL of dead rooms. The node stops serving the room
// either way, keeps it out of renewal, and a later Shutdown retries the release.
//
// It holds the room's lock across the store call, so it waits for the request in flight on the room
// (ctx bounds the wait) and no request can re-claim the room between our decision and the store's,
// which would leave us believing we own a lease the store has just handed back. Other rooms carry on.
func (r *Runtime) Release(ctx context.Context, roomID string) error {
	unlock, err := r.lockRoom(ctx, roomID)
	if err != nil {
		r.mu.Lock()
		r.stopServingLocked(roomID)
		r.mu.Unlock()
		return coordErr(ctx, "release", roomID, err)
	}
	defer unlock()

	r.mu.Lock()
	r.stopServingLocked(roomID) // whatever the store says
	r.mu.Unlock()
	if err := r.coord.Release(ctx, roomID, r.nodeID); err != nil {
		return coordErr(ctx, "release", roomID, err)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.owned, roomID)
	return nil
}

// stopServingLocked ends this node's service of a room it is handing back or has been refused:
// the materialized copy goes, its streams end, and the lease record, if there is one, stays only
// so that a release that does not answer can be retried. Caller must hold r.mu.
func (r *Runtime) stopServingLocked(roomID string) {
	delete(r.rooms, roomID)
	r.endStreamsLocked(roomID)
	if rec := r.owned[roomID]; rec != nil {
		rec.releasing = true
	}
}

// Shutdown relinquishes EVERY room this node owns and permanently stops it taking on more. It is
// the planned-departure path — SIGTERM on a rolling deploy, a scale-down, a drained node — and it
// is what turns "up to one lease TTL of unroutable rooms" into "a survivor can claim immediately".
// That matters because the TTL, not the placement decision, dominates re-ownership latency: the
// directory keeps naming a departed owner until its lease lapses.
//
// Order is load-bearing. `closed` is set BEFORE releasing, because acquire claims: a Commit or
// Join arriving between the release and process exit would otherwise re-take the very room we just
// handed over, and the survivor would lose it again. Once closed, acquire returns ErrNotOwner —
// which is not a white lie but the literal truth after the release, and every caller already
// handles it by re-resolving the owner.
//
// Idempotent. Safe to call with rooms still materialized; they are dropped.
//
// STREAMS: every stream still open on the node ends here with ErrNotOwner. In the node binary there
// are none left by then: its drain closes the clients gradually and stops the RPC server first, which
// cancels every stream (node/drain.go). Release ends the streams of the one room it hands over, so a
// drain that released rooms one at a time would move each room's readers to its new owner as it goes;
// nothing does that today.
//
// Every room is attempted even if one release fails; the failures are joined and returned, so a
// single unreachable-store room cannot strand the rest of the node's leases. A room whose release
// failed stays recorded, so calling Shutdown again RETRIES it — a nil from a retry means the leases
// really were handed back, not that the first attempt forgot them.
//
// The releases go out up to WithLeaseParallelism at a time: one store round-trip per room serially
// would spend the drain budget on latency rather than on rooms. Each takes its room's lock first, so
// it waits for the request in flight on that room (ctx bounds the wait). That is what covers a Claim
// already on its way to the store: its room is recorded before it is sent (admit), so it is on the
// list here, and released after it is granted rather than before. Nothing can claim a room after
// that, because closed is set first. Waiting takes up none of the parallelism, and the idle rooms go
// first: rooms stuck in the store cost the others nothing.
// The background renewal loop is stopped (and waited for) before any release goes out.
//
// PASS A FRESH, BOUNDED CONTEXT — never the signal context. The canonical wiring is a trap:
//
//	ctx, _ := signal.NotifyContext(context.Background(), syscall.SIGTERM)
//	<-ctx.Done()      // ctx is now CANCELLED
//	rt.Shutdown(ctx)  // every coord.Release fails; every lease strands for a full TTL
//
// That is this method's entire reason for existing, undone on every rolling deploy — and the rooms
// are already dropped locally by the time the error comes back, so there is nothing left to retry
// with. Use context.WithTimeout(context.Background(), …) sized under the lease TTL instead.
func (r *Runtime) Shutdown(ctx context.Context) error {
	r.mu.Lock()
	if !r.closed {
		close(r.stopping)
	}
	r.closed = true
	for _, roomID := range sortedKeys(r.active) {
		r.endStreamsLocked(roomID)
	}
	r.stopPresenceLocked()
	r.mu.Unlock()

	// After closed (so the loop cannot be restarted) and before any release (so it cannot renew a
	// lease we are handing back — harmless, since Renew cannot take a room, but wasted round-trips).
	r.Stop()
	defer r.stopSnapshots(ctx) // last: no lease waits for it

	r.mu.Lock()
	// Drop records no lease of ours can still be behind: Release on them is a no-op, but against a
	// durable coordinator it is still a round-trip, and the shutdown path is where the timeout is
	// tightest. pruneLocked drops their materialized rooms too.
	r.pruneLocked(r.now())
	rooms := sortedKeys(r.owned)
	for _, roomID := range rooms {
		delete(r.rooms, roomID) // closed: nothing is served any more, whatever the releases say
	}
	r.mu.Unlock()

	// coord.Release is a no-op unless this node is the current holder, so releasing a room whose
	// lease we already lost (or never got — an unanswered Claim) cannot revoke anyone else's claim.
	errs := make([]error, len(rooms))
	busy := make([]bool, len(rooms))
	r.forEachBounded(len(rooms), func(i int) {
		unlock, ok := r.tryLockRoom(rooms[i])
		if !ok {
			busy[i] = true
			return
		}
		defer unlock()
		errs[i] = r.coord.Release(ctx, rooms[i], r.nodeID)
	})
	var waiting sync.WaitGroup
	calls := make(chan struct{}, r.leaseParallelism)
	for i := range rooms {
		if !busy[i] {
			continue
		}
		waiting.Go(func() {
			unlock, err := r.lockRoom(ctx, rooms[i])
			if err != nil {
				errs[i] = err
				return
			}
			defer unlock()
			calls <- struct{}{}
			defer func() { <-calls }()
			errs[i] = r.coord.Release(ctx, rooms[i], r.nodeID)
		})
	}
	waiting.Wait()

	r.mu.Lock()
	defer r.mu.Unlock()
	var failed []error
	for i, roomID := range rooms {
		if errs[i] == nil {
			delete(r.owned, roomID)
			continue
		}
		if rec := r.owned[roomID]; rec != nil {
			rec.releasing = true // keep it: the next Shutdown retries it
		}
		failed = append(failed, coordErr(ctx, "release", roomID, errs[i]))
	}
	return errors.Join(failed...)
}

// coordErr labels a failed coord call. If the CALLER's context is done, the failure is the
// caller giving up, not the store failing: it is returned without ErrCoordUnavailable so it keeps
// its own meaning (Canceled / DeadlineExceeded) on the wire, instead of being reported — and
// possibly retried — as a coordinator outage. Anything else, including an adapter's own per-call
// timeout firing under a still-live caller context, is the store not answering.
func coordErr(ctx context.Context, op, roomID string, err error) error {
	if cerr := ctx.Err(); cerr != nil {
		// Wrap the caller's own ctx error too: an adapter that returns a plain store error after the
		// caller gave up (an SDK throttle racing the cancel) must still read as CANCELED /
		// DEADLINE_EXCEEDED on the wire, not fall through to INTERNAL.
		return fmt.Errorf("coord %s %q: %w: %w", op, roomID, cerr, err)
	}
	return fmt.Errorf("%w: %s %q: %w", ErrCoordUnavailable, op, roomID, err)
}

// holdsLocked reports whether this node holds a LIVE, CONFIRMED lease on the room. A lapsed record
// is not ownership — the room is free for anyone, including a draining node that must not take it
// back — and neither is one whose claim went unanswered or whose release is pending.
// Caller must hold r.mu.
func (r *Runtime) holdsLocked(roomID string, now time.Time) bool {
	rec, ok := r.owned[roomID]
	return ok && !rec.releasing && now.Before(rec.held)
}

// pruneLocked drops every record no lease of ours can still be behind (now >= maybe), together with
// its materialized room, and returns how many it dropped. A lapsed lease needs no Release, so
// dropping the record loses nothing Shutdown would have done; and a materialized copy of a room we
// no longer own is one a later takeover would have to distrust anyway. A record with a Claim in
// flight stays: that claim may be winning the room. Caller must hold r.mu.
func (r *Runtime) pruneLocked(now time.Time) int {
	n := 0
	for roomID, rec := range r.owned {
		if !rec.claiming && !now.Before(rec.maybe) {
			delete(r.owned, roomID)
			delete(r.rooms, roomID)
			n++
		}
	}
	for roomID, at := range r.startedOver {
		if !now.Before(at.Add(startOverMemory)) {
			delete(r.startedOver, roomID)
		}
	}
	return n
}

// heldCountLocked is the number of rooms this node ACTUALLY owns right now, plus those it has asked
// the store for and not heard back about — what a capacity cap has to be measured against. Claims on
// different rooms run side by side, so without the second part any number of them could pass the cap
// together. Caller must hold r.mu.
func (r *Runtime) heldCountLocked(now time.Time) int {
	n := 0
	for roomID, rec := range r.owned {
		if rec.claiming || r.holdsLocked(roomID, now) {
			n++
		}
	}
	return n
}

// acquire confirms this node holds the room's ownership lease, claiming it if the room is free
// or expired and renewing it if already held with TTL/2 or less left (more than that, and the
// confirmed lease is used as it is — no store call). On failure another node is the live owner: the
// stale in-memory room is dropped and ErrNotOwner returned. It returns the term's fencing token,
// which every write under this call must carry.
//
// Caller must hold the room's lock, and not r.mu: the Claim and the Fence are store calls.
//
// The granted lease is recorded in owned: its expiry (a capacity cap has to count live leases, not
// rooms ever touched) and its fencing token. A renewal pass uses the token to tell "the record I
// renewed" from "a newer grant that replaced it while the Renew was in flight"; and a token this
// node has not served under yet starts a new term, which must fence the log before anything is read
// or written (see the package doc).
func (r *Runtime) acquire(ctx context.Context, roomID string) (token uint64, err error) {
	token, now, claim, err := r.admit(roomID)
	if err != nil {
		return 0, err
	}
	if claim {
		lease, ok, err := r.coord.Claim(ctx, roomID, r.nodeID, r.addr, now, r.ttl)
		if token, err = r.claimed(ctx, roomID, lease, ok, err); err != nil {
			return 0, err
		}
	}
	return token, r.fence(ctx, roomID, token)
}

// admit is acquire's decision before any store call: serve the room under the token of the lease
// already held (claim false), refuse it, or go and claim it. Before a claim it records the room as
// possibly ours, because from the moment the call is sent it may be.
func (r *Runtime) admit(roomID string) (token uint64, now time.Time, claim bool, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	now = r.now()
	// A shut-down node must never re-claim. Shutdown released these rooms so a survivor could take
	// them immediately; claiming again here would snatch one straight back.
	if r.closed {
		return 0, now, false, ErrNotOwner
	}
	if r.freshLocked(roomID, now) {
		return r.owned[roomID].token, now, false, nil
	}
	// Admission gates apply only to rooms this node does not already hold. Serving an owned room is
	// never refused: draining hands rooms over one at a time (a blanket refusal would cut every live
	// session the moment preStop fired), and a capacity cap declines new work rather than evicting
	// existing work.
	if !r.holdsLocked(roomID, now) {
		// A new ownership term starts with an empty presence table: one kept from an earlier term
		// missed every beat sent to the owner in between and would declare those people gone.
		r.dropPresenceLocked(roomID)
		if r.draining {
			return 0, now, false, ErrDraining
		}
		if r.maxRooms > 0 {
			r.pruneLocked(now)
			if r.heldCountLocked(now) >= r.maxRooms {
				return 0, now, false, ErrAtCapacity
			}
		}
	}
	// There is no such pause while the lease still runs: see claimed.
	if err := r.pausedLocked(roomID, claims, now); err != nil {
		return 0, now, false, err
	}
	rec := r.recordLocked(roomID)
	rec.claiming, rec.asked, rec.ceil, rec.lost = true, now.Add(r.ttl), time.Time{}, 0
	rec.extendMaybe(rec.asked)
	return 0, now, true, nil
}

// freshLocked reports whether the room can be served from what the store already told us, without
// asking it again: a held lease with more than TTL/2 left. This is what keeps the hot paths free of
// lease writes — Broadcast carries every cursor move and presence ping, and a Claim is one conditional
// write each. The background loop renews a room that has readers every TTL/3, so it never gets here
// with TTL/2 or less left; a room with only writers is extended by the first request past the halfway
// mark, at most one Claim per TTL/2. Serving on a confirmed, unexpired lease is the same belief the
// renewal loop acts on; the log's fence is the backstop if that belief is wrong. This is what puts the
// clock-skew SLO at TTL/2 (defaultLeaseTTL): a node whose clock runs further ahead than that could
// take the room while this one still calls it fresh, and the log's fence is then what refuses this
// node's writes. It says nothing about the fence itself: see servesLocked. Caller must hold r.mu.
func (r *Runtime) freshLocked(roomID string, now time.Time) bool {
	return r.holdsLocked(roomID, now) && r.owned[roomID].held.Sub(now) > r.ttl/2
}

// servesLocked reports whether this node still serves the room under the term token names: the log
// is fenced at it, and nobody has learned since that the term is over (a renewal pass the store
// refused, a prune, a release, Shutdown). It is what a request checks again after a store call before
// it leaves anything behind in the maps. Caller must hold r.mu.
func (r *Runtime) servesLocked(roomID string, token uint64) bool {
	rec := r.owned[roomID]
	return !r.closed && rec != nil && !rec.releasing && token != 0 && rec.token == token && rec.fenced == token
}

// claimed applies the answer to acquire's Claim and returns the granted token.
func (r *Runtime) claimed(
	ctx context.Context, roomID string, lease coord.Lease, ok bool, err error,
) (uint64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	// Under the room's lock with claiming set, nothing drops the record (pruneLocked, dropTermLocked).
	rec := r.owned[roomID]
	rec.claiming = false
	if err != nil {
		// The store did not answer, so we do NOT know we lost the room. Keep the materialized copy
		// and surface the failure as itself: returning ErrNotOwner here would tell the gateway to
		// go find the "real" owner, turning a coord brownout into a re-home storm aimed at the
		// store that is already failing. Ambiguity freezes.
		//
		// We do not know we WON it either — the write may have landed and only the answer been
		// lost. So the room stays recorded as possibly ours until now+ttl (not held: nothing is
		// served on it), which is what makes Shutdown release it rather than strand it for a full TTL.
		err = coordErr(ctx, "claim", roomID, err)
		if r.holdsLocked(roomID, r.now()) {
			// The lease still runs. This does not count towards a pause, so that the room can go on asking and the
			// lease does not run out (pause.go).
			return 0, r.askAgain(err)
		}
		r.noteLocked(ctx, roomID, claims, err)
		return 0, err
	}
	r.noteLocked(ctx, roomID, claims, nil)
	if !ok {
		delete(r.rooms, roomID) // we no longer own it; don't serve from a stale copy
		delete(r.owned, roomID)
		r.endStreamsLocked(roomID)
		return 0, ErrNotOwner
	}
	if rec.lost != 0 && lease.Token <= rec.lost {
		// Granted before a pass learned that this very term is over (dropTermLocked): old news.
		// Nothing is held; the record stays until maybe, in case there is a lease of ours after all.
		return 0, ErrNotOwner
	}
	if rec.token != lease.Token {
		// A new term — the first grant, or the lease lapsed and was taken again (by anyone, us
		// included) since. A copy materialized under the old term may be missing whatever the
		// owners in between wrote, so it is dropped and rebuilt from the log after the fence. The
		// presence table goes with it, as in admit: this node may have believed it held the room all
		// along (a slow clock) and still have missed the beats sent to the owner in between.
		r.dropCopyLocked(roomID)
		r.dropPresenceLocked(roomID)
		// A snapshot of the old term may still be on its way. It is none of this one's (writeSnapshot).
		rec.snap = snapRecord{}
	}
	rec.token, rec.held, rec.releasing = lease.Token, lease.Expiry, false
	if !rec.ceil.IsZero() && rec.ceil.Before(rec.held) {
		rec.held = rec.ceil
	}
	rec.extendMaybe(lease.Expiry)
	if r.closed {
		// Shutdown began while the Claim was out. It is waiting for this room's lock, and hands the
		// lease back as soon as this request lets go.
		return 0, ErrNotOwner
	}
	return lease.Token, nil
}

// confirm runs then, under r.mu, once this node is confirmed to own the room: what a Broadcast and a
// stream open need, neither of which touches the room's state. A room held on a fresh lease and
// already fenced needs no store call, so it does not wait for the room's lock either: a cursor must
// not queue behind a slow commit in its own room.
func (r *Runtime) confirm(ctx context.Context, roomID string, then func()) error {
	fast := func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		if !r.freshLocked(roomID, r.now()) || !r.servesLocked(roomID, r.owned[roomID].token) {
			return false
		}
		then()
		return true
	}
	if fast() {
		return nil
	}

	unlock, err := r.lockRequest(ctx, roomID)
	if err != nil {
		return err
	}
	defer unlock()
	token, err := r.acquire(ctx, roomID)
	if err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.servesLocked(roomID, token) {
		return termEnded(roomID)
	}
	then()
	return nil
}

// fence makes sure the log has been fenced at this term's token before anything is served under it.
// From the moment the fence lands every older term's write is refused, so the Read that rebuilds the
// room (ensureRoom, after this) sees everything a predecessor will ever write. Once per term — one
// store write per takeover, not per request. While the log does not answer, the room's requests try
// again, a cursor included, one after the other under the room's lock and with pauses that grow
// (pause.go); other rooms do not notice. Caller must hold the room's lock, and not r.mu.
func (r *Runtime) fence(ctx context.Context, roomID string, token uint64) error {
	if token == 0 {
		// 0 is the log's epoch before any fence, and "never fenced" here: a term at token 0 would
		// count as fenced without a Fence, and write at an epoch every older writer still passes.
		// The coordinator contract starts tokens at 1 (coord/dynamo refuses to hand out a 0), so
		// this is a broken adapter. Serve nothing, and say so.
		return fmt.Errorf("%w: room %q granted at token 0, which cannot fence the log", ErrZeroToken, roomID)
	}
	r.mu.Lock()
	rec := r.owned[roomID]
	done := rec != nil && rec.token == token && rec.fenced == token
	r.mu.Unlock()
	if done {
		return nil
	}
	if err := r.paused(roomID, logWrites); err != nil {
		return err
	}
	if err := r.log.Fence(ctx, roomID, token); err != nil {
		if errors.Is(err, logstore.ErrFenced) {
			// The log already carries a higher epoch than the lease we hold. Either a successor
			// fenced it — our belief is stale — or the coordinator's tokens went backwards; serving
			// would be unsafe either way.
			return r.deposed(ctx, roomID, err)
		}
		// Unknown outcome. The lease is ours, but nothing is served until a fence lands; the next
		// request retries it (Fence is idempotent at an equal epoch).
		err = fenceErr(ctx, roomID, token, err)
		r.note(ctx, roomID, logWrites, err)
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.noteLocked(ctx, roomID, logWrites, nil)
	if rec := r.owned[roomID]; rec != nil && rec.token == token {
		rec.fenced = token
	}
	return nil
}

// fenceErr wraps a Fence whose outcome is unknown. It reads as the log being unavailable
// (logstore.ErrUnavailable, so UNAVAILABLE on the wire: retry), whatever the adapter returned, unless
// the caller's own context is done, which reads as that. A plain store error would otherwise fall
// through to INTERNAL, which says "bug" about what is a store that did not answer, and which
// clients do not retry. ErrTooOld is the exception: the store did answer, definitely, that the room's
// events have expired, and a retry gets the same answer.
func fenceErr(ctx context.Context, roomID string, epoch uint64, err error) error {
	switch {
	case ctx.Err() != nil:
		return fmt.Errorf("fence %q at epoch %d: %w: %w", roomID, epoch, ctx.Err(), err)
	case errors.Is(err, logstore.ErrUnavailable), errors.Is(err, logstore.ErrTooOld):
		return fmt.Errorf("fence %q at epoch %d: %w", roomID, epoch, err)
	default:
		return fmt.Errorf("fence %q at epoch %d: %w: %w", roomID, epoch, logstore.ErrUnavailable, err)
	}
}

// deposed ends this node's term on a room the log has fenced it out of: a newer owner has
// raised the room's epoch, so nothing this term writes can land. The node stops serving the room,
// stops renewing it, and hands the lease back — dropping only the in-memory copy would leave it
// renewing a lease it can no longer use, with the directory still naming it, so the gateway would
// re-resolve onto it forever. Normally the lease is already someone else's and the Release is a
// no-op at the store; if it does not answer, the record stays as releasing so Shutdown retries it.
//
// The returned error matches both ErrNotOwner (what the caller acts on: re-resolve and retry; the
// write did not land) and the store's cause. Caller must hold the room's lock, and not r.mu.
func (r *Runtime) deposed(ctx context.Context, roomID string, cause error) error {
	r.mu.Lock()
	r.stopServingLocked(roomID)
	rec := r.owned[roomID]
	if rec != nil {
		rec.fenced = 0 // never serve this term again, even if a re-claim gets the same token
	}
	r.mu.Unlock()
	if rec == nil {
		return fmt.Errorf("%w: %w", ErrNotOwner, cause)
	}
	if err := r.coord.Release(ctx, roomID, r.nodeID); err != nil {
		// Reported, not wrapped: the caller's action is ErrNotOwner's, whatever the store said, so
		// the release error must not also match ErrCoordUnavailable.
		return fmt.Errorf("%w: %w (release: %s)", ErrNotOwner, cause, err.Error())
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.owned, roomID)
	return fmt.Errorf("%w: %w", ErrNotOwner, cause)
}

// dropTermLocked forgets a lease the store says this node does not hold, and ends the room's service.
// If a Claim is in flight the record itself stays, emptied of the lost term: the claim may be winning
// the room back, and Shutdown must still find it. Caller must hold r.mu.
func (r *Runtime) dropTermLocked(roomID string) {
	delete(r.rooms, roomID)
	r.endStreamsLocked(roomID)
	rec := r.owned[roomID]
	if rec == nil || !rec.claiming {
		delete(r.owned, roomID)
		return
	}
	*rec = leaseRecord{claiming: true, asked: rec.asked, maybe: rec.maybe, lost: rec.token}
}

// recordLocked returns the room's lease record, creating an empty one. Caller must hold r.mu.
func (r *Runtime) recordLocked(roomID string) *leaseRecord {
	rec := r.owned[roomID]
	if rec == nil {
		rec = &leaseRecord{}
		r.owned[roomID] = rec
	}
	return rec
}

// extendMaybe moves the record's "possibly held until" instant later, never earlier.
func (l *leaseRecord) extendMaybe(t time.Time) {
	if t.After(l.maybe) {
		l.maybe = t
	}
}

// ensureRoom returns the in-memory room, rebuilding it from the durable log (restore) on first access. The
// copy is kept only for the term it was read in: if the term ended while the log was being read,
// the answer is ErrNotOwner, so rooms never holds a room owned does not. Caller must hold the room's
// lock, and not r.mu, with token from acquire.
//
// A copy that may lack its last event (roomCopy.unsure) first catches up. Of the rooms that have no copy, no more
// than WithRebuildParallelism are read at once; the others wait, as long as their callers do.
func (r *Runtime) ensureRoom(ctx context.Context, roomID string, token uint64) (*roomCopy, error) {
	r.mu.Lock()
	room := r.rooms[roomID]
	unsure := room != nil && room.unsure
	r.mu.Unlock()
	if room != nil && !unsure {
		return room, nil
	}
	if err := r.paused(roomID, logReads); err != nil {
		return nil, err
	}
	if room != nil {
		ok, err := r.catchUp(ctx, roomID, token, room)
		if err != nil {
			return nil, err
		}
		if ok {
			return room, nil
		}
	}
	select {
	case r.rebuilds <- struct{}{}:
		defer func() { <-r.rebuilds }()
	case <-r.stopping:
		return nil, ErrNotOwner // and Shutdown can have the room's lock
	case <-ctx.Done():
		return nil, fmt.Errorf("waiting to read room %q from the log: %w", roomID, ctx.Err())
	}
	r.mu.Lock()
	var given uint64 // how far this node's readers are. Taken before the read: the log only grows.
	if set := r.active[roomID]; set != nil {
		given = set.given.Load()
	}
	r.mu.Unlock()
	room, snap, err := r.restore(ctx, roomID)
	r.note(ctx, roomID, logReads, err)
	if err != nil {
		return nil, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.servesLocked(roomID, token) {
		return nil, termEnded(roomID)
	}
	rec := r.owned[roomID]
	if had := max(given, rec.was); room.Seq() < had {
		// The log is shorter than what this node has had from it, in its last copy or for its readers:
		// the room expired while it was open, and starts over.
		r.noteStartedOverLocked(roomID, had, room.Seq())
	}
	rec.was = 0
	snap.writing = rec.snap.writing
	rec.snap = snap
	r.rooms[roomID] = room
	r.storeTotals.Rebuilds++
	return room, nil
}
