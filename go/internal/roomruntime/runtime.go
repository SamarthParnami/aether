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
//   - Hard: the durable log's conditional Append (logstore.ErrConflict) still fails a write
//     from a stale owner even if the lease is briefly wrong — the backstop against split-brain.
//     The log also offers epoch fencing (logstore.ErrFenced), but this package does not use it
//     yet: it writes at epoch 0, so only the room_seq condition is in force. Passing the lease
//     token as the epoch is a separate change.
//
// Lease renewal here is "claim-on-serve": each Commit/Join renews the lease, so a busy room
// stays owned and a quiet one's lease lapses (acceptable — the log is the truth; whoever next
// touches the room re-homes it). A background renewal loop (keeping quiet rooms pinned, reading
// a monotonic clock per the coord package note) is layered on later.
package roomruntime

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/fanout"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/roomcore"
)

// defaultLeaseTTL is the lease lifetime used when WithLeaseTTL is not supplied. It must be
// comfortably larger than the renewal interval (defaultTailPollInterval, which is what renews a
// read-held room) and the max inter-node clock skew.
//
// 01-design-backbone.md §6.4 specifies "renew ~2s, expire ~6s"; these are 3s/10s. The trade is a
// slower failover floor bought for DOUBLE THE ABSOLUTE SLACK after a missed renewal — TTL minus two
// renewal intervals is 4s here against §6.4's 2s — which is what matters, because GC pauses and
// clock skew consume absolute time, not a fraction of the TTL. (The renew-to-expiry ratio is
// incidentally slightly lower, 0.30 against 0.33; it is not the quantity doing the work.) Noted
// because §6.4's numbers are the ones a reader will check this constraint against.
const defaultLeaseTTL = 10 * time.Second

// defaultTailPollInterval is the coarse backstop at which Tail re-reads the durable log even with
// no fan-out wake. It is the correctness FLOOR beneath the wake buses (the local in-memory bus now;
// a shared Redis fan-out later): re-reading the log — which is independent of any bus — keeps a
// reader correct, with bounded staleness, whenever wakes don't arrive: a re-home (the new owner's
// commits fire ITS bus), a cross-node subscriber, a dropped pub/sub message, or a full Redis
// outage. The wake is the fast path; the poll only governs the degraded case, so it is deliberately
// coarse — cheap per stream at watcher scale.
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

	// A single Runtime-wide mutex serializes all rooms, and is held across the durable append
	// — a deliberate single-node Phase-1 simplification. Per-room serialization (a per-room
	// lock or owner-actor goroutine) replaces it when this is sharded/scaled. Fan-out already
	// happens outside the lock (see Commit) so subscribers can't stall or deadlock it.
	mu    sync.Mutex
	rooms map[string]*roomcore.Room

	// owned maps a room to the EXPIRY of the lease this node holds on it. It is NOT the same as
	// rooms: a conflicted append drops the in-memory room while the lease may still be held, so
	// tracking ownership separately is what lets Shutdown release everything it actually owns.
	//
	// The expiry, rather than a bare set, is what makes it mean "currently owns". Entries are only
	// removed by an explicit Release or a lost Claim, so a lease that simply LAPSES from inactivity
	// leaves its entry behind — harmless while the map was only a release list, and wrong the
	// moment WithMaxRooms counts it. Rooms are classes and classes end, so on a lifetime counter a
	// node serving 500 rooms one after another (never more than one at a time) would refuse
	// everything afterwards, permanently, holding zero live leases.
	owned map[string]time.Time
	// closed is set by Shutdown. It makes acquire refuse, which is load-bearing: acquire CLAIMS,
	// so without it any request still in flight would instantly re-take a room we just released.
	closed bool
	// draining is set by SetDraining (preStop). Unlike closed it is reversible and refuses only NEW
	// rooms, so a node keeps serving what it owns while it hands them over one at a time.
	draining bool
	// maxRooms caps how many rooms this node will take on; 0 means unlimited.
	maxRooms int
}

// Option configures a Runtime. Unset options fall back to single-node defaults: a private
// in-memory coordinator, node id "local", the wall clock, and defaultLeaseTTL.
type Option func(*Runtime)

// WithNodeID sets this node's lease-owner identity. Each node in a cluster needs a distinct id.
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

// WithLeaseTTL sets the lease lifetime acquired on each claim/renew.
func WithLeaseTTL(ttl time.Duration) Option { return func(r *Runtime) { r.ttl = ttl } }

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
// floor and must not be disabled, and time.NewTicker would panic on it.
func WithTailPollInterval(d time.Duration) Option {
	return func(r *Runtime) {
		if d > 0 {
			r.tailPoll = d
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
		rooms:    map[string]*roomcore.Room{},
		owned:    map[string]time.Time{},
	}
	for _, opt := range opts {
		opt(r)
	}
	return r
}

// Commit processes a durable commit and returns the committed Event.
//
//   - applied:  a new commit — assigned room_seq, persisted, and fanned out (event != nil).
//   - !applied: a duplicate (replayed) commit — ignored, exactly-once (event == nil, err == nil).
//   - err:      ErrNotOwner if this node does not hold the room lease; otherwise persistence
//     failed. On a sequence conflict the in-memory room is dropped so it rebuilds from the log
//     (a conflict means this node is not really the owner).
//   - ErrEventBodyTooLarge: the body is over protocol.MaxEventBodyBytes. Definite, and refused
//     before anything is touched (see limits.go).
//
// Error precedence, in logstore.Append's order: a dead ctx first (its error, whatever else is wrong
// with the commit), then the definite refusal of the commit itself (ErrEventBodyTooLarge), then the
// ownership guards — ErrNotOwner from the lease, then the log's ErrFenced before ErrConflict.
func (r *Runtime) Commit(
	ctx context.Context, roomID, clientID string, clientSeq uint64, body *aetherv1.EventBody,
) (*aetherv1.Event, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if err := checkEventBody(body); err != nil {
		return nil, false, err
	}
	ev, applied, err := r.commitLocked(ctx, roomID, clientID, clientSeq, body)
	if applied {
		// Fan-out is the ack — published OUTSIDE the lock on purpose. Subscriber handlers run
		// synchronously, so publishing under r.mu would let a slow subscriber stall every room
		// and would deadlock a subscriber that calls back into Commit/Join (mutex is non-reentrant).
		r.fanout.Publish(roomID, ev)
	}
	return ev, applied, err
}

// commitLocked runs the durable critical section under the lock and returns the committed
// event without publishing it (the caller publishes after unlocking).
func (r *Runtime) commitLocked(
	ctx context.Context, roomID, clientID string, clientSeq uint64, body *aetherv1.EventBody,
) (*aetherv1.Event, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if err := r.acquire(ctx, roomID); err != nil {
		return nil, false, err
	}
	room, err := r.ensureRoom(ctx, roomID)
	if err != nil {
		return nil, false, err
	}

	ev, ok := room.Apply(clientID, clientSeq, body)
	if !ok {
		return nil, false, nil // duplicate — already applied
	}
	// roomcore is room-agnostic, so the Event it builds has no room_id. Stamp it here, before the
	// append, so the stored event — and therefore every replay, Tail and client delivery — names its
	// room. A connection may join several rooms; a client must not have to guess. (~room-id bytes
	// per stored event; negligible next to the 1 KB write-unit rounding.)
	ev.RoomId = roomID

	// Ack-after-persist: the event is real only once the durable, conditional append wins.
	// Epoch 0 keeps today's behaviour: no room is fenced above 0 yet.
	// TODO: pass the lease token as the fencing epoch (and Fence on claim) once acquire threads it.
	if err := r.log.Append(ctx, roomID, ev.GetRoomSeq(), 0, ev); err != nil {
		delete(r.rooms, roomID) // stale/lost ownership — discard so the next access rebuilds
		return nil, false, err
	}
	return ev, true, nil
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
func (r *Runtime) Join(ctx context.Context, roomID string, opts ...JoinOption) (*aetherv1.Joined, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if err := r.acquire(ctx, roomID); err != nil {
		return nil, err
	}
	room, err := r.ensureRoom(ctx, roomID)
	if err != nil {
		return nil, err
	}
	// Snapshot() returns a CLONE — never hand out the room's live, mutable state, or a later
	// Commit's fold would race (fatal concurrent map read/write) a caller still reading it, and
	// the snapshot wouldn't actually be pinned at CurrentSeq.
	snap := room.Snapshot()
	joined := &aetherv1.Joined{
		RoomId:     roomID,
		CurrentSeq: snap.RoomSeq,
		Snapshot:   &aetherv1.Snapshot{RoomSeq: snap.RoomSeq, State: snap.State},
	}
	var jo joinOptions
	for _, opt := range opts {
		opt(&jo)
	}
	if jo.clientID != "" {
		// Read from the SAME snapshot as the state, under r.mu (held across Apply+Append), so the
		// mark counts exactly the commits folded into snap.RoomSeq.
		joined.LastClientSeq = snap.Dedup[jo.clientID]
	}
	return joined, nil
}

// JoinOption configures a single Join.
type JoinOption func(*joinOptions)

type joinOptions struct{ clientID string }

// ForClient makes Join report clientID's dedup high-water mark as of the snapshot. The caller must
// pass an id it derived itself (the gateway's HMAC id), never one a client supplied: the mark tells
// the client which of its commits are already durable. An empty id reports 0.
func ForClient(clientID string) JoinOption { return func(o *joinOptions) { o.clientID = clientID } }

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
//	  wait 2× view refresh → SetDraining(true) → Release each room → exit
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
// is how a rolling deploy quietly turns into a TTL of dead rooms.
func (r *Runtime) Release(ctx context.Context, roomID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.releaseLocked(ctx, roomID)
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
// SCOPE: this releases leases. It does NOT tear down in-flight Tail/Subscribe streams — those end
// when the RPC server's context is cancelled (http.Server.Shutdown), which is the binary's job and
// lands with cmd/.
//
// UNRESOLVED, and P9 must settle it rather than inherit it. The note here used to say the two are
// sequenced "stop the RPC server, then Shutdown the runtime", on the grounds that a stream
// outliving the release keeps reading from a node that no longer owns the room. That justification
// now contradicts the one Tail's renewal relies on: a reader may outlive the release and stay
// correct, because reads come from the shared log rather than from ownership
// (TestTailPollSurvivesReHome). Both orderings have a cost:
//
//   - server first: leases are still held when the server stops, so every disconnected gateway
//     re-resolves onto a directory still naming this pod, dials a dead address and backs off until
//     Release lands or the TTL lapses — a reconnect storm aimed at a node that is already gone;
//   - release first: gateways that re-resolve land on a live new owner, and existing readers keep
//     working off the shared log until the pod actually dies.
//
// Either way nothing ends reader streams DURING the drain, so they all disconnect at once when the
// process exits — a synchronised reconnect for every reader on the node, which is the shape of
// event a drain exists to avoid. Staggering it needs something to cancel per-room stream contexts
// once ownership has moved, which Runtime does not track today.
// Every room is attempted even if one release fails; the failures are joined and returned, so a
// single unreachable-store room cannot strand the rest of the node's leases.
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
	defer r.mu.Unlock()

	r.closed = true
	// Drop lapsed entries first: Release on a lease we no longer hold is a no-op, but against a
	// durable coordinator it is still a round-trip, and the shutdown path is where the timeout is
	// tightest.
	r.pruneOwnedLocked(r.now())
	var errs []error
	for roomID := range r.owned {
		if err := r.releaseLocked(ctx, roomID); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// releaseLocked gives up one room's lease and drops its in-memory state. Caller must hold r.mu.
// coord.Release is a no-op unless this node is the current holder, so releasing a room whose lease
// we already lost cannot revoke the new owner's claim.
// The in-memory state is dropped even when the release fails: this node has stopped serving the
// room either way, and a failed release only means the survivor waits out the TTL instead of
// taking over immediately — the slow path, not an incorrect one.
func (r *Runtime) releaseLocked(ctx context.Context, roomID string) error {
	err := r.coord.Release(ctx, roomID, r.nodeID)
	delete(r.rooms, roomID)
	delete(r.owned, roomID)
	if err != nil {
		return coordErr(ctx, "release", roomID, err)
	}
	return nil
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

// holdsLocked reports whether this node holds a LIVE lease on the room. A lapsed entry is not
// ownership: the room is free for anyone, including a draining node that must not take it back.
// Caller must hold r.mu.
func (r *Runtime) holdsLocked(roomID string, now time.Time) bool {
	expiry, ok := r.owned[roomID]
	return ok && now.Before(expiry)
}

// pruneOwnedLocked drops rooms whose lease has lapsed and returns how many remain — the count of
// rooms this node ACTUALLY owns right now, which is what a capacity cap has to be measured against.
//
// Pruning here rather than on a timer is deliberate: it runs only on the admission path, and only
// when a cap is configured, so a node without WithMaxRooms pays nothing. A lapsed lease needs no
// Release either, so dropping the entry loses nothing Shutdown would have done.
// Caller must hold r.mu.
func (r *Runtime) pruneOwnedLocked(now time.Time) int {
	for roomID, expiry := range r.owned {
		if !now.Before(expiry) {
			delete(r.owned, roomID)
		}
	}
	return len(r.owned)
}

// acquire confirms this node holds the room's ownership lease, claiming it if the room is free
// or expired and renewing it if already held. On failure another node is the live owner: the
// stale in-memory room is dropped and ErrNotOwner returned. Caller must hold r.mu.
//
// The granted Lease's EXPIRY is recorded in owned (a capacity cap has to count live leases, not
// rooms ever touched). Its fencing Token is discarded for now, and every write goes to the log at
// epoch 0. So today the only guard the log enforces against a deposed owner is the room_seq
// condition on Append. logstore already offers epoch fencing (Fence, and the epoch on Append and
// WriteSnapshot, refused with logstore.ErrFenced); wiring the Token in as that epoch, with a Fence
// on every claim, follows in a separate roomruntime change. Until then a zombie owner whose
// room_seq happens to be current can still append (and once the runtime writes snapshots,
// nothing would stop it writing one).
func (r *Runtime) acquire(ctx context.Context, roomID string) error {
	// A shut-down node must never re-claim. Shutdown released these rooms so a survivor could take
	// them immediately; claiming again here would snatch one straight back.
	if r.closed {
		return ErrNotOwner
	}
	// Admission gates apply only to rooms this node does not already hold. Serving an owned room is
	// never refused: draining hands rooms over one at a time (a blanket refusal would cut every live
	// session the moment preStop fired), and a capacity cap declines new work rather than evicting
	// existing work.
	now := r.now()
	if !r.holdsLocked(roomID, now) {
		if r.draining {
			return ErrDraining
		}
		if r.maxRooms > 0 && r.pruneOwnedLocked(now) >= r.maxRooms {
			return ErrAtCapacity
		}
	}
	lease, ok, err := r.coord.Claim(ctx, roomID, r.nodeID, r.addr, now, r.ttl)
	if err != nil {
		// The store did not answer, so we do NOT know we lost the room. Keep the materialized copy
		// and surface the failure as itself: returning ErrNotOwner here would tell the gateway to
		// go find the "real" owner, turning a coord brownout into a re-home storm aimed at the
		// store that is already failing. Ambiguity freezes.
		return coordErr(ctx, "claim", roomID, err)
	}
	if !ok {
		delete(r.rooms, roomID) // we no longer own it; don't serve from a stale copy
		delete(r.owned, roomID)
		return ErrNotOwner
	}
	r.owned[roomID] = lease.Expiry
	return nil
}

// ensureRoom returns the in-memory room, rebuilding it from the durable log on first access.
// Caller must hold r.mu.
func (r *Runtime) ensureRoom(ctx context.Context, roomID string) (*roomcore.Room, error) {
	if room := r.rooms[roomID]; room != nil {
		return room, nil
	}
	events, err := r.log.Read(ctx, roomID, 0) // full log; snapshots are an optimization added later
	if err != nil {
		return nil, err
	}
	room := roomcore.RestoreAndReplay(roomcore.Snapshot{}, events)
	r.rooms[roomID] = room
	return room, nil
}
