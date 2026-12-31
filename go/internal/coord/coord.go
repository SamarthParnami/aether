// Package coord is the room-ownership coordination layer: leases plus the room->owner
// directory.
//
// Exactly one node owns a room at a time. The lease is fail-safe — a node that cannot
// confirm ownership (Renew returns false) must stop acting as owner. The lease is the
// *soft* coordination that decides who should own a room and lets gateways route to it;
// the durable log's conditional write (logstore.ErrConflict) is the *hard* backstop that
// makes split-brain writes fail even if the lease is briefly wrong. The lease's Token is
// the log's fencing epoch (logstore.ErrFenced), a second hard guard: roomruntime fences the
// log with it before serving a new term and writes at it. So a Token must never go back
// down: an implementation must not reset or expire a room's lease record (a DynamoDB TTL on
// the lease item would, and so would restoring the table from a backup).
//
// What a token regression does (roomruntime, TestATokenRegressionClimbsBackToTheLogsEpoch): the
// next owner gets a token t the log is already past (epoch E > t), so its Fence is refused and it
// serves nothing. It hands the lease back, and the next request's Claim of the now-free row takes
// t+1. The token climbs by one per refused request until it EQUALS E; Fence is idempotent at an
// equal epoch, so that term serves, at epoch E. The room recovers without an operator, after
// E−t refused requests (a Claim, a Fence and a Release each), but it then shares epoch E with
// the last term that fenced the log at E. Against that term's writer only the log's room_seq
// condition still holds, which is the hard guard that predates fencing. That writer stops
// within one renewal interval, when its Renew meets the rewound row (a room nobody is streaming is
// not renewed; its writer stops at its first request in the second half of the lease, on its Claim).
//
// That is accepted on purpose. A strict fence for a new term (equal refused, only a higher
// epoch accepted) would close the window. But the log could then not tell a retry of a term's
// own Fence, whose answer was lost, from a second term at the same epoch, unless it recorded
// which term fenced it. That is a change to logstore's contract, to the DynamoDB log's item and
// to the conformance suite, and without it every lost Fence answer would cost a whole term.
// A regression needs this contract broken in the first place. The fix for it is to keep the
// token rising, not to make the log stricter.
//
// Owner ids must be unique per PROCESS START, not per pod. A holder's re-claim keeps the
// token, so a process that restarts under its predecessor's id inside the TTL re-claims the
// live lease at the SAME token. A frozen predecessor that wakes up (it never knew it was
// replaced) then writes at an epoch the log still accepts, and fencing cannot separate the
// two. With a fresh id the new process is another holder: it waits out or follows the old
// lease, and its Claim takes a strictly higher token. (A same-id Claim after a Release or an
// expiry also bumps the token, since the row is free; only the re-claim of a live lease does
// not, and that is what serve-path coalescing relies on.)
//
// Time (`now`) and the TTL are passed in explicitly so the layer is deterministic and
// testable — there is no hidden wall clock. Using time.Time / time.Duration (rather than an
// abstract unit) means callers express TTLs the same way in tests and prod (e.g. 6*time.Second)
// and drive `now` from the sim clock under test or the wall clock in prod, with no converter.
//
// Clock skew: in prod `now` is the wall clock, so a lease's Expiry is set by the owner's
// clock but evaluated by a survivor's on failover. Failover *timing* therefore assumes
// TTL >> max inter-node clock skew. This is not a safety hole — the hard backstop above
// (the room_seq conditional write and the fencing token) still prevents a double-owner
// write; skew can only widen the failover-detection window. Lease *renewal scheduling* should
// read a monotonic clock; only the expiry comparisons here use these wall-clock instants.
package coord

import (
	"context"
	"time"
)

// Lease is a time-bound ownership token for a room.
type Lease struct {
	Owner  string    // node id currently holding the room
	Addr   string    // owner's dialable RPC address, published atomically with the claim
	Expiry time.Time // instant at which the lease lapses
	Token  uint64    // fencing token; increments on every ownership takeover, and is never 0 (the log's unfenced epoch)
}

// Coordinator manages room ownership and answers the directory lookup.
//
// Every method takes a ctx and returns an error, and the bool and the error are INDEPENDENT: the
// bool is what the store said (held / not held), the error is that the store did not answer at
// all. A durable adapter must never fold the second into the first — a DynamoDB throttle or a
// timeout rendered as "not held" is indistinguishable from "this room is unowned", and routing
// reads "unowned" as an invitation to place the room somewhere. That would aim a claim storm at a
// store already failing. Callers check err FIRST and freeze on ambiguity; only a nil error makes
// the bool meaningful.
//
// The principle is 01-design-backbone.md §6.4's lease fail-safe — "ambiguity → freeze, never assume
// ownership" — though note §6.4 scopes it to refusing WRITES. Extending it to routing (an
// unanswered directory read must not be rendered as "unowned", because that reads as permission to
// place) is this layer's own conclusion, not something §6.4 states.
//
// # Four requirements on any durable implementation
//
// 1. BOUND EVERY CALL, well under the lease TTL. Not a suggestion: roomruntime.acquire calls Claim
// as the first thing inside the Runtime-wide mutex, on the Join, Commit, Tail, TailEphemeral and
// Broadcast paths. That lock is a documented Phase-1 simplification accepted for logstore.Append,
// which fails fast and is conditional per room — a coord brownout is the opposite: slow, node-wide,
// and correlated across every room at once. An unbounded retry budget inside that lock converts a
// store brownout into a full node stall, and this layer's whole thesis is that ambiguity should
// freeze rather than storm — which assumes the node can still answer in order to say "frozen".
// Convoyed behind one mutex it cannot. The timeout belongs to the implementation; the requirement
// belongs here, where the interface is set. coordtest.Run cannot check it (it cannot stall a
// store), so each durable adapter needs its own stalled-endpoint test. (Renew is called OUTSIDE
// that lock — the runtime's renewal pass copies its work list under the lock and renews without
// it — but the bound still matters there: an unbounded Renew delays every other room's renewal in
// the same pass.)
//
// 2. HONOUR ctx. A cancelled context must produce an error, never a silent success. Memory checks
// ctx for this reason even though an in-memory map cannot block: a cancelled context means the
// caller has given up however fast the answer would have been, and a fake that ignored it would
// leave the suite blind to callers passing an already-dead context. A call whose ctx is ALREADY
// done when it is made must also not take effect: check ctx before touching the store. A ctx that
// ends while the call is in flight is different. The write may have landed, which is why that
// error means "outcome unknown".
//
// 3. The Expiry that CLAIM AND RENEW return is the caller's clock plus the requested ttl — never a
// server-side timestamp. A claimant compares it against its own now to decide whether it still
// holds a room, so an expiry minted from the store's clock would skew that comparison by the full
// inter-node offset. Computing it server-side is the more natural thing to write in a DynamoDB
// adapter, and Memory's now.Add(ttl) makes the coupling invisible until then.
//
// A RENEW OR RE-CLAIM NEVER SHORTENS THE STORED LEASE. The holder's own calls can land out of
// order: a request that stalled on the network, an SDK retry of it, a clock that stepped back.
// When such a call carries a now+ttl short of the expiry already stored, it is granted (the caller
// does hold the room, and its returned Expiry is still its own now+ttl, so it never believes it
// holds longer than it asked for), but the store keeps the further expiry and the addr that went
// with it. Were it to write the earlier expiry, a stale call would end the holder's term early and
// let another node take a room whose owner is alive and serving. A background renewal loop relies
// on this: it renews well before expiry and may have two renewals in flight.
//
// CURRENT is different, and the distinction matters: it returns the STORED lease, whose Expiry was
// minted by whichever node claimed the room, from that node's clock. It is not comparable against
// the reader's clock beyond the liveness check Current has already applied — "how long until this
// lease lapses" is a natural question for a gateway to ask and is only answerable to within the
// full inter-node skew. That is safe as a liveness test (see the package doc: skew widens the
// failover window, it does not break the hard guard) and unsafe as arithmetic.
//
// 4. EACH STORE WRITE IS ONE ATOMIC CHECK-AND-SET. Every write that Claim, Renew and Release make
// is decided by the store on the lease it holds at the moment that write lands (in DynamoDB, a
// ConditionExpression on the holder and the expiry), never on a lease the adapter read a moment
// earlier. A call may make more than one write (a Claim whose re-claim is refused, then a
// takeover); each one is conditional on its own. A get-then-put lets
// a holder that froze just before its lease lapsed wake up, read its own still-live lease, and
// write it back after a survivor has taken the room over. Both nodes are then granted the room,
// and the directory's token goes down. A get-then-update Release wipes the survivor's new lease
// the same way.
type Coordinator interface {
	// Claim attempts to acquire roomID for owner, publishing owner's dialable RPC address (addr)
	// atomically with the claim — so the directory never names an owner the gateway can't reach
	// (no "owns-but-not-dialable" window). It succeeds if the room is unowned, the existing lease
	// has expired, or owner already holds it. A takeover (acquiring a free/expired lease) bumps the
	// fencing token; a re-claim by the current holder keeps it and re-affirms addr. Returns the
	// granted lease and true, or a zero lease and false when another node holds an unexpired lease.
	// A non-nil error means the claim's outcome is UNKNOWN — the caller has not lost the room and
	// must not drop it; it must not treat the false as "another node owns this".
	Claim(ctx context.Context, roomID, owner, addr string, now time.Time, ttl time.Duration) (Lease, bool, error)

	// Renew extends owner's lease. Returns false (ownership lost) if owner is not the
	// current unexpired holder.
	//
	// Unlike Claim it can NEVER TAKE a room — not a free one, not a lapsed one, not one just
	// released — which is why roomruntime's background renewal loop uses it rather than Claim: a
	// loop that renewed by claiming would re-take a room the moment it was handed back. It keeps
	// the published Addr (see Memory.Renew); re-affirming addr is the serve path's Claim's job.
	Renew(ctx context.Context, roomID, owner string, now time.Time, ttl time.Duration) (Lease, bool, error)

	// Release relinquishes ownership if owner holds it — a graceful handoff on shutdown,
	// so a survivor can claim immediately instead of waiting out the TTL. An error means the
	// release may not have landed: the lease then lapses on its own TTL, which is the slow path
	// Release exists to avoid, so callers should surface it rather than discard it.
	Release(ctx context.Context, roomID, owner string) error

	// Current returns the unexpired lease for a room: the directory lookup gateways use to
	// route, including the owner's Addr. Returns false if the room is unowned or its lease has
	// lapsed. A non-nil error means the directory could not be read — NOT that the room is
	// unowned. This is the distinction the whole interface change exists to make.
	Current(ctx context.Context, roomID string, now time.Time) (Lease, bool, error)
}
