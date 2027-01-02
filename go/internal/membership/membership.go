// Package membership is the live-node registry and the placement function computed over it.
//
// It answers one question — "which nodes are serving right now, and which of them should be
// asked to own room R?" — and it answers it as a pure function of an immutable snapshot, so
// every gateway holding the same snapshot picks the same node with no coordination between
// them.
//
// This package decides who to ASK, never who OWNS. Ownership is settled by coord's lease (the
// soft guard) and logstore's conditional Append (the hard one); nothing here writes to either,
// and there is no path from a View to a second successful claim. A stale or divergent view
// therefore costs at most one wasted RPC — the loser gets ErrNotOwner and re-resolves onto the
// winner's lease — which is what keeps membership off the load-bearing path entirely: an empty
// or stale view degrades routing, never correctness.
//
// Time (`now`) is passed in explicitly and never read from a hidden clock — the same
// convention coord states, and what lets the single-threaded sim drive this synchronously.
package membership

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// Node is one serving process: a stable identity plus the dialable RPC address it publishes.
// Addr is the same value coord.Lease.Addr carries, because placement dials it directly — so a
// node that cannot be dialed must never appear in a View (see NewView).
//
// Zone is an optional availability-zone label. It is informational — topology, dashboards, the
// chaos suite's "kill an AZ" — and placement does not read it: Rank and Primary depend only on ID.
type Node struct {
	ID   string
	Addr string
	Zone string
}

// View is an immutable snapshot of the live fleet, sorted by ID. Construct it with NewView.
//
// The zero View is valid and empty: Rank returns nothing, Primary reports false. Callers must
// read that as "no placement possible" and fall back to their existing no-owner behaviour
// rather than guessing at a target.
type View struct {
	nodes []Node
}

// NewView returns an immutable snapshot of nodes, sorted by ID, with duplicates and
// unroutable entries removed.
//
// Dropping nodes with an empty ID or Addr is load-bearing, not defensive tidiness. coord.Claim
// does not validate addr, and a lease carrying an empty Addr reads as "no owner" to the gateway
// locator while still refusing every other node's claim — so a node that forgot to set its
// address could win a placement and pin a room both unroutable and unclaimable for a full lease
// TTL, repeatedly, with no runtime recovery. Registry implementations reject such a node at
// registration; dropping it here as well means a malformed row in the store cannot reintroduce
// the hazard behind their back.
//
// On duplicate IDs the LOWEST Addr wins (then the lowest Zone), and the ordering is total over
// (ID, Addr, Zone) — every field of Node, so no two distinct rows ever compare equal.
//
// Ordering by ID alone is not enough, and a stable sort does not rescue it. Stability makes the
// survivor a function of the INPUT SEQUENCE; what placement requires is a function of the node
// SET. Those differ in exactly the scenario this defends against — a DynamoDB Scan guarantees no
// order across pages, so two gateways reading one table receive the same rows in different orders,
// and a stable sort faithfully preserves each gateway's own order. Same set, two page orders:
//
//	gateway A dials node-7 at 10.0.0.8:7001
//	gateway B dials node-7 at 10.9.9.9:7001
//
// Both gateways agree on the node set and still route to different processes, because placement
// dials Node.Addr, not Node.ID. Breaking the tie on Addr removes input order from the answer
// entirely — which also makes stability irrelevant, so the plain SortFunc is used.
//
// Lowest-Addr is DETERMINISTIC BUT ARBITRARY: the row actually wanted is the newest registration
// (a pod that re-registered on a new address), and dedup keyed on ID alone cannot express that —
// nothing here knows which row is current. So the Registry does not rely on it. Both
// implementations key their store by node id, so a registry View never contains a duplicate, and
// Register starts a new registration EPOCH that overwrites the row in place: the newest
// registration is the row's only content, and an older incarnation's heartbeat is refused rather
// than resurrecting its address (see Registry). This dedup remains the floor for any other source
// of nodes — a hand-assembled slice, a merge of two registries — where it is still deterministic.
func NewView(nodes []Node) View {
	routable := make([]Node, 0, len(nodes))
	for _, n := range nodes {
		if n.ID == "" || n.Addr == "" {
			continue
		}
		routable = append(routable, n)
	}
	slices.SortFunc(routable, func(a, b Node) int {
		if c := strings.Compare(a.ID, b.ID); c != 0 {
			return c
		}
		if c := strings.Compare(a.Addr, b.Addr); c != 0 {
			return c
		}
		return strings.Compare(a.Zone, b.Zone)
	})
	return View{nodes: slices.CompactFunc(routable, func(a, b Node) bool { return a.ID == b.ID })}
}

// Len reports how many nodes the view holds.
func (v View) Len() int { return len(v.nodes) }

// Nodes returns the snapshot's nodes in ID order. The result is a copy, so a caller that sorts
// or appends to it cannot corrupt a View shared across goroutines.
func (v View) Nodes() []Node { return slices.Clone(v.nodes) }

// Rank orders the view for roomID by descending rendezvous weight: the node placement should
// ask first, followed by the fallbacks to try when that node refuses (draining, at capacity) or
// is penalized for a recent dial failure.
//
// The order is total and depends only on roomID and the set of node IDs — equal weights break
// on ID — so two gateways holding the same view always produce the same list, and permuting the
// input cannot change the output. Cost is O(n log n) over the fleet, paid only when the
// directory has no live lease.
func (v View) Rank(roomID string) []Node {
	scored := make([]scoredNode, len(v.nodes))
	for i, n := range v.nodes {
		scored[i] = scoredNode{node: n, w: weight(n.ID, roomID)}
	}
	slices.SortFunc(scored, compareScored)

	ranked := make([]Node, len(scored))
	for i, s := range scored {
		ranked[i] = s.node
	}
	return ranked
}

// Primary is Rank(roomID)[0] without the sort or the allocation — the common case, since
// placement asks the top-ranked node and only walks further down on refusal.
func (v View) Primary(roomID string) (Node, bool) {
	if len(v.nodes) == 0 {
		return Node{}, false
	}
	best := scoredNode{node: v.nodes[0], w: weight(v.nodes[0].ID, roomID)}
	for _, n := range v.nodes[1:] {
		if cand := (scoredNode{node: n, w: weight(n.ID, roomID)}); compareScored(cand, best) < 0 {
			best = cand
		}
	}
	return best.node, true
}

type scoredNode struct {
	node Node
	w    uint64
}

// compareScored is the single ordering Rank and Primary share, so the two cannot disagree about
// which node is first.
//
// Higher weight sorts first; equal weights break on ascending node id. That tie-break is what
// makes the result a TOTAL order rather than merely sorted — without it, two nodes of equal
// weight could come back in either order depending on the input permutation, and two gateways
// would place the same room differently. 64-bit collisions are vanishingly rare, so the branch
// is effectively unreachable through Rank in production; it is pinned directly by test instead.
func compareScored(a, b scoredNode) int {
	if a.w != b.w {
		if a.w > b.w {
			return -1 // descending: the highest scorer is asked first
		}
		return 1
	}
	return strings.Compare(a.node.ID, b.node.ID)
}

// weight is the rendezvous (highest-random-weight) score of nodeID for roomID: FNV-1a over the
// two strings, run through the splitmix64 finalizer.
//
// It must stay a pure function of its inputs, identical in every process and across restarts,
// because every gateway computes placement independently and they have to agree. That rules out
// hash/maphash, whose seed is randomized per process: using it would give each gateway a
// different placement function, and a room would re-home on every resolve. A golden vector pins
// this function in CI so the constraint cannot be broken silently — if you change the hash, you
// re-place the entire fleet at once, and the failing test is the point.
//
// The finalizer is not decoration. FNV-1a avalanches poorly on short, similar strings, so raw
// FNV over ids like "owner-0"/"owner-1" clusters badly and skews the distribution.
func weight(nodeID, roomID string) uint64 {
	return splitmix64(fnv1a(nodeID, roomID))
}

const (
	fnvOffset64 = 14695981039346656037
	fnvPrime64  = 1099511628211
)

// fnv1a hashes len(nodeID) as 8 big-endian bytes, then nodeID, then roomID — an unambiguous
// framing, so no pair of distinct (nodeID, roomID) can produce the same byte stream.
//
// It was a 0x00 SEPARATOR, which is not sufficient. FNV-1a's XOR with 0x00 is an identity, so the
// separator reduces to a bare multiply — and a 0x00 byte arriving IN THE INPUT performs exactly
// that same bare multiply. The boundary was therefore indistinguishable from ordinary data:
//
//	weight("a\x00", "b")          == weight("a", "\x00b")
//	weight("owner-1\x00x", "r")   == weight("owner-1", "x\x00r")
//
// That is client-reachable — the gateway takes the room id straight off the wire and a protobuf
// string permits U+0000 — and a collision means two distinct placements score identically, which
// then resolves by the node-id tie-break instead of by hash, correlating placements that are
// supposed to be independent.
//
// A length prefix has no such alias: the count is fixed-width and read before any input byte, so
// the reader always knows exactly where nodeID ends. Prefixing the FIRST field is enough — once
// its extent is fixed, the remainder is roomID by construction.
func fnv1a(nodeID, roomID string) uint64 {
	h := uint64(fnvOffset64)
	mixByte := func(b byte) {
		h ^= uint64(b)
		h *= fnvPrime64
	}
	mix := func(s string) {
		for i := range len(s) {
			mixByte(s[i])
		}
	}

	for shift := 56; shift >= 0; shift -= 8 {
		mixByte(byte(uint64(len(nodeID)) >> shift))
	}
	mix(nodeID)
	mix(roomID)
	return h
}

// splitmix64 is the SplitMix64 finalizer: xor-shift/multiply rounds that avalanche a weakly
// mixed hash, with the reference constants.
func splitmix64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

// Registry is the live-node directory: nodes self-report into it, readers take snapshots out.
//
// Self-reporting is the point. A node heartbeats only while it can actually serve, so
// membership means "I am serving" rather than "my pod is Ready" — and those two diverge exactly
// when it matters most, on a wedged runtime or a pod mid-drain.
//
// Pod readiness must NOT be gated on this registry. Coupling every pod's readiness to one
// shared store means a single store blip marks the whole fleet unready at once and stalls a
// rollout.
//
// # An empty view means FREEZE, not "place locally"
//
// An earlier version of this doc offered "place locally" as an alternative degradation. It is
// withdrawn: the common cause of an empty view is the store blipping, and that is a FLEET-WIDE
// condition, so every gateway degrading locally at once means N gateways each place room R on
// themselves. Correctness still holds — the conditional Append settles it — but the design's
// "at most one wasted RPC" becomes an N-way claim storm aimed at a store that is already
// unhealthy, which is the precise failure this whole layer is arranged to avoid. Ambiguity
// freezes.
//
// # Clock skew here is NOT bounded the way coord's is
//
// coord's package doc reasons that skew only widens the failover window, because the conditional
// Append still prevents a double-owner write. That conclusion does not transfer. Expiry is
// written against the heartbeating node's clock and evaluated against the READER's, so a reader
// running ahead by more than the registration TTL sees every node as expired — an empty fleet,
// i.e. "no placement possible", which is the cold-start outage this design exists to remove.
// There is no hard backstop for it, because nothing is being written: the failure is a silently
// unavailable fleet rather than an unsafe one.
//
// Detected rather than silent: a View with no live node but at least one registration that has
// LAPSED (not drained) returns ErrFleetExpired, so "rows, all expired" — a reader running ahead,
// or a fleet-wide heartbeat stall — is alertable instead of looking like a fresh cluster. "No
// rows" and "only drained rows" still return (empty, nil). Both cases freeze the caller; only one
// of them should page anyone.
//
// # Lifecycle: Register once, Heartbeat the epoch, Deregister the epoch
//
// A node calls Register when it starts serving. That publishes its address and starts a new
// registration EPOCH, which every later call names. Heartbeat extends that one epoch, and only
// while it is still LIVE: it never creates a row, never clears a drain, and is refused once a
// newer Register has superseded it or once the registration has lapsed — lapsed by the
// heartbeat's own now, the heartbeater's clock, which is the only clock the store can compare
// with. So a heartbeater running behind can still extend a row that a correct reader already
// counts as lapsed, for as long as the skew; what it can never do is extend a row past a
// deadline its own clock has already passed. Deregister drains that one epoch.
//
// The split exists because the drain contract and an auto-reviving heartbeat contradict each
// other. Deregister must run while the node still serves (reversed, a reader holding a slightly
// stale view places rooms straight back onto the departing node), so the node's own heartbeat
// loop is still ticking during exactly that window — and a heartbeat that re-registers silently
// UN-DRAINS the node: Deregister returns nil, one View shows it gone, and moments later it is back
// taking placements while it exits. Stopping the loop first narrows the window but cannot close
// it, because a heartbeat already in flight (a store write the cancelled loop no longer waits
// for) can land after Deregister. With revival confined to Register, that late heartbeat is
// refused by the store itself: it is structurally unable to undo the drain.
//
// The same rule covers a process that FROZE (a GC pause, SIGSTOP, a stalled VM) past its ttl. Its
// registration lapsed and placement has moved on without it; when it wakes, its next heartbeat is
// refused, and it comes back only by registering again — a deliberate step its lifecycle takes
// (and can gate on its own health), never a side effect of a timer that happened to fire. This
// mirrors coord, where Renew only extends an unexpired lease and an expired one must be re-claimed.
//
// The epoch also settles which of two processes claiming one node id is current. The newest
// Register wins the row outright. An older incarnation that wakes from a freeze is told so: its
// next Heartbeat, and its Deregister, are refused with a *SupersededError (matching both
// ErrSuperseded and ErrNotRegistered) that carries the registration now holding the id. It neither
// swaps its stale address back in nor drains its successor.
//
// A heartbeat loop that gets ErrNotRegistered must STOP; it must never Register on its own. The
// node's lifecycle decides, and the two refusals mean different things:
//
//   - plain ErrNotRegistered — this id's row is absent (never registered, or reaped), or this
//     process's own epoch lapsed or was drained. Nobody else holds the id. Unless it is draining,
//     the lifecycle MUST Register again (a new epoch): that is how an aborted drain rejoins, how a
//     frozen process comes back, and how a node whose row was reaped during a long partition
//     returns. A node that serves but is not registered is invisible to placement.
//   - ErrSuperseded — a different registration holds the id. Register again only if
//     SupersededError.MayReclaim says so: that registration is drained, lapsed, or published at
//     this process's own address (its own Register, landed after the call gave up). Otherwise
//     ANOTHER process is serving under this id, and re-registering would overwrite its address,
//     make its next heartbeat fail, provoke it to re-register in turn, and flip the published
//     address on every beat. The lifecycle must touch nothing further and exit.
//
// A drain must first cancel any Register still in flight AND WAIT for it to return, then stop the
// heartbeat loop, then Deregister the epoch that Register returned. If Deregister returns
// ErrSuperseded anyway, look at the registration it carries. If it is published at this
// process's own address and not drained, a Register write of this process reached the store after
// the call had given up, so Deregister the epoch the error names (repeat if that, too, was
// superseded). If it is anyone else's, this process's registration is already gone and the drain
// has nothing left to do in the registry: touch nothing.
//
// One window stays open, and it is bounded. A Register write that outlives its cancelled call can
// land AFTER Deregister has returned nil; the node is then placeable again for up to one TTL (6s
// with the binary's defaults), since its heartbeat loop is stopped and nothing renews the row. The
// backstop is the drain's own next step: SetDraining(true) refuses every new room, so a placement
// onto the node in that window costs one refused RPC, never an owner.
//
// Deregister drains by EPOCH, not by time, so a drainer whose clock lags still drains
// immediately; its now only sets when the drained row's retention starts.
//
// # Reaping belongs to a sweeper on a real clock, never to a call
//
// Lapsed and drained rows are kept for a retention (DefaultRetention) and then deleted by a
// sweeper on a real clock: for the durable registry, dynamo's Sweep, which every node runs about
// hourly with RunSweeper and which judges expiry on DynamoDB's clock (never later than the
// response's Date header, so one node with a fast clock cannot sweep the fleet), with DynamoDB's
// TTL deleter (on AWS time, days late) as the backstop; Memory.Reap for the in-memory one. No Registry method ever deletes a row. Every method takes the
// caller's now, and a caller's clock can be wrong by hours — a View that reaped against a reader
// running two hours ahead would delete every live row in the fleet, and every honest node's next
// heartbeat would then be refused: one skewed reader would become a fleet-wide outage. So a row
// past its retention that the sweeper has not reached is still a row: View counts it as lapsed,
// Heartbeat refuses it as lapsed, Deregister drains it, and Register continues its epoch.
//
// # Timings, and what they cost
//
// The timings belong to the caller (the node binary: AETHER_HEARTBEAT_INTERVAL, default 2s;
// AETHER_MEMBERSHIP_TTL, default 3x that; AETHER_VIEW_REFRESH, default 2s). A dead node stays
// placeable for up to one TTL, and until the views that have it are read again. A new room that ranks it first
// cannot be opened meanwhile: the caller does not move down the ranking yet (07-design-placement, P6). So a longer TTL is cheaper in writes and slower to forget a corpse. The
// heartbeat runs at TTL/3 so that one slow or failed heartbeat does not drop a healthy node.
//
// COST, assuming DynamoDB on-demand in us-east-1 at post-November-2024 prices ($0.625 per million
// write request units, $0.125 per million read request units, a strongly consistent read costing
// 1 RRU per 4 KB with a Scan billed on the total bytes it reads) and a 30-day month:
//
//   - Heartbeat: one ~150-byte UpdateItem (1 WRU) per node per interval. At 2s that is 1.3M writes
//     per node-month, about $0.81 per node per month, or about $16/month for 20 nodes. At 5s
//     (TTL 15s) it is $0.32 per node. What the 2s interval buys: a corpse is forgotten within 6s.
//   - View: one strongly consistent Scan per gateway per refresh. Rows are ~150 bytes, so up to
//     ~25 rows (live ones plus drained or lapsed ones not yet reaped) fit in one 4 KB read unit.
//     At 2s that is 1 RRU per Scan, 1.3M RRU per gateway-month, about $0.16, or $3.24/month for
//     20 gateways. Every further 25 retained rows adds that again, which is why retention defaults
//     to an hour. An eventually consistent Scan would halve this (about $1.60/month saved at 20
//     gateways), but the View could then still show a node for a moment after its Deregister,
//     which is exactly the window the drain waits out. So the consistent read is kept.
//   - Register and Deregister: one write each per process lifetime. Negligible. DynamoDB TTL
//     deletes are free.
type Registry interface {
	// Register joins (or rejoins) the fleet: it publishes n live until now.Add(ttl), clears any
	// drain mark, and starts a new registration epoch, strictly greater than any epoch the row has
	// held, which it returns. It rejects a node with an empty ID or Addr — see NewView for why that
	// one matters. It is the ONLY call that can bring a drained node back.
	Register(ctx context.Context, n Node, now time.Time, ttl time.Duration) (epoch uint64, err error)

	// Heartbeat extends registration `epoch` of nodeID until now.Add(ttl); callers re-send well
	// inside ttl. It succeeds only while that epoch is the node's current one, not drained, and
	// not yet lapsed by the heartbeat's own clock (now is before its expiry) — otherwise it changes
	// nothing and returns an error wrapping ErrNotRegistered, and the node must Register again to
	// come back unless it is draining (see the type doc).
	Heartbeat(ctx context.Context, nodeID string, epoch uint64, now time.Time, ttl time.Duration) error

	// Deregister drains registration `epoch` of nodeID: it leaves every View immediately, without
	// waiting out its ttl, and no heartbeat can bring it back. It is the first step of a graceful
	// drain and must run BEFORE the node stops accepting rooms (see the type doc). Draining an
	// epoch that is already drained, or a node the registry does not hold at all (never
	// registered, or reaped), is a no-op returning nil. If the node is registered under ANOTHER
	// epoch it changes nothing and returns a *SupersededError (matching ErrSuperseded and
	// ErrNotRegistered): a superseded incarnation's drain must not drain its successor, and a drain
	// whose own epoch was superseded must not believe it succeeded (see the type doc).
	Deregister(ctx context.Context, nodeID string, epoch uint64, now time.Time) error

	// View returns the nodes live at now: registered, not drained, and now before their expiry.
	// When none is live but some registration has lapsed, it returns the empty View and an error
	// wrapping ErrFleetExpired (see "Clock skew" above). It only reads: however far ahead now
	// runs, it reaps nothing (see "Reaping" above).
	View(ctx context.Context, now time.Time) (View, error)
}

var (
	// ErrInvalidNode is returned by Register for a node that could not be routed to if it won a
	// placement. See NewView for the failure it prevents.
	ErrInvalidNode = errors.New("membership: node needs a non-empty ID and Addr")

	// ErrNotRegistered is returned by Heartbeat when the named epoch is not the node's live
	// registration: the node is unknown (never registered, or its row was reaped), drained,
	// lapsed, or superseded (then as a *SupersededError). The heartbeat loop must stop. Deregister
	// returns it, as a *SupersededError, when the node is registered under a different epoch, so
	// the drain did not happen.
	ErrNotRegistered = errors.New("membership: no such registration (unknown, drained or superseded)")

	// ErrSuperseded is matched by the *SupersededError that Heartbeat and Deregister return when
	// the node id is held by a registration other than the epoch they named — a newer Register,
	// usually by another process. Such an error also matches ErrNotRegistered.
	ErrSuperseded = errors.New("membership: node id is held by another registration")

	// ErrFleetExpired is returned by View when no node is live but at least one registration has
	// lapsed without being drained — the signature of a reader clock running ahead, or of every
	// node's heartbeat stalling at once, as opposed to a genuinely empty fleet.
	ErrFleetExpired = errors.New("membership: every registration has lapsed")
)

// SupersededError is the refusal Heartbeat and Deregister return when NodeID is held by a
// registration other than the Epoch they named. It matches both ErrSuperseded and
// ErrNotRegistered, and carries the registration that holds the id now, so the caller can tell
// its own late-landing Register apart from another process (see "Lifecycle" on Registry).
type SupersededError struct {
	NodeID  string
	Epoch   uint64       // the epoch the refused call named
	Current Registration // the registration holding NodeID when the call was refused
}

func (e *SupersededError) Error() string {
	if e == nil {
		return "membership: superseded (no registration recorded)"
	}
	return fmt.Sprintf("membership: node %q epoch %d is superseded by epoch %d at %q", e.NodeID, e.Epoch,
		e.Current.Epoch, e.Current.Node.Addr)
}

// Is makes a *SupersededError match ErrSuperseded and ErrNotRegistered.
func (e *SupersededError) Is(target error) bool {
	return target == ErrSuperseded || target == ErrNotRegistered
}

// MayReclaim reports whether a process publishing addr may Register this node id again: only if
// the registration that superseded it is drained, has lapsed by now (the caller's clock), or is
// published at addr — the caller's own Register, landed after the call had given up. Otherwise
// another process is serving under the id, and the caller must not Register or Deregister it.
// A nil *SupersededError carries no registration, and MayReclaim answers false.
//
// It ASSUMES an Addr is an IP:port that only one live process can hold, so "published at addr"
// can only mean the caller itself. A live registration at any other addr under the caller's id
// therefore means two processes were given one node id, a misconfiguration: log and alert, then
// exit, never fight over the row.
//
// The lapse test is on the caller's clock. A caller whose clock leads the holder's by more than
// the holder's remaining TTL (as little as about 4s at the binary's defaults: a 6s TTL renewed
// every 2s) sees a live
// holder as lapsed and may reclaim the id once. That converges: the holder's next heartbeat is
// superseded, it sees a live registration at an addr not its own, and it exits.
func (e *SupersededError) MayReclaim(addr string, now time.Time) bool {
	if e == nil {
		return false
	}
	c := e.Current
	return c.Drained || !now.Before(c.Expiry) || c.Node.Addr == addr
}

// Registration is one registry row as a reader sees it: the node, its epoch, when it lapses, and
// whether it has been drained. Registry implementations hand their rows to LiveView so that both
// apply exactly the same liveness rule.
type Registration struct {
	Node    Node
	Epoch   uint64
	Expiry  time.Time
	Drained bool
}

// LiveView is the View a Registry returns for rows at now: the registrations that are not
// drained and whose Expiry is after now. If that leaves no routable node, but some row lapsed
// without being drained, it returns the empty View and an error wrapping ErrFleetExpired, naming
// how many lapsed and how long ago the newest of them did — a lag near the ttl suggests a stalled
// fleet, a lag far beyond it a reader clock running ahead.
//
// "Routable" is decided by NewView, not by counting rows: a live row with an empty ID or Addr is
// dropped from the view, and must not make a fleet with nothing to place on look healthy and hide
// the alert.
func LiveView(rows []Registration, now time.Time) (View, error) {
	live := make([]Node, 0, len(rows))
	lapsed := 0
	var newest time.Time
	for _, r := range rows {
		switch {
		case r.Drained:
		case now.Before(r.Expiry):
			live = append(live, r.Node)
		default:
			lapsed++
			if r.Expiry.After(newest) {
				newest = r.Expiry
			}
		}
	}
	v := NewView(live)
	if v.Len() == 0 && lapsed > 0 {
		return View{}, fmt.Errorf("%w: %d registration(s), the newest lapsed %s before now",
			ErrFleetExpired, lapsed, now.Sub(newest))
	}
	return v, nil
}
