# 07 — Owner placement: design (P1–P10)

> **Reconstructed 2026-12-24 from the merged code and the review threads on #50–#53; the original
> draft was never pushed. Where this text infers rather than quotes, it says so.**
>
> Status: **in build.** P3 is merged (#50), with a fix open (#52); P1 (#51) and P4 (#53, stacked on
> #51) are open; P2 and P5–P10 are planned. See §9 for the per-item status. Builds on
> [01-design-backbone.md](01-design-backbone.md) §6.4,
> [05-design-gateway.md](05-design-gateway.md) §2, §6, §7 and §12, and
> [06-design-dst.md](06-design-dst.md).

### How to read this reconstruction

The original was about 605 lines and existed only on one laptop. PRs #50–#53 implement it and cite
it by plan item (P1, P3, P4, P5, P6, P9, P10) and by section (§4.1, §4.2, §5, §10). Reviewers could
not open it, which is why it is written down again here.

- **Section numbers.** They are chosen so the citations in those PRs land on matching content:
  §4.1 is why an unreadable directory must never fall through to hashing (the reason P1 is a hard
  prerequisite), §4.2 is "Under clock skew" (a placement loser's watchers converge within one tail
  tick), §5 is the gateway resolve path (the section that "owes" a per-tick ownership check), and §10
  lists what is owed and not scheduled. No other section number is known to match the original.
- **Provenance tags.** **[code]** means a comment on `main` or on an open PR's head says it.
  **[#n]** means a PR description or review thread on #n says it. **[inferred]** means this
  reconstruction worked it out or filled a gap. Untagged text restates the tagged text around it.
- **The code wins.** If this doc and the code disagree, trust the code (CLAUDE.md), then fix this
  doc.

---

## 1. The gap: routing needs a lease, and a lease needs routing

Nothing in the system causes a room to acquire an owner. [#50]

- `roomruntime` claims a lease only when a request reaches it. This is claim-on-serve:
  `coord.Claim` has one caller, `Runtime.acquire`. [code]
- The gateway sends a request only to a node that `coord.Current` already names (05 §6). If the
  directory has no live lease, the locator returns `ErrNoOwner`. The gateway then sends an
  `UNAVAILABLE` frame (Join), a `NACK_REASON_UNAVAILABLE` (Commit), or freezes and retries (relay).
  [code]

So an empty directory is a fixed point. **This is the cold-start path, not a failover edge case.**
On a fresh deploy no room holds a lease, so no room can be entered through the gateway at all.
Every DST test hides this by placing the owner externally: it calls the runtime directly, which
warms the lease, and so it bypasses the gateway. [#50]

The same fixed point comes back whenever a room's lease lapses. [inferred from the code on `main`]
On `main`, a lease is renewed only when a request reaches the owner: a Commit, a Join, a Broadcast,
or the *start* of a `Tail` or `TailEphemeral` stream. A stream that is already open never renews.
A room that gets no such request for one lease TTL (10s by default) loses its lease. Its open relays
keep streaming, so the clients never see `FROZEN`. But every new Join gets `UNAVAILABLE`, every
Commit is Nacked `UNAVAILABLE`, and every Broadcast is dropped, until something claims the room, and
nothing does. #53's tick renewal closes this for rooms that still have a live reader (§6.3). It does
not close it for rooms with no reader.

05 §6 already assumes that "a claim [is] in flight" when the directory names no owner. 01 §11 Q1
left open "how a gateway resolves which owner … for room R (the directory's design)". 05 §12 settled
the directory's *address*: `Addr` goes on the lease. Neither says **who claims an unowned room.**
This doc answers that. [inferred: the framing against 01/05]

## 2. Goals, non-goals, and decisions

### Goals

1. **Remove the cold-start / unowned-room gap.** Any gateway can bring an unowned room to life, with
   no operator step and no external placement.
2. **Placement decides who to ASK, never who OWNS.** Ownership stays settled by the two existing
   guards: the coord lease (soft) and logstore's conditional `Append` (hard). [code, #50]
3. **Convergent without coordination.** Gateways that hold the same view pick the same node, with no
   messages between them. [code]
4. **Minimal disruption.** Adding a node only pulls rooms *to* it. Removing a node only moves *its*
   rooms. [#50]
5. **Fail safe under ambiguity.** A store that does not answer freezes routing. It must never
   trigger a claim storm. [#51]
6. **Drains converge.** A departing node stops being chosen *before* it releases its rooms. [#53]
7. **A node can say no.** A node that is draining or full refuses, and the gateway asks the next
   node. [#53]

### Non-goals

- **Load-aware placement.** The hash knows nothing about load. The capacity cap (§6.1) is the only
  backpressure a node has against placement. [code]
- **Moving rooms that already have an owner.** Placement runs only when the directory definitively
  names no owner. A node that joins changes where *future* unowned rooms go and steals nothing that
  is live. [inferred; consistent with `Rank`'s "paid only when the directory has no live lease"]
- **Replacing `Addr`-on-lease (05 §12).** The lease stays the directory. Membership is never used to
  route to a room that already has an owner, so the "owns-but-not-dialable" race that 05 §12 rejected
  a registry for cannot come back. [inferred]
- **Gating pod readiness on the registry.** If every pod's readiness depends on one shared store, a
  single store blip marks the whole fleet unready at once and stalls a rollout. [code]
- **Wire changes.** None of #50–#53 touch `proto/`. [inferred]

### Decisions

| # | Decision | Choice | Why | Source |
|---|---|---|---|---|
| D1 | Who claims an unowned room | The gateway asks **one node chosen by placement**. That node claims through its existing `acquire`. | Reuses the only claim path there is, and adds no new write path. | #50 |
| D2 | Authority of placement | **Advisory only.** It picks who to ask. | A stale or divergent view costs at most one wasted RPC. That keeps membership off the load-bearing path: an empty or stale view degrades routing, never correctness. | code |
| D3 | Placement function | **Rendezvous (highest-random-weight) hashing** over the live view | Every gateway converges without coordination, and a membership change moves the minimum number of rooms. | #50 |
| D4 | Hash | FNV-1a over a **length-prefixed** node id and the room id, then the **splitmix64** finalizer. `hash/maphash` is banned. A golden vector pins it. | It must be identical in every process. FNV alone spreads short ids badly. A `0x00` separator was aliased by NUL bytes in the input. | code, #52 |
| D5 | Membership source | A **self-reported heartbeat registry**, not pod readiness | A heartbeat means "I am serving", which differs from "my pod is Ready" exactly on a wedged runtime or a pod mid-drain. | code |
| D6 | Reading the directory | `Coordinator` methods take `ctx` and return `error`. **The bool and the error are independent.** | A throttle must not read as "unowned". This is the hard prerequisite (§4.1). | #51 |
| D7 | What authorizes placement | **Only a definite `ErrNoOwner`.** `ErrDirectoryUnavailable` freezes. | A coord error takes the freeze branch, never the hash branch. | #51 |
| D8 | Empty view | **Freeze.** Never "place locally". | Otherwise N gateways each place room R on themselves: an N-way claim storm at a store that is already unhealthy. | #52 |
| D9 | Refusals versus ownership verdicts | `ErrDraining` and `ErrAtCapacity` map to `RESOURCE_EXHAUSTED`. `ErrNotOwner` maps to `FAILED_PRECONDITION`. `ErrCoordUnavailable` maps to `UNAVAILABLE`. | The gateway must react differently to each (§5.2). | #53 |
| D10 | What the gates cover | **New rooms only.** Rooms a node already owns keep being served. | A drain becomes a handover rather than a cut, and the cap declines new work rather than evicting old work. | #53 |
| D11 | Drain order | stop heartbeat → `Deregister` → wait 2× view refresh → `SetDraining` → release → exit | The gateways have to converge on the node's absence before its rooms are released. | #53, #50 review |
| D12 | Renewing rooms that are only being read | A **per-room background loop on `coord.Renew`** (P2). Until then, a best-effort renewal on `Tail`'s tick (#53). | Renewing per subscriber multiplies the writes by the class size. `Renew` cannot *take* a room, so it never touches the admission gates. | #53 review |
| D13 | Durable adapters | DynamoDB coord and membership behind the existing interfaces, held to a **shared conformance suite** (`coordtest`) | P10. Both the fake and the real store must obey the same requirements. | #51 |

---

## 3. Mechanism: the membership view and rendezvous placement (P3)

Package `go/internal/membership` (merged in #50; fixed by #52). It answers one question: which
nodes are serving right now, and which of them should be asked to own room R? It answers it as a
pure function of an immutable snapshot. [code]

### 3.1 The registry

```go
type Registry interface {
    Heartbeat(ctx context.Context, n Node, now time.Time, ttl time.Duration) error
    Deregister(ctx context.Context, nodeID string, now time.Time) error
    View(ctx context.Context, now time.Time) (View, error)
}
type Node struct{ ID, Addr string } // Addr is the same dialable RPC address the lease carries
```

- **Self-reporting.** A node heartbeats only while it can actually serve. [code]
- **`Heartbeat`** records the node as live until `now+ttl` and rejects an empty `ID` or `Addr`
  (`ErrInvalidNode`). The in-memory registry (`Memory`) replaces the registration wholesale, which
  *clears a draining mark*. That is on purpose, so a pod whose drain was aborted can rejoin without
  an operator. It is also a trap, covered in §7.2 and §10.3. [code]
- **`Deregister`** takes effect **immediately** rather than waiting out the TTL, because the drain
  order depends on it (§7.2). It marks the row as drained instead of deleting it, the same way
  `coord.Release` keeps its row, so a drain stays observable. [code]
- **`View`** evaluates expiry against the *caller's* `now`. It never relies on the store's own
  reaping. DynamoDB TTL deletion can lag by up to 48 hours, so it is garbage collection and must
  never decide what is expired. `coord.Current` follows the same rule. [code]
- `now` is always passed in and never read from a hidden clock, so the single-threaded sim can drive
  the registry. [code]

### 3.2 The view

`NewView(nodes)` returns an immutable snapshot that is sorted, deduplicated, and stripped of entries
that cannot be routed to. [code]

- **Nodes with an empty `ID` or `Addr` are dropped,** a second time after `Heartbeat` already refused
  them. `coord.Claim` does not validate the address. A lease whose `Addr` is empty reads as "no
  owner" to the locator but still blocks every other node's claim. A node that forgot its address
  could therefore win a placement and leave the room unroutable *and* unclaimable for a full lease
  TTL, again and again, with nothing at runtime to recover it. Dropping such nodes here as well
  means a malformed row in the store cannot bring the hazard back. [code, #50]
- **Duplicate ids: the lowest `Addr` wins, under a total order over `(ID, Addr)`.** (This is #52.
  #50 used an unstable ID-only sort.) A DynamoDB `Scan` guarantees no order across pages, so two
  gateways can receive the same rows in different orders. A *stable* sort keeps each gateway's own
  order, so they would agree on the node *set* and still dial different addresses for the same id.
  The total order takes input order out of the answer altogether. [code, #52]
- **Lowest-`Addr` is deterministic but arbitrary.** The row we actually want is the newest
  registration, for example a pod that re-registered on a new address, and deduplicating on the id
  alone cannot tell which row that is. The real fix is in the durable layer (§8.2). "Determinism is
  the floor, not the ceiling." [code, #52]
- **The zero view is valid and empty.** `Rank` returns nothing and `Primary` reports false. Callers
  read that as "no placement possible" and **freeze** (§4.3). [code, #52]

### 3.3 Ranking

- `Rank(roomID)` orders the view by descending weight. The first node is the one to ask. The rest are
  the fallbacks to try when that node *refuses* (draining or full) or *is penalized for a recent dial
  failure* (§5.4). [code]
- **Total order.** Equal weights are broken by node id, through `compareScored`, which `Rank` and
  `Primary` share so they cannot disagree. Without the tie-break, two nodes with equal weights could
  come back in either order and two gateways would place the same room differently. [code]
- `Primary(roomID)` returns `Rank(roomID)[0]` without sorting or allocating, because the gateway
  usually asks only the top node. [code]
- Cost is O(n log n) over the fleet, **paid only when the directory has no live lease.** [code]

### 3.4 The weight function

```text
weight(nodeID, roomID) = splitmix64( FNV-1a( len(nodeID) as 8 bytes big-endian || nodeID || roomID ) )
```

Every part of it carries load: [code, #50, #52]

- **It must not vary between processes.** That rules out `hash/maphash`, which is seeded randomly in
  each process. Each gateway would get a different placement function, and a room would re-home on
  every resolve. No single-process test can see that bug, so two guards pin it: a golden vector and
  `TestPackageDoesNotImportMaphash`.
- **The splitmix64 finalizer.** FNV-1a mixes short, similar strings poorly. Without the finalizer, one
  node ended up 47.6% below its share on ids like `owner-0` and `owner-1`, and
  `TestRankSpreadsRoomsEvenly` catches that.
- **The length prefix (#52).** #50 put a `0x00` separator between the two strings, but in FNV-1a an
  XOR with `0x00` does nothing. A `0x00` byte *in the input* therefore did exactly what the separator
  did: `weight("a\x00","b") == weight("a","\x00b")`. This is client-reachable, because the room id
  comes straight off the wire and a protobuf `string` allows U+0000. Prefixing the first field's
  length is enough, since once its extent is fixed the rest can only be the room id.
- **Changing the hash re-places every room at once.** If the golden vector fails, the question is not
  "update it" but "did I mean to re-place every room in production?" #52 re-goldened it once, on
  purpose, while there were zero production rooms.

### 3.5 Properties and the tests that pin them

| Property | Pinned by |
|---|---|
| Adding a node only moves rooms to it | `TestProp_AddingANodeOnlyMovesRoomsToIt` (rapid) |
| Removing a node only moves its own rooms | `TestProp_RemovingANodeOnlyMovesItsOwnRooms` (rapid) |
| Rooms spread evenly across nodes | `TestRankSpreadsRoomsEvenly` |
| Rank is a total order; ties break by node id | `TestRankIsATotalOrder`, `TestTieBreakIsByNodeID` |
| `Primary` agrees with `Rank` | `TestPrimaryMatchesRankHead` |
| Input order does not change the address dialed | `TestNewViewIsIndependentOfInputOrder`, `TestRankAgreesOnAddrAcrossInputOrders`, `TestNewViewDuplicateWinnerIsTheLowestAddr` (#52) |
| Hash is pinned and process-independent | `TestWeightIsPinned`, `TestRankGoldenVector`, `TestPackageDoesNotImportMaphash` |
| Framing is unambiguous | `TestSeparatorPreventsConcatenationCollisions`, `TestSeparatorIsNotAliasedByNULInInput` (#52) |
| Nodes that cannot be routed to never appear | `TestNewViewDropsUnroutableNodes`, `TestHeartbeatRejectsUnroutableNode` |
| A view cannot be changed through its accessors | `TestNodesReturnsACopy` |

#52's determinism tests were mutation-checked against **both** earlier implementations (unstable
ID-only and stable ID-only), and across fleet sizes 13 to 200 rather than at one fixture size,
because a single fixture size is how this class of bug hid twice. [#52]

---

## 4. Why placement cannot break ownership: failure analysis

**The core argument.** Placement only picks the target of a request that was already legal.
Claim-on-serve already lets any node that is asked claim a free room. The two guards are untouched:
the lease compare-and-set admits one claimant, and the conditional `Append` fences any stale writer.
So the worst a wrong placement can do is cost an RPC and a re-resolve. The rest of §4 bounds that
cost for each kind of failure. [#50, code]

### 4.1 When the directory cannot be read (why P1 is a hard prerequisite)

Before P1, `Current(roomID, now) (Lease, bool)` had nowhere to report a DynamoDB throttle or timeout
except `false`, which means "this room is unowned". The same was true of `Claim`. [#51]

That is harmless without placement: the client sees one `UNAVAILABLE` frame and retries. **With
placement it is the most plausible way placement causes an outage it would not otherwise have
had.** [#51] "Unowned" is permission to place. The gateway hashes, asks a node to claim, and that
node's `Claim` hits the same failing store. Every gateway does this for every room it touches, so a
coord brownout becomes a fleet-wide claim storm aimed at the store that is already failing.

The rules:

- **Only a definite `ErrNoOwner` may authorize placement.** An unanswered directory read returns
  `ErrDirectoryUnavailable`, which wraps the store's error, and takes the *freeze* branch, never the
  *hash* branch. This is P5's exit criterion. [#51, code]
- **The bool and the error are independent.** The bool is what the store said. The error means the
  store did not answer. Callers check the error first. `coordtest.Faulty` deliberately returns
  `(zero, false, err)` so that any caller who reads the bool first takes the wrong branch and fails
  the test. [code]
- **The owner side mirrors this.** If `Claim` errors, `acquire` returns `ErrCoordUnavailable` and
  **keeps the room materialized**. It never returns `ErrNotOwner`. `ErrNotOwner` is an instruction
  to go find the real owner, so issuing it on an unanswered claim manufactures a re-home storm.
  Dropping the room would also cost a full log replay for a lease that was never lost, and a timeout
  *after* the write landed may mean this node still owns the room. [code, #51 review]
- **On the wire**, `ErrCoordUnavailable` maps to `UNAVAILABLE`, which is transient and retryable. It
  must not map to `INTERNAL`, which tells clients and gRPC retry policy "this is a bug". [code, #53]
- **Scope.** 01 §6.4's lease fail-safe ("ambiguity → freeze (refuse writes), never assume
  ownership") is scoped to refusing *writes*. Extending it to *routing*, so that an unanswered
  directory read is never rendered as "unowned", is this layer's own conclusion, not something §6.4
  states. [code, #51]
- **A cancelled `ctx` is also a coord error.** `Memory` and `Faulty` both honour it. Two
  consequences: `Shutdown` must get a fresh, bounded context (§7.2), and a client that disconnects
  in the middle of a Join now leaves the room materialized rather than freshly claimed. That second
  one is a behaviour change on the request path, and it takes the correct branch. [code, #51 review]

Both directions are pinned. `TestLocatorDirectoryErrorIsNotNoOwner` stops a store error from being
reported as "no owner". `TestLocatorUnownedRoomIsStillNoOwner` stops "no owner" from being reported
as unavailable. Reporting everything as unavailable would quietly disable P5 and P6, because
`ErrNoOwner` is the one signal P5 is allowed to treat as permission to place. Also pinned:
`TestAcquireCoordErrorIsNotErrNotOwner`, `TestAcquireCoordErrorKeepsTheRoomMaterialized`,
`TestJoinDuringDirectoryBrownoutIsUnchangedAtTheWire` (#51) and
`TestCoordUnavailableIsUnavailableOnEveryRPC` (#53).

### 4.2 Under clock skew

Two clocks matter here, and they fail differently.

**(a) Lease expiry (coord).** The claimant's clock sets a lease's `Expiry`, and a survivor's clock
evaluates it on failover. Skew can only widen or narrow the failover window. The hard guard (the
conditional `Append`, plus the fencing token) still prevents a double-owner write. So failover
*timing* assumes the lease TTL is much larger than the largest skew between nodes. [code]

- `Claim` and `Renew` return an expiry computed as the caller's `now` plus the requested ttl, never
  a timestamp from the store's clock. #53's capacity accounting compares that value against the
  node's own clock. [code, #51]
- `Current` returns the *stored* lease, whose `Expiry` came from another node's clock. It is "safe as
  a liveness test and unsafe as arithmetic". **Placement must not ask "how long until this lease
  lapses?"**, because that answer is only known to within the full skew between nodes. [code, #51
  review]

**The placement loser.** [the §4.2 guarantee, quoted in #53; mechanism from code] Suppose node A owns
room R, and a survivor B whose clock runs ahead sees A's lease as already lapsed. A gateway gets a
definite "no owner", places R on B, and B claims it (a takeover, which bumps the token). A is now a
*placement loser* that does not yet know it lost.

- **A's writes are fenced.** A's next `Claim` fails because B holds an unexpired lease in the store,
  giving `ErrNotOwner`. Failing that, A's conditional `Append` fails with `ErrConflict`. Both reach
  the gateway as `FAILED_PRECONDITION`, and it re-resolves to B.
- **A's watchers keep reading correctly.** `Tail` reads events from the **shared log** and never
  from fan-out. The fan-out handler is `func(*aetherv1.Event)` with the parameter deliberately unnamed:
  it only signals a coalescing wake channel. So A's established streams pick up B's commits **within
  one tail tick**. They can be stale by at most one tick and are never wrong. [code, #53 review]
- `TestTailPollSurvivesReHome` pins this. The two runtimes share one `logstore` but each has its own
  `fanout.NewMemory()`, so B's fan-out is invisible to A by construction, and A can converge only
  through the log poll. [code]

#53's best-effort renewal relies on this guarantee: it ignores `ErrNotOwner` on the tick (§6.3).
§10.1 records a position that wants the opposite, and §10.2 records the contradiction.

A loser can also appear without any skew. [inferred] If A's lease lapses while A still has readers
and A cannot renew it (the coord store is down for longer than a TTL, or there is no renewal at
all, as on `main`), a later placement can pick another node. A's readers are then in the same
position as above.

**(b) Registration expiry (membership).** Here coord's conclusion does **not** carry over, because
nothing is written and so there is no hard backstop. [code, #52]

- **The reader's clock is ahead by more than the registration TTL.** Every node looks expired, the
  view is empty, placement is impossible, and routing freezes (§4.3). That is the cold-start outage
  this design exists to remove, and it happens *silently*: `View` returns `(empty, nil)` whether the
  fleet is truly empty or merely all expired. **A durable `View` should tell "no rows" apart from
  "rows, all expired"** so the case raises an alert instead of looking like a fresh cluster. [code,
  #52]
- **The reader's clock is behind, or the writer's is ahead.** A dead node stays in the view for up
  to TTL plus the skew. Placements sent to it fail to dial, the gateway penalizes the node and asks
  the next one (§5.4), and the cost stays bounded. [inferred]
- The requirement: the registration TTL must be much larger than the largest skew between nodes, and
  heartbeat *scheduling* reads a monotonic clock, as coord's package note says of renewal. [inferred
  from the coord note]

### 4.3 An empty view freezes

The common cause of an empty view is the store blipping, and that hits the whole fleet at once.
#50's package doc offered "place locally" as a fallback, and #52 withdrew it: every gateway falling
back locally at the same moment means N gateways each place R on themselves. The conditional
`Append` would still keep the data correct, but "at most one wasted RPC" would become an N-way claim
storm aimed at a store that is already unhealthy. **Ambiguity freezes.** [code, #52]

An empty view therefore takes the same branch as an unreadable directory: `RoomStatus{FROZEN}` on
the relay, an `UNAVAILABLE` error frame on Join, `NACK_REASON_UNAVAILABLE` on Commit, with backoff
and jitter. The gateway never buffers a commit; the SDK owns the buffer and re-submits once it sees
`LIVE` (05 §7). [inferred: the mapping onto 05 §7]

A *stale* view is a different case from an *empty* one. A view is only advisory, so a gateway whose
registry read fails can keep ranking its last good view for a bounded time, and a stale entry costs
at most a refusal or a dial failure. Only once no usable view remains does it freeze. [inferred;
P5/P8 decide the maximum age]

### 4.4 Divergent views, and two gateways placing at once

- Two gateways with different views, or that both get "no owner" at the same instant, may ask
  different nodes for the same unowned room. Both nodes call `Claim`, and the lease compare-and-set
  admits exactly one. The other gets `!ok`, so `ErrNotOwner`, so `FAILED_PRECONDITION`, and its
  gateway re-resolves, by which time `Current` names the winner. The cost is one wasted RPC, and no
  log replay is wasted, because `acquire` runs before `ensureRoom` on every path. [code, #50]
- Gateways that share a view all ask the *same* node. That largely removes the "concurrent joins to
  a quiet room can briefly bounce ownership" case that `Runtime.Join`'s doc accepts today.
  [inferred]
- Duplicate registration rows are handled by #52's total order (§3.2).

### 4.5 A store brownout behind the Runtime-wide mutex

`acquire` calls `Claim` as the first step inside the Runtime-wide mutex, on the Join, Commit, Tail,
TailEphemeral and Broadcast paths. Against `coord.Memory` that is a map lookup. Against DynamoDB it
is a round trip, and during a brownout it is the SDK's whole retry budget. Measured on the real
`Runtime` with one slow room: `Join(other-room) during brownout = 700ms`, on an unrelated room for an
unrelated client. [#51 review]

That mutex was accepted for `logstore.Append`, which fails fast and is conditional per room. A coord
brownout is the opposite: slow, node-wide, and correlated across every room. **Freezing assumes the
node can still answer in order to say "frozen".** Queued behind one mutex, it cannot. So **requirement
1** on every durable `Coordinator` is to bound each call well under the lease TTL (§8.1). Per-room
locking is the long-term fix and is out of scope here. [code, #51]

### 4.6 Failure table

| Failure | What placement does | Cost bound |
|---|---|---|
| Fresh deploy, or every lease lapsed | Rank the view, ask the top node, and that node claims | One RPC per room |
| The directory read fails (`Current` errors) | **Freeze**: FROZEN, `UNAVAILABLE`, Nack `UNAVAILABLE`. No hashing. | Adds no claim traffic |
| The owner's `Claim` fails | `ErrCoordUnavailable` → `UNAVAILABLE`. The room stays materialized. The gateway freezes and backs off. | None beyond the brownout |
| The registry read fails | Rank the last good view while it is fresh enough, then freeze [inferred] | A refusal or dial failure per stale entry |
| The view is empty | **Freeze**, never place locally | None |
| Divergent views | Two nodes asked. The compare-and-set picks one. The other re-resolves. | One wasted RPC per divergent gateway |
| The top node is draining or full | `RESOURCE_EXHAUSTED` → ask the next ranked node | At most one pass over the view per attempt (§5.5) |
| The top node is dead but still in the view | Dial fails → invalidate, penalize, ask the next node | One dial timeout per gateway per penalty window |
| The reader's clock is ahead by more than the registration TTL | The view is empty, so freeze. Silent today. | Needs the "rows, all expired" alert (§8.2) |
| Lease skew makes a placement loser | The loser's writes are fenced; its watchers converge from the log | Stale by at most one tail tick (§4.2) |
| A node drains | Not chosen after `Deregister` plus 2× view refresh; anything that slips through is refused by `SetDraining` | One extra RPC per slip (§7.2) |

---

## 5. The gateway resolve path (P5, P6)

### 5.1 `OwnerOrPlace` and `WithPlacement` (P5)

The locator keeps `Owner(ctx, room)` as the directory-only lookup and gains a placement-aware
variant, switched on with a locator option. Without the option, behaviour is exactly as today, so
every existing test and the single-node path are unchanged. [#50 names "`OwnerOrPlace` + the
locator wiring (P5/P6)"; #51 names "`OwnerOrPlace` + `WithPlacement`"; the shape below is inferred]

```text
OwnerOrPlace(ctx, room):
  lease, ok, err := coord.Current(ctx, room, now)
  if err != nil                → ErrDirectoryUnavailable         // freeze, never hash (§4.1)
  if ok && lease.Addr != ""    → client(lease.Addr)              // the directory is authoritative
  if placement is not enabled  → ErrNoOwner                      // today's behaviour
  view := the gateway's cached view (§5.3)
  for n in view.Rank(room), with penalized nodes moved to the back (§5.4):
        → client(n.Addr), placed=true                            // that node claims on serve
  → ErrNoOwner                                                   // empty view: freeze (§4.3)
```

- The node that is asked claims inside its normal `acquire`: through GetSnapshot (Join), Subscribe
  (a relay re-resolve) or Commit. No new RPC is needed. [inferred]
- **Exit criterion (from #51):** a coord error takes the freeze branch, never the hash branch,
  pinned with `coordtest.Faulty.FailCurrent`.
- **Which call sites place.** [inferred; P5 decides] Join and the relay's re-resolve must place,
  because they are how a room comes to life. Commit should place too: a commit to a room whose lease
  lapsed is the mid-session version of the cold-start gap (§1). Broadcast is best-effort and may
  either place or drop. Dropping keeps lossy traffic from ever triggering a claim.

### 5.2 Reacting to the answer (P6)

| Answer | Connect code | Meaning | The gateway's move |
|---|---|---|---|
| `ErrDirectoryUnavailable` (locator) | n/a | The directory could not be read | **Freeze**: FROZEN, `UNAVAILABLE` or Nack `UNAVAILABLE`; back off with jitter. Never place. |
| `ErrNoOwner` (locator) | n/a | The directory definitively names no owner | **Place** (§5.1). With an empty view, freeze. |
| `ErrNotOwner`, `logstore.ErrConflict` | `FAILED_PRECONDITION` | Wrong node | **Re-resolve the directory.** Do not move down the ranking: the winner's lease now names the right node. |
| `ErrDraining`, `ErrAtCapacity` | `RESOURCE_EXHAUSTED` | Right node, refusing | **Ask the next ranked node.** Never re-resolve, which would come back to the same node and spin. |
| `ErrCoordUnavailable` | `UNAVAILABLE` | The owner's store did not answer | **Freeze** and back off. Do not move down the ranking, because the next node uses the same store. [inferred from §4.1] |
| Transport or dial failure | (transport) | The node could not be reached | `Invalidate` the pooled client and penalize the node (§5.4). If placing, ask the next ranked node. If routing to a lease owner, re-resolve with backoff. |

Treating "wrong node" and "right node, refusing" the same way would make the gateway re-resolve
onto a draining node, get the same answer, and spin: a refusal loop instead of a handover. [#53]

**An open detail for P6.** [inferred] Connect reports a transport failure and a server-sent
`UNAVAILABLE` with the same code, `CodeUnavailable`. The two call for different moves: freeze for the
second, penalize and ask the next node for the first. So P6 has to tell them apart, either with a
typed error detail on the owner's errors or by noticing whether any response came back at all.

### 5.3 The view the gateway ranks (P8) [inferred]

The gateway does not call `Registry.View` on every resolve. It holds a snapshot and refreshes it
every *R*, the **view refresh interval**. The drain order's "wait 2× view refresh" (§7.2) refers to
this interval. A gateway that refreshed just before `Deregister` sees the node gone at most *R*
later, and the factor of 2 covers one missed refresh.

- The refresh timer has to be drivable by the simulator. Use an injected clock and a tick source
  shaped as **a channel plus a stop func**, never `func(time.Duration) *time.Ticker` (see §6.3 for
  why). [inferred from the #53 thread]
- If a refresh fails, keep the last good view up to a maximum age, then treat the view as empty and
  freeze (§4.3).
- The figures used in the #53 review were a **30s registration TTL, a 10s heartbeat and a 5s view
  refresh**. They are illustrative; nothing in the code pins them, and P9 does.

### 5.4 Dial-failure penalties (P6)

`Rank`'s doc names this case: a fallback is tried when the top node "is penalized for a recent dial
failure". [code] The details are inferred:

- A penalty is **local to one gateway** and **decays** after a short window. There is no shared state
  and nothing is written to the store.
- A penalized node moves to the **back** of the ranking rather than leaving it. If every node is
  penalized, for example because of a network blip on the gateway's own side, the gateway still
  tries them in rank order and does not freeze on stale local evidence.
- A node that has really died drops out of the view by itself once its registration expires, so the
  penalty only has to cover the time until then.

### 5.5 Bounding the walk [inferred]

Each attempt makes at most **one pass over the ranked view**, then freezes and backs off with the
relay's existing `relayRetryBase` and `relayRetryCap`. If every node is draining or full, that turns
into a paced retry rather than a tight loop against the fleet.

### 5.6 What §5 does not cover: established streams on a placement loser

P5 and P6 cover the **request path**. Every Join, Commit and Subscribe start goes through `acquire`
and is fenced. Nothing in §5 re-resolves a `Subscribe` that is **already established** on a node
that has since lost the room. [inferred]

- Its **durable** events stay correct, per §4.2.
- Its paired **ephemeral** stream (`TailEphemeral`) has no log behind it. It is subscribed to the
  loser's ephemeral bus while Broadcasts, which are routed by the directory, go to the winner. So it
  goes silent without any error. The ephemeral relay works only because it is paired with the event
  stream, and that event stream does not break here. [code: the `TailEphemeral` doc; the interaction
  is inferred]
- Under a **shared** ephemeral bus, which is the intended cluster topology (the Redis pub/sub
  implementation, per `WithEphemeralFanout`'s doc), the loser's `TailEphemeral` receives the winner's
  broadcasts too. The silent stall is then limited to per-node in-memory buses and Redis outages.
  [inferred]

A per-tick ownership check in `Tail` would end such streams. **This section owes that check and it
is not scheduled.** See §10.1.

---

## 6. The owner side: admission gates and lease renewal (P4, P2)

### 6.1 Refusals (P4, #53)

- **`SetDraining(bool)`** makes the node accept no *new* rooms. Unlike `Shutdown`'s `closed`, it can
  be undone, so a preStop that is cancelled (an aborted rolling deploy, a health check that recovers)
  can return the node to service without a restart. `closed` is terminal and combines "stop
  accepting" with "release everything", and preStop needs those two steps apart. [code]
- **`WithMaxRooms(n)`** caps how many rooms the node owns at once. Zero, and any negative number,
  means unlimited, because the gate checks `n > 0`. That matters for a cap computed as capacity minus
  a reserve: if it comes out negative, the node must not silently refuse everything. It is "the only
  backpressure a node has against placement". [code]
- **The gates apply to admission only.** A room the node already holds keeps being served until it
  is released. A blanket draining refusal would cut every live session the moment preStop fired,
  instead of moving them over one at a time. A cap that shed existing rooms would make load
  oscillate instead of settle. [code, #53]
- **`holdsLocked` treats a lapsed entry as not owned.** So a draining node cannot quietly take back a
  room whose lease has lapsed. [code]
- **One error mapper.** `ownerrpc.routingError` replaces five copies of the same switch, because the
  codes are a wire contract and five copies are five chances to drift. `callEachRPC` exercises every
  RPC that acquires a lease. [code, #53]

### 6.2 What the cap counts

`owned` maps each room to its **lease expiry**. It is not a bare set. Two defects were closed in #53:
[code, #53]

- **Over-counting.** Entries were removed only on an explicit release or a lost claim, so the cap was
  a lifetime counter. Rooms are classes and classes end: `WithMaxRooms(500)` would serve 500 classes
  one after another, never more than one at a time, and then refuse everything for good while holding
  zero live leases.
- **Under-counting.** Only writes renewed the lease, so a room with readers and no writers lost its
  lease after one TTL while the node kept streaming it. The fix was to renew on `Tail`'s tick (§6.3).

`pruneOwnedLocked` runs only on the admission path, and only when a cap is set, so a node without a
cap pays nothing. **`r.rooms` is never evicted**, so the cap bounds *leases*, not *memory*. That is
still open (§10.3).

### 6.3 Lease renewal (P2) [the P2 label is inferred]

**Today (#53, interim).** `Tail`'s poll tick calls `acquire` again. It is **best-effort and never
fatal**, and the code justifies each error case separately: [code]

- `ErrNotOwner`: the §4.2 guarantee.
- `ErrCoordUnavailable`: not knowing whether we hold the lease is not evidence that we do not.
  Returning it once let a 120ms store blip disconnect **20/20** established readers.
- `ErrDraining` and `ErrAtCapacity`: these gate admission, and an established stream was admitted
  long ago.

**The cost: per-subscriber amplification.** `Tail` runs once per subscriber, so the amplification
factor *is* the class size. One room with 30 subscribers made 458 `Claim` writes where about 15 were
needed (roughly 31×). At the default 3s poll, a 30-student class sends about 10 conditional
writes/second to one lease row, forever, whether or not anyone is doing anything. It is the row every
gateway also reads to route, and each write takes the node-wide mutex. [#53 review]

**P2: a per-room background renewal loop on `coord.Renew`.** [#53 review; the numbering is inferred]

- One renewal per room per interval, however many subscribers it has. A renewal failure is handled
  once (log it, freeze, retry) instead of killing N streams.
- **`Renew` cannot take a room.** That property is what makes it the right primitive: the loop
  extends a lease it already holds and never acquires one, so it can never interact with the
  admission gates. `Renew` stops being "RESERVED" once this lands (#51's note on it).
- `Runtime` needs a goroutine lifecycle for this, and it has none today: `New` takes no `ctx`, and
  there is no stop path except `Shutdown`.
- **The timer must be drivable by the simulator.** Pass a tick source shaped as **a channel plus a
  stop func**. Do not use `func(time.Duration) *time.Ticker`. A fake has to be built as
  `&time.Ticker{C: ch}`, which accepts `Stop` but panics on `Reset` with "time: Reset called on
  uninitialized Ticker", and `tail.go` calls `Reset` on every fan-out wake. When the seam moves to the
  loop, write down the narrowing too: the panic needs a wake, and a wake comes from this node's bus
  only under the per-node in-memory fan-out the tests use. A shared bus wakes on remote commits too.
  [code, #53 review]
- Renewal *scheduling* reads a monotonic clock; only the expiry comparisons use wall-clock instants.
  [code: coord package note]
- **Which rooms the loop renews** [inferred; P2 decides]: rooms with at least one live stream or
  recent activity. A room with no subscribers and no writes may lapse and should then be evicted
  from `r.rooms`, so this decision is tied to the eviction question (§10.3).
- **P2 must land before P10.** A hot key at 10 writes/second per class is not something to discover
  with DynamoDB attached. [#53]
- Renewal failure needs a signal once observability exists (the `TODO(observability)` in `tail.go`).

**Lease numbers.** 01 §6.4 says "renew ~2s, expire ~6s". The code uses a 3s renewal interval
(`defaultTailPollInterval`) and a 10s TTL (`defaultLeaseTTL`). That trades a slower failover floor for
**twice the absolute slack after one missed renewal** (TTL minus two intervals: 4s against 2s), which
matters because GC pauses and clock skew consume absolute time. The ratio, 0.30 against 0.33, is not
what does the work. [code]

---

## 7. Node lifecycle (P9)

### 7.1 Start-up and heartbeats [inferred, apart from the tagged items]

- The node is built with `WithAddr(<advertised RPC address>)`. A node without an address must not
  register; `Heartbeat` rejects it anyway. [code]
- Start the RPC server, then begin heartbeating. Do not gate readiness on the registry. [code]
- The **heartbeat loop** re-sends well inside the registration TTL. A heartbeat failure is logged and
  retried; it never crashes the node. Because membership is self-reported, a wedged runtime that
  stops heartbeating leaves the view by itself. [code: "I am serving" rather than "my pod is Ready"]

### 7.2 Drain on SIGTERM (preStop)

```text
1. stop the heartbeat loop           ← easy to forget, and silently wrong if forgotten
2. Registry.Deregister(nodeID)       ← immediate; does not wait out the TTL
3. wait 2× the view refresh interval ← gateways converge on the node's absence
4. Runtime.SetDraining(true)         ← refuse NEW rooms; catches whatever slipped through
5. release each room                 ← survivors claim at once instead of after the TTL
6. exit
```

[code: the `SetDraining` doc on #53; the `Registry.Deregister` doc on #52]

- **Deregister before draining.** A node is gateway and owner in one binary. A gateway with a
  slightly stale view could still rank this pod first and, if the rooms were released before the
  view caught up, place them straight back onto the pod that is exiting. [code]
- **Stop the heartbeat first.** `Memory.Heartbeat` revives a deregistered node. `Deregister` is
  required to run while the node is still serving, so a heartbeat is in flight by construction, and
  the drain silently un-drains. The #53 review simulated this with the 30s TTL, 10s heartbeat and 5s
  refresh: the exiting pod was back in the fleet view at t=+10s and won the next placement. With the
  heartbeat still running, the wait becomes the window in which the node is *guaranteed* to
  re-register. [#53 review]
- **Encapsulate the sequence as one `Drain()`.** As written, it is a four-step rule split across two
  objects that know nothing about each other (`Runtime.SetDraining` and the `membership.Registry`),
  and a rule like that eventually gets broken. [#53 review]
- **`Shutdown(ctx)` must receive a fresh, bounded context**, never the signal context. Wiring
  `rt.Shutdown(ctx)` after `<-ctx.Done()` on a `signal.NotifyContext` fails every `coord.Release` and
  strands every lease for a full TTL. That undoes the whole point of `Shutdown` on every rolling
  deploy. Use `context.WithTimeout(context.Background(), …)` sized under the lease TTL. [code, #51]
- **Unresolved, and P9 decides:** whether to stop the RPC server or release the leases first, and
  how to stagger the reader disconnects (§10.3, item 7).
- 01 §6.5's preStop includes a **snapshot** step ("stop writes → snapshot → release lease"). It
  arrives with the snapshot and compaction PR, not here. [inferred]

---

## 8. Durable adapters (P10)

Both adapters run on DynamoDB behind the existing interfaces, so `roomruntime` and `gateway` do not
change. Tests run on **DynamoDB Local**, never on AWS. [#51, #52, #53]

### 8.1 The coordinator on DynamoDB

The three requirements on any durable implementation, as stated at the interface: [code, #51]

1. **Bound every call, well under the lease TTL.** See §4.5. The timeout belongs to the
   implementation; the requirement belongs to the interface.
2. **Honour `ctx`.** A cancelled context must produce an error, never a silent success.
3. **`Claim` and `Renew` return the caller's `now` plus the requested ttl,** never a timestamp from
   the store's clock. A DynamoDB adapter is naturally written the other way, and `Memory`'s
   `now.Add(ttl)` hides the coupling until it is. `Current` returns the stored lease (§4.2).

And from the in-memory semantics: [code]

- A claim is a conditional write that succeeds when the row is absent, its lease has expired by
  `now`, or the caller already owns it. A takeover bumps the fencing token; a re-claim by the holder keeps it and re-affirms
  `Addr`.
- **`Release` keeps the row and its token.** It sets the lease's expiry to zero rather than deleting
  the row, so the token stays monotonic across a release followed by a reclaim. Otherwise a later
  owner could reuse a lower token and fencing would break.
- The DynamoDB TTL attribute is **garbage collection only**. Expiry is always decided by the caller.

### 8.2 The membership registry on DynamoDB

- **Make duplicates impossible, or make them resolvable.** Either key the item by node id, so a
  re-registration overwrites the row, or add a **registration epoch** to `Node` and let the newest
  win. Either one replaces #52's arbitrary lowest-`Addr` rule. [code, #52]
- **`Scan` pagination order is unspecified.** #52's total order already copes with that.
- **Tell "no rows" apart from "rows, all expired"** (§4.2), so that clock skew or a fleet that has
  stopped heartbeating raises an alert. [code, #52]
- **The expiry written by `Deregister` must be reapable.** The in-memory doc says the durable
  implementation "writes an unconditional expiry of zero", but **DynamoDB TTL ignores timestamps more
  than five years in the past**, so rows drained with a zero epoch would never be reaped. A draining
  flag plus a TTL attribute set to `now + grace` would work, but that is a schema decision. [#50
  review, #52; the remedy is inferred]
- **Retention.** `membership.Memory` never evicts either (§10.3, item 3). Both questions come down to
  one grace-period decision. [#52]
- **Which table.** The merged `Memory` doc describes the durable registry as "a second item type on
  the same DynamoDB table coord uses". A separate table is the alternative. P10 decides. [code;
  alternative inferred]

### 8.3 The shared conformance suite

`coordtest` already holds the fault-injection seam (`Faulty`) and is where P10's **shared conformance
suite** goes: one suite, run against both `Memory` and the DynamoDB adapter. [code, #51] What it
should cover [inferred from the requirements above]:

- a cancelled context errors, on every method, and wins over any armed fault;
- an error comes back as `(zero, false, err)`, and callers are never asked to trust the bool;
- the token is monotonic across release followed by reclaim;
- `Claim` and `Renew` return the caller's `now` plus the ttl;
- `Current` reads and never changes anything;
- two concurrent claimants end with exactly one owner (04 PR-14's "two racers → exactly one owner").

A matching suite for the membership `Registry` belongs in the same PR. [inferred]

---

## 9. PR plan (P1–P10)

Small PRs that can each be merged on their own, lowest risk first, each shipping the tests that prove
its invariant (CLAUDE.md). Status checked on 2026-12-24.

| # | PR | Scope | Depends on | Status | Source |
|---|---|---|---|---|---|
| **P1** | coord ctx + error | `ctx` and `error` on all four `Coordinator` methods, with the bool and the error independent. `ErrDirectoryUnavailable`. `acquire` keeps the room on a coord error. `Shutdown(ctx)` attempts every room and joins the errors. `coordtest.Faulty`. The three durable requirements. No change on the wire. | none | **#51 open** | #51 |
| **P2** | per-room lease renewal loop | A background loop on `coord.Renew`, with a sim-drivable tick source (a channel plus a stop func) that replaces the per-subscriber renewal on `Tail`'s tick. A goroutine lifecycle for `Runtime`. A renewal-failure signal. | P1 | planned | inferred, from #51 ("P2 … also depend[s] on it") and #53 |
| **P3** | membership registry + rendezvous placement | `Registry`, `Memory`, `View`, `Rank` and `Primary`, the weight function, the golden vector, the maphash ban. No callers. | none | **#50 merged**; fix **#52 open** (total-order dedup, length-prefixed framing, docs) | #50, #52 |
| **P4** | draining + capacity refusal | `SetDraining`, `WithMaxRooms`, `ErrDraining`, `ErrAtCapacity`, `ErrCoordUnavailable`, `routingError`, `owned` mapping rooms to expiry, best-effort renewal on `Tail`'s tick. Inert: nothing sets either gate. | none logically; stacked on P1 because both edit `acquire` | **#53 open, stacked on #51** | #53 |
| **P5** | gateway `OwnerOrPlace` + `WithPlacement` | Read the directory. Only on a definite "no owner", rank the view and ask the top node. A coord error freezes. An empty view freezes. | P1, P3 (+#52) | planned | #50, #51 |
| **P6** | refusal handling + dial penalties | On `RESOURCE_EXHAUSTED`, ask the next ranked node. On `FAILED_PRECONDITION`, re-resolve. Gateway-local penalties that decay. A bounded walk. Tell transport `UNAVAILABLE` from server `UNAVAILABLE`. | P4, P5 | planned | #50, #53 |
| **P7** | placement in the full-path DST | Bring rooms to life through the gateway with no external placement. Membership churn, drains and skew inside the 06 harness. Teeth: placements, refusals, penalties and wasted RPCs each above zero. | P5, P6, 06 G11 | planned | inferred |
| **P8** | the gateway's view cache | A periodic `View` refresh (the "view refresh" the drain waits 2× for), with a maximum age on errors and a sim-drivable timer. | P3 | planned | inferred |
| **P9** | `cmd/aether-node` wiring | Build the runtime and gateway together, run the heartbeat loop, and drain on SIGTERM in the §7.2 order as one `Drain()`. Decide the server-first versus release-first ordering. Give `Shutdown` a fresh, bounded context. | P2, P4, P5, P6, P8 | planned | #51, #53 |
| **P10** | DynamoDB coord + membership adapters + conformance | Both adapters on DynamoDB Local. The shared `coordtest` conformance suite. Registration epoch or id-keyed rows. Reapable drain rows. Telling "no rows" from "all expired". | P1, P2 (must land first), P3 | planned | #51, #52, #53 |

**P2, P7 and P8 are not named anywhere in the surviving record.** P2 is inferred from #51's statement
that "P2 and P10 also depend on it", combined with #53's queued renewal loop on `Renew`, which must
land before P10. P7 and P8 are this reconstruction's best guesses at the two missing numbers; their
dependency order matters more than their labels. The #53 review also raised two items that never had
numbers: the `Register`/`Rejoin` split (§10.3, item 2), which can be its own PR or part of P10's
membership work, and `Drain()`, which belongs in P9. [inferred]

Related but outside this plan: #54 (`ci: DynamoDB Local and Redis service containers`, open) gives
P10's integration tests a store to run against in CI.

---

## 10. Owed, unscheduled, and unresolved

### 10.1 Owed by §5, not scheduled: a per-tick ownership check in `Tail`

[the original's §10 position, as #53 reports it: wanted, "owed by §5", "not scheduled"; the detail
is inferred]

On each tail tick, a node that *definitively* no longer holds the lease would end the stream with
`ErrNotOwner`. The gateway would then re-resolve and re-subscribe both the event stream and the
paired ephemeral stream to the winner.

- **For it:** a loser stops serving a read path that only the poll keeps fed (no live fan-out wakes
  reach it), the ephemeral stream gets re-paired (§5.6), and "is this node serving the room" lines up
  with "does it hold the lease", which is the drift behind #53's capacity bugs.
- **Against it:** it reverses §4.2's tested guarantee. Under the mutation "`Tail` returns on
  `ErrNotOwner`", `TestTailPollSurvivesReHome` fails. Done carelessly, it also brings back
  "disconnect every reader on a store blip" (#53 review, finding 2).

### 10.2 Open question: §4.2 against §10.1

The record holds both positions: §4.2 says the loser keeps serving correctly, and §10.1 says it
should stop. The code follows §4.2 (`tail.go` ignores `ErrNotOwner` on the tick and records "there is
an argument for the opposite"). **This needs a decision of its own, not one taken as a side effect
of another change.** [#53]

Points for whoever decides:

- The #53 author's reading, which they offered rather than decided: §4.2 is right for the **durable**
  path, since reads come from the shared log, so a loser is stale by at most one tick and never
  wrong. §10 is really about the **ephemeral** path, which has no log to re-read and does go silent.
  [#53]
- Under a shared Redis ephemeral bus, most of that silent stall disappears (§5.6). [inferred]
- A check that ended a stream only on a **definite** `!ok` with a nil error, and only once `Current`
  names a *different* owner, would never fire on a brownout, and that keeps the #53 finding-2
  regression from coming back. [inferred]
- The drain ordering question (§10.3, item 7) leans on §4.2 as well. Release-first is attractive
  because a reader that outlives the release stays correct. Whatever is decided here constrains that
  choice. [#53 review]

### 10.3 UNRESOLVED items recorded in the code

| # | Item | Where it is recorded | Why it is open | Suggested direction | Blocks |
|---|---|---|---|---|---|
| 1 | **`Deregister` and `Heartbeat` race to un-drain** | `membership.Registry.Deregister`, `Memory.Heartbeat` (#52), `Runtime.SetDraining` (#53) | `Deregister` must run while the node still serves, so a heartbeat is in flight by construction, and `Heartbeat` revives the node. The drain silently un-drains. | Today: stop the heartbeat loop first (§7.2). Structural: item 2. | P9 |
| 2 | **Split `Register`/`Rejoin` from `Heartbeat`** | the same sites | It reshapes the `Registry` interface, so it was kept out of the hash PR (#52) and the draining PR (#53). | Make revival explicit, so an in-flight heartbeat cannot perform it. Its own PR, together with `Drain()`. | P9, P10 |
| 3 | **`membership.Memory` never evicts** | #52 description | There is no `delete()`, so drained and expired rows are kept forever and every `View()` scans them under the lock. Membership has no token, unlike coord, so reaping is safe; it needs a grace period. | One retention decision, shared with item 4. | P10 |
| 4 | **DynamoDB TTL ignores timestamps more than five years in the past** | #50 review, #52 | "An unconditional expiry of zero" written by `Deregister` would never be reaped. | A reapable TTL attribute plus a draining flag (§8.2). | P10 |
| 5 | **Renewal is amplified per subscriber** | `tail.go` (#53) | Renewal runs per subscriber: about 31×, about 10 writes/second per 30-student class on one row. | P2: the per-room loop on `Renew`. | P10 |
| 6 | **`r.rooms` is never evicted** | #53 thread, `Runtime` | Materialized state outlives the lease the cap counts, so the cap bounds leases, not memory. Counting `r.rooms` instead would bring back the lifetime-counter bug. | Evict rooms alongside the `owned` prune, or document the cap as a bound on leases. Tied to P2's choice of what it renews. | setting a real cap |
| 7 | **`Shutdown` ordering against reader streams** | `Runtime.Shutdown` (#53) | Stopping the server first aims a reconnect storm at a pod that is already gone (the leases are still held). Releasing first lets re-resolvers land on the live new owner while readers keep working off the shared log. Either way, nothing ends reader streams *during* the drain, so they all disconnect together at exit. | Cancel per-room stream contexts on `Release` so disconnects are staggered. `Runtime` does not track those contexts today. | P9 |
| 8 | **Duplicates resolve to the lowest `Addr`** | `NewView` (#52) | It is deterministic but arbitrary. The newest registration is the row we actually want. | A registration epoch, or id-keyed rows (§8.2). | P10 |
| 9 | **Renewal failure cannot be observed** | `TODO(observability)` in `tail.go` | The package has no logger or metrics. A renewal that never succeeds silently brings back under-counting. The same applies to `View`'s "no rows" versus "all expired". | A counter, once observability lands. | none |
| 10 | **`Tail`'s poll cannot be driven by the sim** | `tail.go` (#53) | `time.NewTicker` ignores `WithClock`, so the tests that cover renewal sleep through real intervals. | Build the seam with P2, as a channel plus a stop func (§6.3). | P2, P7 |
| 11 | **Coord calls run inside the Runtime-wide mutex** | the `Coordinator` doc (#51), `Runtime` | A brownout stalls the whole node. `pruneOwnedLocked` is O(n) in the same critical section. | Requirement 1 (bounded calls) now; per-room locking later. | P10 |
| 12 | **The lease numbers differ from 01 §6.4** | `defaultLeaseTTL` (#53) | 3s/10s against 2s/6s. | Documented at the constant; revisit with P9's configuration. | none |

### 10.4 Decisions waiting on the owner

These are design calls, not fixes, and each review thread handed them back to the repo owner: §10.2
(§4.2 against §10.1), §10.3 item 7 (the drain ordering), item 6 (`r.rooms` eviction), items 3 and 4
(the registration retention period and the drain-row schema), and item 2 (the `Register`/`Rejoin`
interface change). P9 and P10 cannot be finished without the relevant ones. [#52, #53]
