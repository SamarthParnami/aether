# 07 — Owner placement design

> **Note (2026-12-25).** This is the original design from August 2026, published as written apart
> from a few generalised examples. Status since: P1 (#51) and P3 (#50, #52) are merged and P4 (#53)
> is in review. `file.go:line` references point at the code before P1, so line numbers have moved;
> where this doc and the code disagree, trust the code.
>
> Status when written: **design pass** (no code yet). Sequel to [05-design-gateway.md](05-design-gateway.md) —
> which specified routing but assumed a claim already existed — and to
> [06-design-dst.md](06-design-dst.md), whose exit gate this unblocks. It closes the last structural
> hole between "the DST passes" and "the system is deployable."

The owner layer is chaos-proven and the gateway routes to it. What is missing is the step *before*
routing: **nothing in the system ever causes a room to acquire an owner.** This document specifies
that step, argues its safety against the two-guard ownership model, and names the prerequisites it
pulls forward.

---

## 1. The gap

`roomruntime` acquires a lease **only when a request reaches it** — "claim-on-serve", documented at
`runtime.go:18-21`. Every owner-side entrypoint funnels through `acquire` (`runtime.go:243-249`),
the sole `coord.Claim` caller in the codebase: `Commit` (`runtime.go:169`), `Join`
(`runtime.go:205`), `Tail` (`tail.go:38`), `Broadcast`/`TailEphemeral` (`ephemeral.go:31,68`).

The gateway only dials a node that `coord.Current` already names. `OwnerLocator.Owner`
(`locator.go:74-80`) reads the directory and nothing else:

```go
lease, ok := l.coord.Current(roomID, l.now())
if !ok || lease.Addr == "" {
    return nil, "", ErrNoOwner
}
```

`coord.Memory.Current` (`memory.go:78-87`) returns `false` when the key is absent **or**
`!now.Before(cur.Expiry)`. `handleJoin`'s single, un-retried resolve at `server.go:280` then does
exactly one thing (`server.go:281-284`):

```go
owner, _, err := c.srv.locator.Owner(room)
if err != nil {
    c.send(errorFrame("UNAVAILABLE", "room has no reachable owner"))
    return
}
```

No claim attempt, no retry, no relay goroutine, no entry in `c.rooms`, socket left open — asserted
by `join_test.go:218-238` (`TestJoinNoOwnerErrors`). Routing needs a lease; a lease needs routing.
**An empty directory is a fixed point**, and a never-opened room is byte-identical to a lapsed one.

**This is the cold-start path, not a failover edge case.** On a fresh deploy no room has a lease, so
*no room can be entered through the gateway at all*. It is also the *normal* steady state: there is
no background renewal loop (`REPO-INDEX.md:308-316`), `Tail` acquires exactly once at stream start
(`tail.go:37-42`) and never re-claims, so a quiet room's lease lapses every `defaultLeaseTTL` = 10s
(`runtime.go:39`) and becomes unjoinable. And `Release` (`runtime.go:226-231`) zeroes `Expiry`
immediately (`memory.go:67-75`), so a graceful drain makes a room unroutable on the *very next*
`Current` call — which turns 01-design-backbone.md:274's "a deploy is a failover" into "a deploy is
a black hole" for every quiet room.

**Every DST test hides this, and I verified it against the code rather than taking it on faith.**
There is no placement anywhere in the gateway suite; each test places the owner *externally*, by
calling the runtime object directly and bypassing the gateway:

| Site | What it does |
|---|---|
| `dst_cluster_test.go:143` | `cl.owners[0].Commit(bg, "room", "seed", 1, …)` — "owner-0 claims `room` (publishes its addr into coord) by serving a seed commit" |
| `dst_commit_chaos_test.go:100` | `cl.owners[0].Commit(bg, room, "bootstrap", 1, …)` — bootstrap claim |
| `dst_commit_chaos_test.go:145` | `cl.owners[1].Join(bg, room)` after `killOwner(0)` + `time.Sleep(11s)` — the survivor is placed by hand |
| `dst_chaos_test.go:102` | `cl.owners[owner].Commit(bg, …)` driven by index; phase 2 commits at owner-1 to re-home the room |

The comment at `dst_commit_chaos_test.go:78-80` says so outright: *"Placement is external, as in every
DST test (the gateway can't route a room with no live owner — the missing owner-placement
mechanism)."* Those four call sites are the specification of "done": **delete them and the suite must
still pass.**

One correction to the framing this design started from: `dst_chaos_test.go` does not call
`owners[1].Join` — it re-homes by *committing* at owner-1 (`:102`, phase 2). Same crutch, different
verb; both are external placement.

---

## 2. Decision

| Decision | Choice | Why |
|---|---|---|
| Placement trigger | **Client demand at the gateway**, on `ErrNoOwner` only | The room id arrives in the `Join` frame. Nothing else in the system can enumerate rooms — `coord.Coordinator` (`coord.go:34-55`) and `logstore.LogStore` (`logstore.go:23-41`) have no `List`/`Scan`. |
| Target selection | **Rendezvous hashing (HRW)** over a live-membership view | Convergent across gateways with no coordination; minimal disruption on membership change; a pure function, so it is free on the hot path and trivially deterministic. |
| Who claims | **The target node, for itself**, via `acquire` — through the RPC the gateway was already going to send | `Lease.Addr` is published only by `Claim` (`coord.go:35-41`). Claiming on another node's behalf would manufacture the "owns-but-not-dialable" window 05-design-gateway.md:56-63 rejects. |
| Arbitration | **`coord.Claim`'s conditional write** — unchanged | One compare-and-set on one item (`memory.go:22-45`). Placement adds no new ownership primitive. |
| Where it is wired | A **new `OwnerOrPlace`**; `Owner()` stays non-placing | Join/relay/commit opt in; `handleBroadcast` (`server.go:546`) deliberately does not (invariant 6: the lossy tier must never drive durable-tier work). |
| Membership | **A second item type on the same DynamoDB table**, self-reported by each node | No new datastore, no new service, no K8s client. Empty/stale view ⇒ fall back to the co-located runtime, so membership is never load-bearing. |
| Redis | **Not involved** | CLAUDE.md: Redis is an accelerator, never load-bearing. See §6. |

**The decision, in one paragraph.** When `coord.Current` names a live, routable owner, that lease wins
— always, unconditionally, first. Only when it returns nothing does the gateway fall back to a pure
function `HRW(roomID, view)` over a cached membership snapshot, and dial that node *anyway* with the
RPC it was already going to send (`GetSnapshot` for a fresh Join, `Subscribe` for a relay, `Commit`
for a write). That node's existing claim-on-serve turns "being asked" into "owning": `acquire` →
`coord.Claim` → the conditional write publishes owner **and** addr atomically, and every other
gateway's next resolve takes the lease branch. **The hash says who to ASK; the lease says who OWNS;
the conditional Append says who WINS.** Placement costs zero extra round trips, zero proto changes,
and zero new processes; it adds one item type to a table that has to exist anyway, and a fallback
that makes even that item type optional.

---

## 3. The mechanism

### 3.1 `membership` — a new package, no callers, lands first

```go
package membership

type Node struct{ ID, Addr string }   // Addr is the same dialable value coord.Lease.Addr carries
type View struct{ Nodes []Node }      // sorted by ID; an immutable snapshot

func (v View) Rank(roomID string) []Node          // descending rendezvous weight, total order
func (v View) Primary(roomID string) (Node, bool)

type Registry interface {
    Heartbeat(ctx context.Context, n Node, now time.Time, ttl time.Duration) error
    Deregister(ctx context.Context, nodeID string, now time.Time) error
    View(ctx context.Context, now time.Time) (View, error)
}
```

Weight is `splitmix64(fnv1a64(nodeID || 0x00 || roomID))`; ties broken by `strings.Compare(ID)` so
the ranking is total and order-stable. **Not `hash/maphash`** — its seed is per-process random, which
would give every gateway a different placement function. That is the single easiest way to get this
design silently wrong, so a golden vector pins `Rank` in CI. FNV alone avalanches poorly on short
similar strings (`owner-0`/`owner-1`), hence the finalizer. `now` is a parameter, never a hidden
clock — the same convention `coord` states at `coord.go:10-13`, and what lets the single-threaded
`sim` (`sim.go:44,51`) call it synchronously.

A node with an empty `Addr` **must never register**. `Claim` does not validate addr, and
`locator.Owner` treats `Addr == ""` as `ErrNoOwner` (`locator.go:76`) while `memory.go:41-43` then
refuses every *other* node's claim — so a node that forgot `WithAddr` (`runtime.go:83-88`) could win
a placement and pin a room unroutable *and* unclaimable for a full TTL, repeatedly, with no runtime
recovery. Today that hole is unreachable because claim-on-serve only runs on a node the gateway
already dialed via a real lease. Placement makes it reachable; keeping empty-addr nodes out of the
view (plus a startup assertion in `cmd/aether-node`) is what keeps it closed, and it does so without
breaking the single-node/test default that `WithAddr` deliberately allows.

### 3.2 `OwnerLocator.OwnerOrPlace` — the routing change

`Owner()` keeps its exact signature and semantics; a new sibling adds the fallback:

```go
func WithPlacement(v ViewSource) LocatorOption   // alongside WithLocatorClock/WithLocatorHTTPClient (locator.go:47-54)
type ViewSource interface{ View() (membership.View, bool) }  // bool = "fresh enough to trust"

func (l *OwnerLocator) OwnerOrPlace(roomID string) (aetherv1connect.RoomServiceClient, string, error) {
    if c, addr, err := l.Owner(roomID); err == nil {
        return c, addr, nil            // the directory ALWAYS wins
    }
    if l.view == nil { return nil, "", ErrNoOwner }
    v, fresh := l.view.View()
    if !fresh { return nil, "", ErrNoOwner }   // ambiguity ⇒ today's behaviour: freeze
    for _, n := range v.Rank(roomID) {
        if l.penalized(n.Addr) { continue }
        return l.clientFor(n.Addr), n.Addr, nil
    }
    return nil, "", ErrNoOwner
}
```

`Invalidate` (`locator.go:87-91`) additionally records `penalty[addr] = l.now()`, consulted **only**
by the placement branch and expiring after ~2× lease TTL. The lease branch never consults it: a live
directory entry is authoritative even for a node we just failed to dial. This reuses the existing
`Invalidate` call sites (`server.go:367`, `server.go:524`) so "stop hashing to a sick node" needs no
new plumbing — and it is not optional. A node partitioned from coord but reachable from gateways
fails its own `Claim` forever while HRW keeps naming it; the penalty is what breaks that livelock by
falling through to `Rank[1]`.

Keeping `Owner()` non-placing is the difference between this and a pure-D2 design that puts the
fallback inside `Owner()`. It costs one extra method and buys three things: `handleBroadcast` stays
non-placing (invariant 6 — the cheapest-to-forge frame in the protocol must not create rooms and
write to coord); a future caller does not become a placement trigger by accident; and the read/place
coupling stays opt-in per call site rather than welded in.

### 3.3 Call sites (`server.go`)

- `handleJoin:280` → `OwnerOrPlace`, wrapped in **the short bounded retry 05-design-gateway.md:190-192
  has specified since the start and the code has never had**: ~3 attempts, jittered from `c.srv.rng`
  (`server.go:62-64,80-82` — synctest fakes the clock but *not* rand), then today's
  `Error{UNAVAILABLE}`. Also fix the asymmetry at `server.go:290-294`: a `GetSnapshot` failure must
  call `locator.Invalidate(addr)` the way `handleCommit:524` and `relay:367` do, or a freshly-placed
  room keeps hitting a pooled dead client.
- `relay:350` → `OwnerOrPlace`. **No new structure.** The existing freeze → `waitRetry` → `nextBackoff`
  loop (`server.go:338-377`, `464-487`) already *is* the retry driver; it simply starts resolving to a
  hashed node instead of to nothing, and its `subscribed`-gated backoff reset (`:369-371`) already does
  the right thing.
- `handleCommit:511` → `OwnerOrPlace`, one attempt (the SDK re-drives commits on its own timer).
- `handleBroadcast:546` → unchanged, still `Owner`.

### 3.4 Refusal: draining and capacity

`Runtime` gains a `draining` flag (set by preStop) and a `WithMaxRooms` admission gate. `acquire`
returns a distinct `ErrDraining` / `ErrAtCapacity`; `ownerrpc` maps both to `RESOURCE_EXHAUSTED`
(distinct from the `FAILED_PRECONDITION` that `ErrNotOwner`/`ErrConflict` already map to at
`ownerrpc/server.go:39-41`), and the gateway advances to `Rank[1]`. This is a genuine load-shedding
valve and it is what makes a rolling deploy safe: without it, a pod in preStop that has released its
rooms re-places them onto *itself* (node = gateway + owner, 05-design-gateway.md:52-56), and they die
with the pod holding live leases that name a dead address for a full TTL. It also finally gives the
`Tail`/`Release` re-acquire race a real fix instead of the warm-up-commit workaround at
`failover_test.go:51-56`.

**preStop ordering is load-bearing and silently wrong if reversed:** `Deregister` → wait 2× view
refresh → set `draining` → `Release` each room → exit. Backwards, a gateway with a 1s-stale view
re-places the room straight back onto the pod that is exiting.

### 3.5 End to end

*Never-opened or lapsed room R.* Client Joins gateway G. `coord.Current` misses. G computes
`HRW(R, view) = H`, dials `H.GetSnapshot(R)`. `Runtime.Join` → `acquire` → `coord.Claim(R, H, addrH,
now, ttl)` succeeds (free room, token bumps) → `ensureRoom` replays the log → snapshot returned. R is
in the directory with H's addr; every other gateway's next resolve takes the lease branch.

*Owner death.* Window B1 (dead owner, lease still live) is **unchanged** — the lease branch still
names the corpse and the relay backs off, exactly as today. Window B2 (lease lapsed, permanently dark
today) now resolves: the lease branch misses, the hash names a survivor, the survivor claims and
rebuilds. Every watcher's relay is already looping at ≤5s (`relayRetryCap`, `server.go:35`), so they
converge with no client action and no out-of-band `owners[1].Join`.

---

## 4. Why it is safe

**The claim, stated precisely.** For any two membership views V1, V2 — arbitrarily stale, arbitrarily
divergent, possibly empty — routing by *lease-first, HRW fallback* cannot cause two nodes to both
append at the same `room_seq`. The proof rests on two layers, and **neither of them is the view**.

**Layer 1 — soft, the coord lease.** Every owner-side entrypoint calls `acquire` before touching a
room. `acquire` calls `coord.Claim`, a single compare-and-set on a single key (`memory.go:22-45`:
taken if free/expired with `token+1`, extended if already ours with the token preserved, refused
otherwise). No matter how many nodes divergent views point at, at most one holds the lease at any
instant; the losers get `ErrNotOwner` → `FAILED_PRECONDITION` (`ownerrpc/server.go:39-41`) → the
gateway re-resolves and now sees the winner's lease. **The hash never adjudicates. It decides only
who is allowed to ask.** The gateway itself never writes to coord — it has no path to make two claims
succeed. Divergent views cost exactly one wasted RPC per disagreeing gateway, then converge, because
the moment either candidate claims, both gateways leave the hash branch entirely.

**Layer 2 — hard, the log. This is the layer that must carry the argument.** Suppose the lease is
briefly wrong and two nodes both believe they own R, both restored to head H. Both accept a commit;
both call `logstore.Append(ctx, R, H+1, ev)`. The conditional append (`logstore.go:24-26`) admits
exactly one. The loser gets `ErrConflict`, `commitLocked` does `delete(r.rooms, roomID)`
(`runtime.go:184`) and rebuilds from the log on next access. Zero durable events lost, zero
duplicated, `room_seq` contiguous. **Correctness rests here — not on the lease, and certainly not on
the hash.** This is CLAUDE.md invariant 4's two guards, byte-identical after this change: placement
adds no writer of the log and no path around `Append`.

**I am not claiming placement guarantees single ownership. It does not, by construction.** Placement
is a liveness/routing mechanism. Its correctness obligations are exactly three, and all three hold:
never write to coord itself, never publish an addr on another node's behalf, never fire on anything
but a genuinely absent lease.

### 4.1 Under partition

- **Gateway ↮ owner (owner healthy, still renewing).** Placement **does not fire.** It is gated on
  `ErrNoOwner`, never on "I can't dial the owner": `relay:367` and `handleCommit:524` keep their
  current `Invalidate` + freeze/Nack behaviour. A minority-side gateway therefore cannot yank a live
  room away from an owner the rest of the fleet can reach. The cost is real and I will not dress it
  up — those clients freeze until they reconnect through another gateway or the owner genuinely loses
  coord. I chose the freeze over the flap.
- **Owner ↮ coord.** The owner's next `acquire` fails, it drops the room (`runtime.go:245`) and
  returns `ErrNotOwner`. The lease lapses on its own stored expiry; only then does any gateway see
  `ErrNoOwner` and place elsewhere. A lagging ex-owner (GC pause, TCP timeout) is a zombie that may
  still accept a `Commit` — and dies on the conditional append above.
- **Gateway ↮ coord.** This one exposes a real interface gap and it is the reason PR **P1** exists.
  `Current(roomID string, now time.Time) (Lease, bool)` (`coord.go:51-54`) has **no ctx and no error**,
  so a DynamoDB adapter must render a throttle or a timeout as `false` — *indistinguishable from
  "unowned"*. Today that is a harmless dead end (an UNAVAILABLE frame). With placement it converts a
  coord brownout into a fleet-wide claim storm aimed at the store that is already failing — the single
  most plausible way this feature causes an outage it would not otherwise have had. **Widening
  `Coordinator` to take `ctx` and return `error` is a hard prerequisite, not hygiene**, and on error
  the resolve must take the `ErrNoOwner`/freeze branch and never the hash branch. Second belt:
  `ViewSource.View()` returns `fresh=false` past `maxViewAge`, disabling placement entirely. Ambiguity
  ⇒ freeze, per 01-design-backbone.md:240.

### 4.2 Under clock skew

The honest statement is uncomfortable, so here it is plainly. `coord.Claim` evaluates expiry against
the **caller's** `now` (`memory.go:27`) — there is no server-side clock. A survivor H with a fast
clock can judge live owner A's lease expired and take it over (token bump) while A is still serving.

Two things bound it. First, **the trigger's clock is not the deciding clock**: the gateway's `now`
only decides whether to *attempt*; the claiming node's own `r.now()` inside `acquire` decides whether
it *wins*. A premature steal requires the candidate node's clock to be fast, which is a pre-existing
property of the lease design (`coord.go:15-20`), not something placement introduces. Second, the
overlap ends at the durable write: whichever of A/H appends at H+1 first wins, the loser conflicts
and rebuilds — at-most-one **effective** owner, exactly as invariant 4 defines it. Reads stay correct
on both nodes because `Tail` always reads events from the shared log and never from fan-out — the
fan-out handler only signals a coalescing wake (`tail.go:47-53`) while the events come from
`r.log.Read` (`tail.go:63`) — and its 3s poll (`runtime.go:41-48`) makes the loser's watchers pick up the
winner's commits within one tick.

Observable damage is bounded to: one duplicate rebuild, one bumped token, ≤3s of extra read latency
for watchers attached to the loser. Failover *timing* assumes TTL ≫ max inter-node skew — 10s against
NTP-synced nodes at <100ms is two orders of margin.

**What placement genuinely worsens: exposure, not the hole.** Pre-placement an unowned-looking room
received no traffic, so nobody was there to race. Post-placement a divergent view actively
manufactures a second claimant, so takeovers go from rare to routine — and every takeover bumps the
fencing token (`memory.go:33`). Today that is free: the token is fetched and discarded (see the
`acquire` doc in `runtime.go`). It stops being free the moment snapshots land. The log store already
takes the other half: `Append` and `WriteSnapshot` carry an epoch and refuse a write below the
stored one with `logstore.ErrFenced`, and `Fence` raises it. But `Runtime` still writes at epoch 0,
so in practice any writer, including a zombie owner, could still write a snapshot. **Hard
prerequisite: `Runtime` must retain the granted lease per room, `Fence` the log with its token on
every claim, and pass the token as the epoch on every write, *before* snapshots ship.** Shipping
placement and unfenced snapshots together is the one combination that breaks invariant 4.

---

## 5. What this does not fix

Named plainly, because each one is a real cost of choosing this design.

- **A sick-but-heartbeating node poisons a deterministic 1/N slice of all rooms.** Heartbeat liveness
  is not serving liveness — a node in a long GC pause, or wedged on the Runtime-wide mutex held across
  the append (`runtime.go:68-73`), keeps heartbeating while serving nothing. Every gateway hashes the
  same rooms there, deterministically, forever. The penalty map is per-process, expiring and unshared,
  so each gateway must learn and re-learn independently. The real fix (a node self-deregistering when
  it fails its own readiness check) requires a node to detect its own sickness — the classic hard part.
  The operator escape hatch on EKS is `kubectl delete pod`: a new pod is a new ID, so the ring
  re-ranks. That is an action, not a mechanism.
- **Rebuild is the dominant recovery cost, and it is serialized.** `ensureRoom` reads the **full** log
  (`runtime.go:257`, "snapshots are an optimization added later") and it runs **under the Runtime-wide
  `r.mu`** (taken at `runtime.go:166` and `202-203`). A node absorbing N re-homed rooms replays N full
  logs behind *one* lock. This is why HRW's even scatter matters more than placement latency does, and
  it makes snapshots part of this work rather than after it.
- **HRW balances room COUNT, not load.** A 300-watcher class weighs the same as an idle room, and the
  hot spot is *deterministic* — you cannot restart your way out of it. There is no per-room override
  and no rebalancer; rooms land where they land until the lease lapses.
- **Placement turns an unauthenticated Join into room creation.** Auth is `DevAuthenticator`
  (`auth.go:25-38`) — it trusts a header, with no room-level authorization anywhere — and `ensureRoom`
  (`runtime.go:253-264`) materializes an empty room for any string. Today a Join to a random room id
  bounces with UNAVAILABLE and creates nothing. Afterwards it dials a node, wins a claim, writes a
  coord item and allocates a room, **with a placement target the attacker selects by choosing the room
  id**. A `RoomAuthorizer` seam gating `handleJoin` before placement, plus a per-connection placement
  rate limit, is a shipping gate — not hardening to add later.
- **No circuit breaker.** The errorful `Coordinator` (P1) and the `fresh=false` gate cover coord errors
  and view staleness respectively, but neither is a breaker. A process-wide "open after C consecutive
  failed placements, resolve-only for a jittered window" is the missing third belt; it is deferred, not
  denied (§10).
- **Observability regresses in disguise.** The relay's no-owner branch will now rarely fire, so FROZEN
  gets rarer — good — but a *bad* placement produces repeated `streamRoom` failures backing off to the
  5s cap, which is indistinguishable from owner death at the client. "No owner" and "placed but
  unreachable" must be separate counters or this design's own failure mode is invisible in prod.
- **`Tail` never re-checks ownership** (one-shot `acquire`, `tail.go:37-42`, deliberately). A node that
  loses a placement race keeps serving its existing watchers a correct-but-≤3s-stale stream
  indefinitely, until those clients re-Join or commit. More placement means more of these. The fix is a
  per-poll-tick ownership check in `tail.go` returning `ErrNotOwner`; this design owes it.
- **h2c becomes load-bearing sooner.** `WithLocatorHTTPClient`'s comment (`locator.go:36-46`) records
  that the default HTTP/1.1 transport gives one TCP conn per `Subscribe` stream with
  `MaxIdleConnsPerHost=2` starving unary reuse. Concentrating rooms multiplies gateway→owner streams
  per node.
- **Demand-driven means a room with no clients is never placed.** Correct and cheap — but a recorder, a server-side
  agent, or a "warm the room at 09:59 for the 10:00 class" pre-warm must model
  itself as a client that Joins. Nothing here can be asked to pre-place.

---

## 6. What was rejected, and why

**Redis consumer-group placement (y-redis style) — rejected on durability.** The shape: workers pull
room assignments from a Redis stream consumer group; group membership and pending-entry ownership are
the placement state. It is genuinely elegant and it is what the Yjs ecosystem uses (§7). It is
rejected here for two independent reasons. First, **Redis replication is asynchronous**: a primary can
acknowledge an `XREADGROUP` claim (or an assignment write) and then fail over to a replica that never
received it, so *acknowledged placement state is lost* — and the recovery from that loss is exactly
the split-brain window the lease exists to avoid. Second, CLAUDE.md's own rule: Redis is "an
accelerator only, never load-bearing", and `fanout` is deliberately the *only* thing that touches it,
with the durable log repairing anything Redis drops. Placement is a routing decision that gates every
Join; putting it behind an async-replicated store makes Redis load-bearing for room availability by
definition. Note this also supersedes 01-design-backbone.md:253's "Redis split by role (coord/lease ·
stream+ephem)" for the coord half — the code already commits coord to DynamoDB (`memory.go:8-10`) and
this design is what makes that commitment binding.

**A dedicated placement controller (leader-elected desired-state assignments) — rejected on
constraint 1 and on the cold-start path.** Even implemented as a *role* rather than a deployment
(every `aether-node` runs the loop, one acts), it is a new failure domain by every measure that
matters: an election, a monotonic epoch, a desired-state store, a third room state
(*assigned-but-unclaimed*) that no data-plane component can observe (`Owner()` reads only
`coord.Current`), two runbooks, and its own dashboards. Three specific killers. (a) **It puts a
control loop on the cold-start path**: no never-opened room and no lapsed room can be placed unless
the controller is elected *and* making progress — in a product where many classes start at the top of
the hour, "no leader" is a total outage caused by a component the system's correctness explicitly
does not need. (b) Its break-glass escape hatch is gated on `co.Current(ControllerKey)` showing no
live lease, which is false in the most likely failure mode — a leader that renews successfully but
makes no progress — so the fallback is disabled exactly when it is needed. (c) Leader churn is worst
during a rolling deploy, i.e. precisely when every rolled pod's rooms need re-placing, and all that
re-placement serializes through the one process the rollout is restarting. It buys capacity-aware
placement and pre-emptive re-placement; neither is a Phase-1 requirement.

**Bid-and-race (demand-driven claim race with load-weighted bid delays) — rejected on latency and on
mass-failover concentration.** It has the best protection stack of the four candidates (it is the only
one that specifies a circuit breaker, and the only one that catches the empty-`Addr` hole outright —
both ideas are adopted here). But it puts an **unconditional sleep on the cold-room critical path** in
a design whose entire purpose is liveness: the bid delay is `loadWeight()*bidUnit + U(0, J)` with
`J = min(200ms, 5ms×peers)`, evaluated *before* the double-check, so placement latency grows with
fleet size by construction. And on the case that matters most — a node dies holding 200 rooms — a pure
race concentrates them on whichever survivor is fastest, each costing a full-log rebuild serialized
behind that node's global mutex, which is a plausible OOMKill cascade where the next survivor inherits
a bigger pile. HRW gives even scatter by construction; the race gives an emergent distribution
governed by `roomsOwned`, a load proxy it admits is bad. It also *requires* background lease renewal
(without it every quiet room re-races every TTL and flaps every watcher), at an honest ~150 WCU/s
sustained — a permanent bill this design does not pay.

**Gateway-directed claim via a new `AssumeOwnership` RPC — rejected, but half-adopted.** Its trigger
discipline is the best of the four and **this design takes it**: the separate `OwnerOrPlace`,
`Owner()` left non-placing, `handleBroadcast` excluded, the draining/capacity refusal, and the
empty-view → local-runtime fallback. What is rejected is the *extra verb*. `AssumeOwnership` adds one
in-cluster round trip before the `GetSnapshot` the gateway is going to send anyway, and the target
does its full `ensureRoom` log replay under `r.mu` inside `Assume` — so the client waits on the replay
before the snapshot fetch even starts. That cost exists to buy proto purity, not latency. Worse, the
extra RPC then has to be defended: a per-gateway single-flight, a token bucket and a 2s per-room
cooldown, most of which recovers amplification the extra RPC created (HRW convergence means ~9 of
every 10 `Assume` calls at the hour boundary hit a no-op fast path while still consuming rate-limiter
tokens, and the cooldown short-circuits the very bounded-Join-retry the design adds). Riding the
in-flight RPC gets the same placement with zero of that machinery.

**Honest cost of that rejection.** Not having a place *verb* means a placement is invisible in RPC
metrics and a read (`GetSnapshot`/`Subscribe`) still implies a claim — the pattern `runtime.go:194-200`
warns about. Two mitigations. The warning's intent is "never fan a read to an **arbitrary** node";
HRW is not arbitrary — it is convergent across gateways and fires only when no lease exists, so an
idle bystander is never asked about a room that has an owner. And the forward path stays open: an
additive `bool may_place` field on `GetSnapshotRequest`/`SubscribeRequest`/`CommitRequest` (proto3
field-add, `buf breaking` stays green) would let the owner refuse to claim on a read and make both
ends countable, without ever needing a new RPC. That is a later step (§10), not a prerequisite.

---

## 7. How other systems avoid needing this

Worth stating because it reframes what placement *is*. The two most-scaled Yjs backends do not solve
placement — **they avoid needing it, by giving up the single writer.**

**y-redis / y-hub: no document ownership model at all.** Its own framing is that "no coordination is
needed." Servers are stateless, never hold the document in memory, and stream updates through Redis
streams; a separate worker pool merges and persists, coordinated by Redis consumer groups. Two servers
writing the same document concurrently is not split-brain, because **CRDT merge is commutative** —
order does not change the result, so there is nothing to arbitrate and therefore no owner to elect.

**Hocuspocus: every instance holds every active document**, synced by Redis pub/sub with Redlock for
locking. Their own documentation concedes the consequence: *"all messages will be handled on all
instances… if you are trying to reduce CPU load by spawning multiple servers, you should not connect
them via Redis."* That scales **connections**, not work — the opposite trade from placement.

**The conclusion, stated as a trade rather than a comparison.** Neither ecosystem solved placement.
They removed the requirement, by removing the single writer. Aether cannot make that trade, and the
reason is in the product: `room_seq` is a server-assigned total order, commits are permission-checked
before they persist, and the log is an auditable record of who did what in a classroom. Every one of
those needs *one* writer per room. **Placement is therefore the price of server-authoritative total
ordering — not an oversight in the design.** It is what you owe once you decide that "the tutor moved
the slide" is a fact the server ordered and could refuse, rather than an update that merges.

---

## 8. Incremental PR plan

Small, independently mergeable, lowest-risk first — the G1–G11 shape. Each names the invariant it
proves and the test that proves it. Only **P6** changes observable behaviour, and it is the same diff
that deletes the tests' external scaffolding.

| # | PR | Invariant it proves | Test that proves it | Depends on |
|---|----|---------------------|---------------------|-----------|
| P1 | **errorful `Coordinator`** — `ctx` + `error` on `Claim`/`Renew`/`Release`/`Current`; `Memory` and both call sites (`runtime.go:244`, `locator.go:75`) threaded. Zero behaviour change. | "Store unreachable" is never rendered as "room unowned". | A `FaultyCoord` decorator that errors on demand: `Owner` propagates a distinct error and the relay freezes — it must not take a placement branch (unwired here, asserted from P5 on). | — |
| P2 | **claim coalescing** in `acquire` + `WithClaimSkew` — skip the coord round trip while the granted lease is fresh. | One conditional write per room per (TTL−skew), regardless of serve rate. | A counting `Coordinator` decorator: N `Commit`s inside one TTL ⇒ exactly one `Claim`. | P1 |
| P3 | **`go/internal/membership`** — `Node`/`View`/`Rank`/`Primary`/`Registry` + `Memory`. No callers. | HRW is total, order-stable, identical across processes, and minimally disruptive. | Golden vector pinning `Rank` for fixed inputs (a hash change that would re-place the fleet fails CI); balance and minimal-disruption property tests; a lint/test asserting `hash/maphash` is not imported. | — |
| P4 | **draining + capacity refusal** — `Runtime.SetDraining`, `WithMaxRooms`, `ErrDraining`/`ErrAtCapacity`; `ownerrpc` maps both to `RESOURCE_EXHAUSTED`. Inert (nothing sets them). | A draining node never re-takes a room it released. | Unit: `Release` then `Commit`/`Join`/`Tail` on a draining runtime ⇒ `ErrDraining`, and `coord.Current` still shows no lease. Also replaces the warm-up-commit workaround at `failover_test.go:51-56`. | — |
| P5 | **`OwnerOrPlace` + `WithPlacement` + penalty-on-`Invalidate`** in `locator.go`. `Owner()` untouched; no call site wired. | Lease-first: a live lease beats the hash unconditionally; a stale view degrades to today's `ErrNoOwner`; a penalized addr falls through to `Rank[1]`. | Locator unit tests for each of those four cases, plus: a coord error takes the freeze branch, never the hash branch (the P1 payoff). | P1, P3 |
| P6 | **wire it on** — `handleJoin`/`relay`/`handleCommit` → `OwnerOrPlace`; the bounded Join retry (05-design-gateway.md:190-192); the missing `Invalidate` at `server.go:290-294`. `handleBroadcast` unchanged. | **A client Joins a never-before-seen room through a gateway, with zero out-of-band setup, and gets `Joined`.** Impossible today. | That test — and the **deletions**: `dst_cluster_test.go:143`, `dst_commit_chaos_test.go:100`, `dst_commit_chaos_test.go:145`, `dst_chaos_test.go:102`'s owner-index placement. `TestJoinNoOwnerErrors` (`join_test.go:218-238`) is retargeted to "no placement source configured ⇒ UNAVAILABLE", which keeps the old behaviour under test. | P2, P4, P5 |
| P7 | **DST faults + teeth** — heartbeat-aware `killOwner` (`dst_cluster_test.go:110`) so the view converges on the registration TTL rather than instantly; new `freezeView(gwIdx, d)` and `driftClock(nodeIdx, δ)`. | The interesting cases actually fire, and cannot silently stop firing. | New `chaosCounts`-style counters, each asserted `> 0` across the sweep: `placed`, `placeLost` (a hashed node lost the `Claim` race and the gateway re-resolved onto the winner), `penaltyFallback`, `staleViewFreeze`, `drainRefused`. The existing `conflict` counter must **increase** — the hard backstop being exercised more, not less. | P6 |
| P8 | **de-duplicate the policy** — `roomruntime/dst_failover_test.go`'s `lowestAlive()` (`:139-146`, `:197`) becomes `view.Primary(room)`. Net-negative LOC. | The production placement function is what the bit-for-bit owner sweep exercises. | The existing 120-seed `TestDST_FailoverConvergence`, unchanged in assertions. | P3, P7 |
| P9 | **`cmd/aether-node`** (the directory is empty but for `.gitkeep`) — heartbeat loop, readiness, preStop ordering: `Deregister` → wait 2× view refresh → `SetDraining` → `Release` → exit. | A rolling deploy re-places rooms onto survivors instead of onto the exiting pod. | A drain test in the DST harness: drain owner-0 and assert its rooms land elsewhere with no ping-pong and no lease naming the drained addr. | P4, P6 |
| P10 | **DynamoDB adapters** — `coord.Coordinator` + `membership.Registry` against one table (§9). | The in-memory semantics port exactly, including token monotonicity across release→reclaim. | The existing `coord/memory_test.go` contract tests (notably `TestTakeoverAfterExpiryBumpsToken:29` and `TestProp_AtMostOneOwnerAndMonotonicToken:88`) re-run against the adapter via a shared conformance suite. | P1, P3 |

**Readiness must NOT gate on the registry.** Gating pod readiness on `len(view.Nodes) > 0` couples
every pod's readiness to a shared external store: one DynamoDB blip makes the whole fleet unready at
once, the ALB drops all targets and a rollout stalls mid-way. Instead, an empty or stale view makes
`OwnerOrPlace` fall back to the **co-located local runtime's addr** (node = gateway + owner,
05-design-gateway.md:52-56) — degrading to "the gateway that got the client places the room locally",
which is worse placement but not an outage. That is what keeps membership off the load-bearing path.

---

## 9. What this forces on the DynamoDB coord adapter

The adapter lands next, so the interface must fit it. The strongest argument for this design against
DynamoDB is negative: **it needs no Scan, no GSI, and no room registry.** A sweeper would have to
answer "which rooms exist and are unowned", which `coord.Coordinator` (`coord.go:34-55`) and
`logstore.LogStore` (`logstore.go:23-41`) simply cannot — there is no `List`/`Scan`, and `ensureRoom`
materializes any string, so "a room exists" is not a defined predicate. Demand-driven placement needs
neither: the room id arrives in the `Join` frame, and the target is *computed*.

**One table, two item types.**

| Item | PK | SK | Attributes |
|---|---|---|---|
| Lease (already planned) | `room#<roomID>` | `lease` | `owner (S)`, `addr (S)`, `expiry_ms (N)`, `token (N)`, `gc_ttl (N)` |
| Membership (new) | `node` | `<nodeID>` | `addr (S)`, `expiry_ms (N)`, `draining (BOOL)`, `gc_ttl (N)` |

**`Claim` cannot be one `UpdateItem`.** `memory.go:33` bumps the token on the takeover branch and
`:38` preserves it on a re-claim; a condition expression cannot make `ADD #token :one` conditional on
*which disjunct matched*, and that semantic is asserted by `coord/memory_test.go:29` and `:47`. Two
conditional updates, **re-claim first** because claim-on-serve makes re-claims the common case:

1. re-claim — `ConditionExpression: owner = :me AND expiry_ms > :now`, `SET addr = :addr, expiry_ms = :exp` (token untouched);
2. on `ConditionalCheckFailedException`, takeover — `ConditionExpression: attribute_not_exists(PK) OR expiry_ms <= :now`, `SET owner = :me, addr = :addr, expiry_ms = :exp ADD #token :one`;
3. both failing ⇒ another node holds an unexpired lease ⇒ `(Lease{}, false, nil)`.

`ReturnValues: ALL_NEW` so the granted lease comes back with no follow-up read. One write in the
common case, two on takeover — and with **P2's coalescing** most re-claims never reach DynamoDB at
all. (Relaxing the contract to bump the token on *every* claim collapses this to one `UpdateItem` and
is still safe — fencing needs only monotonicity — but it changes a documented, tested semantic, so it
belongs in its own PR with its own doc note, not smuggled into the adapter.)

**`Renew`** = conditional `UpdateItem` on `owner = :me AND expiry_ms > :now`, `SET expiry_ms` only —
addr and token preserved, exactly as `memory.go:56-58` states and for the same reason (a renewal loop
that wants to change addr must re-`Claim`).

**`Release`** = conditional `UpdateItem` `SET expiry_ms = 0` guarded on `owner = :me` — **not
`DeleteItem`**, per the token-monotonicity comment at `memory.go:63-66`. **The corollary trap:**
`gc_ttl` must be set *far* beyond the lease (e.g. `expiry + 7d`), because a DynamoDB TTL delete of the
item silently resets `token` to 0 on the next claim and breaks fencing — the exact bug `Release` was
written to avoid.

**`Current`** = `GetItem` plus a **caller-side `expiry_ms > now` comparison**, exactly as
`memory.go:83` does. DynamoDB TTL deletion lags up to 48h and must carry no expiry semantics; it is
garbage collection only. This is the classic way a TTL design goes wrong when ported. Eventually
consistent reads are acceptable and halve the cost at the highest-QPS access pattern in the system —
both failure directions are already handled, and HRW convergence is what makes the stale-miss
direction cheap: a stale miss hashes to the same node the lease already names, which re-claims (no
token bump, holder branch) and answers correctly. A stale *hit* naming a dead owner fails the dial and
hits `Invalidate` + re-resolve (`server.go:367,524`).

**Membership.** `Heartbeat` = one unconditional `PutItem` (a node owns its own row, no contention).
`View` = one `Query(PK="node")` with `ConsistentRead: true` — a handful of ~100-byte items, ~1 RCU,
and the strong read tightens the drain window that the preStop ordering depends on. `Deregister` =
conditional `UpdateItem` setting `draining = true, expiry_ms = 0`. Expiry filtered caller-side, same
rule as the lease. The fixed `PK="node"` partition caps at 3000 RCU / 1000 WCU — fine to hundreds of
nodes; shard to `node#<i mod 8>` with a fan-out Query well before that ever binds.

**Cost shape.** 30 nodes at a 2s heartbeat and a 1s view refresh ⇒ ~15 WPS + ~30 RPS on one small
partition, forever: single-digit dollars/month. Placement's incremental `Claim` load is the number to
watch, and it is P2 that makes it safe: unmitigated claim-on-serve is O(watchers) conditional writes
per room per serve, which at an hour boundary (500 rooms × many watchers each) is a genuine write
storm; coalesced it is one conditional write per room per (TTL−skew) ≈ 62 WPS at 500 rooms.
**Coalescing is a hard prerequisite for the DynamoDB milestone, not an optimization.** The dominant
DynamoDB cost is `Current` itself and it exists today independent of placement — every Join, Commit,
Broadcast and relay retry calls it (`server.go:280,511,546`; `locator.go:75`) — so a short
positive-and-negative cache in `OwnerLocator`, well below the lease TTL, should be sized before the
adapter ships.

**The one breaking change.** `Current(roomID string, now time.Time) (Lease, bool)` must become
`(ctx, roomID, now) (Lease, bool, error)`, and the same for `Claim`/`Renew`/`Release`. **It must land
before the adapter, not after** — see §4.1.

---

## 10. Open questions / deferred

- **Membership source: resolved → a DynamoDB node registry, not K8s.** A K8s `EndpointSlice` watch
  needs client-go, RBAC and an informer goroutine (which would break the synctest bubble — a real
  watch is not durably blocking), and it reports *pod Readiness*, not "this runtime can accept a
  room": a pod can be Ready with a wedged runtime or mid-drain. Headless-service DNS is stale by
  kube-dns TTL and gives pod IPs rather than the addr the runtime actually publishes into
  `Lease.Addr`. The DynamoDB registry reuses the store, the TTL idiom and the injected clock we
  already have, is self-reported (so it means "I am serving"), and is trivially fakeable per-gateway
  in the DST — which we *need*, in order to test divergent views at all. What stays open: the
  heartbeat/TTL constants, the hysteresis `k` (a node must be absent for k refreshes before removal
  and present for k before addition — cheap, but it must be in the design, not bolted on), and the
  shard count if the fleet ever outgrows one partition.
- **Load balancing and rebalancing: deferred, and this design has none.** HRW balances room count, not
  load; there is no room weight, no capacity feedback beyond the binary `WithMaxRooms` refusal, no way
  to move a hot room, and no per-room operator override. Rooms placed by an earlier view stay put
  until their lease lapses. The first thing to add when this bites is a per-room override item in
  coord, consulted before the hash — cheap, and it is also the operator escape hatch §5 says is
  missing.
- **Background lease renewal: deferred, deliberately.** Without it a quiet room's lease lapses every
  TTL — but under lease-first HRW the next resolve hashes to the *same* node, where `r.rooms` still
  holds the room, so the re-place is one conditional write and no rebuild. That is an emergent
  property of hash stability, not a guarantee: it breaks on any membership change, and it means a
  quiet room's token churns once per TTL, which matters once snapshots are token-fenced. The
  alternative (renew at ttl/3) costs ~150 WCU/s at 500 rooms, sustained, forever. Revisit when
  snapshots land or when token churn shows up in metrics — not before.
- **Snapshots are now a placement prerequisite in practice.** Every placement is a full log replay on
  the Join path, serialized under `r.mu`. This should be treated as part of this work, not after it —
  and it comes bundled with the `WriteSnapshot` token fence (§4.2).
- **Room-level authorization + a placement rate limit: shipping gate, unscheduled.** §5 states the
  attack. It needs a `RoomAuthorizer` seam in `handleJoin` before placement, with `AllowAllRooms{}` as
  the Phase-1 default and a roster/JWT-claim impl at app integration.
- **A process-wide placement circuit breaker: deferred.** Open after C consecutive failed placements,
  resolve-only for a jittered window. Adopted in principle from the bid-and-race proposal; the
  errorful `Coordinator` (P1) is the higher-value half and lands first.
- **`may_place` on the read RPCs: deferred.** An additive `bool may_place` on
  `GetSnapshotRequest`/`SubscribeRequest`/`CommitRequest` would let the owner refuse to claim on a
  read, make placements countable at both ends, and eventually make `GetSnapshot`/`Subscribe` strict
  non-claiming reads — closing the hazard `runtime.go:194-200` documents. `buf breaking` stays green.
  Not needed to close the gap; worth doing before the read path grows more callers.
- **`Tail`'s missing ownership re-check.** ~15 LOC: a per-poll-tick ownership check returning
  `ErrNotOwner` so a placement loser stops serving a lagging read path. Owed by this design (§5), not
  scheduled here.
- **Lease TTL vs the documented failover floor.** `defaultLeaseTTL` is 10s (`runtime.go:39`) against
  01-design-backbone.md:236-238's ~6s expire / ~2s renew. Placement does not change the floor — a dead
  owner's lease must still lapse before anyone can take over — so the worst-case unroutable window is
  lease TTL + one relay retry ≈ 15s, comfortably inside the SDK's commit budget but well outside the
  documented target. Cutting the TTL is a separate decision with its own trade (false-positive
  takeovers under GC), and it should be made explicitly rather than discovered.
