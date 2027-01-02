# 07 — Owner placement design

> **Note (2026-12-25).** This is the original design from August 2026, published as written apart
> from a few generalised examples. Status since: P1 (#51) and P3 (#50, #52) are merged and P4 (#53)
> is in review. `file.go:line` references point at the code before P1, so line numbers have moved;
> where this doc and the code disagree, trust the code.
>
> What the #51–#53 reviews changed is in [§11](#11-amendments-after-review-5153). Passages it
> supersedes or amends stay as written and carry an inline *[§11.n]* pointer. #53 has since
> merged; current status is in §11.10.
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
| Membership | **A second item type on the same DynamoDB table**, self-reported by each node | No new datastore, no new service, no K8s client. Empty/stale view ⇒ fall back to the co-located runtime, so membership is never load-bearing. *[Superseded, §11.1: an empty or stale view freezes.]* |
| Redis | **Not involved** | CLAUDE.md: Redis is an accelerator, never load-bearing. See §6. |

**The decision, in one paragraph.** When `coord.Current` names a live, routable owner, that lease wins
— always, unconditionally, first. Only when it returns nothing *(a definite `ErrNoOwner`; an
unreadable directory freezes, §11.1)* does the gateway fall back to a pure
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
the ranking is total and order-stable. *[Superseded by #52: the `0x00` separator is now an 8-byte
length prefix, §11.5.]* **Not `hash/maphash`** — its seed is per-process random, which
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

*[§11.1: since P1, only a definite `ErrNoOwner` from `Owner` may reach the placement branch, and an
unreadable directory (`ErrDirectoryUnavailable`) freezes. The sketch's `err == nil` test predates
that split.]*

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
re-places the room straight back onto the pod that is exiting. *[Amended, §11.2: the order starts by
stopping the heartbeat loop.]*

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
exactly one. The loser gets `ErrConflict`, `persist` does `delete(r.rooms, roomID)`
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
winner's commits within one tick. *[§5 and §10 ask for the opposite; open question, §11.7.]*

**Qualified for a co-located node.** The first bound assumes the gateway and the claiming runtime
run on different clocks. On a node that runs both in one process (as `aether-node` does), the
trigger's clock *is* the deciding clock. A node fast by more than a live lease's remaining time sees
that lease as expired, sees only its own registration as live (the others expire on its clock), so
it places every room its clients touch on itself and takes each over. The second bound still holds:
the deposed owner's next acquire is refused and its next append conflicts, so the room never has
two owners writing and no committed event is lost. The cost is a needless takeover per room touched.
**How often:** only when a node's clock is ahead of the owner's by more than the lease's remaining
time (up to the TTL, 6 s in `aether-node`), so never on NTP-synced nodes (well under 100ms apart). **What it costs
when it happens:** one in-flight write from the deposed owner can still land until the new owner has fenced
the log (`ErrFenced` from then on), and the log stays linear (one writer per `room_seq`); the deposed owner's
renewal pass ends its watchers' streams within a third of the TTL, and they go to the new owner; and rooms pile onto the skewed
node, so if it then dies they freeze for TTL plus the skew before anyone may take them.
`TestKnownLimitCoLocatedFastNodeTakesALiveRoom` pins this as a known limit. The fix belongs in
`coord.Claim`: take a lease over only once it has been expired for longer than the maximum
inter-node skew, on the claimant's clock. That costs the same margin on every real failover, so it
is owed to the coord lane as its own decision, not taken here. *[#92 review, S2]*

Observable damage is bounded to: one duplicate rebuild, one bumped token, ≤3s of extra read latency
for watchers attached to the loser. Failover *timing* assumes TTL ≫ max inter-node skew — 10s against
NTP-synced nodes at <100ms is two orders of margin.

**What placement genuinely worsens: exposure, not the hole.** Pre-placement an unowned-looking room
received no traffic, so nobody was there to race. Post-placement a divergent view actively
manufactures a second claimant, so takeovers go from rare to routine — and every takeover bumps the
fencing token (`coord/memory.go:51`). The log store enforces it: `Append` and `WriteSnapshot` carry an
epoch and refuse a write below the stored one with `logstore.ErrFenced`, and `Fence` raises it.
`Runtime` keeps the granted lease per room, `Fence`s the log with its token before serving a new
term, and passes the token as the epoch on every write, so a zombie owner can write neither an
event nor a snapshot once the new owner has fenced. That was the hard prerequisite for snapshots:
shipping placement and unfenced snapshots together is the one combination that breaks invariant 4.

---

## 5. What this does not fix

Named plainly, because each one is a real cost of choosing this design.

- **A sick-but-heartbeating node poisons a deterministic 1/N slice of all rooms.** Heartbeat liveness
  is not serving liveness — a node in a long GC pause, or one whose store calls hang, keeps
  heartbeating while serving nothing. Every gateway hashes the
  same rooms there, deterministically, forever. The penalty map is per-process, expiring and unshared,
  so each gateway must learn and re-learn independently. The real fix (a node self-deregistering when
  it fails its own readiness check) requires a node to detect its own sickness — the classic hard part.
  The operator escape hatch on EKS is `kubectl delete pod`: a new pod is a new ID, so the ring
  re-ranks. That is an action, not a mechanism.
- **Rebuild is the dominant recovery cost, and it is serialized.** `ensureRoom` reads the **full** log
  ("snapshots are an optimization added later") and it ran **under the Runtime-wide `r.mu`**: a node
  absorbing N re-homed rooms replayed N full logs behind *one* lock. *[Now each room has its own lock,
  so the N replays run side by side; each is still a full one.]* This is why HRW's even scatter matters more than placement latency does, and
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
  per-poll-tick ownership check in `tail.go` returning `ErrNotOwner`; this design owes it. *[It
  contradicts §4.2; open question, §11.7.]*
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
empty-view → local-runtime fallback *(superseded, §11.1)*. What is rejected is the *extra verb*.
`AssumeOwnership` adds one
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
that deletes the tests' external scaffolding. *[Status of each item: §11.10.]*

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
| P9 | **`cmd/aether-node`** (the directory is empty but for `.gitkeep`) — heartbeat loop, readiness, preStop ordering: `Deregister` → wait 2× view refresh → `SetDraining` → `Release` → exit. *[Amended, §11.2.]* | A rolling deploy re-places rooms onto survivors instead of onto the exiting pod. | A drain test in the DST harness: drain owner-0 and assert its rooms land elsewhere with no ping-pong and no lease naming the drained addr. | P4, P6 |
| P10 | **DynamoDB adapters** — `coord.Coordinator` + `membership.Registry` against one table (§9). | The in-memory semantics port exactly, including token monotonicity across release→reclaim. | The existing `coord/memory_test.go` contract tests (notably `TestTakeoverAfterExpiryBumpsToken:29` and `TestProp_AtMostOneOwnerAndMonotonicToken:88`) re-run against the adapter via a shared conformance suite. | P1, P3 |

**Readiness must NOT gate on the registry.** Gating pod readiness on `len(view.Nodes) > 0` couples
every pod's readiness to a shared external store: one DynamoDB blip makes the whole fleet unready at
once, the ALB drops all targets and a rollout stalls mid-way. Instead, an empty or stale view makes
`OwnerOrPlace` fall back to the **co-located local runtime's addr** (node = gateway + owner,
05-design-gateway.md:52-56) — degrading to "the gateway that got the client places the room locally",
which is worse placement but not an outage. That is what keeps membership off the load-bearing path.
*[Superseded, §11.1, from "Instead" to the end of this paragraph: an empty or stale view freezes.
#52 withdrew place-locally, because a store blip empties every gateway's view at once and N
gateways would each place the room on themselves. The readiness rule in the first two sentences
stands.]*

---

## 9. What this forces on the DynamoDB coord adapter

The adapter lands next, so the interface must fit it. *[The behavioural rules every durable adapter
must meet on top of this schema are in §11.4.]* The strongest argument for this design against
DynamoDB is negative: **it needs no Scan, no GSI, and no room registry.** A sweeper would have to
answer "which rooms exist and are unowned", which `coord.Coordinator` (`coord.go:34-55`) and
`logstore.LogStore` (`logstore.go:23-41`) simply cannot — there is no `List`/`Scan`, and `ensureRoom`
materializes any string, so "a room exists" is not a defined predicate. Demand-driven placement needs
neither: the room id arrives in the `Join` frame, and the target is *computed*.

**One table, two item types.**

| Item | PK | SK | Attributes |
|---|---|---|---|
| Lease (already planned) | `room#<roomID>` | `lease` | `owner (S)`, `addr (S)`, `expiry_ms (N)`, `token (N)`, `gc_ttl (N)` *[§11.11: no `gc_ttl` on leases.]* |
| Membership (new) | `node` | `<nodeID>` | `addr (S)`, `expiry_ms (N)`, `draining (BOOL)`, `gc_ttl (N)` |

**`Claim` cannot be one `UpdateItem`.** `coord/memory.go:51` bumps the token on the takeover branch and
`:38` preserves it on a re-claim; a condition expression cannot make `ADD #token :one` conditional on
*which disjunct matched*, and that semantic is asserted by `coord/memory_test.go:29` and `:47`. Two
conditional updates, **re-claim first** because claim-on-serve makes re-claims the common case:

1. re-claim — `ConditionExpression: owner = :me AND expiry_ms > :now`, `SET addr = :addr, expiry_ms = :exp` (token untouched);
2. on `ConditionalCheckFailedException`, takeover — `ConditionExpression: attribute_not_exists(PK) OR expiry_ms <= :now`, `SET owner = :me, addr = :addr, expiry_ms = :exp ADD #token :one`; *[§11.11: the token is now `SET #token = if_not_exists(#token, :now_ms) + :one`.]*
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
written to avoid. *[Superseded, §11.11: lease rows have no `gc_ttl` and are never deleted, and
`Release` also clears the holder. Membership rows keep their TTL.]*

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
conditional `UpdateItem` setting `draining = true, expiry_ms = 0`. *[§11.8, item 4: `Deregister`
must leave `gc_ttl` at now + a grace period, never zero. §11.2: `Heartbeat` stops being an
unconditional `PutItem` once `Register`/`Rejoin` is split out.]* Expiry filtered caller-side, same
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
  snapshots land or when token churn shows up in metrics — not before. *[Overtaken by #53, which
  renews on `Tail`'s poll tick. The per-room shape that replaces both is in §11.3.]*
- **Snapshots are now a placement prerequisite in practice.** Every placement is a full log replay on
  the Join path (serialized per room now, no longer across the node). This should be treated as part of this work, not after it —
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
  scheduled here. *[It contradicts §4.2; open question, §11.7.]*
- **Lease TTL vs the documented failover floor.** `defaultLeaseTTL` is 10s (`runtime.go:39`) against
  01-design-backbone.md:236-238's ~6s expire / ~2s renew. Placement does not change the floor — a dead
  owner's lease must still lapse before anyone can take over — so the worst-case unroutable window is
  lease TTL + one relay retry ≈ 15s, comfortably inside the SDK's commit budget but well outside the
  documented target. Cutting the TTL is a separate decision with its own trade (false-positive
  takeovers under GC), and it should be made explicitly rather than discovered.

---

## 11. Amendments after review (#51–#53)

Added after the reviews of #51 (P1), #52 (the fix to P3) and #53 (P4). Sections 1–10 are the August
text and stay as written. Where a passage there no longer holds, it carries an inline pointer to the
subsection here that replaces or amends it. §11.11 records a decision taken after those reviews.

Provenance tags, as in the reconstruction this section draws on (#56, closed unmerged):
**[code]** means a comment or test on `main`, where "[code: #53]" marks code #53 added (merged as
`04be253`), and "[code: unmerged]" marks code on a branch that is not yet in a PR;
**[#n]** means the description or a review thread of PR #n; **[inferred]** means this section's own
reasoning, stated nowhere else. Untagged sentences restate the tagged ones around them. Where this
section and the code disagree, trust the code.

### 11.1 An empty or stale view freezes

**Supersedes** §2's Membership row, §6's "empty-view → local-runtime fallback", and the
place-locally text after §8's table. §3.2's sketch already freezes on a view that is not fresh
(`if !fresh { … } // ambiguity ⇒ today's behaviour: freeze`). The other three passages contradicted
it, and §3.2 is the one that stands.

- **Why place-locally was withdrawn.** The usual cause of an empty view is the store blipping, and
  that is fleet-wide. Every gateway degrades at the same moment, so N gateways each place room R on
  themselves. The conditional `Append` still settles who wins, but "at most one wasted RPC" becomes
  an N-way claim storm aimed at a store that is already unhealthy, which is the failure this layer
  exists to avoid. **Ambiguity freezes.** [code: the `membership.Registry` doc, `membership.go`
  lines 236–244; #52] The package doc on `main` still says membership is "off the load-bearing path
  entirely". That predates the freeze and needs a code-comment follow-up.
- **What stands.** Pod readiness must not gate on the registry: one store blip would mark the whole
  fleet unready at once and stall a rollout. [code]
- **What the change costs.** [inferred] Membership becomes load-bearing for one thing only: placing a
  room that has no live lease. Lease-first routing (§3.2) never consults the view, so an empty view
  freezes the first Join of an unowned room and any room whose lease has lapsed. It does not touch a
  class whose owner still holds the lease. The per-room renewal loop (§11.3) shrinks the second
  group, because a watched room stops lapsing.
- **Freeze on the wire.** [inferred: the mapping onto 05-design-gateway.md] It is the branch an
  unreadable directory already takes. The relay signals `RoomStatus{FROZEN}`, Join answers with an
  `UNAVAILABLE` error frame, and Commit is Nacked with `NACK_REASON_UNAVAILABLE`. Retries back off
  with jitter, and the SDK re-submits once it sees `LIVE`.
- **Empty against stale.** [inferred] §3.2's `ViewSource` returns `(View, fresh bool)`, and P5 picks
  the age at which a view stops being fresh. Until then a gateway whose registry read failed may keep
  ranking its last good view, because a stale entry costs a refusal or a dial failure, never a wrong
  owner: the lease still decides. Past that age, it freezes.
- **§3.2's sketch falls through to placement on any `Owner` error.** That predates P1. Since #51,
  `Owner` returns `ErrDirectoryUnavailable` when the directory cannot be read at all, as distinct
  from the definite `ErrNoOwner`, and "only a definite `ErrNoOwner` may ever authorize placement".
  [code: `gateway/locator.go`] P5's row already tests that a coord error takes the freeze branch.

### 11.2 Drain order, one `Drain()`, and a `Register`/`Rejoin` split

**Amends** §3.4's preStop ordering and P9's row, both of which start at `Deregister`:

```text
1. stop the heartbeat loop            ← new; easy to omit and silently wrong if omitted
2. Registry.Deregister(nodeID)        ← immediate; does not wait out the registration TTL
3. wait 4× the view refresh interval  ← gateways converge on the node's absence (gateway.ViewMaxAge, plus one)
4. Runtime.SetDraining(true)          ← refuse NEW rooms; catches whatever slipped through
5. release each room                  ← survivors claim at once instead of after a lease TTL
6. exit
```

[code: `membership.Registry.Deregister`; `Runtime.SetDraining` on #53]

- **Why the heartbeat stops first.** `membership.Memory.Heartbeat` revives a deregistered node on
  purpose, so that an aborted drain can rejoin without an operator clearing state. `Deregister` is
  mandated to run while the node still serves, so a heartbeat is in flight by construction, and the
  drain silently un-drains: `Deregister` returns nil, one `View` shows the node gone, and moments
  later it is taking placements while it exits. [code] With the heartbeat still running, the wait in
  step 3 is the window in which the node is *certain* to re-register. The #53 review traced it with a
  30s registration TTL, a 10s heartbeat and a 5s refresh: the exiting pod was back in the view at
  +10s, and placement for a new room picked it. [#53 review]
- **One `Drain()`.** Steps 1–5 span two objects that know nothing about each other,
  `membership.Registry` and `Runtime`, and an ordering rule that lives only in a doc comment
  eventually gets broken. P9 wraps the sequence in a single `Drain(ctx)`, and preStop calls only
  that. [#53 review] It belongs to whatever owns both the heartbeat loop and the runtime, which is
  `cmd/aether-node` or a small package beside it. [inferred]
- **The `Register`/`Rejoin` split.** This is the structural fix. Revival becomes an explicit
  `Register` (start-up) or `Rejoin` (an aborted drain), separate from `Heartbeat`, which only extends
  a live registration that is not draining. An in-flight heartbeat is then *structurally* unable to
  un-drain, and step 1 becomes defence in depth instead of the only guard. It reshapes the `Registry`
  interface, so #52 and #53 recorded it rather than deciding it in passing. [code:
  `Registry.Deregister`] For §9 it means `Heartbeat` stops being an unconditional `PutItem` and
  becomes an `UpdateItem` conditioned on `draining = false`, while `Register`/`Rejoin` takes over the
  `PutItem`. [inferred]
  *Proposed: [#71](https://github.com/SamarthParnami/aether/pull/71), in a different shape. There is no `Rejoin`. `Register(n)` publishes the
  node, clears any drain mark and returns a new epoch, strictly greater than any the row has held.
  `Heartbeat(nodeID, epoch)` extends only that epoch: it never creates a row, never clears a drain,
  and is refused with `ErrNotRegistered` once a newer `Register` supersedes it. `Deregister(nodeID,
  epoch)` drains only that epoch. The heartbeat loop stops on `ErrNotRegistered` and never calls
  `Register` itself.* [#71]
- **Aborting a drain** becomes `Rejoin` plus `SetDraining(false)`. `SetDraining` is reversible for
  exactly this case, unlike `Shutdown`'s terminal `closed`. [code: #53; the pairing with `Rejoin` is
  inferred] *Under [#71](https://github.com/SamarthParnami/aether/pull/71)'s shape it is `Register` plus `SetDraining(false)`.*
- **Step 5** is `Runtime.Shutdown` with a fresh, bounded context (§11.4), or a per-room release.
  Whether the RPC server stops before or after it is still open (§11.8, item 7). *Proposed: [#74](https://github.com/SamarthParnami/aether/pull/74)'s
  `Drain()` goes server-first with staggered closes. After `SetDraining` it refuses new WebSockets
  and closes the existing ones gradually, then stops the RPC server, then calls `Runtime.Shutdown`,
  keeping back part of the drain budget so that the release always runs. It also sets
  `readyz=false` after `Deregister`.* [#74]
- **Snapshots.** 01-design-backbone.md §6.5's preStop reads "stop writes → snapshot → release
  lease". The snapshot step goes between 4 and 5 once snapshots exist, and it arrives with the
  snapshot PR, not with P9. [inferred]

### 11.3 Per-room renewal on `coord.Renew`, and how it fits P2's coalescing

**Amends** §10's "Background lease renewal: deferred, deliberately". #53 overtook that deferral. A
room held only by readers lost its lease after one TTL while the node kept streaming it, which made
`WithMaxRooms` under-count, so `Tail`'s poll tick now renews. [code: #53] Renewal therefore exists
already, and the open questions are its shape and its cost.

**Where it stands.** The tick calls `acquire`, which is a `Claim`, but only while `holdsLocked` says
the node still holds the room ("RENEW, never TAKE", §11.6). It is best-effort and never fatal. It
runs once per subscriber: one room with 30 subscribers made 458 `Claim`s where about 15 were needed
(about 31×). That is roughly 10 conditional writes per second per 30-student class, against the one
row every gateway also reads to route, each taken under the node-wide mutex. [#53 review]

**The two mechanisms answer different questions.** [inferred]

- **P2's coalescing** answers "does *this serve* need a coord write?" `acquire` skips the `Claim`
  while `now` is before `owned[room] − claimSkew`. That caps serve-driven writes at one per room per
  (TTL − skew), however many Commits, Joins or ticks arrive. [code: #101 fixes `claimSkew` at TTL/2:
  a held lease with more than TTL/2 left is served from memory, with no option to tune it.]
- **The renewal loop** answers "does a room that nobody writes to stay owned?" One loop per runtime,
  not one per stream, walks the rooms that have a live stream and calls `coord.Renew` on each, every
  TTL/3 (2s at the 6s TTL). *Decided: every pass renews every such room, not only rooms whose expiry
  is within `claimSkew` of now. The reason is in point 5.* [code: #101]

**How they fit.** [inferred, apart from the tagged items]

1. **P2 alone already removes most of the amplification.** The tick goes through `acquire`, so once
   `acquire` coalesces, 30 subscribers' ticks inside one window make one `Claim`, not 30. That holds
   only if some tick is sure to land in the last `claimSkew` of the lease. For a room with a single
   subscriber, that needs `claimSkew` above the 3s poll interval. The loop is what fixes the
   *shape*: points 3–7.
2. **One record.** Both read and write `owned` (room → granted expiry, #53) under `r.mu`. The loop
   also makes `owned` record the granted **token**, as the renewal branch does
   (`r.owned[roomID].token`), because point 4 compares tokens: a release followed by a re-claim at
   the same `now` grants the same expiry, so the expiry alone cannot tell the two records apart.
   [code: unmerged] Whichever writes first moves the expiry forward, and the other then sees a
   fresh lease and skips. A room served inside the window gets no extra `Renew`, and a watched quiet
   room gets exactly one write.
   Coord writes per room stay at no more than one per (TTL − skew), whatever mix of serves and
   readers it has. With the loop on a short period a 2s skew is enough (point 5), which gives about
   62 writes/s at 500 rooms, §9's figure. Compare about 10 writes/s *per class* today, and §10's
   ~150 WCU/s for renewing every room at ttl/3. *[#74](https://github.com/SamarthParnami/aether/pull/74) defaults `AETHER_LEASE_TTL` to 6s, and
   [#70](https://github.com/SamarthParnami/aether/pull/70)'s cost model settles on a 6s TTL with a 2s renewal. At 6s, with a 2s skew, the same formula
   gives 500 / (6 − 2) = 125 writes/s at 500 rooms.* [#70, #74]
3. **`Renew`, not `Claim`.** `Renew` is conditional on `owner = me AND expiry > now`, so it can extend
   a lease and can never take one. It therefore never admits a room, so the admission gates never
   apply to it, and it cannot undo a `Release`, because a released row has expiry 0. It also closes a
   window that the tick's `holdsLocked` guard leaves open. Under clock skew, a node B running ahead
   can take A's lease before A's own clock says it has lapsed. If B then releases it, during a drain
   for instance, A's tick still sees `holdsLocked` as true, and its `Claim` takes the free row: a TAKE
   through the renew path, with a token bump. `Renew` fails there, as it should. (`coord.go` already
   reserves `Renew` for "a future background renewal loop that pins quiet rooms". [code] The same
   comment says `Renew` "has no production call site and is not expected to gain one". The loop
   reverses that, so the comment has to change when it lands.)
4. **A failed `Renew`.** `(false, nil)` means the room is not held. Drop `owned[room]`, and the
   materialized room as `acquire` does on a lost claim, and do not re-claim: the next serve goes
   through `acquire` and its gates. An error means the store did not answer. Keep the entry, retry on
   the next tick, and never end a stream, for the reason #53 gives for `ErrCoordUnavailable` on the
   tick. Since `Renew` is conditional, the loop can make the call outside `r.mu` and apply the result
   under it, which keeps one more coord call out of the node-wide critical section (§11.8, item 11).
   **Apply the answer only if `owned[room]` is unchanged since it was read, with the same token.**
   A `Release`, a lost claim or a fresh grant can run while the call is in flight. A stale answer
   written back over it makes `holdsLocked` true again, and the next `acquire` then `Claim`s the
   released row: the release-undo that #53's "RENEW, never TAKE" guard exists to stop. The renewal
   loop being built already does this: its `renewal.go` skips a room whose record is gone or carries
   a different token (`rec == nil || rec.token != j.token` → `continue`). [code: unmerged]
5. **The timing constraint, and the cadence chosen.** For a renewal to land before the lease lapses
   on *any* node's clock, it must arrive before expiry minus the maximum inter-node clock skew and
   the coord call bound (§11.4, rule 1). *Decided: renew every read-held room on every pass, every
   TTL/3 (2s at 6s).* Renewing only when the expiry is within `claimSkew` works out to every 4s at a
   6s TTL with a 2s skew, which would save about $115/mo at 1,000 classes (about 3% of 09's
   recommended total). But it leaves one retry before the lease lapses, where TTL/3 leaves two, so a
   single throttled or unanswered `Renew` would cost the room a failover. A little more money buys a
   lot more reliability, so TTL/3. The write rate is then set by the period: one `Renew` per
   read-held room per TTL/3, $230/mo at 1,000 classes (09 §3.1). [decided; code: #101]
6. **What it renews.** Rooms with at least one live `Tail` or `TailEphemeral` stream. A room with no
   streams and no serves lapses, as §10 intended, and should then leave `r.rooms` as well (§11.8,
   item 6). `Renew` preserves the token and the addr, so watched rooms keep their token. That answers
   §10's token-churn worry for the rooms that matter; an unwatched room still churns once per lapse.
   Knowing which rooms have a live stream needs `Runtime` to count streams per room, which is the
   same tracking §11.8, item 7, needs to stagger disconnects.
7. **Then the tick stops renewing.** With the loop in place, `Tail` goes back to being a pure reader.
   #53's tick renewal and its guard can go, and with them the per-reader coord calls inside the
   mutex. [code: #53's `tail.go` expects the loop to move "renewal OFF this tick entirely"]
8. **Lifecycle and seam.** `Runtime` has no goroutine lifecycle yet: `New` takes no `ctx`, and only
   `Shutdown` stops anything. [#53; code: `roomruntime.New`] The loop needs a start and a stop. Its
   timer must be drivable by the simulator, through a channel plus a stop func (§11.6). Unlike the
   heartbeat in §11.2, its stop order relative to `Release` is not load-bearing, because `Renew`
   cannot revive a released lease, *provided* point 4's same-token check guards the write-back.
   Without it, an in-flight renewal can re-arm a released room locally. [inferred]
9. **Order.** Coalescing is a hard prerequisite for P10 (§9), and the loop must also land before P10,
   because a hot key at about 10 writes/s per class is not something to discover with DynamoDB
   attached. [#53] The two can ship together. The loop is not a numbered item; it travels with P2.
10. **A slow `Renew` must not leave the node believing past the store.** [code: #101, review B1] A
    `Renew` asks the store for *its* now+ttl on whichever grant of ours it lands on. One that stalls
    (the network, an SDK retry) can land after a later request-path `Claim`, or after the lease
    lapsed and the node re-took it under a new token, and on a store that lets the last write win it
    moves the stored expiry back below what that `Claim` told the node. The fast path then serves a
    room another node may already have taken. Two guards, each tested on its own:
    - **the store**: a `Renew` or re-claim never shortens the stored lease (`coord.go`, requirement 3;
      #100, both `coord.Memory` and `coord/dynamo`). This is the guard that also covers a write that
      lands only after the node was told it failed — the node cannot know about it. The renewal DST
      injects such late writes;
    - **the node**: every `Renew` that answered, or may have landed, caps the confirmed expiry at the
      pass's now+ttl, before the token check, so it covers a re-granted record too. It costs at most
      one extra `Claim` when the cap was not needed. Passes take turns, because the cap is only sound
      if one pass's answers are applied before the next pass's `Renew`s go out.
    Tests: `TestALateRenewNeverLeavesTheNodeBelievingPastTheStore`,
    `TestALostAnswerRenewNeverLeavesTheNodeBelievingPastTheStore` and
    `TestALateRenewOnARetakenRoomNeverLeavesTheNodeBelievingPastTheStore`, each on `coord.Memory`,
    `coord/dynamo` (DynamoDB Local) and a last-write-wins store, where only the node's cap is left.
11. **The clock-skew SLO.** [decided: #101, review S4] Every node's wall clock within **250 ms** of
    its time source, so any two nodes within **500 ms** of each other. Two bounds set it, both from
    the 6s TTL renewed every 2s:
    - *Safety of the soft guard.* A node serves from memory while more than TTL/2 (3s) of its lease
      is left by its own clock. A node whose clock runs s ahead sees the lease end s early. For
      s < TTL/2 it can only take the room once the owner is past its halfway mark, so every request
      the deposed owner makes in that window goes to the store and is refused
      (`TestClockSkewBelowHalfTheLeaseStillReachesTheStore`). Above TTL/2 the deposed owner can serve
      from memory, and only the log stops its writes: the room_seq condition, and the epoch fence
      from #118.
    - *No spurious failover.* With one missed renewal, the next one lands with TTL/3 (2s) left by the
      owner's clock, minus the coord call bound (§11.4, rule 1; 1s for `coord/dynamo`). So
      s + call bound must stay under 2s, or one throttled `Renew` costs a healthy room a failover.
    500 ms leaves 2× margin under the second bound and 6× under the first. Chrony against the cloud
    provider's time service (on EC2, Amazon Time Sync) normally holds offsets well under 1 ms, so
    the SLO costs nothing to meet: no extra service, and the alert rides on node_exporter.
    **Alert** on `node_timex_offset_seconds` (node_exporter's timex collector; or chrony's reported
    offset): warn at |offset| > 100 ms for 5 min, page at > 250 ms or at
    `node_timex_sync_status == 0` for 5 min. A node in breach is drained (its leases released), not
    left serving. The bounds scale with `AETHER_LEASE_TTL`: safety s < TTL/2, liveness
    s < TTL/3 − call bound.

### 11.4 Durable coord adapters: three rules, and the `Shutdown` context trap

These come from the `Coordinator` doc on `main` (#51). §9 gives the DynamoDB items and expressions;
these are the behavioural rules every durable adapter must meet on top of them. [code] (The heading
in `coord.go` says "Two requirements" and then lists three. The list is the one to follow.) How long a
lease row lives, which is forever, is decided in §11.11.

1. **Bound every call, well under the lease TTL.** *[The lock is per room now, so a slow call stalls its
   own room and not the node. The rule stands: a brownout slows every room at once.]* `acquire` calls `Claim` first thing inside the
   Runtime-wide mutex, on the Join, Commit, Tail, TailEphemeral and Broadcast paths. A coord brownout
   is slow, node-wide and correlated across every room. An unbounded retry budget inside that lock
   turns it into a full node stall, and a stalled node cannot even answer "frozen". The timeout
   belongs to the adapter; the requirement belongs to the interface. [code] For DynamoDB this means a
   per-call deadline, with the SDK's retries budgeted to fit inside it: the SDK's standard retryer
   backs off between attempts, and its defaults are not sized for a 10s lease. [inferred]
2. **Honour `ctx`.** A cancelled context must produce an error, never a silent success. `Memory`
   checks it although a map cannot block, and `coordtest.Faulty` lets a cancelled `ctx` win over an
   armed fault, so the suite cannot go blind to a caller passing an already-dead context. [code]
3. **`Claim` and `Renew` return the caller's `now` plus `ttl`,** never a timestamp from the store.
   A claimant compares that expiry against its own clock to decide whether it still holds the room,
   so a store-minted expiry would skew the comparison by the full inter-node offset. [code] Today
   that comparison is `holdsLocked` (#53); P2's coalescing and the renewal loop add two more when
   they land. The adapter is
   naturally written the other way, and `Memory`'s `now.Add(ttl)` hides the coupling, so §9's `:exp`
   has to be computed by the caller and passed in. [inferred]
   `Current` is different. It returns the stored lease, whose expiry another node minted from its own
   clock. That is "safe as a liveness test and unsafe as arithmetic": "how long until this lease
   lapses" is answerable only to within the full inter-node skew. [code]

**The `Shutdown(signalCtx)` trap.** The obvious wiring is wrong:

```go
ctx, _ := signal.NotifyContext(context.Background(), syscall.SIGTERM)
<-ctx.Done()     // ctx is now cancelled
rt.Shutdown(ctx) // every coord.Release fails; every lease strands for a full TTL
```

It undoes `Shutdown`'s whole purpose on every rolling deploy, and the rooms are already dropped
locally by the time the error comes back, so nothing is left to retry with. P9 must pass
`context.WithTimeout(context.Background(), …)` sized under the lease TTL, and the same goes for
`Drain()` (§11.2). [code: `Runtime.Shutdown`; pinned by
`TestShutdownWithACancelledContextStrandsEveryLease`] Rule 2 is what lets a test see this. A fake
that ignored `ctx` would release happily and pass, and the leases would strand only against
DynamoDB. [code: the test's own comment]

### 11.5 Membership after #52: dedup, hash framing, and clock skew

- **Dedup is a total order over (ID, Addr), and the lowest `Addr` wins.** Rows for one node can
  arrive in any page order, and a stable sort on ID alone keeps each gateway's own order. Two
  gateways would then agree on the node set and still dial different processes for one node, because
  placement dials `Node.Addr`, not `Node.ID`. Breaking the tie on `Addr` takes input order out of the
  answer. [code: `NewView`] The rule is **deterministic but arbitrary**: the row actually wanted is
  the newest registration, and nothing in `View` can tell which row that is. The fix belongs in the
  durable layer, as a registration epoch with newest-wins or as rows keyed by node id so duplicates
  cannot arise. [code] §9's membership item (SK = `<nodeID>`) is already the second of these. Under
  it, a `Query` cannot return two rows for one id, so the lowest-`Addr` rule is a floor P10 should
  never exercise, and P10's conformance suite can assert as much. [inferred]
- **Hash framing.** §3.1's `splitmix64(fnv1a64(nodeID || 0x00 || roomID))` is superseded. FNV-1a's
  XOR with `0x00` is an identity, so the separator reduces to a bare multiply, and a `0x00` byte
  arriving in the input does exactly the same: `weight("a\x00", "b") == weight("a", "\x00b")`. That is
  reachable by a client, because the room id comes off the wire and a protobuf string allows U+0000.
  The weight is now FNV-1a over **`len(nodeID)` as 8 big-endian bytes**, then `nodeID`, then
  `roomID`, through the same splitmix64 finalizer. Prefixing the first field is enough: once its
  extent is fixed, the rest is `roomID` by construction. [code: `membership.fnv1a`] The golden vector
  was re-goldened **once**, on purpose, before any `cmd/` or adapter existed. After P9 ships, a hash
  change re-places the whole fleet at once, and the failing golden test is the point. [code:
  `membership_test.go`]
- **Membership clock skew is not bounded the way coord's is.** Expiry is written against the
  heartbeating node's clock and evaluated against the reader's. A reader running ahead by more than
  the registration TTL therefore sees every node as expired, which is an empty view. Nothing is
  written, so there is no hard backstop: the failure is a silently unavailable fleet rather than an
  unsafe one. [code: `Registry` doc] Under §11.1, that reader's gateway freezes every placement.
  [inferred]
- **"No rows" against "rows, all expired".** `View` returns `(empty, nil)` in both cases. A durable
  registry should tell them apart, so that the skew case, and a fleet that has stopped heartbeating,
  raise an alert instead of looking like a fresh cluster. [code] One shape for it: P10's `View` also
  reports how many rows it read and how many it filtered out as expired, and "rows > 0, all expired"
  feeds a counter once observability exists (§11.8, item 9). [inferred] *Proposed: [#71](https://github.com/SamarthParnami/aether/pull/71)
  returns `(empty, ErrFleetExpired)` when no node is live but some registration lapsed without
  being drained. No rows, or only drained rows, still return `(empty, nil)`.* [#71]

### 11.6 What #53 changed (P4, merged)

#53 implements P4 as planned: `SetDraining`, `WithMaxRooms`, and `ErrDraining`/`ErrAtCapacity`
mapped to `RESOURCE_EXHAUSTED`. It went through ten review rounds and merged as `04be253`, which
includes the last two fixes, `5bf1374` and `f92b55b`. Most of the fixes below are pinned by a
mutation the suite must catch, listed in #53's description. [#53]

- **The gates apply to admission only.** A room the node already holds is served until it is
  released. A blanket draining refusal would cut every live session the moment preStop fired, and a
  cap that shed rooms would make load oscillate. `SetDraining` is reversible, unlike `Shutdown`'s
  terminal `closed`, so an aborted preStop can return the node to service. `WithMaxRooms(0)`, the
  default, is unlimited, and so is any negative value. [code: #53]
- **`owned` maps room → lease expiry, not a bare set.** As a set, entries left only on `Release` or a
  lost `Claim`, so a lapsed lease stayed counted: `WithMaxRooms(500)` would serve 500 classes one
  after another and then refuse everything while holding no live leases. Counting live leases then
  **under-counted** rooms held only by readers, which lost their lease after one TTL while the node
  kept streaming them. `holdsLocked` treats a lapsed entry as not owned. `pruneOwnedLocked` runs on
  the admission path only when a cap is set, and `Shutdown` also calls it unconditionally, to skip
  `Release` round trips for leases that have already lapsed. [code: #53]
- **`Tail`'s tick renews, best-effort and never fatal.** On `ErrNotOwner` it keeps serving, per §4.2
  and `TestTailPollSurvivesReHome`. On `ErrCoordUnavailable` it keeps serving, because not knowing
  whether the node holds the lease is not evidence that it does not; returning there let a 120ms
  store blip disconnect 20 of 20 established readers. On `ErrDraining` or `ErrAtCapacity` it keeps
  serving, because those gate admission and the stream was admitted long ago. This makes
  `tailPoll < leaseTTL` load-bearing. [code: #53]
- **RENEW, never TAKE** (`5bf1374`). The tick renews only a room that `holdsLocked` says the node
  still holds. Without the guard, a node's own reader could undo its `Release` within one poll, and a
  node whose lease had lapsed could seize the room back from whoever re-homed it just because it still
  had a reader. [code: #53] §11.3, point 3, records the skew window the guard leaves open.
- **Caller cancellation is not coord unavailability** (`5bf1374`, `f92b55b`). `coordErr` wraps a
  failed coord call in `ErrCoordUnavailable` only while the caller's `ctx` is live. Once the caller
  has given up, it wraps the ctx error as well as the store's:
  `fmt.Errorf("coord %s %q: %w: %w", op, roomID, cerr, err)`. So a plain store error that comes back
  after a cancel, such as an SDK throttle racing it, still maps to `CANCELED` or
  `DEADLINE_EXCEEDED`, not `INTERNAL`. [code: #53, pinned by
  `TestCallerGivingUpKeepsItsCtxErrorOverAPlainStoreError`] `ownerrpc` maps `context.Canceled` to
  `CodeCanceled` and `context.DeadlineExceeded` to `CodeDeadlineExceeded`, and checks both **after**
  `ErrCoordUnavailable`, so an adapter's own per-call timeout under a live caller still reads as
  `UNAVAILABLE`. [code: #53]
- **One error mapper.** The five `ownerrpc` handlers share one `routingError`, because the codes are
  a wire contract, and `callEachRPC` exercises every RPC that acquires, so a mapping forgotten in one
  handler fails the suite. `ErrCoordUnavailable` now reaches clients as `UNAVAILABLE`; it used to
  arrive as `INTERNAL`. [code: #53]
- **Recorded, not fixed.** [code: #53]
  - `Tail`'s poll cannot be driven by the simulator, because `time.NewTicker` ignores `WithClock`.
    When the seam is built, with the renewal loop, it must be a channel plus a stop func. A fake built
    as `&time.Ticker{C: ch}` survives `Stop` and then panics on `Reset`, which `tail.go` calls on
    every fan-out wake. With the per-node bus the tests use, only a commit on the same node wakes the
    tick, so a room written elsewhere never trips the panic. A shared bus wakes it on remote commits
    too. [code: #53; the shared-bus case is from the #53 review]
  - A renewal failure cannot be observed (`TODO(observability)`).
  - The lease numbers are a 3s renewal and a 10s TTL, against 01 §6.4's ~2s and ~6s. TTL minus two
    renewal intervals leaves 4s of absolute slack against 2s, and that is what matters, because GC
    pauses and skew consume absolute time. The renew-to-expiry ratio (0.30 against 0.33) is not what
    does the work. *[#74](https://github.com/SamarthParnami/aether/pull/74) defaults `AETHER_LEASE_TTL` to 6s, and [#70](https://github.com/SamarthParnami/aether/pull/70)'s cost model settles on a
    6s TTL with a 2s renewal, which is 01 §6.4's pair (§11.3, point 2).* [#70, #74]

### 11.7 Open question: §4.2 against §5 and §10

§4.2 says a placement loser's watchers keep reading correctly off the shared log and pick up the
winner's commits within one poll tick. §5 and §10 say `Tail`'s missing ownership re-check is owed: a
per-tick check returning `ErrNotOwner`, so that a loser stops serving. Both cannot hold. #53 follows
§4.2, which `TestTailPollSurvivesReHome` pins and on which the best-effort renewal depends. It also
records that reversing a tested guarantee needs a decision of its own, not one taken as a side effect
of a capacity fix. [#53; code: `tail.go`] **This waits on the repo owner.**

Points for whoever decides:

- **The #53 author's reading**, offered rather than decided. §4.2 is right for the **durable** path,
  where reads come from the shared log, so a loser is at most one tick stale and never wrong. §10's
  concern really belongs to the **ephemeral** path. `TailEphemeral` has no log to re-read, so a
  loser's ephemeral subscribers go quiet and nothing signals it. [#53]
- **A shared Redis ephemeral bus removes most of that.** A loser subscribed to the room's channel
  receives the winner's broadcasts too. What remains is a stream pair served from a node that no
  longer owns the room until the client next re-resolves. [inferred]
- **If a check is added, it should end the stream only on a definite answer:** `Current` naming a
  *different* live owner, with a nil error. A coord error must never end it, or the 20-of-20 readers
  regression (§11.6) comes back. [inferred]
- **It constrains the drain ordering** (§11.8, item 7). Releasing first is attractive precisely
  because a reader that outlives the release stays correct under §4.2. [#53 review]
- **The renewal loop makes the question cleaner.** Once the loop owns renewal (§11.3, point 7), the
  tick is a pure reader, and adding a check or not no longer touches capacity accounting.
  [inferred]

### 11.8 Items recorded as UNRESOLVED, and what each blocks

| # | Item | Recorded at | Why it is open | Suggested direction | Blocks |
|---|---|---|---|---|---|
| 1 | **`Deregister` and `Heartbeat` race to un-drain** | `Registry.Deregister`, `Memory.Heartbeat` [code]; `SetDraining` [#53] | `Deregister` must run while the node still serves, so a heartbeat is in flight by construction, and `Heartbeat` revives the node. | Now: stop the heartbeat loop first (§11.2). Structurally: item 2. *Proposed: [#71](https://github.com/SamarthParnami/aether/pull/71).* | P9 |
| 2 | **Split `Register`/`Rejoin` out of `Heartbeat`** | the same sites | It reshapes the `Registry` interface, so #52 and #53 kept it out. | Make revival explicit, in its own PR together with `Drain()`; §9's `Heartbeat` becomes conditional (§11.2). *Proposed: [#71](https://github.com/SamarthParnami/aether/pull/71), as `Register` with epochs and no `Rejoin`.* | P9, P10 |
| 3 | **`membership.Memory` never evicts** | #52 description | There is no `delete()`, so drained and expired rows stay forever and every `View()` scans them under the lock. Membership has no token, unlike coord, so reaping is safe after a grace period. [inferred] | One retention decision, shared with item 4. *Proposed: [#71](https://github.com/SamarthParnami/aether/pull/71) (`Memory.WithRetention`, 1h by default).* | P10 |
| 4 | **DynamoDB TTL ignores timestamps more than five years in the past** | #50 review; #52 | An expiry of zero written into the TTL attribute is never reaped. | §9 already keeps `expiry_ms` (liveness, judged by the caller) apart from `gc_ttl` (the TTL attribute). `Deregister` writes `expiry_ms = 0` and `draining = true` and sets `gc_ttl` to now + grace, never zero. [inferred] This now concerns membership rows only: lease rows have no TTL (§11.11). | P10 |
| 5 | **Renewal is amplified per subscriber** | `tail.go` [#53] | About 31×, or about 10 writes/s per 30-student class on one row. | P2's coalescing plus the per-room loop on `Renew` (§11.3). | P10 |
| 6 | **`r.rooms` is never evicted** | #53 thread; `Runtime` | Materialized state outlives the lease the cap counts, so the cap bounds leases, not memory. Counting `r.rooms` instead would bring back the lifetime-counter bug. | Evict a room when its `owned` entry is pruned or the loop stops renewing it, or document the cap as a bound on leases. | Setting a real `WithMaxRooms` value |
| 7 | **`Shutdown` ordering against reader streams** | `Runtime.Shutdown` [#53] | Server first: leases are still held when the server stops, so every gateway re-resolves onto a directory that still names this pod and backs off until the release lands or the TTL lapses. Release first: re-resolvers land on the live new owner, and readers keep working off the shared log. Either way nothing ends reader streams *during* the drain, so they all disconnect together at exit. | Cancel per-room stream contexts on release so disconnects are staggered. `Runtime` does not track those contexts today. Depends on §11.7. *Proposed: [#74](https://github.com/SamarthParnami/aether/pull/74)'s `Drain()` goes server-first and staggers the client closes before stopping the RPC server (§11.2).* | P9 |
| 8 | **Duplicates resolve to the lowest `Addr`** | `NewView` [code] | Deterministic but arbitrary; the newest registration is the row actually wanted. | A registration epoch, or id-keyed rows, which §9's schema already is (§11.5). *Proposed: [#71](https://github.com/SamarthParnami/aether/pull/71) (rows keyed by node id, each `Register` a new epoch).* | P10 |
| 9 | **A renewal failure cannot be observed** | `TODO(observability)` in `tail.go` [#53] | The package has no logger or metrics. A renewal that never succeeds silently returns the node to under-counting. The same holds for `View`'s "no rows" against "all expired". | A counter once observability lands; the renewal loop gives it one home (§11.3). | Nothing |
| 10 | **`Tail`'s poll cannot be driven by the simulator** | `tail.go` [#53] | `time.NewTicker` ignores `WithClock`, so the renewal tests sleep through real intervals. | Build the seam with the renewal loop, as a channel plus a stop func (§11.6). | The renewal loop; P7 |
| 11 | **Coord calls run inside the Runtime-wide mutex** | the `Coordinator` doc [code]; `Runtime` | A brownout stalls the whole node, and `pruneOwnedLocked` is O(n) in the same critical section. | Rule 1 (bounded calls); the loop's `Renew` outside the lock (§11.3, point 4); *done: one lock per room, and no store call under the runtime's mutex.* | P10 |
| 12 | **The lease numbers differ from 01 §6.4** | `defaultLeaseTTL` [#53] | 3s and 10s against ~2s and ~6s. | Documented at the constant; revisit with P9's configuration. *[#74](https://github.com/SamarthParnami/aether/pull/74) defaults to a 6s TTL, and [#70](https://github.com/SamarthParnami/aether/pull/70) settles on 6s/2s (§11.3, point 2).* | Nothing |

Items 2, 3–4 (one retention decision), 6, 7 and §11.7 are design calls that the review threads handed
back to the repo owner. P9 and P10 cannot finish without the relevant ones. [#52, #53]

### 11.9 P6: a transport `UNAVAILABLE` is not a server `UNAVAILABLE`

Since #53, the owner answers `UNAVAILABLE` for `ErrCoordUnavailable`, meaning its store did not
answer. [code: #53] The gateway should freeze and back off rather than walk down the ranking,
because the next node uses the same store. [inferred, from §4.1] A dial or transport failure needs
the opposite move: `Invalidate` the pooled client, penalize the address (§3.2), and then ask the next
ranked node when placing, or re-resolve with backoff when routing to a lease owner.

Connect reports both with the same code. In connect-go v1.20.0, the version `go/go.mod` pins, a
failed `http.Client.Do` (connection refused, reset, TLS failure) is wrapped as
`connect.NewError(CodeUnavailable, err)` in `duplex_http_call.go`. Errors decoded from a Connect
error payload are built with `NewWireError` (`protocol_connect.go` lines 1239–1246); everything the
client synthesizes uses `NewError`. The one exception is a `304 Not Modified` on a GET, which the
client builds as `NewWireError(CodeUnknown)` (lines 1370–1371). It cannot arise here, because
nothing sets `WithHTTPGet`. So at call setup, for unary and server-streaming calls alike,
**`connect.IsWireError(err)` is the discriminator P6 needs.** The gateway talks to the owner over
the Connect protocol (nothing in `gateway` sets `WithGRPC`), so only the Connect code path applies.
[code: connect-go v1.20.0, `duplex_http_call.go`, `error.go`, `protocol_connect.go`, `envelope.go`;
`gateway`]

It has two gaps. [code: connect-go v1.20.0]

- **Unary: a non-200 with an `application/json` object body reads as a wire error.** The error
  path is `protocol_connect.go` lines 540–564, with the decode at line 548. It counts as wire only
  when the `Content-Type` is exactly `application/json` or `application/json; charset=utf-8`
  (lines 1369–1381) *and* the body decodes as a JSON object. A JSON object with no `code` takes one
  from the HTTP status. So a load balancer that answers 503 with an `application/json` object reads
  as a wire `UNAVAILABLE`, and the gateway would freeze where it should penalize. Anything else
  (`application/problem+json`, a JSON array, `text/plain`, an HTML page) gets a code from the HTTP
  status through `NewError` and is not wire. A non-200 on a **stream** is never a wire error
  (lines 656–658).
- **Mid-stream transport loss is not `UNAVAILABLE`.** Once a server stream is running, a lost
  connection surfaces with one of three codes, depending on where the stream was when it went:
  - a drop *between* messages (a FIN or an RST while the stream is idle) gives `INVALID_ARGUMENT`,
    "protocol error: incomplete envelope" (`envelope.go` lines 316–340), and so does a drop inside
    the 5-byte message prefix;
  - a drop *in the middle of* a message gives `UNKNOWN`, "read enveloped message" (`envelope.go`
    line 371), except that a *clean* end of the body in the middle of a message gives
    `INVALID_ARGUMENT`, "protocol error: promised N bytes in enveloped message" (`envelope.go`
    lines 356–363);
  - a clean end of the body with no end-of-stream message gives `INTERNAL`, "protocol error:
    unexpected EOF" (`protocol_connect.go` lines 625–629).

  Over HTTP/2 (h2c), an `RST_STREAM` maps by its reason (`error.go` lines 424–449): `INTERNAL` for
  most; `UNAVAILABLE` for `REFUSED_STREAM`; `CANCELED`, or `DEADLINE_EXCEEDED` if the deadline has
  passed, for `CANCEL`; a synthesized `RESOURCE_EXHAUSTED` for `ENHANCE_YOUR_CALM`; and
  `PERMISSION_DENIED` for `INADEQUATE_SECURITY`. None of these is a wire error.

**So P6 branches in this order: the caller's `ctx`; then a per-call deadline; then `IsWireError`;
then, for wire errors only, the code.** [inferred]

- The per-call deadline on unary owner calls (#76, merged) is set inside a Connect interceptor, so
  the call site never sees that context. P6 infers it: `DEADLINE_EXCEEDED` while the caller's own
  `ctx` is still live means the owner was too slow. [code: `gateway/locator.go`; reading it
  this way is inferred]
- A non-wire error is a transport failure whatever its code. That includes a synthesized
  `RESOURCE_EXHAUSTED`, which must not be read as a draining refusal, and a dropped stream's
  `INTERNAL`, `UNKNOWN` or `INVALID_ARGUMENT`, which must not be read as a server bug or as a bad
  request.
- Only a wire error is classified by its code.

| Check, in order | What came back | `IsWireError` | The gateway's move |
|---|---|---|---|
| 1. The gateway's own `ctx` is done | `CANCELED` or `DEADLINE_EXCEEDED` | either: the deadline travels to the owner as `Connect-Timeout-Ms`, so the owner may send it | Nothing about the node: no penalty, no retry. The client left. |
| 2. `DEADLINE_EXCEEDED` with the caller's `ctx` live: the per-call deadline fired (#76, merged) | `DEADLINE_EXCEEDED` | either, for the same reason | Evidence about the node (it is slow), so treat it as a transport failure. |
| 3. Not a wire error | any code: a dial failure, a reset, a proxy's non-JSON 503, a dropped stream's `INTERNAL`, `UNKNOWN` or `INVALID_ARGUMENT` | false | `Invalidate` and penalize the address. Next ranked node if placing; re-resolve if routing to a lease. |
| 4. Wire, `UNAVAILABLE` | `ErrCoordUnavailable` | true | Freeze and back off with jitter. No penalty; do not walk the ranking. |
| 4. Wire, `RESOURCE_EXHAUSTED` | `ErrDraining`, `ErrAtCapacity` | true | Next ranked node. Never re-resolve, which would come back to the same node and spin. |
| 4. Wire, `FAILED_PRECONDITION` | `ErrNotOwner`, `logstore.ErrConflict` | true | Re-resolve the directory. Never walk the ranking: the winner's lease now names the right node. |
| 4. Wire, any other code | for instance a `logstore` failure, sent as `INTERNAL` by `Commit` and `GetSnapshot` (`ownerrpc/server.go` lines 79 and 102) and as `UNKNOWN` on `Subscribe` (line 133) | true | Freeze and back off. The next node writes to the same store, so walking the ranking only spreads the failure. |

[inferred, apart from the codes, their meanings and the `ownerrpc` line numbers]

Row 2 can also be reached from the owner's side. A `logstore` per-call timeout that reaches a
handler as `context.DeadlineExceeded`, while the handler's own `ctx` is still live, arrives as a
wire `DEADLINE_EXCEEDED`, which row 2 would read as a slow node rather than a slow store. So the
durable `logstore` adapter must wrap its own timeouts as unavailability, the way `coordErr` does
for coord, so that a store timeout lands in row 4 and freezes. [inferred]

The `UNAVAILABLE` freeze row covers coord unavailability only. The other store, the log, reaches
the gateway under other codes, and the "any other code" row freezes it, by the same shared-store
argument. [inferred]

Two cautions. [inferred]

- **The `ctx` check comes first because of browsers.** connect-go turns a cancelled context into a
  client-synthesized `CANCELED`, as `coordErr` handles on the owner side (§11.6). Penalizing a node
  for a client that went away would push healthy nodes down the ranking every time a tab closes.
- **Anything in the path that answers with an `application/json` error object reads as a wire
  error,** and the gateway would freeze where it should penalize: the load balancer in the first
  gap, for instance. (A sidecar that answers with `grpc-status` cannot cause this on the Connect
  protocol: the client reports "invalid content-type: application/grpc" as a non-wire `INTERNAL`
  on unary calls and a non-wire `UNKNOWN` on streams. It would matter only if the gateway ever
  switched to `WithGRPC`.) Nothing sits between gateway and owner today. If something ever does,
  the owner should attach a typed error detail, an additive proto message that keeps
  `buf breaking` green, and the gateway should key on that positive evidence rather than on
  `IsWireError` alone. P6 may as well add the detail from the start.

### 11.10 Status of P1–P10

As of `main` at `960a28c`. The PR descriptions are in §8's table.

| # | Item | Status | Open PRs | Amended in |
|---|---|---|---|---|
| P1 | errorful `Coordinator` | **merged** (#51) | — | §11.4 |
| P2 | claim coalescing + `WithClaimSkew` | in progress | — | §11.3 |
| P3 | `go/internal/membership` | **merged** (#50, then the fix #52) | — | §11.5 |
| P4 | draining + capacity refusal | **merged** (#53, `04be253`) | — | §11.6 |
| P5 | `OwnerOrPlace` + `WithPlacement` (the penalty-on-`Invalidate` part moved to P6) | in review | [#92](https://github.com/SamarthParnami/aether/pull/92) | §11.1, §4.2 |
| P6 | wire it on | in progress | adjacent fixes: [#79](https://github.com/SamarthParnami/aether/pull/79) (signal `LIVE` only after the owner confirms the subscription), merged as `81167ac`; [#76](https://github.com/SamarthParnami/aether/pull/76) (bound owner unary calls, so a frozen owner yields Nack `UNAVAILABLE`), merged as `c201ca0` | §11.9 |
| P7 | DST faults + teeth | in progress | — | §11.8, item 10 |
| P8 | de-duplicate the policy | in progress | — | — |
| P9 | `cmd/aether-node` | in progress | [#74](https://github.com/SamarthParnami/aether/pull/74) (`aether-node` service binary) | §11.2, §11.4 |
| P10 | DynamoDB adapters | in progress | [#67](https://github.com/SamarthParnami/aether/pull/67) (coord conformance suite), [#71](https://github.com/SamarthParnami/aether/pull/71) (membership `Register`, so a heartbeat cannot revive a drained node) | §11.4, §11.5, §11.8, §11.11 |

Not numbered:

- The per-room renewal loop on `coord.Renew` (§11.3). It travels with P2 and must land before P10.
- [#61](https://github.com/SamarthParnami/aether/pull/61), epoch fencing on every log write. It designates the lease token as the log's fencing
  epoch, which is why §11.11 forbids deleting lease rows. The runtime fences the log with its
  lease token before it serves a term, and writes at that token.

#53 was stacked on #51 because both rewrite `acquire`, even though §8 gives P4 no dependency. [#53]

### 11.11 Decision: lease rows are never deleted

**Supersedes** §9's `gc_ttl` on the lease item: the `expiry + 7d` value, and the "corollary trap"
paragraph under `Release`. Membership rows keep their TTL. **[decision, 2026-12-24 22:15]** marks
what was decided; the other tags mean what they mean above.

- **The rule.** A lease row is never deleted, neither by the adapter nor by DynamoDB TTL. #62 has
  four tables, and leases and members are separate ones; there the lease table, `aether-leases`,
  has no TTL at all. Under §9's single
  table, where TTL is a setting of the whole table, lease items would simply never carry the TTL
  attribute. This section does not choose between the two layouts. [decision; the layout note is
  inferred] #62 already does this: `aether-leases` has deletion protection on, no PITR and no TTL,
  and a Terraform test asserts that snapshots and leases never have a TTL. [#62]
- **Why.** #61 designates the lease token as the log's fencing epoch, and the runtime writes at
  it. `logstore` refuses a write whose
  epoch is below the one it has stored, with `ErrFenced`. The token must therefore rise forever. A
  reaped row restarts it: with §9's `ADD #token :one` a recreated row starts again at 1, every later
  owner's epoch sits below the log's stored epoch, and the room is bricked behind `ErrFenced`.
  [decision; #61] §9's 7-day `gc_ttl` did not avoid that, it only made it rarer. `gc_ttl` is
  refreshed on every claim, and TTL deletion lags by up to 48 hours, so only a room left idle for
  more than 7 days was at risk: a fortnightly class, or any class across a long holiday. The
  conclusion is the same. [inferred]
- **`Release`** clears the holder, sets `expiry_ms = 0` and keeps the token. It is still an
  `UpdateItem` guarded on `owner = :me`, never a `DeleteItem`. [decision]
  - The expiry is *set* to 0, not removed. The takeover condition is
    `attribute_not_exists(PK) OR expiry_ms <= :now`, and on a row that exists without `expiry_ms`
    both halves are false, so no node could claim the room again. [inferred]
  - A `Release` by a node that does not hold the row fails the condition, and the adapter must map
    that `ConditionalCheckFailedException` to `nil`. `coord.Memory`'s `Release` checks the owner,
    not the expiry, and otherwise does nothing. [code: `memory.go`] #67's conformance suite pins it:
    `ReleaseByANonHolderIsANoOp`, plus a release of a room that was never claimed. [#67]
  - `Memory` keeps the owner field on release. Nothing reads the owner of a row whose expiry has
    passed, so the two behave the same at the interface. [inferred]
- **Backstop, for a missing row only.** The takeover branch writes the token as
  `SET #token = if_not_exists(#token, :now_ms) + :one` instead of `ADD #token :one`. A row that
  disappears anyway, for instance deleted by hand, then comes back with a token seeded from the
  claimant's wall clock in milliseconds, which is above anything the old row reached. [decision]
  That holds as long as the old row saw fewer takeovers than milliseconds passed since it was
  seeded, and the recreating node's clock is not behind the seeding node's by more than that
  margin. [inferred]
- **Restoring the lease table is forbidden.** A restore rewinds rows that still exist to older
  tokens, and `if_not_exists` does nothing for a row that exists, so every room whose token went
  backwards is fenced behind `ErrFenced`. The backstop covers only rows that are missing. This is why
  #62 gives `aether-leases` no PITR ("restoring old leases would rewind tokens"). Never deleting and
  never restoring are the guarantee. [#62; the rest is inferred]
  - Such a room is not lost for good. Each refused term releases its lease, and the next claim takes
    token+1, so the token climbs one step per refused request until it equals the log's epoch E.
    `Fence` is idempotent at an equal epoch, so that term serves at E. While it does, it shares E with
    the last term that fenced the log, and only the `room_seq` condition separates their writes.
    That older writer stops at its next renewal, which meets the rewound row.
    `TestATokenRegressionClimbsBackToTheLogsEpoch` pins this.
    [decision, #118]: accepted. A strict new-term fence would need the log to record which term
    fenced it, so that an idempotent retry is not mistaken for a second term. That is a change to
    logstore's contract and to the DynamoDB item. Without that record, every lost `Fence` answer
    would cost a term (see `coord.go`).
- **Consequences.** [inferred, apart from the tagged items]
  - Tokens from the DynamoDB adapter start near the first claim's wall-clock milliseconds, not at 1,
    because a first claim and a recreated row look the same to the condition expression. They stay
    well inside `coord.Lease.Token`'s `uint64`. [code: the type]
  - `coord/memory_test.go` asserts literal tokens, 1 on the first claim and 2 after a takeover, and
    those stay `Memory`'s own tests. #67's shared conformance suite asserts relations instead: the
    first token is non-zero, a takeover raises it, a holder's re-claim keeps it, and a release never
    lowers it. That is the form the DynamoDB adapter has to pass. [#67]
  - Storage is about 100 B per room ever created, kept forever, which is negligible. [decision]
  - §11.8, item 4 (DynamoDB TTL ignores timestamps more than five years in the past) now concerns
    membership rows only.
