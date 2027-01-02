# 09 — Running cost: the model and the cheaper-by-default choices

> Status: **design only**. Nothing here is created in AWS. Prices are public list prices, fetched
> 2026-12-24. The traffic model is a set of stated parameters; replace them with measured numbers
> when telemetry exists.
>
> Builds on [01](../01-design-backbone.md) (D2–D7, §9), [05](../05-design-gateway.md) and
> [07](../07-design-placement.md) §9. Tables, env vars and Redis channels follow the aether-node
> runtime contract (#74, `go/cmd/aether-node/README.md`), and the Terraform in #62 and #63.
>
> **Node capacity is measured now** (2027-01-02, [10](10-capacity.md)): 18 classes of 31 on a
> c7g.xlarge at 60% CPU, where this doc used to assume 8,000 connections. Every figure that hangs on
> the number of nodes follows from it; "was" is the one at 8,000 connections. **18 is not exact:** the
> machine it was measured on counts some of its host's time as the node's, which makes it up to 32
> (§1); and one node that is its own only gateway is the cheapest case, which makes it less, by an
> amount nobody has measured.
>
> **The rule this doc applies:** running cost is a first-class design input. Take the cheaper option
> unless a little more money buys a lot of reliability, performance or delivery speed. Every choice
> below shows its monthly cost and what the extra money buys.

## 0. Headline

Monthly cost, **ap-south-1 (Mumbai)**, on-demand list prices, no Savings Plans, no free tier except
storage and egress. The rows:

- **Main today** is, here and below, `main` of **2026-12-24** (88632af: #53 merged, and #82 stamps `room_id` on
  every stored event, +20–40 B, inside s_d). `Claim` runs on every Broadcast, Commit and join path.
  Each Subscribe stream renews the lease on its idle Tail tick (#53). Each Subscribe stream reads
  the log on its own. `Current()` runs on every message and twice per join. The DynamoDB adapters
  are costed as designed: the log adapter uses one `TransactWriteItems` per Append, and the coord
  adapter's `Current` is a `ConsistentRead` GetItem. Neither adapter is a PR yet.
- **Main + loop** adds the per-room renewal loop, which replaces #53's tick renewal. It renews only
  rooms that have a live stream, every TTL/3, and releases or evicts a room once it goes idle. It is
  #101.
- **Main on 2027-01-02** is the bill of main as it is now, by what it was measured to ask of DynamoDB
  (§3.1): the loop, no `Claim` per message, and still one log read per stream and `Current()` for most
  messages.
- **Recommended** means the decisions in §4 and the three fixes in §5, on a **dedicated** EKS
  cluster with its own NATs. On a shared cluster and VPC it is **about $285/mo less** at every scale
  (no EKS fee, no system nodes, no NATs).

| Peak concurrent classes | 200 | 1,000 | 5,000 |
|---|---:|---:|---:|
| Class-hours per month | 36,000 | 180,000 | 900,000 |
| Main today (2026-12-24) | $3,071 (was $2,703) | $13,054 (was $11,124) | $62,417 (was $52,536) |
| Main + renewal loop | $2,385 (was $2,017) | $9,620 (was $7,690) | $45,246 (was $35,365) |
| **Main on 2027-01-02** | **$1,905** | **$7,221** | **$33,254** |
| **Recommended** (dedicated cluster) | **$1,548** (was $1,160) | **$5,529** (was $3,434) | **$24,951** (was $14,643) |
| Recommended, per class-hour | $0.043 (was $0.032) | $0.031 (was $0.019) | $0.028 (was $0.016) |
| Recommended, if a node carries 32 classes and not 18 (§1) | $1,395 | $4,608 | $20,233 |
| us-east-1, for reference: main today → recommended | $3,073 → $1,731 | $12,888 → $6,264 | $61,233 → $28,278 |

At 1,000 classes the recommended design costs about **$0.03 per class-hour** (was $0.02), or **0.1¢
per student-hour** (was 0.06¢). With the fixes in, **compute** ($2,323, was $438) and **internet
egress** ($2,000, 94% of it the ephemeral tier: cursors, presence) are the two big lines. DynamoDB
comes third ($641). In December's main DynamoDB was the largest by far, and almost all of that was
lease writes and log reads that buy nothing (§5). The lease writes are gone by now (§3.1); the log
reads are not.

## 1. Workload assumptions (parameters)

| Parameter | Symbol | Base value | Range | Notes |
|---|---|---|---|---|
| Peak concurrent classes | P | 200 / 1,000 / 5,000 | — | the three scales costed |
| Participants per class | N | 31 (30 students + 1 tutor) | webinar: 301 | §3.6 |
| Class length | L | 60 min | — | one room = one class session (01 §11 Q2) |
| Peak-equivalent hours per day | h | 6 | 4–8 | classes/day = 6P |
| Days per month | — | 30 | — | so class-hours/month C = P × h × 30 = 180P |
| Durable events per class-minute | r_d | 10 (600/class-hour) | 5–20 | slide, hand, mute, presenter, override |
| Durable event size | s_d | 300 B (stored item ≈ 450 B) | 200–500 B | includes #82's `room_id`; under the 1 KB write unit, so 1 WRU per item |
| Ephemeral sends per class-second | r_e | 5 | 2–20 | each one goes to N−1 members; never stored |
| Ephemeral size | s_e | 150 B | — | plus about 50 B of WS/TLS/envelope framing to the client, 30 B on the RPC hop |
| Snapshot cadence and size | K, s_s | every 100 events, so 6 written per class-hour; 4 KB blob | 2–8 KB | the newest 3 snapshots are kept per room; the runtime prunes the rest (§3.1) |
| Reconnects per student per class | R | 2 | 1–5 | joins = N(1+R) = 93: 31 fresh (with snapshot) + 62 resumes (no snapshot) |
| Log retention | — | 15 days (D-RET; `AETHER_LOG_RETENTION` 360h) | 0 (forever) – any | §4 #7, §3.1 |
| Node capacity (c7g.xlarge) | — | **18 classes of 31 (≈ 560 connections) at 60% CPU** (was 8,000 connections) | 26 without gzip between owner and gateway | **measured** on 4 vCPUs of an x86 VM, [10](10-capacity.md) §3 and §8 |
| Fleet shape | — | peak fleet 8 h/day, 3-node floor 16 h/day | — | Karpenter consolidation |

Nodes = 3 × max(1, ⌈P / (2 × 18)⌉). With AZ-loss headroom, any two of the three AZs must carry the
peak. That gives **18 / 84 / 417 nodes** at the three scales (was 3 / 6 / 30). One room's 31 members
land on G(1 − (1 − 1/G)^N) distinct gateways, where G is the node count: 14.9, 26.1 and 29.9 at the
three scales (was 3.0, 6.0 and 19.5).

**Where the 18 comes from** ([10](10-capacity.md) §3 and §8). A class of 31 delivers 31 × (10/60 + 5)
= 160 messages/s: the Events, and each Ephemeral to all 31, since the sender gets its own back. Four
vCPUs delivered ≈ 2,950 messages/s at 60% CPU, with rooms of 25 at this doc's rates: 18 classes, 17
to 19 by which runs one takes. What can move it:
- **Up to 32.** The CPU time was taken on a shared VM that charges the node for time its host took
  away. By the machine's own count the same node used a quarter to a third less.
- **Down.** All members were on one gateway, which was the owner too. In a fleet of 84 a class is on 26
  gateways, so messages travel in smaller batches, and those cost more. Not measured.
- **Down again.** It was measured on the memory store. With DynamoDB Local behind the node a message
  cost 39% more CPU in an hour-long class ([10](10-capacity.md) §6).
- **The spare room is in there twice.** The formula above lets any two zones carry the peak, and 60%
  CPU is room on top: with all three zones up, a node carries 12 classes at the peak. With the
  zones' spare room alone it would be 57 nodes at 1,000 classes and $4,842 a month in all ($687 less),
  and $21,330 at 5,000.
- A Graviton vCPU is taken to do the work of one of the x86 VM's.

## 2. Prices used

The primary source is the **AWS Price List bulk API**,
`pricing.us-east-1.amazonaws.com/offers/v1.0/aws/<service>/current/<region>/index.json` (EC2:
`index.csv`). These are public files and no account is needed. Publication dates are shown, and all
were fetched 2026-12-24. Rows marked *approx* are from memory or docs: verify them before you rely
on them.

| Item | ap-south-1 | us-east-1 | Source |
|---|---:|---:|---|
| DynamoDB on-demand write / read request unit (per M) | $0.71 / $0.1425 | $0.625 / $0.125 | AmazonDynamoDB 2026-12-10 |
| DynamoDB provisioned WCU-h / RCU-h | $0.00074 / $0.000148 | $0.00065 / $0.00013 | AmazonDynamoDB 2026-12-10 |
| DynamoDB storage / PITR (per GB-mo, 25 GB storage free) | $0.285 / $0.228 | $0.25 / $0.20 | AmazonDynamoDB 2026-12-10 |
| EC2 c7g.xlarge / c7g.large / c7i.xlarge (per h) | $0.0982 / $0.0491 / $0.1785 | $0.145 / $0.0725 / $0.1785 | AmazonEC2 2026-12-24 |
| EBS gp3 (per GB-mo) | $0.0912 | $0.08 | AmazonEC2 2026-12-24 |
| EKS control plane (per cluster-h) | $0.10 | $0.10 | AmazonEKS 2026-12-15 |
| Fargate x86 vCPU-h / GB-h | $0.04256 / $0.004655 | $0.04048 / $0.004445 | AmazonECS 2026-12-10 |
| Fargate Graviton vCPU-h / GB-h (ECS only, EKS Fargate has no Arm) | $0.02383 / $0.00261 | $0.03238 / $0.00356 | AmazonECS 2026-12-10; EKS Fargate docs |
| NLB h / NLCU-h; ALB h / LCU-h | $0.0239 / $0.006; $0.0239 / $0.008 | $0.0225 / $0.006; $0.0225 / $0.008 | AWSELB 2026-12-10 |
| Internet egress per GB (first 10 TB / next 40 / next 100 / >150; 100 GB free) | $0.1093 / 0.085 / 0.082 / 0.080 | $0.09 / 0.085 / 0.07 / 0.05 | AWSDataTransfer 2026-12-16 |
| Cross-AZ per GB, each direction | $0.01 | $0.01 | AWSDataTransfer 2026-12-16 |
| NAT gateway h / GB processed; public IPv4 h | $0.056 / $0.056; $0.005 | $0.045 / $0.045; $0.005 | AmazonEC2 2026-12-24, AmazonVPC 2026-12-14 |
| CloudWatch Logs ingest (Standard) per GB; custom metric-month | $0.67; $0.30 | $0.50; $0.30 | AmazonCloudWatch 2026-12-17 |
| ElastiCache Valkey t4g.small / m7g.large (per node-h) | $0.0328 / $0.1312 | $0.0256 / $0.1264 | AmazonElastiCache 2026-12-10 |
| ElastiCache Serverless Valkey: GB-h / per M ECPU (100 MB minimum) | $0.054 / $0.0015 | $0.084 / $0.0023 | AmazonElastiCache 2026-12-10; minimum from the ElastiCache pricing page |

**Unit semantics.** These are from the AWS docs, checked 2026-12-24.
- **DynamoDB:** a transactional write costs 2 WRU per item per KB, and a cancelled transaction still
  consumes it. A conditional write whose condition fails still consumes WRU. A strongly consistent
  read is 1 RRU per 4 KB and an eventually consistent read is 0.5. On-demand mode instantly absorbs
  up to 2× the previous peak, may throttle beyond that within 30 minutes, and can be pre-warmed.
- **Load balancers:** NLB TLS: 1 NLCU = 50 new TLS connections/s, 3,000 active, or 1 GB/h. ALB:
  1 LCU = 25 new connections/s, 3,000 active/min, 1 GB/h, or 1,000 rule evaluations/s. You pay on
  the highest dimension.
- **Serverless ECPU:** 1 per KB transferred.

*Approx, verify:*
- That an empty strongly consistent Query costs 1 RRU (the docs give no figure).
- The ECPU cost of a pub/sub delivery (the pricing page does not cover it).
- The T-class cache baseline CPU (about 20% per vCPU).
- Spot at about 60% off.
- Compute Savings Plans at about 20–30% off for 1 year with no upfront.

## 3. Cost per component

### 3.1 DynamoDB: per operation, per class-hour (N = 31)

| Operation | Units each | Per class-hour, main today | Per class-hour, recommended | $/mo @1,000, today → rec |
|---|---|---:|---:|---:|
| Append (TransactWriteItems: META update + event Put) | 4 WRU | 600 | 600 | 307 → 307 |
| `Claim` on every **Broadcast**, once per message (`ephemeral.go`) | 1 WRU | 18,000 | 0 | **2,300 → 0** |
| `Claim` on every Commit, once per fresh join's GetSnapshot (resumes skip it), once per Subscribe and SubscribeEphemeral subscription | 1 WRU | 600 + 31 + 2 × 93 = 817 | 0 | 104 → 0 |
| Tail-tick renew, one per **stream** per idle 3 s tick (#53) | 1 WRU | 31 × 925 = 28,672 | 0 | **3,664 → 0** |
| Per-room renewal loop, every TTL/3 = 2 s, **only for rooms with a live stream**; idle rooms are released or evicted (replaces the tick) | 1 WRU | 0 (1,800 with the loop) | 1,800 | 0 → 230 |
| Snapshot write (txn: META 2 + Put of 4 KB blob + attributes, so 5 KB → 10), the prune that follows (txn: META 2 + a delete of 5 KB → 10) and the Compact (META, 1) | 12 + 12 + 1 WRU | 6 | 6 | 19 → 19 |
| Tail log read, per **stream** on every wake and every idle tick | 1 RRU (strong) | 31 × (600 + 925) = 47,272 | 1,525 (one reader per node+room) | **1,213 → 39** |
| `Current()` owner lookup (ConsistentRead GetItem): twice per Join (`handleJoin`, then the relay), once per Commit and Broadcast | 1 RRU | 2 × 93 + 600 + 18,000 = 18,786 | ≤ 99 (cache until error, §4 #15) | 482 → 3 |
| Membership heartbeat + view, every 2 s per aether-node, over the fleet shape (29.6 node-months at 1,000) | 1 WRU + 1 RRU per 4 KB of view (≈ 27 nodes): 1 / 4 / 16 RRU at the three scales | — | — | 49 → 49 (≈ $1.1/node-month with a small view, $1.7 at 84 nodes, $4 at 417; was 4) |
| **Total requests** | | 49,993 WRU + 66,058 RRU | 4,304 WRU + 1,624 RRU | **8,133 → 641** (4,699 with the loop) |

The snapshot line was $13 before the runtime had snapshots. The totals, here and below, still count
that, so they are $6 low at 1,000.

Not in the table: each resuming join asks the owner whether the room's log still reaches its cursor, one
small consistent read. That is 62 RRU per class-hour, about $1.6/mo at 1,000.

**What main really asks for, measured on 2027-01-02** against DynamoDB Local with a counting proxy
in front ([10](10-capacity.md) §6): one room of 30 at 2 commits/s and 11 ephemerals/s.

| Operation | Per second | That is | This table's line |
|---|---:|---|---|
| UpdateItem | 1.0 (14.0 on 2026-12-25) | 0.5 to renew the lease, 0.5 for the node's heartbeat | the three `Claim` and renewal lines are at **230**, the recommended figure |
| GetItem | 10.6 | 0.8 per Commit and per Broadcast | `Current()`, as today: **482** at most |
| Query | 61.5 | one per Subscribe stream and commit | Tail log read, as today: **1,213** |
| TransactWriteItems | 2.0 | one per commit | Append: **307** |

The node also reads the membership view (2 Scans/s in dev mode, one every 2 s in production: the
heartbeat line). So main's DynamoDB requests cost ≈ **$2,300/mo** at 1,000 classes by now (307 + 230 +
19 + 1,213 + 482 + 49) and not the 8,133 of December, and the log read per stream is the largest part.
DynamoDB Local does not bill; the prices are this table's. (This sum has the snapshots at $19, the
totals have them at $13, as said above.)

Idle ticks per stream-hour = 600 × q/(1−q), with q = e^(−(r_d/60)·T_poll) = e^(−0.5), which gives
925. Under Poisson commits the ticker fires about 1.54 times per silent gap, because every wake
resets it.

**The 99 lookups, recommended.** A positive entry lives until an RPC error invalidates it, so a
gateway looks a room up once and then reuses it. The relay's lookup right after `handleJoin` hits
the entry `handleJoin` just filled. The bound counts every one of the 93 joins as a miss, plus the
first lookup on each of the gateways serving the room: 93 + 6 = 99 with the 6.0 of 8,000 connections
a node. With the 26.1 of today it is 119, $0.5/mo more at 1,000, which is not in the tables. Most
joins in fact land on a gateway that already holds the entry, so the real figure is lower.

**Storage, PITR, TTL.** Each class-hour adds 600 log items × 450 B to the log table, plus the newest
3 snapshots × 4 KB kept in the snapshot table. That is **51 GB/month at 1,000 classes** (10 / 254 GB
at 200 / 5,000). Retention is **15 days** (D-RET), so the tables hold about half a month of that,
25.5 GB at 1,000. You pay $0.285 storage (above 25 GB) + $0.228 PITR per GB-month ≈ **$6/mo**
($1 / $58 at 200 / 5,000). DynamoDB deletes expired items lazily, typically within a couple of
days. Two extra days of storage make it ≈ $7.7/mo at 1,000. That is still well under the 30 days
costed before ($19) and keeping everything (+$26/mo every month). PITR is priced by table size, so
#62's `dynamodb_pitr_recovery_period_days` should not change the price (approx, verify).

**Retention (D-RET), in the log adapter (#149).** Every item carries `expires_at`: each event, the
META row, and each snapshot. Terraform enables TTL on it in both tables.
- **Stamping is free.** The value is written in the Put or Update that writes the item anyway. It
  adds ≈ 20 B per item (450 → 470 B, still one write unit) and ≈ 40 B per META row.
- **TTL deletes are free.**
- **Refresh: what a running class costs.** A write (Append, WriteSnapshot; not a Fence) checks, for
  free, inside its own condition, whether the room's oldest live expiry has fallen more than 2 days
  behind a fresh stamp. When it has, the write first re-stamps the room's events, newest first, in
  transactions of 98 events plus META (and, on the last one, the newest snapshot). Each event costs
  2 WRU, because a transactional write costs twice a plain one. The transactions are what keep the
  expired part of a log a prefix if a pass stops half way. One Append does at most 4 such
  transactions (392 events); the next one carries on, and once the room has had no Append for 5 s the
  store finishes the pass in the background.
  - So each live event is re-stamped **at most once per 2 days of room activity**, and only in a room
    whose life spans more than 2 days.
  - The worst case for one write is a room whose events are all older than 2 days: 392 events,
    ≈ 800 WRU, ≈ $0.0006, and the pass finishes on later writes or in the background.
  - The triggering write's first attempt also fails once: a cancelled 2-item transaction, ≈ 4 WRU.

  | Room | Refreshes | Cost |
  |---|---|---|
  | Normal class, 1–2 h, 600–1,200 events | 0. The room never lives 2 days | **$0** |
  | Weekly recurring room, N events per session, before compaction | One pass per session, over everything still in the log: k·N events at session k. A weekly room never expires, so its log only grows | 2·k·N WRU at session k. For N = 600, session 10 = 12,000 WRU ≈ $0.009; a 26-week course ≈ 421k WRU ≈ **$0.30 per room** (≈ $0.05/room-month) |
  | Same room with compaction (#123) | One pass per session, over the events above the floor, 200 to 300 of them, and the newest snapshot. What is below the floor expires 15 days after it was written | ≈ 600 WRU per session, whatever N. A 26-week course ≈ **$0.01 per room** |
  | A room that is opened and watched, and not written to | 1 WRU per opening (the Fence). Nothing is re-stamped: only writing keeps a room | ≈ **$0** |

- **Reads: nothing extra for a stream.** A Tail reads on from its own cursor, and the event at the
  cursor rides in the same Query: if it is there and live, the log is whole up to it. Only a read
  from 0, or from a cursor whose event is gone, reads META first (1 RRU, strongly consistent), for
  the head and the floor: once when a room is opened or restored. To refuse every cursor below the
  floor, each Read would have to do that, and the Tail-read line in §3.1 would double: +$1,213/mo at
  1,000 classes today, +$39 as recommended.
- **The window that remains.** A room is written for the last time at T, and its last refresh
  pass has completed. META then expires at T + 15 d. Its oldest events may expire up to 2 days
  earlier, from T + 13 d at the earliest: the refresh lag bounds how far they trail META once a
  pass is complete.
  - **Only writing keeps a room** (decided Dec 31 2026). Opening one takes a single conditional write
    (the Fence), which raises the epoch and moves no expiry. Before, it re-stamped the whole log while
    everybody waited: simulated at 1.5 s for 1,200 events and 11 s for 6,000.
  - So a class that is open and not written to when its 15 days run out goes all the same. Whoever has it
    open is sent the empty class, and what is written to it from then on (#172).
  - The first write more than 2 days after the last pass starts a new one: 4 chunks itself, the rest
    by later Appends, or in the background 5 s after the last of them. 1,200 events are 13
    transactions and ≈2,400 WRU, ≈$0.0015. (A WriteSnapshot completes a pass too.)
  - The exception is a process that stops before that background work is done (or a store that takes
    no writes for 5 minutes), when nobody then opens the room or writes to it: either has the pass
    finished. The pass has already raised META, while the oldest
    events keep their old expiry, so they can expire up to 15 days before META (#149 review B1,
    `TestRetentionReleaseSnapshotFinishesAnInterruptedPass`). The room is then broken as below
    until META expires, and then it starts over.
  - In that window the room is **broken**. `Read` returns `logstore.ErrTooOld`, never a short read.
    An owner restoring the room gets ErrTooOld from Read, and its Append, Fence and WriteSnapshot
    are refused with ErrTooOld, writing nothing.
  - Once META expires, the room is gone. Head is 0, and the next owner write starts a new, empty
    lifetime with that writer's epoch.
  - A class that comes back before T + 13 d (one hour less, the clock-skew allowance) finds
    everything, after a completed pass, and its first write refreshes the room.
  - D-RET's first rule only refreshed once the oldest expiry came within 2 days of now. Under it the
    window was up to 13 days. A weekly class that skipped one week was locked out for about 6 days,
    which is why the trigger is "2 days behind a fresh stamp" instead
    (`TestRetentionWeeklyClassThatSkipsAWeek`).

Two kinds of rows outlive the log window:
- **Snapshots** now expire like the rest of the room (TTL on `expires_at`, 15 days after they are
  written). A running room's refresh keeps its newest snapshot live, and #123's compaction extends
  that to the manifest and parts. The 3 kept per room add nothing beyond the 15-day window.
- **Leases** are kept forever by design (the fencing token must never reset): ~100 B per room ever
  leased, which is noise.

**On-demand vs provisioned.** At 100% utilization, provisioned costs 29% of on-demand: a WCU-hour at
$0.00074 is 3,600 writes, so $0.21 per million against $0.71. Autoscaling at a 70% target, with
perfect tracking, comes to 0.41×. Realistically it is about **0.6×**: autoscaling reacts in minutes,
scale-downs are rationed per day, and the :00 join storm needs headroom. That saves **$256/mo at
1,000** (recommended) or $1,401 at 5,000. See §4 #1.

### 3.2 Redis options (fan-out accelerator; never truth, design D4)

| Option | Mumbai $/mo (200 / 1,000 / 5,000) | us-east-1 | Fit |
|---|---:|---:|---|
| **None** (`AETHER_REDIS_ADDR=""`, #63's `redis_enabled = false` default): the owner pushes in-process to its own Subscribe streams, and the 3 s log poll covers cross-node readers | 0 | 0 | Every Subscribe stream ends at the owner today (05 §3), so there is nothing for Redis to wake |
| **#63 when enabled** (`redis_deployment = "node"`): cache.m7g.large **Valkey**, primary + 1 replica (`redis_replicas = 1`), cluster mode off, Multi-AZ failover | **192** | 185 | #63's default (f7086a8: `redis_node_type = cache.m7g.large`). Pub/sub needs CPU and network, not RAM |
| cache.t4g.small Valkey, primary + replica | 48 | 37 | **Dev/staging only.** Its CPU credits drain under sustained class-hour pub/sub, which is why the default is m7g.large |
| ElastiCache Serverless Valkey (`redis_deployment = "serverless"`; 100 MB minimum $3.94, plus 1 ECPU per publish) | 5 / 9 / 29 | 14 @1,000 | Cheapest managed option, but a **future option**: its endpoint is cluster-mode only, so it needs a cluster-aware client. #63 refuses `serverless` unless `redis_serverless_client_verified = true` |
| Self-hosted StatefulSet + Sentinel on the node pool | ≈10 of node capacity | ≈10 | Cheapest, but you own failover, TLS and upgrades |

**Settled:** the #73 client and #63 both use one non-cluster endpoint, with cluster mode off. An
earlier #63 draft used Redis OSS with cluster mode on ($239/mo); that draft is superseded.

**Fit at 5,000 (approx, verify).** With gateway-side subscriptions, 5,000 classes publish about
26,000 messages/s. With 417 nodes each one goes to about 30 gateways, so the primary sends roughly 178
MB/s (was 116 with 20 gateways). That is over an m7g.large's baseline network bandwidth (≈ 118 MB/s), so
one such primary does not carry 5,000 classes. The next step is a larger one, or a second shard, which needs cluster mode and a cluster-aware
client.

### 3.3 Compute (aether-node = gateway + owner, one binary)

| Option ($/mo, Mumbai) | 200 | 1,000 | 5,000 | Notes |
|---|---:|---:|---:|---|
| EKS + EC2 Graviton c7g.xlarge (Karpenter) + 2 × c7g.large system nodes + EKS fee | 728 (was 366) | 2,323 (was 438) | 10,371 (was 1,018) | dedicated cluster |
| Same, on an **existing shared EKS cluster** (no fee, no system nodes) | 580 (was 218) | 2,175 (was 290) | 10,223 (was 870) | the incremental cost |
| EKS + EC2 x86 c7i.xlarge | 1,250 (was 598) | 4,117 (was 728) | 18,582 (was 1,771) | Graviton saves 44% on this line (45% per instance-hour) |
| EKS + Fargate 4 vCPU / 8 GB (x86 only: EKS Fargate has no Arm) | 1,268 (was 521) | 4,555 (was 671) | 21,136 (was 1,866) | slow pod start (approx 30–60 s), no DaemonSets |
| ECS + Fargate Graviton (no EKS fee, no system nodes) | 669 (was 251) | 2,510 (was 335) | 11,797 (was 1,004) | leaves the k8s/Devtron platform (D6) |
| EKS + EC2 Graviton with **Spot** for the burst above the 3-node floor | 516 (was 366) | 1,178 (was 396) | 4,517 (was 637) | each reclaim is an owner failover at peak |

Every row takes a node, or a 4 vCPU task, to carry 18 classes (§1). Node-hours/month = (nodes × 8 +
3 × 16) × 30, which gives 5,760 / 21,600 / 101,520, or 7.9 / 29.6 / 139 node-months (was 2.96 / 3.95
/ 11.84). Every node, aether-node or system, has a **20 GB gp3** root volume ($1.82 per node-month).
The 2 system nodes in the dedicated rows run 24×7.

### 3.4 Network

| Line | Formula | $/mo, Mumbai (200 / 1,000 / 5,000) |
|---|---|---:|
| Internet egress (ServerMessages) | Per class-hour: durable 31 × 600 × 350 B = 6.5 MB, **ephemeral 5 × 3,600 × 30 × 200 B = 108 MB**, pings + joins 0.5 MB. That is **115 MB** in all; at 1,000 classes, 20.7 TB/mo at tiered prices | 442 / **2,000** / 8,850 |
| Load balancer: NLB with TLS listener, cross-zone off | $17 h + bytes, which are the dominant NLCU dimension (≈119 GB/h at peak vs 10 NLCU for 31,000 active TLS connections) + 3 public IPv4 | 54 / 157 / 672 |
| Cross-AZ, gateway ↔ owner RPC | (owner→gateway deliveries + gateway→owner requests) × 2/3 (random AZ pairing) × $0.02 (billed on both sides). As coded, deliveries go **per connection**: 103 MB per class-hour. Requests are body + 30 B framing + ~100 B of unary-RPC headers and response, 5.3 MB per class-hour | today 52 / 261 / 1,304 → rec 27 / 227 / 1,296 (was 7 / 62 / 869) |
| NAT, one per AZ | 3 × ($0.056 + $0.005 EIP) × 730 + about 60 GB of image pulls. **Not in the figures:** 15 / 81 / 414 nodes start every day now, and at the 0.7 GB each that the 60 GB stood for, pulls add ≈ $14 / $90 / $460 a month. An S3 gateway endpoint (free) avoids most of it | 137 flat |
| DynamoDB traffic **without** the gateway VPC endpoint | about 1 KB per request through NAT at $0.056/GB. Requests per class-hour: 114,158 today, 4,035 recommended | today 236 / **1,178** / 5,892 → rec 8 / 42 / 209 |
| CloudWatch | info logs ≈ 60 KB/class-hour + 100 custom metrics, no per-room labels | 31 / 37 / 66 |

The recommended cross-AZ line assumes one Subscribe per (gateway, room). That replaces N streams
with the number of distinct gateways serving the room's members: 26.1 of 84 at 1,000 and 29.9 of 417
at 5,000 (was 6.0 of 6 and 19.5 of 30). With so many nodes nearly every member is on a gateway of
its own, and the saving is small. To get it, a room's members have to be sent to the same few
gateways, or at least to gateways in the owner's AZ (§5 #3).

### 3.5 Line items at each scale (Mumbai; main today / + loop / recommended)

| Line | 200 | 1,000 | 5,000 |
|---|---:|---:|---:|
| DynamoDB requests | 1,626 / 939 / 128 | 8,133 / 4,699 / 641 | 40,959 / 23,787 / 3,502 |
| DynamoDB storage + PITR (15 days) | 1 | 6 | 58 |
| Compute (EKS + EC2 Graviton, dedicated) + EKS fee | 728 (was 366) | 2,323 (was 438) | 10,371 (was 1,018) |
| NLB | 54 | 157 | 672 |
| NAT + EIPs | 137 | 137 | 137 |
| CloudWatch | 31 | 37 | 66 |
| Internet egress | 442 | 2,000 | 8,850 |
| Cross-AZ | 52 / 52 / 27 (was 7) | 261 / 261 / 227 (was 62) | 1,304 / 1,304 / 1,296 (was 869) |
| Redis | 0 | 0 | 0 |
| **Total** | **3,071 / 2,385 / 1,548** | **13,054 / 9,620 / 5,529** | **62,417 / 45,246 / 24,951** |
| Total at 8,000 connections a node | 2,703 / 2,017 / 1,160 | 11,124 / 7,690 / 3,434 | 52,536 / 35,365 / 14,643 |

These totals are for a dedicated cluster and VPC. On shared infra, take off $148 of compute (the EKS
fee, the system nodes and their volumes) and the $137 of NAT: **$285 less** at every scale, so
$1,263 / $5,244 / $24,666 recommended (was $875 / $3,149 / $14,358).

**Sensitivity at 1,000 classes (recommended).** Each extra **1 ephemeral/s per class costs about
$830/mo**: ≈ $397 of traffic (egress, load balancer, cross-AZ) and ≈ $435 of compute (102 nodes in
place of 84 for r_e = 6, at the same CPU per message). Compute alone is $1,163 with r_e = 2 (36
nodes) and $4,281 with 10 (165 nodes). The durable rate matters less: r_d = 5 or 20 moves DynamoDB to
$477 or $970.

### 3.6 The 300-viewer webinar

| Per webinar-hour (N = 301) | Main today | + loop | Recommended | A 31-person class (today → rec) |
|---|---:|---:|---:|---:|
| DynamoDB | $0.283 | $0.086 | $0.0034 | $0.045 → $0.0033 |
| Internet egress (1.15 GB, ephemerals × 300) | $0.10–0.13 | $0.10–0.13 | $0.10–0.13 | $0.010–0.013 |

The per-stream lines (Tail reads, tick renewals) grow with N, so as coded one webinar costs as much
DynamoDB as six classes. The per-room lines do not grow with N. Egress grows with N in every column.
The knob for that is a reduced ephemeral feed for viewers: presenter cursor plus aggregated
reactions, no viewer presence. Presence fan-out for every viewer is O(N²).

## 4. Decision table

Δ/mo is at **1,000 concurrent classes, Mumbai**. A positive Δ is what the pricier option costs on
top of the cheaper one.

| # | Choice | Cheaper option | Pricier option | Δ/mo | What the extra buys | **DECISION and why** |
|---|---|---|---|---:|---|---|
| 1 | DynamoDB capacity | Provisioned + autoscaling (≈0.6×) | On-demand | +$256 | It absorbs 2× the previous peak instantly, so no throttle-induced FROZEN at the :00 join storm or the Q11 reconnect storm. No tuning | **On-demand** (#62 hardcodes PAY_PER_REQUEST). A throttle is a visible freeze for a class, the exact failure this product exists to remove, and $256 is 5% of the bill. Revisit when the DynamoDB line passes ~$2k/mo on a measured daily curve: then provision the log table with scheduled scaling at :55 |
| 2 | Redis | None (direct push + 3 s log poll) | Serverless Valkey $9 · #63's m7g.large Valkey pair, cluster mode off, $192 | +$9…+$192 | Sub-second wake for a reader on a non-owner node (placement loser, mid-re-home), instead of ≤3 s | **No Redis at launch** (`AETHER_REDIS_ADDR=""`, #63 off by default). All Subscribe streams end at the owner, whose in-process bus already wakes them. Add Redis when gateway-side subscriptions replace per-connection owner streams (05 §12). Then use **#63's m7g.large Valkey pair with cluster mode off, not t4g**. t4g.small would save $144/mo, but Redis only turns on at the scale where pub/sub load is sustained through class hours, and that is exactly when T-class CPU credits run out and wakes slow down. Serverless Valkey ($9–29) stays a future option: it needs a cluster-aware client |
| 3 | Lease TTL / renew interval | 15 s / 5 s ($92) or 10 s / 3.3 s ($138) | 6 s / 2 s ($230) | +$92 (vs 10 s) | The hard-crash and AZ-loss freeze is 6 s instead of 10–15 s for every room on the dead node | **6 s / 2 s** (`AETHER_LEASE_TTL` default). $92/mo is cheap for 4 s less freeze on the core failure. These figures assume the loop renews only rooms with a live stream, every TTL/3; renewing every room the node ever held has no bound. `defaultLeaseTTL` in `runtime.go` follows the node default (6 s) as of #101 |
| 4 | Tail reads: polling vs push wake | One shared log reader per (node, room), woken by push, 3 s poll floor | Every Subscribe stream reads the log per wake and per tick (main) | +$1,174 | Nothing: same events, same order | **Shared reader per (node, room).** Invariant 5 is kept: events still come from the log, just once per room instead of once per subscriber |
| 5 | Lease writes on hot paths | Per-room renewal loop only, for rooms with a live stream (idle rooms released or evicted); Claim skips the store while the held lease is fresh, i.e. has more than the claim skew left (07 P2, `WithClaimSkew`) | Claim per Broadcast and Commit, once per join path, plus #53's per-stream tick renewal | +$5,839 (today), +$2,405 (with the loop) | Nothing: the loop already keeps the lease fresh | **Loop only + coalesced Claim.** This is the largest line in today's code |
| 6 | Snapshot cadence | Every 500 events ($3) | Every 50 ($26) | +$10 (100 vs 500) | Re-home replays ≤100 events (one Query page, ~12 RRU), so rebuild stays sub-second | **Every 100 events.** The cost is noise, so pick by rebuild latency. None on release: it would save the next owner 100 events at most |
| 7 | Log retention / compaction | Expire the whole room 15 days after the last write to it (D-RET), every item stamped at write time; refresh the room's events while it runs ($6 storage + PITR, refresh ≈ $0 for normal classes) | 30 days ($19) · keep forever ($306/mo after 1 year, $931 after 3, still growing) | +$13 (30 d), +$300 (forever, month 12) | Event-level replay of classes older than 15 days | **15 days, decided (D-RET).** `AETHER_LOG_RETENTION` (default 360h; 0 keeps everything) feeds `dynamolog.WithRetention`. Stamping and TTL deletes are free. The refresh costs 2 WRU per live event, once per 2 days of a room's life: $0 for a class of hours, ≈ $0.30 per weekly room over a 26-week course until compaction makes it ≈ 13 WRU (§3.1). DPDP data minimization for minors points the same way |
| 8 | Multi-AZ | Single AZ | 3 AZs + AZ-loss headroom | ≈ +$1,040 (was $248): 84 nodes against 56, cross-AZ, two more NATs | Surviving an AZ loss (Q9, 1–2/year): ~1/3 of rooms freeze briefly instead of a total outage | **3 AZs** (D6). At 8,000 connections a node this was a little money for a lot of reliability; at the measured number of nodes it is some 19% of the bill |
| 9 | Load balancer | NLB, TLS listener (ACM), cross-zone off | ALB | +$43 (ALB) | L7 routing, WAF | **NLB.** There is one WebSocket path, LCUs are 25% cheaper, and there are no inter-AZ LB charges with cross-zone off |
| 10 | Compute platform | Shared EKS + EC2 Graviton ($2,175 incremental) | Dedicated EKS $2,323 · ECS-Fargate-Graviton $2,510 · EKS-Fargate x86 $4,555 · EC2 x86 $4,117 | — | Fargate: no nodes to run. ECS: no EKS fee | **EKS + Karpenter + Graviton, on-demand.** It keeps the k8s/Devtron platform (D6) and seconds-fast pod start on warm nodes for re-homing. On a shared cluster it is the cheapest option. At the measured number of nodes a dedicated cluster is cheaper than ECS-Fargate too (by $187; at 8,000 connections a node it was $103 dearer) |
| 11 | Spot for burst nodes | Spot above the 3-node floor (−$1,145; −$5,854 at 5,000) | On-demand | +$1,145 (was $42) | No reclaim-driven owner failovers during class hours | **On-demand now.** At the measured number of nodes this is worth looking at again at 1,000, not only at 5,000, after a chaos test of graceful drain on the 2-minute Spot notice. Buy a Compute Savings Plan for the floor once usage is stable |
| 12 | Region | Single region (Mumbai) | + warm standby in Hyderabad (ap-south-2) | ≈+$1,000 (approx: 2nd floor fleet, LB, NAT, replicated log writes) | Surviving a regional outage | **Single region** (D6: accepted tail risk; the seam is kept, D7) |
| 13 | NAT layout | 1 shared NAT ($45) | 3, one per AZ ($134) | +$89 | Karpenter can still pull images in the surviving AZs when an AZ dies, which is exactly when re-homed rooms need new nodes | **3** ($0 incremental on a shared VPC). **The DynamoDB gateway VPC endpoint is mandatory:** it is free and keeps $42 (rec) to $1,178 (today) per month off NAT |
| 14 | Ephemeral budget | ≤5 sends/s/class on average, coalesced | Uncapped (raw 20 Hz cursor) | ≈ +$830 per extra 1/s/class (§3.5; was $366, without compute) | Smoother cursor trails | **Cap and coalesce:** cursor ≤10 Hz and only while it moves, the owner drops superseded positions within ~100 ms, several ephemerals per WS frame. Webinars get the reduced feed in §3.6 |
| 15 | Owner lookup (`Current()`, 1 RRU) | Positive entry until an RPC error invalidates it, negative entry 1 s ($3) | A 1 s positive cache (≈ $400: only 17% hits at 1,000, 15% and ≈ $2,050 at 5,000) · lookup per message ($482) | ≈ +$397 (1 s), +$479 (none) | A fresher directory, which correctness does not need | **Cache until error.** Owners gate themselves (`ErrNotOwner`) and the log's conditional Append is the hard guard, so a stale entry costs one failed RPC and a re-resolve (`Invalidate`), never a wrong write. This departs from 07 §9's "well below the lease TTL": at 1 s the cache misses most sends, because a room's sends spread over 26 to 30 gateways |

## 5. Top cost risks and where they live

| # | Risk | $/mo @1,000 (today → fixed) | Controlled by | Fix |
|---|---|---:|---|---|
| 1 | **Lease writes on the hot paths.** `acquire` → `coord.Claim` is a conditional `UpdateItem` that costs 1 WRU even when the condition fails. **Broadcast calls it once per ephemeral message.** Commit calls it once per commit. GetSnapshot calls it once per fresh join (resumes skip it), and Subscribe and SubscribeEphemeral once per subscription. On top, #53 renews once **per Subscribe stream** on each idle 3 s tick | **6,069 → 230** (2,635 with the loop; 30,345 at 5,000) | [`roomruntime/ephemeral.go`](../go/internal/roomruntime/ephemeral.go) `Broadcast` (per message) and `TailEphemeral` (per subscription); [`roomruntime/runtime.go`](../go/internal/roomruntime/runtime.go) `acquire` (`Commit`, `Join`); [`roomruntime/tail.go`](../go/internal/roomruntime/tail.go) start and the #53 tick branch; the per-room renewal loop (#101); `AETHER_LEASE_TTL` | Renew only in the per-room loop at TTL/3, and only rooms with a live stream; release or evict a room once it goes idle. A loop over every room in `r.owned` would renew every room the node ever held, and that cost has no bound. `acquire` returns from memory while the held lease has more than the claim skew left (07 P2 coalescing, `WithClaimSkew`): at most one conditional write per room per (TTL − skew), and none while the loop keeps the lease fresh. Only a takeover or a near-expiry lease reaches DynamoDB |
| 2 | **Per-subscriber Tail log reads.** Each client connection holds its own Subscribe stream, so the owner runs one `Tail` per member. Each one issues a strongly consistent Query on every commit wake and every 3 s of silence | **1,213 → 39** (a webinar is 10× a class) | [`roomruntime/tail.go`](../go/internal/roomruntime/tail.go) `r.log.Read` in the loop; `defaultTailPollInterval` (3 s) in [`runtime.go`](../go/internal/roomruntime/runtime.go), settable in code with `WithTailPollInterval` but not exposed as an env var; one relay per connection per room in [`gateway/server.go`](../go/internal/gateway/server.go) `relay`/`streamRoom`; the log adapter's strongly consistent Query (not yet a PR) | One shared reader per (node, room): it reads the log once per wake or tick and hands events to every local stream. Then one Subscribe per (gateway, room) (05 §3), which also cuts risk 3's cross-AZ bytes |
| 3 | **Fan-out bytes from the ephemeral tier.** 94% of egress is ephemerals; this line includes cross-AZ copies (one per connection) and NLCU bytes | **2,390** (egress 2,000 + cross-AZ 261 + NLCU 129) → **2,356**; capping r_e at 2/s gives ≈1,110, and $1,160 less compute | [`gateway/server.go`](../go/internal/gateway/server.go) `ephemeralRelay` (per connection); [`roomruntime/ephemeral.go`](../go/internal/roomruntime/ephemeral.go); the SDK `room.broadcast` rate in [`packages/client`](../packages/client/src); `Ephemeral` framing in [`aether.proto`](../proto/aether/v1/aether.proto) | §4 #14 cap/coalesce/batch; per-(gateway, room) relay; the webinar reduced feed; later, AZ-affinity routing that sends a room's members to gateways in the owner's AZ. That is the only fix for the remaining $1,296 cross-AZ at 5,000 |

Also watch these:
- **`Current()` on every message** costs $482 → $3, in
  [`gateway/locator.go`](../go/internal/gateway/locator.go) `Owner` (§4 #15).
- **Debug logging of every message** costs **≥ $560/mo** at 1,000 (`AETHER_LOG_LEVEL`).
- **DynamoDB traffic routed through NAT** costs $1,178/mo today without the gateway endpoint.
- **gzip on every message from owner to gateway** takes 14 to 26% of a node's CPU ([10](10-capacity.md)
  §5). Without it a node carries ≈ 26 classes: 60 nodes in place of 84 at 1,000, **$580/mo** less
  compute. The tables here already count these messages uncompressed (§3.4), so nothing stands against
  it in them.

## 6. Cost knobs

| Knob (#74 / aether-node / infra) | Cost effect |
|---|---|
| `AETHER_STORE` | `memory` is $0 but single-node with no durability (dev only). `dynamodb` buys every DynamoDB line above |
| `AWS_REGION` | Mumbai vs us-east-1: DynamoDB +14%, egress +21%, Graviton EC2 −32%, Serverless Valkey −36%. The recommended total in Mumbai is −11% / −12% / −12% against us-east-1 at 200 / 1,000 / 5,000. Stay in Mumbai (latency, DPDP) |
| `AETHER_DYNAMODB_*_TABLE` | None (names) |
| `AETHER_REDIS_ADDR` | `""` is $0 (recommended). Setting it adds §3.2's bill, plus one publish per durable wake and per ephemeral |
| `AETHER_LEASE_TTL` (6 s) | Renewal WRU = rooms with a live stream × 3 / TTL per second: $230/mo at 1,000 for 6 s, $138 for 10 s, $345 for 4 s. It is also the hard-crash failover floor. Per-stream or per-message claims (risk 1) multiply it until fixed |
| `AETHER_LOG_RETENTION` (Go duration, default 360h = 15 days; read by the node config, fed to `dynamolog.WithRetention`) | 15 days ≈ $6/mo of storage + PITR at 1,000; 30 days $19; 0 keeps everything, +$26/mo for every month kept. A running class never loses events: its first write after 2 days of life re-stamps it (2 WRU per event) |
| `AETHER_HEARTBEAT_INTERVAL` (2 s), `AETHER_VIEW_REFRESH` (2 s), `AETHER_MEMBERSHIP_TTL` | 1 WRU + 1 RRU per node per interval ≈ **$1.1/node-month** in a small fleet, $1.7 with 84 nodes and $4 with 417 (§3.1). Never trade drain or placement safety for it |
| `AETHER_MAX_ROOMS` | Only 0 (unlimited) for now: a node with a cap does not start, because placement does not move on from a full node yet |
| `AETHER_RPC_MAX_STREAMS` (10,000) | The HTTP/2 concurrent-stream cap **per gateway→owner connection**, not per node. Each member holds 2 streams per room (events + ephemerals), so one connection carries 2 × that gateway's members of rooms on that owner. There is no direct cost; set too low, streams queue. A per-(gateway, room) relay shrinks the count |
| `AETHER_PRESENCE_INTERVAL` (30 s; `_MIN` 20 s, `_MAX` 120 s) | Egress and node CPU. Each member beats once per interval, and each beat goes to N − 1 members, so presence is 31 / 30 ≈ 1.0 of the r_e = 5 ephemerals per class-second at 30 s. **60 s beats halve presence fan-out**: −0.5 ephemeral/s per class ≈ **−$200/mo of traffic at 1,000 classes** (§3.5), about −$40 / −$1,000 at 200 / 5,000, and about as much compute again. In a 301-viewer webinar presence is O(N²): ≈ 3,000 deliveries/s at 30 s, ≈ 1,500 at 60 s. The cost of a longer interval is a slower "who has left": the owner declares a silent member gone after 3 × interval + 10 s (100 s at 30 s, 190 s at 60 s). The owner's presence table is **memory only** (one entry per connection, ≈ 150 B, ≈ 5 KB a class; lost on failover and relearned from the next beats), so it adds no DynamoDB or Redis traffic. A server-declared leave is one ephemeral per connection that vanished without a goodbye. The 20 s floor exists because browsers run hidden-tab timers about once a minute (3 × 20 + 10 = 70 s still covers it) |
| `AETHER_DRAIN_TIMEOUT` (25 s), `AETHER_DRAIN_CLOSE_SPREAD` | No direct cost: the old and new pods overlap for seconds during a rollout |
| `AETHER_LOG_LEVEL` / `AETHER_LOG_FORMAT` | `info` is ≈$7/mo of logs at 1,000; per-message `debug` is ≥ $560/mo at $0.67/GB. Never run debug fleet-wide in prod |
| `AETHER_ZONE` | No cost now. It is the hook for AZ-affinity routing (risk 3) |
| `AETHER_AUTH_MODE` / `AETHER_JWT_JWKS_URL` | JWKS fetches go through NAT and cost nothing once cached |
| Code constants: `defaultTailPollInterval` 3 s (`WithTailPollInterval` sets it in code; no env var); `relayRetryBase`/`relayRetryCap` 0.2–5 s; the log adapter's call timeout and retries | Poll × streams sets the RRU floor (risk 2). Relay retries and store retries add `Current()` reads and WRU during failovers and throttling. A room itself asks a store that answers nothing some 13 times a second at first and about once a second after half a minute (roomruntime/pause.go), whatever its people do, and reads no log again for a write that failed. Only the lease table it may ask at its people's pace, up to 200 times a second, for the TTL/2 (3 s) before the lease runs out |
| Terraform #62: billing mode (hardcoded PAY_PER_REQUEST, not a variable), `dynamodb_pitr_recovery_period_days`, `dynamodb_kms_key_arn` | On-demand vs provisioned is a module change (§4 #1). PITR is priced per GB, whatever the window. A CMK adds a few $/mo (approx) |
| Terraform #63 (f7086a8): `redis_enabled` (false), `redis_deployment` (`node` \| `serverless`), `redis_serverless_client_verified` (false), `redis_node_type` (cache.m7g.large), `redis_engine_version` ("8.0"), `redis_replicas` (1), `redis_auth_token_version` (1) | Off is $0. On, as `node`, is a Valkey pair with cluster mode off: **$192/mo** in Mumbai ($185 in us-east-1). Each extra replica adds ≈ $96. `serverless` is ≈ $5–29/mo, but #63 refuses it until `redis_serverless_client_verified = true`, because it needs a cluster-aware client. The AUTH token sits in Secrets Manager: ≈ $0.40/mo for the secret + $0.05 per 10,000 reads (approx, verify). Bumping `redis_auth_token_version` rotates it at no extra cost. The engine version has no cost effect |

## 7. Replacing the assumptions

Each assumption maps to a measurement that replaces it:

- **Node capacity**: measured on 2027-01-02 (18 classes of 31 per c7g.xlarge, §1,
  [10](10-capacity.md)), on an x86 VM. Still to measure: a Graviton node, a full node on real
  DynamoDB, the per-(gateway, room) stream.
- **r_e and r_d**: per-room counters for sends, not deliveries, with no room label in the metric.
- **The daily curve**: hourly WRU/RRU from table metrics.
- **The cross-AZ share**: VPC Flow Logs, sampled.

Every line in §3 is a formula over the §1 parameters, so a changed input means rerunning the
arithmetic. The doc needs no other edit.
