# 09 — Running cost: the model and the cheaper-by-default choices

> Status: **design only**. Nothing here is created in AWS. Prices are public list prices, fetched
> 2026-12-24. The traffic model is a set of stated parameters; replace them with measured numbers
> when telemetry exists.
>
> Builds on [01](../01-design-backbone.md) (D2–D7, §9), [05](../05-design-gateway.md) and
> [07](../07-design-placement.md) §9. Tables, env vars and Redis channels follow the aether-node
> runtime contract (#74, `go/cmd/aether-node/README.md`), and the Terraform in #62 and #63.
>
> **Measured node capacity (2026-12-25).** The node capacity in §1 is no longer the 8,000-connection
> assumption: it is measured, in [10](10-capacity.md) §4. The run used aether-node at `1c2c979`
> (main with #74) on one 8-vCPU x86 dev VM, with the memory store and loopback networking; the load
> tool ran on the same machine. Compute (§3.3), the recommended cross-AZ line (§3.4) and every total
> follow from it. Each changed figure keeps the old one as "was". Where the runs differ from
> production: **one machine** (load tool and node share it), the **memory store** (and DynamoDB
> Local for the request counts in §3.1) instead of real DynamoDB, **loopback** networking (no TLS,
> NLB or cross-AZ hops), and an **x86 EPYC vCPU** standing in for a Graviton vCPU. The capacity is
> for **today's per-connection streaming**, so it is an **upper bound** on the node count of the
> recommended design: the per-(gateway, room) fan-out (§5 #2) is the lever.
>
> **The rule this doc applies:** running cost is a first-class design input. Take the cheaper option
> unless a little more money buys a lot of reliability, performance or delivery speed. Every choice
> below shows its monthly cost and what the extra money buys.

## 0. Headline

Monthly cost, **ap-south-1 (Mumbai)**, on-demand list prices, no Savings Plans, no free tier except
storage and egress. There are three columns:

- **Main today** is the request paths on `main` (88632af: #53 merged, and #82 stamps `room_id` on
  every stored event, +20–40 B, inside s_d). `Claim` runs on every Broadcast, Commit and join path.
  Each Subscribe stream renews the lease on its idle Tail tick (#53). Each Subscribe stream reads
  the log on its own. `Current()` runs on every message and twice per join. The DynamoDB adapters
  are costed as designed: the log adapter uses one `TransactWriteItems` per Append, and the coord
  adapter's `Current` is a `ConsistentRead` GetItem. Neither adapter is a PR yet.
- **Main + loop** adds the per-room renewal loop, which replaces #53's tick renewal. It renews only
  rooms that have a live stream, every TTL/3, and releases or evicts a room once it goes idle. It is
  #101.
- **Recommended** means the decisions in §4 and the three fixes in §5, on a **dedicated** EKS
  cluster with its own NATs. On a shared cluster and VPC it is **about $285/mo less** at every scale
  (no EKS fee, no system nodes, no NATs).

| Peak concurrent classes | 200 | 1,000 | 5,000 |
|---|---:|---:|---:|
| Class-hours per month | 36,000 | 180,000 | 900,000 |
| **Main today** | **$2,921** (was $2,704) | **$12,370** (was $11,137) | **$58,546** (was $52,601) |
| **Main + renewal loop** | **$2,234** (was $2,018) | **$8,936** (was $7,703) | **$41,374** (was $35,430) |
| **Recommended** (dedicated cluster) | **$1,391** (was $1,161) | **$4,827** (was $3,447) | **$21,060** (was $14,708) |
| Recommended, per class-hour | $0.039 (was $0.032) | $0.027 (was $0.019) | $0.023 (was $0.016) |
| us-east-1, for reference: main today → recommended | $2,857 → $1,507 (was $2,539 → $1,177) | $11,906 → $5,265 (was $10,104 → $3,315) | $55,844 → $22,868 (was $47,154 → $13,772) |

"Was" is the 8,000-connections-per-node assumption. The new figures use the measured ≈ 27 classes of
31 per c7g.xlarge (§1); only compute and the recommended cross-AZ line change. For the recommended
column they are an upper bound (see the status note).

At 1,000 classes the recommended design costs about **$0.027 per class-hour** (was $0.019), or
**0.09¢ per student-hour** (was 0.06¢). With the fixes in, the bill is mostly **internet egress
($2,000), and 94% of that egress is the ephemeral tier** (cursors, presence). **Compute comes second
($1,671, was $438)**, then DynamoDB ($596). With today's code, DynamoDB is 65% of the bill (was 73%),
and almost all of that is lease writes and log reads that buy nothing (§5).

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
| Snapshot cadence and size | K, s_s | every 100 events + on release, so 7 written per class-hour; 4 KB blob | 2–8 KB | the newest 3 snapshots are kept per room; the runtime prunes the rest (§3.1) |
| Reconnects per student per class | R | 2 | 1–5 | joins = N(1+R) = 93: 31 fresh (with snapshot) + 62 resumes (no snapshot) |
| Log retention | — | 30 days | 30 d – forever | §4 #7 |
| Node capacity (c7g.xlarge) | — | **≈ 27 classes of 31 (≈ 850 connections) at ≤60% CPU** (was the 8,000-connection assumption) | 27 is an upper bound on node count for the recommended design | **measured** CPU per message, today's code, x86 VM, memory store: [10](10-capacity.md) §4 and the note below |
| Fleet shape | — | peak fleet 8 h/day, 3-node floor 16 h/day | — | Karpenter consolidation |

Nodes = 3 × max(1, ⌈P / (2 × 27.3)⌉) (was ⌈P·N / (2 × 8,000)⌉). With AZ-loss headroom, any two of
the three AZs must carry the peak. That gives **12 / 57 / 276 nodes** at the three scales (was 3 / 6
/ 30). One room's 31 members land on G(1 − (1 − 1/G)^N) distinct gateways, where G is the node
count: 11.2, 24.1 and 29.4 at the three scales (was 3.0, 6.0 and 19.5).

**Where 27.3 comes from** (measured 2026-12-25, [10](10-capacity.md) §4).
- One aether-node (`1c2c979`, memory store) carried **40 rooms × 25 clients at this doc's rates**
  (r_d = 10, r_e = 5 including a presence beat per client every 30 s). It passed every limit: p50
  commit→ack 19 ms, p99 380 ms, no Nacks, and the log audit found every commit exactly once. It used
  2.83 cores to deliver 5,173 messages/s: **0.548 ms of CPU per delivered message**, all of the
  node's work included. At 200 rooms × 25 it failed: it delivered 7,824 of ≈ 25,800 messages/s
  offered on 4.05 cores, and Nacked half the commits.
- A class of 31 delivers 31 × (10/60 + 5) = **160.2 messages/s**: the Events, plus each Ephemeral to
  all 31 members, since the sender gets its own echo back. That is 160.2 × 0.548 ms = **0.088 cores
  per class**, so a c7g.xlarge at 60% (2.4 cores) holds 2.4 / 0.088 = **27.3 classes ≈ 850
  connections**. That is 9.4× fewer than 8,000.
- This assumes one Graviton3 vCPU does the work of one vCPU of the x86 VM measured. A c7g vCPU is a
  whole core and the VM's is likely a hyperthread, but nothing here measured Graviton.
- **27.3 is CPU-bound, and an upper bound until the Runtime's lock is per room.** The Runtime holds
  one node-wide mutex across the lease `Claim` and the log `Append` (Broadcast holds it across its
  `Claim`). So a node's rate across all its rooms is capped near 1 / (DynamoDB latency × calls under
  the lock), whatever the CPU. The runs had 1–5 ms store latency, and nothing was measured at real
  DynamoDB latency ([10](10-capacity.md) §8).
- **9.4× is an upper bound for today's per-connection streaming.** Today the owner runs one Tail
  and one Connect stream per member, gzips every streamed message, and the gateway relays each one
  to that member (10 §5). The **per-(gateway, room) fan-out** (§5 #2) does the owner and RPC part
  once per gateway instead of once per member; it is the lever. A cheaper one: turning off gzip on
  the owner RPC cut CPU per message by 35–40% in an A/B (on a loaded box, 10 §5).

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
| Snapshot write (txn: META 2 + Put of 4 KB blob + attributes, so 5 KB → 10), plus the runtime's prune of the older 4 (DeleteItem, 5 WRU each) | 12 + 5 WRU | 7 writes + 4 deletes | 7 + 4 | 13 → 13 |
| Tail log read, per **stream** on every wake and every idle tick | 1 RRU (strong) | 31 × (600 + 925) = 47,272 | 1,525 (one reader per node+room) | **1,213 → 39** |
| `Current()` owner lookup (ConsistentRead GetItem): twice per Join (`handleJoin`, then the relay), once per Commit and Broadcast | 1 RRU | 2 × 93 + 600 + 18,000 = 18,786 | ≤ 99 (cache until error, §4 #15) | 482 → 3 |
| Membership heartbeat + view, every 2 s per aether-node, over the fleet shape (3.95 node-months at 1,000) | 1 WRU + 1 RRU | — | — | 4 → 4 (≈ $1.1/node-month) |
| **Total requests** | | 49,993 WRU + 66,058 RRU | 4,304 WRU + 1,624 RRU | **8,088 → 596** (4,654 with the loop) |

**Measured, against DynamoDB Local (2026-12-25, [10](10-capacity.md) §6).** The
DynamoDB-wired aether-node (`fbb60b0`, #152) served one room of 30 at 2 commits/s and 11
ephemerals/s, with a request-counting proxy in front of DynamoDB Local. Over 70 s steady:

| Operation | Per second | Per commit or message | This table's line |
|---|---:|---|---|
| Query (strongly consistent, the Tail read) | 59.1 | **29.6 per commit: one per Subscribe stream per wake** | Tail log read, per stream |
| GetItem (`Current()`) | 13.0 | 1 per Commit and per Broadcast | `Current()` per message |
| UpdateItem (`Claim`, + 1/s membership heartbeat) | 14.0 | 1 per Commit and per Broadcast | `Claim` on every Broadcast and Commit |
| TransactWriteItems (Append) | 1.97 | 1 per commit | Append |

So the read cost of today's code **scales per connection, not per room**: 212,760 strong reads per
class-hour at that test's 2 commits/s, and 47,272 RRU per class-hour at this doc's 10 commits per
class-minute (the table's figure, 31 × (600 + 925)), **$1,213/mo at 1,000 classes**. DynamoDB Local
does not bill, so the units are this table's own arithmetic. The node spent 0.38 cores on that one
room. In the same minutes and at the same rates, the memory-store node used 0.31 cores: DynamoDB
adds 25–60% CPU per message ([10](10-capacity.md) §6).

Idle ticks per stream-hour = 600 × q/(1−q), with q = e^(−(r_d/60)·T_poll) = e^(−0.5), which gives
925. Under Poisson commits the ticker fires about 1.54 times per silent gap, because every wake
resets it.

**The 99 lookups, recommended.** A positive entry lives until an RPC error invalidates it, so a
gateway looks a room up once and then reuses it. The relay's lookup right after `handleJoin` hits the
entry `handleJoin` just filled. The bound counts every one of the 93 joins as a miss, plus the first
lookup on each of the 6.0 gateways serving the room: 93 + 6 = 99. Most joins in fact land on a
gateway that already holds the entry, so the real figure is lower.

**Storage, PITR, TTL.** Each class-hour adds 600 log items × 450 B to the log table, plus the newest
3 snapshots × 4 KB kept in the snapshot table. That is **51 GB/month at 1,000 classes** (10 / 254 GB
at 200 / 5,000). At 30-day retention you pay $0.285 storage (above 25 GB) + $0.228 PITR per GB-month
≈ **$19/mo**. TTL deletes are free. PITR is priced by table size, so #62's
`dynamodb_pitr_recovery_period_days` should not change the price (approx, verify).

Two tables keep rows forever in #62:
- **Snapshots** have no TTL (`ttl = null`): below the log floor the newest snapshot is the only
  record of the state. Pruning is the runtime's job (the prune line above). The 3 it keeps per room
  outlive the 30-day log, about 2.2 GB a month at 1,000 classes, so they add **≈ $1.1/mo for each
  month kept**. The retention decision (§4 #7) covers them too.
- **Leases** are kept forever by design (the fencing token must never reset): ~100 B per room ever
  leased, which is noise.

**On-demand vs provisioned.** At 100% utilization, provisioned costs 29% of on-demand: a WCU-hour at
$0.00074 is 3,600 writes, so $0.21 per million against $0.71. Autoscaling at a 70% target, with
perfect tracking, comes to 0.41×. Realistically it is about **0.6×**: autoscaling reacts in minutes,
scale-downs are rationed per day, and the :00 join storm needs headroom. That saves **$238/mo at
1,000** (recommended) or $1,189 at 5,000. See §4 #1.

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
26,000 messages/s. Each one goes to about 20 gateways, so the primary sends roughly 116 MB/s. That is
near an m7g.large's baseline network bandwidth. Load-test it before 5,000 classes ride one primary.
The next step after one primary is a second shard, which needs cluster mode and a cluster-aware
client.

### 3.3 Compute (aether-node = gateway + owner, one binary)

| Option ($/mo, Mumbai) | 200 | 1,000 | 5,000 | Notes |
|---|---:|---:|---:|---|
| EKS + EC2 Graviton c7g.xlarge (Karpenter) + 2 × c7g.large system nodes + EKS fee | 583 (was 366) | 1,671 (was 438) | 6,963 (was 1,018) | dedicated cluster |
| Same, on an **existing shared EKS cluster** (no fee, no system nodes) | 435 (was 218) | 1,522 (was 290) | 6,815 (was 870) | the incremental cost |
| EKS + EC2 x86 c7i.xlarge | 989 (was 598) | 2,944 (was 728) | 12,457 (was 1,771) | Graviton saves 43% on this line (45% per instance-hour) |
| EKS + Fargate 4 vCPU / 8 GB (x86 only: EKS Fargate has no Arm) | 969 (was 521) | 3,210 (was 671) | 14,115 (was 1,866) | slow pod start (approx 30–60 s), no DaemonSets |
| ECS + Fargate Graviton (no EKS fee, no system nodes) | 502 (was 251) | 1,757 (was 335) | 7,864 (was 1,004) | leaves the k8s/Devtron platform (D6) |
| EKS + EC2 Graviton with **Spot** for the burst above the 3-node floor | 456 (was 366) | 907 (was 396) | 3,103 (was 637) | each reclaim is an owner failover at peak |

Every row takes a node (or a 4 vCPU task) to carry the measured ≈ 27 classes (§1); "was" is 8,000
connections per node. Node-hours/month = (nodes × 8 + 3 × 16) × 30, which gives 4,320 / 15,120 /
67,680, or 5.92 / 20.71 / 92.71 node-months (was 2,160 / 2,880 / 8,640, or 2.96 / 3.95 / 11.84). At
1,000 classes, for example: 15,120 h × $0.0982 = $1,485 of instances, + 20.71 × $1.82 = $38 of EBS,
+ the system nodes (2 × $0.0491 × 730 + 2 × $1.82 = $75) and the EKS fee ($73) = $1,671. Every node, aether-node or system, has a **20 GB gp3** root volume ($1.82 per
node-month). The 2 system nodes in the dedicated rows run 24×7.

### 3.4 Network

| Line | Formula | $/mo, Mumbai (200 / 1,000 / 5,000) |
|---|---|---:|
| Internet egress (ServerMessages) | Per class-hour: durable 31 × 600 × 350 B = 6.5 MB, **ephemeral 5 × 3,600 × 30 × 200 B = 108 MB**, pings + joins 0.5 MB. That is **115 MB** in all; at 1,000 classes, 20.7 TB/mo at tiered prices | 442 / **2,000** / 8,850 |
| Load balancer: NLB with TLS listener, cross-zone off | $17 h + bytes, which are the dominant NLCU dimension (≈119 GB/h at peak vs 10 NLCU for 31,000 active TLS connections) + 3 public IPv4 | 54 / 157 / 672 |
| Cross-AZ, gateway ↔ owner RPC | (owner→gateway deliveries + gateway→owner requests) × 2/3 (random AZ pairing) × $0.02 (billed on both sides). As coded, deliveries go **per connection**: 103 MB per class-hour. Requests are body + 30 B framing + ~100 B of unary-RPC headers and response, 5.3 MB per class-hour | today 52 / 261 / 1,304 → rec 19 / 210 / 1,275 (was 7 / 62 / 869) |
| NAT, one per AZ | 3 × ($0.056 + $0.005 EIP) × 730 + about 60 GB of image pulls | 137 flat |
| DynamoDB traffic **without** the gateway VPC endpoint | about 1 KB per request through NAT at $0.056/GB. Requests per class-hour: 114,158 today, 4,035 recommended | today 236 / **1,178** / 5,892 → rec 8 / 42 / 209 |
| CloudWatch | info logs ≈ 60 KB/class-hour + 100 custom metrics, no per-room labels | 31 / 37 / 66 |

The recommended cross-AZ line assumes one Subscribe per (gateway, room). That replaces N streams
with the number of distinct gateways serving the room's members: 24.1 of 57 at 1,000 and 29.4 of 276
at 5,000 (was 6.0 of 6 and 19.5 of 30). The recommended line scales as (3.32 MB × gateways + 5.3 MB)
per class-hour, so more, smaller nodes raise it. Only AZ-affinity routing (§5 #3) removes most of
it.

### 3.5 Line items at each scale (Mumbai; main today / + loop / recommended)

| Line | 200 | 1,000 | 5,000 |
|---|---:|---:|---:|
| DynamoDB requests | 1,620 / 933 / 122 | 8,088 / 4,654 / 596 | 40,431 / 23,259 / 2,974 |
| DynamoDB storage + PITR (30 days) | 2 | 19 | 123 |
| Compute (EKS + EC2 Graviton, dedicated) + EKS fee | 583 (was 366) | 1,671 (was 438) | 6,963 (was 1,018) |
| NLB | 54 | 157 | 672 |
| NAT + EIPs | 137 | 137 | 137 |
| CloudWatch | 31 | 37 | 66 |
| Internet egress | 442 | 2,000 | 8,850 |
| Cross-AZ | 52 / 52 / 19 (was 7) | 261 / 261 / 210 (was 62) | 1,304 / 1,304 / 1,275 (was 869) |
| Redis | 0 | 0 | 0 |
| **Total** | **2,921 / 2,234 / 1,391** | **12,370 / 8,936 / 4,827** | **58,546 / 41,374 / 21,060** |
| Total, was (8,000 per node) | 2,704 / 2,018 / 1,161 | 11,137 / 7,703 / 3,447 | 52,601 / 35,430 / 14,708 |

These totals are for a dedicated cluster and VPC. On shared infra, take off $148 of compute (the EKS
fee, the system nodes and their volumes) and the $137 of NAT: **$285 less** at every scale, so
$1,105 / $4,542 / $20,775 recommended (was $876 / $3,162 / $14,423).

**Sensitivity at 1,000 classes (recommended).** Each extra **1 ephemeral/s per class costs about
$366/mo** of egress, plus **≈ $220/mo of compute** at the measured CPU per message (31 more
messages/s per class: 27.3 → 22.9 classes per node, 57 → 66 nodes): r_e = 2 gives $2,316, 10 gives $5,278, 20 gives $8,827. The durable rate matters less:
r_d = 5 or 20 moves DynamoDB to $432 or $925.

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
| 1 | DynamoDB capacity | Provisioned + autoscaling (≈0.6×) | On-demand | +$238 | It absorbs 2× the previous peak instantly, so no throttle-induced FROZEN at the :00 join storm or the Q11 reconnect storm. No tuning | **On-demand** (#62 hardcodes PAY_PER_REQUEST). A throttle is a visible freeze for a class, the exact failure this product exists to remove, and $238 is 7% of the bill. Revisit when the DynamoDB line passes ~$2k/mo on a measured daily curve: then provision the log table with scheduled scaling at :55 |
| 2 | Redis | None (direct push + 3 s log poll) | Serverless Valkey $9 · #63's m7g.large Valkey pair, cluster mode off, $192 | +$9…+$192 | Sub-second wake for a reader on a non-owner node (placement loser, mid-re-home), instead of ≤3 s | **No Redis at launch** (`AETHER_REDIS_ADDR=""`, #63 off by default). All Subscribe streams end at the owner, whose in-process bus already wakes them. Add Redis when gateway-side subscriptions replace per-connection owner streams (05 §12). Then use **#63's m7g.large Valkey pair with cluster mode off, not t4g**. t4g.small would save $144/mo, but Redis only turns on at the scale where pub/sub load is sustained through class hours, and that is exactly when T-class CPU credits run out and wakes slow down. Serverless Valkey ($9–29) stays a future option: it needs a cluster-aware client |
| 3 | Lease TTL / renew interval | 15 s / 5 s ($92) or 10 s / 3.3 s ($138) | 6 s / 2 s ($230) | +$92 (vs 10 s) | The hard-crash and AZ-loss freeze is 6 s instead of 10–15 s for every room on the dead node | **6 s / 2 s** (`AETHER_LEASE_TTL` default). $92/mo is cheap for 4 s less freeze on the core failure. These figures assume the loop renews only rooms with a live stream, every TTL/3; renewing every room the node ever held has no bound. `defaultLeaseTTL` in `runtime.go` follows the node default (6 s) as of #101 |
| 4 | Tail reads: polling vs push wake | One shared log reader per (node, room), woken by push, 3 s poll floor | Every Subscribe stream reads the log per wake and per tick (main) | +$1,174 | Nothing: same events, same order | **Shared reader per (node, room).** Invariant 5 is kept: events still come from the log, just once per room instead of once per subscriber |
| 5 | Lease writes on hot paths | Per-room renewal loop only, for rooms with a live stream (idle rooms released or evicted); Claim skips the store while the held lease is fresh, i.e. has more than the claim skew left (07 P2, `WithClaimSkew`) | Claim per Broadcast and Commit, once per join path, plus #53's per-stream tick renewal | +$5,839 (today), +$2,405 (with the loop) | Nothing: the loop already keeps the lease fresh | **Loop only + coalesced Claim.** This is the largest line in today's code |
| 6 | Snapshot cadence | Every 500 events ($3) | Every 50 ($26) | +$10 (100 vs 500) | Re-home replays ≤100 events (one Query page, ~12 RRU), so rebuild stays sub-second | **Every 100 events + on graceful release.** The cost is noise, so pick by rebuild latency |
| 7 | Log retention / compaction | Expire event items 30 days after write; keep META + the newest 3 snapshots ($19) | Keep forever ($306/mo after 1 year, $931 after 3, still growing) | +$287 (month 12) | Event-level replay of old classes | **30 days.** #62 enables an inert TTL on `expires_at`; the log adapter stamps it only when `AETHER_LOG_RETENTION` is set (unset keeps everything). #62's snapshots table has no TTL, so the 3 kept snapshots per room add ≈ $1.1/mo for each month kept. DPDP data minimization for minors points the same way. **Needs a product decision** on the audit period, for events and snapshots both |
| 8 | Multi-AZ | Single AZ | 3 AZs + AZ-loss headroom | +$248 (at 8,000 per node; not recomputed, larger at the measured capacity) | Surviving an AZ loss (Q9, 1–2/year): ~1/3 of rooms freeze briefly instead of a total outage | **3 AZs** (D6). A little money for a lot of reliability |
| 9 | Load balancer | NLB, TLS listener (ACM), cross-zone off | ALB | +$43 (ALB) | L7 routing, WAF | **NLB.** There is one WebSocket path, LCUs are 25% cheaper, and there are no inter-AZ LB charges with cross-zone off |
| 10 | Compute platform | Shared EKS + EC2 Graviton ($1,522 incremental; was $290) | Dedicated EKS $1,671 · ECS-Fargate-Graviton $1,757 · EKS-Fargate x86 $3,210 · EC2 x86 $2,944 (was $438 · $335 · $671 · $728) | — | Fargate: no nodes to run. ECS: no EKS fee | **EKS + Karpenter + Graviton, on-demand.** It keeps the k8s/Devtron platform (D6) and seconds-fast pod start on warm nodes for re-homing. On a shared cluster it is the cheapest option. At the measured node count ECS-Fargate is no longer cheaper than a dedicated cluster ($86 more; it was $103 cheaper at 8,000 per node) |
| 11 | Spot for burst nodes | Spot above the 3-node floor (−$764; −$3,860 at 5,000; was −$42 and −$381) | On-demand | +$764 | No reclaim-driven owner failovers during class hours | **On-demand now.** At the measured node count the saving is $764 at 1,000, so revisit soon, after a chaos test of graceful drain on the 2-minute Spot notice. Buy a Compute Savings Plan for the floor once usage is stable |
| 12 | Region | Single region (Mumbai) | + warm standby in Hyderabad (ap-south-2) | ≈+$1,000 (approx: 2nd floor fleet, LB, NAT, replicated log writes) | Surviving a regional outage | **Single region** (D6: accepted tail risk; the seam is kept, D7) |
| 13 | NAT layout | 1 shared NAT ($45) | 3, one per AZ ($134) | +$89 | Karpenter can still pull images in the surviving AZs when an AZ dies, which is exactly when re-homed rooms need new nodes | **3** ($0 incremental on a shared VPC). **The DynamoDB gateway VPC endpoint is mandatory:** it is free and keeps $42 (rec) to $1,178 (today) per month off NAT |
| 14 | Ephemeral budget | ≤5 sends/s/class on average, coalesced | Uncapped (raw 20 Hz cursor) | +$366 per extra 1/s/class | Smoother cursor trails | **Cap and coalesce:** cursor ≤10 Hz and only while it moves, the owner drops superseded positions within ~100 ms, several ephemerals per WS frame. Webinars get the reduced feed in §3.6 |
| 15 | Owner lookup (`Current()`, 1 RRU) | Positive entry until an RPC error invalidates it, negative entry 1 s ($3) | A 1 s positive cache ($257: only 46% hits at 1,000, 21% and $1,895 at 5,000) · lookup per message ($482) | +$254 (1 s), +$479 (none) | A fresher directory, which correctness does not need | **Cache until error.** Owners gate themselves (`ErrNotOwner`) and the log's conditional Append is the hard guard, so a stale entry costs one failed RPC and a re-resolve (`Invalidate`), never a wrong write. This departs from 07 §9's "well below the lease TTL": at 1 s the cache misses most sends, because a room's sends spread over 6–20 gateways |

## 5. Top cost risks and where they live

| # | Risk | $/mo @1,000 (today → fixed) | Controlled by | Fix |
|---|---|---:|---|---|
| 1 | **Lease writes on the hot paths.** `acquire` → `coord.Claim` is a conditional `UpdateItem` that costs 1 WRU even when the condition fails. **Broadcast calls it once per ephemeral message.** Commit calls it once per commit. GetSnapshot calls it once per fresh join (resumes skip it), and Subscribe and SubscribeEphemeral once per subscription. On top, #53 renews once **per Subscribe stream** on each idle 3 s tick | **6,069 → 230** (2,635 with the loop; 30,345 at 5,000) | [`roomruntime/ephemeral.go`](../go/internal/roomruntime/ephemeral.go) `Broadcast` (per message) and `TailEphemeral` (per subscription); [`roomruntime/runtime.go`](../go/internal/roomruntime/runtime.go) `acquire` (`Commit`, `Join`); [`roomruntime/tail.go`](../go/internal/roomruntime/tail.go) start and the #53 tick branch; the per-room renewal loop (#101); `AETHER_LEASE_TTL` | Renew only in the per-room loop at TTL/3, and only rooms with a live stream; release or evict a room once it goes idle. A loop over every room in `r.owned` would renew every room the node ever held, and that cost has no bound. `acquire` returns from memory while the held lease has more than the claim skew left (07 P2 coalescing, `WithClaimSkew`): at most one conditional write per room per (TTL − skew), and none while the loop keeps the lease fresh. Only a takeover or a near-expiry lease reaches DynamoDB |
| 2 | **Per-subscriber Tail log reads.** Each client connection holds its own Subscribe stream, so the owner runs one `Tail` per member. Each one issues a strongly consistent Query on every commit wake and every 3 s of silence | **1,213 → 39** (a webinar is 10× a class) | [`roomruntime/tail.go`](../go/internal/roomruntime/tail.go) `r.log.Read` in the loop; `defaultTailPollInterval` (3 s) in [`runtime.go`](../go/internal/roomruntime/runtime.go), settable in code with `WithTailPollInterval` but not exposed as an env var; one relay per connection per room in [`gateway/server.go`](../go/internal/gateway/server.go) `relay`/`streamRoom`; the log adapter's strongly consistent Query in [`logstore/dynamolog/dynamolog.go`](../go/internal/logstore/dynamolog/dynamolog.go) `Read` (#108) | One shared reader per (node, room): it reads the log once per wake or tick and hands events to every local stream. Then one Subscribe per (gateway, room) (05 §3), which also cuts risk 3's cross-AZ bytes |
| 3 | **Fan-out bytes from the ephemeral tier.** 94% of egress is ephemerals; this line includes cross-AZ copies (one per connection) and NLCU bytes | **2,390** (egress 2,000 + cross-AZ 261 + NLCU 129) → **2,191**; capping r_e at 2/s gives ≈1,060 | [`gateway/server.go`](../go/internal/gateway/server.go) `ephemeralRelay` (per connection); [`roomruntime/ephemeral.go`](../go/internal/roomruntime/ephemeral.go); the SDK `room.broadcast` rate in [`packages/client`](../packages/client/src); `Ephemeral` framing in [`aether.proto`](../proto/aether/v1/aether.proto) | §4 #14 cap/coalesce/batch; per-(gateway, room) relay; the webinar reduced feed; later, AZ-affinity routing that sends a room's members to gateways in the owner's AZ. That is the only fix for the remaining $869 cross-AZ at 5,000 |

Also watch these:
- **`Current()` on every message** costs $482 → $3, in
  [`gateway/locator.go`](../go/internal/gateway/locator.go) `Owner` (§4 #15).
- **Debug logging of every message** costs **≥ $560/mo** at 1,000 (`AETHER_LOG_LEVEL`).
- **DynamoDB traffic routed through NAT** costs $1,178/mo today without the gateway endpoint.
- **gzip on every owner→gateway stream message.** A 30 s CPU profile of the DynamoDB-backed node
  (10 §6) puts 19% of its CPU under Connect's per-message gzip (flate `reset` alone is 11%), and 17%
  in the AWS SDK. With compression off on the owner handler (`connect.WithCompressMinBytes`), the
  memory-store node's CPU per message fell 35–40% in an A/B on a loaded box (less garbage too). On loopback or in-VPC the compression buys almost nothing, so at the measured node count
  this is worth ≈ $500/mo at 1,000 classes (57 → ≈ 36 nodes, if a quiet rerun confirms the 35%).

## 6. Cost knobs

| Knob (#74 / aether-node / infra) | Cost effect |
|---|---|
| `AETHER_STORE` | `memory` is $0 but single-node with no durability (dev only). `dynamodb` buys every DynamoDB line above |
| `AWS_REGION` | Mumbai vs us-east-1: DynamoDB +14%, egress +21%, Graviton EC2 −32%, Serverless Valkey −36%. The recommended total in Mumbai is −1% / +4% / +7% against us-east-1 at 200 / 1,000 / 5,000. Stay in Mumbai (latency, DPDP) |
| `AETHER_DYNAMODB_*_TABLE` | None (names) |
| `AETHER_REDIS_ADDR` | `""` is $0 (recommended). Setting it adds §3.2's bill, plus one publish per durable wake and per ephemeral |
| `AETHER_LEASE_TTL` (6 s) | Renewal WRU = rooms with a live stream × 3 / TTL per second: $230/mo at 1,000 for 6 s, $138 for 10 s, $345 for 4 s. It is also the hard-crash failover floor. Per-stream or per-message claims (risk 1) multiply it until fixed |
| `AETHER_LOG_RETENTION` (named in #62 for the log adapter; no code reads it yet) | Unset keeps everything: +$26/mo for every month kept at 1,000. 30 days holds the line at $19 |
| `AETHER_HEARTBEAT_INTERVAL` (2 s), `AETHER_VIEW_REFRESH` (2 s), `AETHER_MEMBERSHIP_TTL` | 1 WRU + 1 RRU per node per interval ≈ **$1.1/node-month**. Never trade drain or placement safety for it |
| `AETHER_MAX_ROOMS` (0 = unlimited) | A per-node room cap. Set too low, it adds nodes ($72/mo per c7g.xlarge running 24×7) |
| `AETHER_RPC_MAX_STREAMS` (10,000) | The HTTP/2 concurrent-stream cap **per gateway→owner connection**, not per node. Each member holds 2 streams per room (events + ephemerals), so one connection carries 2 × that gateway's members of rooms on that owner. There is no direct cost; set too low, streams queue. A per-(gateway, room) relay shrinks the count |
| `AETHER_DRAIN_TIMEOUT` (25 s), `AETHER_DRAIN_CLOSE_SPREAD` | No direct cost: the old and new pods overlap for seconds during a rollout |
| `AETHER_LOG_LEVEL` / `AETHER_LOG_FORMAT` | `info` is ≈$7/mo of logs at 1,000; per-message `debug` is ≥ $560/mo at $0.67/GB. Never run debug fleet-wide in prod |
| `AETHER_ZONE` | No cost now. It is the hook for AZ-affinity routing (risk 3) |
| `AETHER_AUTH_MODE` / `AETHER_JWT_JWKS_URL` | JWKS fetches go through NAT and cost nothing once cached |
| Code constants: `defaultTailPollInterval` 3 s (`WithTailPollInterval` sets it in code; no env var); `relayRetryBase`/`relayRetryCap` 0.2–5 s; the log adapter's call timeout and retries | Poll × streams sets the RRU floor (risk 2). Relay retries and store retries add `Current()` reads and WRU during failovers and throttling |
| Terraform #62: billing mode (hardcoded PAY_PER_REQUEST, not a variable), `dynamodb_pitr_recovery_period_days`, `dynamodb_kms_key_arn` | On-demand vs provisioned is a module change (§4 #1). PITR is priced per GB, whatever the window. A CMK adds a few $/mo (approx) |
| Terraform #63 (f7086a8): `redis_enabled` (false), `redis_deployment` (`node` \| `serverless`), `redis_serverless_client_verified` (false), `redis_node_type` (cache.m7g.large), `redis_engine_version` ("8.0"), `redis_replicas` (1), `redis_auth_token_version` (1) | Off is $0. On, as `node`, is a Valkey pair with cluster mode off: **$192/mo** in Mumbai ($185 in us-east-1). Each extra replica adds ≈ $96. `serverless` is ≈ $5–29/mo, but #63 refuses it until `redis_serverless_client_verified = true`, because it needs a cluster-aware client. The AUTH token sits in Secrets Manager: ≈ $0.40/mo for the secret + $0.05 per 10,000 reads (approx, verify). Bumping `redis_auth_token_version` rotates it at no extra cost. The engine version has no cost effect |

## 7. Replacing the assumptions

Each assumption maps to a measurement that replaces it:

- **Node capacity**: **measured** on 2026-12-25 (≈ 27 classes of 31 per c7g.xlarge, §1, [10](10-capacity.md)), but on an x86 VM, with the memory store, on loopback, and for today's per-connection streaming. Still to measure: a Graviton node, real DynamoDB in-region, the per-(gateway, room) relay, and gzip off.
- **r_e and r_d**: per-room counters for sends, not deliveries, with no room label in the metric.
- **The daily curve**: hourly WRU/RRU from table metrics.
- **The cross-AZ share**: VPC Flow Logs, sampled.

Every line in §3 is a formula over the §1 parameters, so a changed input means rerunning the
arithmetic. The doc needs no other edit.
