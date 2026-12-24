# 09 — Running cost: the model and the cheaper-by-default choices

> Status: **design only**. Nothing here is created in AWS. Prices are public list prices, fetched
> 2026-12-24. The traffic model is a set of stated parameters; replace them with measured numbers
> when telemetry exists.
>
> Builds on [01](../01-design-backbone.md) (D2–D7, §9), [05](../05-design-gateway.md) and
> [07](../07-design-placement.md) §9. Tables, env vars and Redis channels follow the aether-node
> runtime contract (#74, `go/cmd/aether-node/README.md`), and the Terraform in #62 and #63.
>
> **The rule this doc applies:** running cost is a first-class design input. Take the cheaper option
> unless a little more money buys a lot of reliability, performance or delivery speed. Every choice
> below shows its monthly cost and what the extra money buys.

## 0. Headline

Monthly cost, **ap-south-1 (Mumbai)**, on-demand list prices, no Savings Plans, no free tier except
storage and egress. There are three columns:

- **Main today** is the request paths on `main` (f6af3ab, #53 merged). `Claim` runs on every
  Broadcast, Commit and join path. Each Subscribe stream renews the lease on its idle Tail tick
  (#53). Each Subscribe stream reads the log on its own. `Current()` runs on every message. The
  DynamoDB adapters are costed as designed: the log adapter uses one `TransactWriteItems` per
  Append, and the coord adapter's `Current` is a `ConsistentRead` GetItem. Neither adapter is a PR
  yet.
- **Main + loop** adds the per-room renewal loop, which replaces #53's tick renewal. It is not yet a
  PR.
- **Recommended** means the decisions in §4 and the three fixes in §5.

| Peak concurrent classes | 200 | 1,000 | 5,000 |
|---|---:|---:|---:|
| Class-hours per month | 36,000 | 180,000 | 900,000 |
| **Main today** | **$2,707** | **$11,143** | **$52,618** |
| **Main + renewal loop** | **$2,020** | **$7,708** | **$35,447** |
| **Recommended** | **$1,163** | **$3,447** | **$14,698** |
| Recommended, per class-hour | $0.032 | $0.019 | $0.016 |
| us-east-1, for reference: main today → recommended | $2,542 → $1,178 | $10,108 → $3,315 | $47,169 → $13,762 |

At 1,000 classes the recommended design costs about **$0.02 per class-hour**, or **0.06¢ per
student-hour**. With the fixes in, the bill is mostly **internet egress, and 94% of that egress is
the ephemeral tier** (cursors, presence). DynamoDB comes second. With today's code, DynamoDB is 73%
of the bill, and almost all of that is lease writes and log reads that buy nothing (§5).

## 1. Workload assumptions (parameters)

| Parameter | Symbol | Base value | Range | Notes |
|---|---|---|---|---|
| Peak concurrent classes | P | 200 / 1,000 / 5,000 | — | the three scales costed |
| Participants per class | N | 31 (30 students + 1 tutor) | webinar: 301 | §3.6 |
| Class length | L | 60 min | — | one room = one class session (01 §11 Q2) |
| Peak-equivalent hours per day | h | 6 | 4–8 | classes/day = 6P |
| Days per month | — | 30 | — | so class-hours/month C = P × h × 30 = 180P |
| Durable events per class-minute | r_d | 10 (600/class-hour) | 5–20 | slide, hand, mute, presenter, override |
| Durable event size | s_d | 300 B (stored item ≈ 450 B) | 200–500 B | under the 1 KB write unit, so 1 WRU per item |
| Ephemeral sends per class-second | r_e | 5 | 2–20 | each one goes to N−1 members; never stored |
| Ephemeral size | s_e | 150 B | — | plus about 50 B of WS/TLS/envelope framing to the client, 30 B on the RPC hop |
| Snapshot cadence and size | K, s_s | every 100 events + on release, so 7 written per class-hour; 4 KB blob | 2–8 KB | the newest 3 are kept per room (§4 #6) |
| Reconnects per student per class | R | 2 | 1–5 | shallow resume (no snapshot); joins = N(1+R) = 93 |
| Log retention | — | 30 days | 30 d – forever | §4 #7 |
| Node capacity (c7g.xlarge) | — | 8,000 connections at ≤60% CPU | — | **assumption**: replace with a load-test number |
| Fleet shape | — | peak fleet 8 h/day, 3-node floor 16 h/day | — | Karpenter consolidation |

Nodes = 3 × max(1, ⌈P·N / (2 × 8,000)⌉). With N−1 AZ headroom, two AZs must carry the peak. That
gives **3 / 6 / 30 nodes** at the three scales. One room's 31 members land on G(1 − (1 − 1/G)^N)
distinct gateways: 3.0, 6.0 and 19.5 at the three scales.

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
| ElastiCache Redis OSS m7g.large (per node-h) | $0.164 | $0.158 | AmazonElastiCache 2026-12-10 |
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
| `Claim` on every Commit, plus once per GetSnapshot, Subscribe and SubscribeEphemeral subscription | 1 WRU | 600 + 3 × 93 | 0 | 112 → 0 |
| Tail-tick renew, one per **stream** per idle 3 s tick (#53) | 1 WRU | 31 × 925 = 28,672 | 0 | **3,664 → 0** |
| Per-room renewal loop, every TTL/3 = 2 s (replaces the tick) | 1 WRU | 0 (1,800 with the loop) | 1,800 | 0 → 230 |
| Snapshot (txn: META 2 + Put of 4 KB blob + attributes, so 5 KB → 10) | 12 WRU | 7 | 7 | 11 → 11 |
| Tail log read, per **stream** on every wake and every idle tick | 1 RRU (strong) | 31 × (600 + 925) = 47,272 | 1,525 (one reader per node+room) | **1,213 → 39** |
| `Current()` owner lookup (ConsistentRead GetItem) per Join/Commit/Broadcast | 1 RRU | 18,693 | 99 (cache until error, §4 #15) | 479 → 3 |
| Membership heartbeat + view, every 2 s per node, 24×7 | 1 WRU + 1 RRU | — | — | 7 → 7 (≈ $1.1/node-month) |
| **Total requests** | | 50,035 WRU + 65,965 RRU | 4,284 WRU + 1,624 RRU | **8,093 → 596** (4,659 with the loop) |

Idle ticks per stream-hour = 600 × q/(1−q), with q = e^(−(r_d/60)·T_poll) = e^(−0.5), which gives
925. Under Poisson commits the ticker fires about 1.54 times per silent gap, because every wake
resets it.

**Storage, PITR, TTL.** Each class-hour adds 600 log items × 450 B to the log table, plus the 3 newest
snapshots × 4 KB kept in the snapshot table. That is **51 GB/month at 1,000 classes** (10 / 254 GB at
200 / 5,000). At 30-day retention you pay $0.285 storage (above 25 GB) + $0.228 PITR per GB-month ≈
**$19/mo**. TTL deletes are free. PITR is priced by table size, so #62's
`dynamodb_pitr_recovery_period_days` should not change the price (approx, verify). Leases are kept
forever by design in #62 (the fencing token must never reset): ~100 B per room ever leased, which is
noise.

**On-demand vs provisioned.** At 100% utilization, provisioned costs 29% of on-demand: a WCU-hour at
$0.00074 is 3,600 writes, so $0.21 per million against $0.71. Autoscaling at a 70% target, with
perfect tracking, comes to 0.41×. Realistically it is about **0.6×**: autoscaling reacts in minutes,
scale-downs are rationed per day, and the :00 join storm needs headroom. That saves **$238/mo at
1,000** (recommended) or $1,185 at 5,000. See §4 #1.

### 3.2 Redis options (fan-out accelerator; never truth, design D4)

| Option | Mumbai $/mo (200 / 1,000 / 5,000) | us-east-1 | Fit |
|---|---:|---:|---|
| **None** (`AETHER_REDIS_ADDR=""`, #63's `redis_enabled = false` default): the owner pushes in-process to its own Subscribe streams, and the 3 s log poll covers cross-node readers | 0 | 0 | Every Subscribe stream ends at the owner today (05 §3), so there is nothing for Redis to wake |
| ElastiCache Serverless Valkey (100 MB minimum $3.94, plus 1 ECPU per publish) | 5 / 9 / 29 | 14 @1,000 | Cheapest managed option. Its endpoint is cluster-mode, so it needs a cluster-aware client |
| cache.t4g.small Valkey, primary + replica | 48 | 37 | **Dev/staging only** (agreeing with #63): its CPU credits drain under sustained class-hour pub/sub |
| cache.m7g.large **Valkey**, 1 shard × (primary + replica) | 192 | 185 | #63's shape with the cheaper engine |
| **#63 default when `redis_enabled`:** cache.m7g.large Redis OSS, 1 shard × (primary + replica), cluster mode on | **239** | 231 | Right-sized for pub/sub (CPU, not RAM) |
| Self-hosted StatefulSet + Sentinel on the node pool | ≈10 of node capacity | ≈10 | Cheapest, but you own failover, TLS and upgrades |

There is a mismatch to settle before Redis is turned on. #63 runs cluster mode, but the redisfanout
client in #73 speaks to one non-cluster endpoint. Either the client learns cluster mode, which
Serverless also needs, or #63 turns cluster mode off.

### 3.3 Compute (aether-node = gateway + owner, one binary)

| Option ($/mo, Mumbai) | 200 | 1,000 | 5,000 | Notes |
|---|---:|---:|---:|---|
| EKS + EC2 Graviton c7g.xlarge (Karpenter) + 2 × c7g.large system nodes + EKS fee | 366 | 438 | 1,018 | dedicated cluster |
| Same, on an **existing shared EKS cluster** (no fee, no system nodes) | 221 | 294 | 874 | the incremental cost |
| EKS + EC2 x86 c7i.xlarge | 598 | 728 | 1,771 | Graviton saves 45% |
| EKS + Fargate 4 vCPU / 8 GB (x86 only: EKS Fargate has no Arm) | 521 | 671 | 1,866 | slow pod start (approx 30–60 s), no DaemonSets |
| ECS + Fargate Graviton (no EKS fee, no system nodes) | 251 | 335 | 1,004 | leaves the k8s/Devtron platform (D6) |
| EKS + EC2 Graviton with **Spot** for the burst above the 3-node floor | 366 | 396 | 637 | each reclaim is an owner failover at peak |

Node-hours/month = (nodes × 8 + 3 × 16) × 30, which gives 2,160 / 2,880 / 8,640.

### 3.4 Network

| Line | Formula | $/mo, Mumbai (200 / 1,000 / 5,000) |
|---|---|---:|
| Internet egress (ServerMessages) | Per class-hour: durable 31 × 600 × 350 B = 6.5 MB, **ephemeral 5 × 3,600 × 30 × 200 B = 108 MB**, pings + joins 0.5 MB. That is **115 MB** in all; at 1,000 classes, 20.7 TB/mo at tiered prices | 442 / **2,000** / 8,850 |
| Load balancer: NLB with TLS listener, cross-zone off | $17 h + bytes, which are the dominant NLCU dimension (≈119 GB/h at peak vs 10 NLCU for 31,000 active TLS connections) + 3 public IPv4 | 54 / 157 / 672 |
| Cross-AZ, gateway ↔ owner RPC | (owner→gateway deliveries + gateway→owner requests) × 2/3 (random AZ pairing) × $0.02 (billed on both sides). As coded, deliveries go **per connection**: 103 MB per class-hour. Requests are body + 30 B framing + ~100 B of unary-RPC headers and response, 5.3 MB per class-hour | today 52 / 261 / 1,304 → rec 7 / 62 / 869 |
| NAT, one per AZ | 3 × ($0.056 + $0.005 EIP) × 730 + about 60 GB of image pulls | 137 flat |
| DynamoDB traffic **without** the gateway VPC endpoint | about 1 KB per request through NAT at $0.056/GB. Requests per class-hour: 114,123 today, 4,031 recommended | today 236 / **1,178** / 5,890 → rec 8 / 42 / 209 |
| CloudWatch | info logs ≈ 60 KB/class-hour + 100 custom metrics, no per-room labels | 31 / 37 / 66 |

The recommended cross-AZ line assumes one Subscribe per (gateway, room). That replaces N streams
with the number of distinct gateways serving the room's members: 6.0 at 1,000, but 19.5 of 30 at
5,000. So at 5,000, only AZ-affinity routing (§5 #3) removes most of it.

### 3.5 Line items at each scale (Mumbai; main today / + loop / recommended)

| Line | 200 | 1,000 | 5,000 |
|---|---:|---:|---:|
| DynamoDB requests | 1,623 / 936 / 123 | 8,093 / 4,659 / 596 | 40,448 / 23,277 / 2,963 |
| DynamoDB storage + PITR (30 days) | 2 | 19 | 123 |
| Compute (EKS + EC2 Graviton, dedicated) + EKS fee | 366 | 438 | 1,018 |
| NLB | 54 | 157 | 672 |
| NAT + EIPs | 137 | 137 | 137 |
| CloudWatch | 31 | 37 | 66 |
| Internet egress | 442 | 2,000 | 8,850 |
| Cross-AZ | 52 / 52 / 7 | 261 / 261 / 62 | 1,304 / 1,304 / 869 |
| Redis | 0 | 0 | 0 |
| **Total** | **2,707 / 2,020 / 1,163** | **11,143 / 7,708 / 3,447** | **52,618 / 35,447 / 14,698** |

**Sensitivity at 1,000 classes (recommended).** Each extra **1 ephemeral/s per class costs about
$366/mo**: r_e = 2 gives $2,316, 10 gives $5,278, 20 gives $8,827. The durable rate matters less:
r_d = 5 or 20 moves DynamoDB to $434 or $921.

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
| 2 | Redis | None (direct push + 3 s log poll) | Serverless Valkey $9 · m7g.large Valkey pair $192 · #63 default (Redis OSS pair) $239 | +$9…+$239 | Sub-second wake for a reader on a non-owner node (placement loser, mid-re-home), instead of ≤3 s | **No Redis at launch** (`AETHER_REDIS_ADDR=""`, #63 off by default). All Subscribe streams end at the owner, whose in-process bus already wakes them. Add Redis when gateway-side subscriptions replace per-connection owner streams (05 §12). Then use **#63's m7g.large pair, not t4g**. t4g.small would save $144/mo, but Redis only turns on at the scale where pub/sub load is sustained through class hours, and that is exactly when T-class CPU credits run out and wakes slow down. Ask infra for engine **Valkey**: same nodes and protocol, −$48/mo. Revisit Serverless Valkey ($9–29) once the client speaks cluster mode |
| 3 | Lease TTL / renew interval | 15 s / 5 s ($92) or 10 s / 3.3 s ($138) | 6 s / 2 s ($230) | +$92 (vs 10 s) | The hard-crash and AZ-loss freeze is 6 s instead of 10–15 s for every room on the dead node | **6 s / 2 s** (`AETHER_LEASE_TTL` default). $92/mo is cheap for 4 s less freeze on the core failure. `defaultLeaseTTL` in `runtime.go` (10 s) should follow the node default |
| 4 | Tail reads: polling vs push wake | One shared log reader per (node, room), woken by push, 3 s poll floor | Every Subscribe stream reads the log per wake and per tick (main) | +$1,174 | Nothing: same events, same order | **Shared reader per (node, room).** Invariant 5 is kept: events still come from the log, just once per room instead of once per subscriber |
| 5 | Lease writes on hot paths | Per-room renewal loop only; Claim skips the store while the held lease has > TTL/2 left (07 P2) | Claim per Broadcast and Commit, once per join path, plus #53's per-stream tick renewal | +$5,847 (today), +$2,413 (with the loop) | Nothing: the loop already keeps the lease fresh | **Loop only + coalesced Claim.** This is the largest line in today's code |
| 6 | Snapshot cadence | Every 500 events ($3) | Every 50 ($20) | +$7 (100 vs 500) | Re-home replays ≤100 events (one Query page, ~12 RRU), so rebuild stays sub-second | **Every 100 events + on graceful release.** The cost is noise, so pick by rebuild latency |
| 7 | Log retention / compaction | Expire event items 30 days after write; keep META + the last snapshot ($19) | Keep forever ($306/mo after 1 year, $931 after 3, still growing) | +$287 (month 12) | Event-level replay of old classes | **30 days.** #62 enables an inert TTL on `expires_at`; the log adapter stamps it only when `AETHER_LOG_RETENTION` is set (unset keeps everything). DPDP data minimization for minors points the same way. **Needs a product decision** on the audit period |
| 8 | Multi-AZ | Single AZ | 3 AZs + N−1 headroom | +$248 | Surviving an AZ loss (Q9, 1–2/year): ~1/3 of rooms freeze briefly instead of a total outage | **3 AZs** (D6). A little money for a lot of reliability |
| 9 | Load balancer | NLB, TLS listener (ACM), cross-zone off | ALB | +$43 (ALB) | L7 routing, WAF | **NLB.** There is one WebSocket path, LCUs are 25% cheaper, and there are no inter-AZ LB charges with cross-zone off |
| 10 | Compute platform | Shared EKS + EC2 Graviton ($294 incremental) | Dedicated EKS $438 · ECS-Fargate-Graviton $335 · EKS-Fargate x86 $671 · EC2 x86 $728 | — | Fargate: no nodes to run. ECS: no EKS fee | **EKS + Karpenter + Graviton, on-demand.** It keeps the k8s/Devtron platform (D6) and seconds-fast pod start on warm nodes for re-homing. On a shared cluster it is the cheapest option. If the cluster must be dedicated, ECS-Fargate is $103 cheaper and costs the platform |
| 11 | Spot for burst nodes | Spot above the 3-node floor (−$42; −$381 at 5,000) | On-demand | +$42 | No reclaim-driven owner failovers during class hours | **On-demand now.** Revisit at 5,000 after a chaos test of graceful drain on the 2-minute Spot notice. Buy a Compute Savings Plan for the floor once usage is stable |
| 12 | Region | Single region (Mumbai) | + warm standby in Hyderabad (ap-south-2) | ≈+$1,000 (approx: 2nd floor fleet, LB, NAT, replicated log writes) | Surviving a regional outage | **Single region** (D6: accepted tail risk; the seam is kept, D7) |
| 13 | NAT layout | 1 shared NAT ($45) | 3, one per AZ ($134) | +$89 | Karpenter can still pull images in the surviving AZs when an AZ dies, which is exactly when re-homed rooms need new nodes | **3** ($0 incremental on a shared VPC). **The DynamoDB gateway VPC endpoint is mandatory:** it is free and keeps $42 (rec) to $1,178 (today) per month off NAT |
| 14 | Ephemeral budget | ≤5 sends/s/class on average, coalesced | Uncapped (raw 20 Hz cursor) | +$366 per extra 1/s/class | Smoother cursor trails | **Cap and coalesce:** cursor ≤10 Hz and only while it moves, the owner drops superseded positions within ~100 ms, several ephemerals per WS frame. Webinars get the reduced feed in §3.6 |
| 15 | Owner lookup (`Current()`, 1 RRU) | Positive entry until an RPC error invalidates it, negative entry 1 s ($3) | A 1 s positive cache ($257: only 46% hits at 1,000, 21% and $1,895 at 5,000) · lookup per message ($479) | +$254 (1 s), +$476 (none) | A fresher directory, which correctness does not need | **Cache until error.** Owners gate themselves (`ErrNotOwner`) and the log's conditional Append is the hard guard, so a stale entry costs one failed RPC and a re-resolve (`Invalidate`), never a wrong write. This departs from 07 §9's "well below the lease TTL": at 1 s the cache misses most sends, because a room's sends spread over 6–20 gateways |

## 5. Top cost risks and where they live

| # | Risk | $/mo @1,000 (today → fixed) | Controlled by | Fix |
|---|---|---:|---|---|
| 1 | **Lease writes on the hot paths.** `acquire` → `coord.Claim` is a conditional `UpdateItem` that costs 1 WRU even when the condition fails. **Broadcast calls it once per ephemeral message.** Commit calls it once per commit. GetSnapshot, Subscribe and SubscribeEphemeral call it once per subscription. On top, #53 renews once **per Subscribe stream** on each idle 3 s tick | **6,077 → 230** (2,643 with the loop; 30,385 at 5,000) | [`roomruntime/ephemeral.go`](../go/internal/roomruntime/ephemeral.go) `Broadcast` (per message) and `TailEphemeral` (per subscription); [`roomruntime/runtime.go`](../go/internal/roomruntime/runtime.go) `acquire` (`Commit`, `Join`); [`roomruntime/tail.go`](../go/internal/roomruntime/tail.go) start and the #53 tick branch; the per-room renewal loop (not yet a PR); `AETHER_LEASE_TTL` | Renew only in the per-room loop at TTL/3. `acquire` returns from memory while the held lease has > TTL/2 left (07 P2 coalescing); only a takeover or a near-expiry lease reaches DynamoDB |
| 2 | **Per-subscriber Tail log reads.** Each client connection holds its own Subscribe stream, so the owner runs one `Tail` per member. Each one issues a strongly consistent Query on every commit wake and every 3 s of silence | **1,213 → 39** (a webinar is 10× a class) | [`roomruntime/tail.go`](../go/internal/roomruntime/tail.go) `r.log.Read` in the loop; `defaultTailPollInterval` (3 s, not configurable) in [`runtime.go`](../go/internal/roomruntime/runtime.go); one relay per connection per room in [`gateway/server.go`](../go/internal/gateway/server.go) `relay`/`streamRoom`; the log adapter's strongly consistent Query (not yet a PR) | One shared reader per (node, room): it reads the log once per wake or tick and hands events to every local stream. Then one Subscribe per (gateway, room) (05 §3), which also cuts risk 3's cross-AZ bytes |
| 3 | **Fan-out bytes from the ephemeral tier.** 94% of egress is ephemerals; this line includes cross-AZ copies (one per connection) and NLCU bytes | **2,390** (egress 2,000 + cross-AZ 261 + NLCU 129) → **2,191**; capping r_e at 2/s gives ≈1,060 | [`gateway/server.go`](../go/internal/gateway/server.go) `ephemeralRelay` (per connection); [`roomruntime/ephemeral.go`](../go/internal/roomruntime/ephemeral.go); the SDK `room.broadcast` rate in [`packages/client`](../packages/client/src); `Ephemeral` framing in [`aether.proto`](../proto/aether/v1/aether.proto) | §4 #14 cap/coalesce/batch; per-(gateway, room) relay; the webinar reduced feed; later, AZ-affinity routing that sends a room's members to gateways in the owner's AZ. That is the only fix for the remaining $869 cross-AZ at 5,000 |

Also watch these:
- **`Current()` on every message** costs $479 → $3, in
  [`gateway/locator.go`](../go/internal/gateway/locator.go) `Owner` (§4 #15).
- **Debug logging of every message** costs **≥ $560/mo** at 1,000 (`AETHER_LOG_LEVEL`).
- **DynamoDB traffic routed through NAT** costs $1,178/mo today without the gateway endpoint.

## 6. Cost knobs

| Knob (#74 / aether-node / infra) | Cost effect |
|---|---|
| `AETHER_STORE` | `memory` is $0 but single-node with no durability (dev only). `dynamodb` buys every DynamoDB line above |
| `AWS_REGION` | Mumbai vs us-east-1: DynamoDB +14%, egress +21%, Graviton EC2 −32%, Serverless Valkey −36%. The recommended total is within 4%. Stay in Mumbai (latency, DPDP) |
| `AETHER_DYNAMODB_*_TABLE` | None (names) |
| `AETHER_REDIS_ADDR` | `""` is $0 (recommended). Setting it adds §3.2's bill, plus one publish per durable wake and per ephemeral |
| `AETHER_LEASE_TTL` (6 s) | Renewal WRU = rooms × 3 / TTL per second: $230/mo at 1,000 for 6 s, $138 for 10 s, $345 for 4 s. It is also the hard-crash failover floor. Per-stream or per-message claims (risk 1) multiply it until fixed |
| `AETHER_LOG_RETENTION` (named in #62 for the log adapter; no code reads it yet) | Unset keeps everything: +$26/mo for every month kept at 1,000. 30 days holds the line at $19 |
| `AETHER_HEARTBEAT_INTERVAL` (2 s), `AETHER_VIEW_REFRESH` (2 s), `AETHER_MEMBERSHIP_TTL` | 1 WRU + 1 RRU per node per interval ≈ **$1.1/node-month**. Never trade drain or placement safety for it |
| `AETHER_MAX_ROOMS` (0 = unlimited) | A per-node room cap. Set too low, it adds nodes ($72/mo per c7g.xlarge running 24×7) |
| `AETHER_RPC_MAX_STREAMS` (10,000) | The HTTP/2 concurrent-stream cap **per gateway→owner connection**, not per node. Each member holds 2 streams per room (events + ephemerals), so one connection carries 2 × that gateway's members of rooms on that owner. There is no direct cost; set too low, streams queue. A per-(gateway, room) relay shrinks the count |
| `AETHER_DRAIN_TIMEOUT` (25 s), `AETHER_DRAIN_CLOSE_SPREAD` | No direct cost: the old and new pods overlap for seconds during a rollout |
| `AETHER_LOG_LEVEL` / `AETHER_LOG_FORMAT` | `info` is ≈$7/mo of logs at 1,000; per-message `debug` is ≥ $560/mo at $0.67/GB. Never run debug fleet-wide in prod |
| `AETHER_ZONE` | No cost now. It is the hook for AZ-affinity routing (risk 3) |
| `AETHER_AUTH_MODE` / `AETHER_JWT_JWKS_URL` | JWKS fetches go through NAT and cost nothing once cached |
| Code constants: `defaultTailPollInterval` 3 s; `relayRetryBase`/`relayRetryCap` 0.2–5 s; the log adapter's call timeout and retries | Poll × streams sets the RRU floor (risk 2). Relay retries and store retries add `Current()` reads and WRU during failovers and throttling |
| Terraform #62: billing mode (hardcoded PAY_PER_REQUEST, not a variable), `dynamodb_pitr_recovery_period_days`, `dynamodb_kms_key_arn` | On-demand vs provisioned is a module change (§4 #1). PITR is priced per GB, whatever the window. A CMK adds a few $/mo (approx) |
| Terraform #63: `redis_enabled` (false), `redis_node_type` (cache.m7g.large), `redis_num_shards` (1), `redis_replicas_per_shard` (1) | Off is $0. On is $239/mo in Mumbai. Valkey would make it $192 (the engine is fixed to Redis OSS today). Each extra node adds $120; a shard with its replica adds $239 |

## 7. Replacing the assumptions

Each assumption maps to a measurement that replaces it:

- **Node capacity** (8,000 connections per c7g.xlarge): a load test of aether-node with N = 31 rooms.
- **r_e and r_d**: per-room counters for sends, not deliveries, with no room label in the metric.
- **The daily curve**: hourly WRU/RRU from table metrics.
- **The cross-AZ share**: VPC Flow Logs, sampled.

Every line in §3 is a formula over the §1 parameters, so a changed input means rerunning the
arithmetic. The doc needs no other edit.
