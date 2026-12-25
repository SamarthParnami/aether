# 10 — One-node capacity check

> Status: **measured on a shared, overloaded dev VM, with the in-memory store. Needs a rerun.** Read
> the capacity figures as a **floor**. The dollar figures are EC2 instance-hours at that floor: they
> are **not an upper bound on total cost**, since they leave out EBS, membership, kubelet and
> DaemonSet reservations, and the CPU a node spends on DynamoDB requests. These are not DynamoDB
> numbers (§7), and they are not Graviton numbers (§6). Rows marked *extrapolation* are arithmetic on
> the measured figures, not measurements.
>
> **The runs predate the fixed oracle.** They used aether-load as of `6cd02d6` (#116's first head)
> without the snapshot settle. #116 then added the room ledger (double apply, divergence), the
> snapshot-seq and rollback checks, and an unacked-commit breach. No run here was checked by those, so
> rerun §9 with #116's head before relying on any row.
>
> A measured floor to set against the "8,000 connections per c7g.xlarge" assumption in
> [09](09-cost.md) §1 and §7; 09 is unchanged until a quiet rerun confirms it. The node is aether-node from #74 (`go/cmd/aether-node`); the load tool is
> [`go/cmd/aether-load`](../go/cmd/aether-load); the ladder is
> [`scripts/capacity-check.sh`](../scripts/capacity-check.sh).

## 0. Headline

- **Delivery stayed gap-free and in order under every overload.** Every client in every run saw
  its room's `room_seq` gap-free, with no duplicate and no reordering, including the runs where the
  node fell 30 s behind, Nacked commits, and cut slow clients (they resumed and caught up). Whether a
  commit was lost or applied twice was **not checked** at that tool version (see the status note).
- **Memory is not the limit.** A joined connection costs **130–150 KiB** and **10 goroutines** at
  500–2,000 connections. 2,000 connections fit in 280 MiB.
- **CPU is the limit.** The node spent **0.29–0.52 ms of CPU per message delivered** (Event or
  Ephemeral, to one client). On this box the node got 0.7–1.0 cores. It held p99 commit→ack under
  1 s at 100 clients (4 rooms) and not at 500 (17 rooms).
- **Sizing floor (extrapolation):** one **c7g.large ≈ 14–26 classes of 30 (≈ 420–780 clients)** at
  the 09 class rates and 60% CPU. 09 assumed 8,000 per c7g.xlarge, which needs ≈ 60 µs per
  message; we measured 5–9× that on a starved box. A quiet rerun (§9) settles which is closer.
- **Compute cost (extrapolation):** at 1,000 classes, **60–108 c7g.large, $778–1,343/mo of
  on-demand instance-hours** in Mumbai at this floor, against 09's $283 of instance-hours (§8).
  Instance-hours only: EBS adds ≈ $30–60, and per-node reservations raise the node count.
- **With DynamoDB, today's code caps a node at ≈ 40–65 classes (an estimate)** whatever its
  size: the Runtime's one mutex is held across a `Claim` on every Broadcast (§7). Below that cap,
  size by CPU.

## 1. Method

**The tool.** `aether-load` opens N WebSocket clients over R rooms, round-robin (rooms of 30 by
default). Each client authenticates with dev auth (`?principal=`), joins with `from_seq` 0, then:

- commits `kv_set` at a fixed rate (`-commits-per-min`, a random phase per client) with a value of
  `-body` bytes (256) that carries its send time;
- optionally sends cursor ephemerals (`-eph-per-sec`).

It measures:

| Figure | How |
|---|---|
| commit→ack latency | send to the client's own Event (fan-out is the ack, matched by `origin_client_seq`) |
| delivery latency | send to every other room member's copy of that Event |
| commits/s, events/s, ephemerals/s | commits over the load window; deliveries over load + drain |
| errors | Nacks by reason, Error frames by code, commits still unacked when the drain ends; error rate = (Nacked + unacked) / commits |
| reconnects | the socket closed mid-run; the client resumes from its last `room_seq` and resubmits its pending commits with the same `client_seq`. One that had seen no Event yet re-joins from a snapshot, and `Joined.last_client_seq` acks the commits it already holds |
| gap check | per client: every `room_seq` after the join snapshot exactly once and in order. A hole, a duplicate or a reorder **fails the run** (exit 1) |
| behind | events a client had not received when the drain ended. Reported as a limit breach, not a gap: the node was late, not wrong |
| node | RSS + swap (`/proc/<pid>/status`), CPU (`utime + stime` from `/proc/<pid>/stat`, over load + drain), goroutines, fds and sockets (`/metrics`), sampled every second |

Limits (exit 2 when broken): error rate > 1%, p99 commit→ack > 1 s, node RSS + swap > 2 GiB, any
join that failed 5 times, any client behind at the end.

Tests prove the accounting: a unit test of the gap and latency maths, and an in-process test
(gateway + room runtime, the gateway tests' wiring) behind a fault proxy that **drops, duplicates,
reorders** one event, or **cuts** one socket, after an Event or before the first one. The first
three must fail the gap check with exactly that count; a cut must recover gap-free with every
commit acked.

**The node.** aether-node from #74 at `aa3fe31`, dev mode, memory store, dev auth. Every listener is
on `127.0.0.1` port 0; admin off. **Each step starts a fresh node** and stops it afterwards, so no
step inherits another's rooms or garbage.

**The steps.** Class rates are 2 commits per client per minute (60 per class-minute, 6× 09's r_d of
10) and 0.17 ephemerals per client per second (≈ 5 per room-second, 09's r_e).

| Step | Clients | Rooms | Window | Commits | Ephemerals |
|---|---:|---:|---|---|---|
| steady-100 / 500 / 1000 / 2000 | as named | clients / 30 | 45 s + 10 s drain | 2 per client-minute | 0.17 per client-second |
| busy-300 | 300 | 1 | 45 s + 10 s drain | 2 per client-minute | 0.017 per client-second (5 per room-second) |
| burst-100 / 500 / 1000 / 2000, busy-burst-300 | as named | clients / 30 (busy: 1) | 1 s + up to 30 s drain | every client commits once within the same second | none |
| idle-1000 / 2000 | as named | clients / 30 | 30 s | none | none |

A series (steady, burst) stops at its first step that breaks a limit.

## 2. Machine

| | |
|---|---|
| CPU | 8 vCPU, AMD EPYC VM (with IBPB), shared with other users' builds and tests |
| Memory | 23.5 GiB RAM, 20 GiB swap, swap 88–97% full during the runs |
| Go | go1.26.12 linux/amd64, default GOMAXPROCS (8) |
| Load average, before → after | run A: 90.6 → 119.9; run B: 118.0 → 121.5 |
| PSI cpu `some` avg300 | 88% (A), 83–84% (B): some task was waiting for a CPU almost all the time |
| PSI memory `some` avg300 | 2.4–2.6% (A), 37–51% (B) |

With a load average of 90–130 on 8 vCPUs, the node got its fair share: **0.7–1.0 cores**, whatever
it asked for. Run A (the table below) is #74 at `aa3fe31`. Run B is the same ladder, 20 minutes
earlier, on #74 at `0de9598` (before its review fixes moved `/metrics` and it merged main), during
heavy swapping.
The two disagree by up to 2× on latency for the same step. That spread is this machine, not the
code.

## 3. Results

Run A. Latency in ms. "Delivered/s" is Events + Ephemerals received by clients per second, over
load + drain. KiB/conn is (RSS + swap after joins − before) / connections.

| Step | Commits/s | Delivered/s | ack p50 | ack p99 | ack max | deliv. p99 | Err % | Gap | Behind | KiB/conn | Cores | CPU ms/msg | Goroutines | Result | Run B ack p99 |
|---|---:|---:|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|---:|---|---:|
| steady-100 | 3 | 505 | 31 | 431 | 950 | 431 | 0 | ok | 0 | 264 | 0.22 | 0.44 | 1,023 | **pass** | 493 (pass) |
| steady-500 | 17 | 1,871 | 1,886 | 5,946 | 6,709 | 5,906 | 0.3 | ok | 0 | 150 | 0.70 | 0.38 | 5,644 | p99 | 6,772 |
| steady-1000, -2000 | — | — | — | — | — | — | — | — | — | — | — | — | — | not run | not run |
| busy-300 | 10 | 2,212 | 15,018 | 32,792 | 35,531 | 33,715 | 54.6 | ok | 18,812 | 161 | 0.68 | 0.31 | 3,074 | p99, err, behind | 32,738 |
| burst-100 | 100 | 933 | 1,499 | 1,812 | 1,954 | 1,858 | 0 | ok | 0 | 287 | 0.34 | 0.37 | 1,089 | p99 | 781 (**pass**) |
| burst-500 | — | — | — | — | — | — | — | — | — | — | — | — | — | not run | 9,101 |
| busy-burst-300 | 296 | 3,166 | 14,856 | 26,928 | 27,131 | 27,007 | 0 | ok | 0 | 182 | 1.05 | 0.33 | 3,237 | p99 | 29,509 |
| idle-1000 | — | — | — | — | — | — | — | ok | — | 142 | 0.04 | — | 10,012 | **pass** | (pass) |
| idle-2000 | — | — | — | — | — | — | — | ok | — | 128 | 0.06 | — | 20,013 | **pass** | (pass) |

Other figures from the same runs:

- **Joins.** 2,000 clients joined through 64 parallel dials with 0 join errors: join p50 337 ms,
  p99 1.6 s. The node's RSS was 279 MiB at the peak, with 2,014 fds (1 per connection).
- **Nacks.** steady-500 had 2 `NACK_REASON_UNAVAILABLE`: the 5 s `AETHER_RPC_TIMEOUT` on a commit
  that waited behind a starved owner. busy-300's 54.6% are commits **not yet acked** when the 10 s
  drain ended (244 of 447, no Nacks); the node was 15–35 s behind.
- **Reconnects.** busy-burst-300 had 3: 300 events reached each client within about a second,
  most likely tripping the gateway's cut of a client whose 64-message out queue fills (worst case
  W19, a very slow client). The 3
  clients resumed and still got all 300 events exactly once (90,000 deliveries = 300 × 300).
- **Ephemerals.** steady-500 delivered 58% of its ephemerals (65,459 of ≈ 112,700); the rest were
  dropped under pressure, as designed. steady-100 delivered all of them. The owner sends each
  Ephemeral back to its sender too (09 counts N − 1 receivers; it is N).
- **Leaks.** Separate runs of 500 clients for 15 s (49.7 commits/s, 1,698 ephemerals/s) on a fresh
  node: goroutines went 9 → 5,319 → 12 and fds 11 → 513 → 13 within 2 s of the clients leaving, and
  back to exactly 9 and 11 two minutes later. After the 2-minute forced GC the heap held 39 MB after
  one round and 46 MB after a second round on 17 new rooms. The +7 MB is consistent with per-room
  state Phase 1 keeps (the memory log and the runtime's rooms are never evicted). Nothing stayed per
  connection.

## 4. Limits found

1. **The largest step that met every limit was steady-100** (4 rooms of 25, ≈ 4 classes at class
   rates; 3 commits/s and 505 deliveries/s; p99 431–493 ms in both runs). burst-100 passed once and
   failed once (p99 0.8 s, then 1.8 s). idle-2000 met every limit, but carries no traffic.
2. **What broke first was CPU, not the code.** steady-500 (≈ 17 classes) asked for ≈ 0.7–0.8
   cores, which is all this box gave the node; the queue then grew for the whole window. The node
   delivered at most **≈ 2,000–3,200 messages/s on 0.7–1.0 cores**.
3. **A 300-member room is ≈ 25× a class.** One commit fans out 300 times. busy-300 at this test's
   rates demands ≈ 4,500 deliveries/s (10 commits/s × 300 + 5 ephemerals/s × 300); the node
   delivered 2,212/s and fell 15–35 s behind; that is worst case W20 (one very busy room), and 09 §3.6
   already plans a reduced feed for it.
4. **Overload degrades in the designed order** (worst cases W19 and W20): ephemerals are dropped first (58% reached
   clients at steady-500), commits queue and then Nack `UNAVAILABLE` at the 5 s RPC timeout, slow
   clients are cut and resume. No client saw a gap, duplicate or reorder in `room_seq`. Whether a
   commit was applied twice or lost was not checked at this tool version: busy-300 ended with 244
   commits unacked and nothing looked for them in the log. One step gives indirect evidence only:
   busy-burst-300's 90,000 deliveries are exactly 300 × 300.
5. **A starved node flaps its relays.** In an earlier 500-client run on the older #74 build, all 500
   relays went FROZEN then LIVE once, together, during a multi-second stall. The most likely cause
   is the owner client's HTTP/2 keepalive (ping and write timeouts of 2 s = lease TTL / 3) closing
   the shared gateway→owner connection. Recovery was gap-free. Worth knowing when reading production
   FROZEN counts on a CPU-throttled pod.

## 5. Derived figures

| Figure | Value | From |
|---|---|---|
| Memory per connection | **130–150 KiB** (RSS + swap); Go runtime `sys` 135–155 KiB | idle-1000/2000, steady-500, busy-300. At 100 connections it reads 264–287 KiB: fixed costs spread thin |
| Goroutines per connection | 10 | 1,023 at 100; 20,013 at 2,000 |
| fds per connection | 1 | 2,014 at 2,000 |
| CPU per delivered message | **0.29–0.52 ms** (median ≈ 0.37) | the table below |
| CPU per 1,000 commits/s | **≈ 9.2 cores in rooms of 25** (0.37 ms × 25 deliveries per commit); ≈ 11 cores in classes of 30; 86–99 cores in a room of 300 (300 × 0.287–0.331 ms) | burst-100 (no ephemerals) and busy-burst-300 |
| CPU per 1,000 idle connections | 0.03–0.04 cores | idle-1000 (0.04 cores) and idle-2000 (0.06 cores) |

CPU ms per delivered message, by run:

| Step | Run A (`aa3fe31`) | Run B (`0de9598`) |
|---|---:|---:|
| steady-100 | 0.444 | 0.503 |
| steady-500 | 0.375 | 0.430 |
| busy-300 | 0.309 | 0.293 |
| burst-100 | 0.368 | 0.372 |
| burst-500 | not run | 0.520 |
| busy-burst-300 | 0.331 | 0.287 |
| leak run (500 clients, 15 s) | 0.288 | — |

The CPU per message is the number that sizes a node. It is total node CPU over the run divided by
messages delivered, so it includes the inbound commit, the owner's work, the RPC hop and the
WebSocket write.

**Why the CPU per message is high.** The run measures CPU time, not wall time, but CPU time inflates on a
box this busy: about 100 runnable threads share 8 vCPUs, so caches and TLBs are cold on every
switch, the Go scheduler spins 8 Ps looking for work it is not given the CPU to run, and swapped
pages fault back in. A Go WebSocket fan-out on a quiet core typically costs tens of µs per message;
how far below 0.29 ms this node gets is what a quiet rerun answers.

## 6. Sizing (extrapolation)

One class of 30 at the 09 rates (r_d = 10 per class-minute, r_e = 5 per class-second) delivers
150 ephemerals/s (5 × 30, the sender's echo included) and 5 Events/s (10/60 × 30): **≈ 155
messages/s**. At 0.29–0.52 ms each, that is **0.045–0.081 cores per class**. 09 sizes nodes at 60%
CPU.

| Node | CPU budget (60%) | Classes of 30 | Clients | Memory at that count (+ the node's base RSS) |
|---|---:|---:|---:|---:|
| c7g.large (2 vCPU, 4 GiB) | 1.2 cores | **14–26** | **≈ 420–780** | ≈ 60–110 MiB of 4 GiB |
| c7g.xlarge (4 vCPU, 8 GiB) | 2.4 cores | 29–53 | ≈ 870–1,590 | ≈ 120–220 MiB of 8 GiB |
| 09's assumption (c7g.xlarge) | 2.4 cores | 267 | 8,000 | — |

Notes on the extrapolation:

- **Graviton is not EPYC.** A c7g vCPU is a physical Graviton3 core; an EPYC VM vCPU is usually one
  hyperthread. That is one more reason to read these rows as a floor.
- **09's 8,000 needs ≈ 60 µs per message** (2.4 cores / (267 classes × 155 messages/s)). We
  measured 290–520 µs on a box that gave the node a sliver of a core. Keep the floor until a quiet
  rerun.
- **Memory never binds.** At 140 KiB per connection, a c7g.large holds ≈ 15,000 idle connections
  in 2 GiB; CPU runs out 20–35× sooner.
- **The ephemeral tier is 97% of the messages** (150 of 155). Capping r_e at 2/s (09 §4 #14) would
  cut the CPU per class by ≈ 58% (65 messages/s), and the node count with it. Not echoing an
  Ephemeral to its sender would save 3%.

## 7. DynamoDB: what this run leaves out

The memory store answers in microseconds. With DynamoDB (in-region, approx):

- **Latency.** A commit adds `Claim` (a conditional UpdateItem, p50 ≈ 3–5 ms), the Append
  (`TransactWriteItems`, p50 ≈ 5–10 ms) and the Tail's wake read (a strongly consistent Query,
  ≈ 3–5 ms): **≈ +10–20 ms at p50 and ≈ +30–60 ms at p99** on commit→ack and delivery. Inside the
  1 s limit, but it moves every latency column above.
- **A per-node cap (estimate, not measured).** The Runtime holds one mutex across `acquire` → `Claim` and `Append` (CLAUDE.md
  gotchas), so every commit on a node waits in one line: **≈ 65–125 commits/s per node** at 8–15 ms
  each. **Broadcast takes the same mutex for its own `Claim`** (`roomruntime/ephemeral.go`), so
  every ephemeral waits 3–5 ms in that line too: **≈ 200–330 ephemerals/s, or ≈ 40–65 classes at
  r_e = 5**, on any instance size. That overlaps the c7g.xlarge range (29–53) in §6: with today's
  code, a node bigger than a c7g.large buys little.
- **The fixes are already planned.** 09 §5 risk 1: claim coalescing (07 P2, `WithClaimSkew`) makes
  `acquire` return from memory, so ephemerals stop waiting on DynamoDB. Per-room locks would then
  lift the commit line. Rerun this ladder against DynamoDB Local or a dev table once the log adapter
  lands; this doc's tool already takes any gateway URL.

## 8. Cost line (extrapolation)

09's fleet formula and prices, with the measured floor in place of 8,000 per c7g.xlarge: nodes =
3 × max(1, ⌈P / (2 × classes per node)⌉) (09's ⌈P·N / (2 × cap)⌉ with cap = classes × 30),
node-hours/month = (nodes × 8 + 3 × 16) × 30, c7g.large $0.0491/h on-demand in Mumbai (09 §2).
The Savings Plan rows are 09's "about 20–30% off" (*approx*), applied to every node-hour. That
overstates it: a plan sized for the 8 h peak idles 16 h a day, so in practice only the floor's
hours get the discount.

| Peak concurrent classes of 30 | 200 | 1,000 | 5,000 |
|---|---:|---:|---:|
| c7g.large nodes at 14 classes each (0.52 ms per message) | 24 | 108 | 537 |
| Node-hours/month | 7,200 | 27,360 | 130,320 |
| **EC2 on-demand instance-hours $/mo** | **$354** | **$1,343** | **$6,399** |
| EC2 with a Savings Plan $/mo (*approx*) | $247–283 | $940–1,075 | $4,479–5,119 |
| c7g.large nodes at 26 classes each (0.29 ms per message) | 12 | 60 | 291 |
| Node-hours/month | 4,320 | 15,840 | 71,280 |
| **EC2 on-demand instance-hours $/mo** | **$212** | **$778** | **$3,500** |
| EC2 with a Savings Plan $/mo (*approx*) | $148–170 | $544–622 | $2,450–2,800 |
| 09 today, instance-hours only (3 / 6 / 30 c7g.xlarge at 8,000 each) | $212 | $283 | $848 |

At 1,000 classes the EC2 instance-hours move from 09's $283 to **$778–1,343** at this floor: +$495–1,060
a month of instance-hours only, against 09's recommended total of $3,447. Do not add that delta to
$3,447 as it stands. EBS adds ≈ $32–61 on top (20 GB gp3 at $1.82 per node-month: 21.7–37.5
node-months ≈ $40–68 against 09's 3.95 ≈ $7). kubelet and DaemonSet reservations also take a larger
share of a 2-vCPU node than of 09's 4-vCPU node, which raises the node count further. Compare like with like: 09's full compute line
(§3.3: system nodes, EKS fee, EBS) is $438 on a dedicated cluster and $290 on a shared one; this
table holds instance-hours only. It is the biggest line this check changes, and the cheapest one to
re-measure. 09 uses N = 31 (a teacher); at 31 the node counts rise ≈ 3%.

## 9. Rerun

The tool and the script come with #116. One command from the repo root (needs Go, jq, Linux
`/proc`). It builds both binaries, starts a
fresh node per step on loopback, and prints the table:

```bash
scripts/capacity-check.sh
```

Until #74 merges, point it at a node built from that branch:
`AETHER_NODE_BIN=/path/to/aether-node scripts/capacity-check.sh`. `STEPS='steady-100 burst-100'`
runs a subset; `OUT=dir` keeps the per-step JSON and node logs. The machine block it prints first
(load average, PSI, swap) says how much to trust the rest. **Rerun on a quiet c7g.large** before
the number in §6 goes into a budget.
