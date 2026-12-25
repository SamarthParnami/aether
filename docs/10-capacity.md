# 10 — One-node capacity check

> Status: **measured 2026-12-25 in a near-quiet window on a shared 8-vCPU dev VM.** The node is
> aether-node at `1c2c979` (main, with #74) with the **memory store**. The load tool is
> `aether-load` from #146 (`ee2039d`). Each step is labelled with the load average at its start. Only
> steady-100 and steady-500 ran at the machine's idle baseline; many-200 started there, but another
> session's 1-core test ran during it. **Where this differs from production:**
> - **One machine.** The load tool shares the 8 vCPUs with the node: up to 0.9 of a core.
> - **The memory store.** No DynamoDB in the capacity steps. §6 counts requests against **DynamoDB
>   Local**, which neither bills nor answers with real DynamoDB's latency.
> - **Loopback networking.** No TLS, NLB, or cross-AZ hop.
> - **An x86 EPYC vCPU**, standing in for a Graviton vCPU.
> - **Today's code**, which streams one Subscribe per connection. Its CPU cost is an upper bound for
>   the per-(gateway, room) relay that 09 recommends.
>
> Rows marked *extrapolation* are arithmetic on the measured figures. The runs from the night before,
> on a box at load 90–130 with an older tool, are kept in Appendix A with what they did and did not
> check.

The node is aether-node (`go/cmd/aether-node`). The load tool is [`go/cmd/aether-load`](../go/cmd/aether-load),
the ladder [`scripts/capacity-check.sh`](../scripts/capacity-check.sh), and the long class
`scripts/soak.sh` (#146). [09](09-cost.md) now uses the capacity measured here in place of its
8,000-connection assumption.

## 0. Headline

- **What was checked, in every run:** the gap check (each client saw every `room_seq` once, in
  order) and a new log audit. The audit reads each room's whole log back from the owner. It found
  every acked commit in the log at its `room_seq`, none twice, and no hole. Both passed in every
  step, including 200 rooms × 25 offered ≈ 3× what the node could deliver, where half the commits
  were Nacked (§4).
- **Capacity, at 09's class rates:**
  - One node held **40 classes of 25 (1,000 connections)** within every limit: p50 commit→ack
    19 ms, p99 380 ms, no Nacks. It used 2.83 cores.
  - **200 classes of 25 failed**: the node delivered 30% of the offered messages, Nacked 50% of
    commits, and p99 commit→ack was 12.6 s.
- **CPU is the cost: 0.47–0.57 ms of node CPU per delivered message** once the node carries
  ≥ 3,000 messages/s. It is 0.29 ms in one 300-member room and 1.0 ms at a light 505 messages/s. A
  class of 31 at 09's rates delivers 160 messages/s, so it costs **0.088 cores**.
- **Sizing (extrapolation):** a c7g.xlarge at 60% CPU holds **≈ 27 classes of 31 (≈ 850
  connections)**, against 09's assumed 8,000.
  - That is **9.4× less capacity per node** (8,000 / 850): 57 nodes instead of 6 at 1,000
    classes. Compute goes from $438 to $1,671 a month, and 09's recommended total from $3,447 to
    $4,827 (09 §0).
  - 9.4× is an **upper bound for today's per-connection streaming**. The per-(gateway, room)
    fan-out is the lever (§5).
  - In the other direction, 27 classes per node is an **upper bound until the Runtime's
    node-wide mutex becomes per room**. It is CPU-bound at 1–5 ms store latency and was not
    measured at real DynamoDB latency (§8).
- **A cheap lever found on the way:** the owner gzips every streamed message. With gzip off, CPU
  per message fell **35–40%** in an A/B (on a loaded box, §5).
- **Memory never binds:** 138–166 KiB per connection at 500–5,000 connections, ≈ 4.2–5 MiB per class
  of 31.
- **The long class (§7)** was 1 h 43 min, one room of 30, on a busy machine:
  - The memory node's RSS rose 2.5 MiB after warm-up, and its goroutines held at 313–316. It
    acked every commit.
  - The DynamoDB node ran flat in its second half. It Nacked 1,047 commits, all of them at load1 ≥
    40, so they are not counted until a quiet rerun.
  - The log audit passed on both.
- **DynamoDB (§6):** with DynamoDB behind it, the node made **one strongly consistent Query per
  connection per commit**, plus a lease write and an owner lookup per message. That confirms 09's
  per-stream read model. At the same load it cost the node 25–60% more CPU per message than the
  memory store.

## 1. Method

**The tool.** `aether-load` opens N WebSocket clients over R rooms, round-robin (rooms of 30 by
default). Each client authenticates with dev auth (`?principal=`), joins with `from_seq` 0, then:

- commits `kv_set` at a fixed rate (`-commits-per-min`, a random phase per client) with a value of
  `-body` bytes (256) that carries its send time;
- optionally sends cursor ephemerals (`-eph-per-sec`) and presence beats (`-presence-every`).

It measures:

| Figure | How |
|---|---|
| commit→ack latency | send to the client's own Event (fan-out is the ack, matched by `origin_client_seq`) |
| delivery latency (commit→fan-out) | send to every other room member's copy of that Event |
| commits/s, events/s, ephemerals/s | commits over the load window; deliveries over load + drain |
| errors | Nacks by reason, Error frames by code, commits still unacked when the drain ends |
| reconnects | the socket closed mid-run; the client resumes from its last `room_seq` and resubmits its pending commits with the same `client_seq`. One that had seen no Event yet re-joins from a snapshot, and `Joined.last_client_seq` acks the commits it already holds |
| gap check | per client: every `room_seq` after the join snapshot exactly once and in order; per room, a ledger shared by its clients: one commit at two `room_seq`s is a double apply, two bodies at one `room_seq` a divergence. Any of these **fails the run** (exit 1) |
| **log audit** (new, #146) | at the end, each room's whole log is read from the owner (`RoomService.Subscribe` from 0) and compared with the ledger. Fails the run on a `room_seq` the log lacks, a hole in the log, a different commit at a `room_seq`, one commit at two `room_seq`s, or an acked commit the log does not hold. A Nacked commit found in the log is reported, not failed: an `UNAVAILABLE` Nack is a timeout, so the outcome is unknown |
| behind | events a client had not received when the drain ended (a limit breach, not a gap) |
| node | RSS + swap (`/proc/<pid>/status`), Go heap and goroutines (`/metrics`), CPU (`utime + stime` from `/proc/<pid>/stat`, over load + drain), sampled every second; with `-sample-every`, one CSV row per interval with that interval's latency percentiles, CPU per commit and per message, the load average, and whether the heavy lock was held |

Limits (exit 2 when broken): Nack rate > 1%, any commit unacked at the end, p99 commit→ack > 1 s,
node RSS + swap > 2 GiB, any join that failed 5 times, any client behind at the end.

Tests prove the accounting, in-process (gateway + room runtime) behind a fault proxy:
- one Event **dropped, duplicated or reordered** must fail the gap check with exactly that count;
- a **cut** socket must recover gap-free with every commit acked, and the log audit must pass;
- `TestAuditCheck` feeds the audit a log with a missing tail, a hole, another body, a double apply
  and an acked commit that was never persisted; each must be caught.

One mutation run (an overlay build, not a committed test) switched roomcore's dedup off. The cut
case then failed the log audit: 13 events in the log for 12 commits, one duplicate.

**The node.** aether-node at `1c2c979`, dev mode, memory store, dev auth. Every listener is on
`127.0.0.1` port 0; admin off. **Each step starts a fresh node**, run under `nice -n 10`.

**The steps.** `capacity-check.sh` uses its own class rates: 2 commits per client per minute (60
per class-minute, 6× 09's r_d of 10) and 0.17 cursor ephemerals per client per second (≈ 5 per
room-second, 09's r_e). The many-classes runs (§4) use **09's rates exactly**: 0.4 commits per
client per minute and 0.167 cursors per client per second in rooms of 25, plus a presence beat per
client every 30 s. That is 10 commits per class-minute and 5 ephemerals per class-second in all.

| Step | Clients | Rooms | Window | Commits | Ephemerals |
|---|---:|---:|---|---|---|
| steady-100 / 500 / 1000 / 2000 | as named | clients / 30 | 45 s + 10 s drain | 2 per client-minute | 0.17 per client-second |
| busy-300 | 300 | 1 | 45 s + 10 s drain | 2 per client-minute | 0.017 per client-second (5 per room-second) |
| burst-100 / 500 / 1000 / 2000, busy-burst-300 | as named | clients / 30 (busy: 1) | 1 s + up to 30 s drain | every client commits once within the same second | none |
| idle-1000 / 2000 | as named | clients / 30 | 30 s | none | none |
| many-200 (§4) | 5,000 | 200 | 6 min + 60 s drain | 09 rates | 09 rates |
| many-40 (§4) | 1,000 | 40 | 3 min + 30 s drain | 09 rates | 09 rates |

A series (steady, burst) stops at its first step that breaks a limit.

## 2. Machine and conditions

| | |
|---|---|
| CPU | 8 vCPU, AMD EPYC VM (with IBPB), shared with other users' sessions |
| Memory | 23.5 GiB RAM; 20 GiB swap, 77% used by other processes, none by the node |
| Go | go1.26.12 linux/amd64, default GOMAXPROCS (8) |
| Window | 06:06:49–06:23:30 CET, holding the shared heavy-run lock; the other sessions' heavy jobs stopped |
| Baseline at the start | load1 5.55; `top`: 80% idle, the busy processes are other interactive sessions and editor servers, no tests |
| load1 during the window | 4.6–21.6, sampled every 5 s. Above the baseline, it is this run's own node and tool |
| Other work in the window | one ~1-core `nice`d test by another session, 06:14–06:18, inside many-200 |

**Quiet labels.** steady-100 and steady-500 started at the baseline (load1 5.3 and 6.0), so they
are **near-quiet**. Every later step started at load1 8.9–12.5, raised by the previous step's own
node and tool and decaying. By the "load1 < 3 at the start" rule they are **not quiet**, and the
table says so.

## 3. Results: the capacity-check ladder

Latency in ms. "Delivered/s" is Events + Ephemerals received by clients per second, over load +
drain. KiB/conn is (RSS + swap after joins − before) / connections. Every step's log audit passed
(the last column is the number of events in the log).

| Step | load1 at start | Commits/s | Delivered/s | ack p50 | ack p99 | ack max | Cores | CPU ms/msg | KiB/conn | Audit | Result |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---|
| steady-100 | 5.3 | 3 | 505 | 12 | 273 | 337 | 0.51 | 1.006 | 348 | ok, 143 | **pass** |
| steady-500 | 6.0 | 17 | 2,991 | 23 | 464 | 651 | 1.72 | 0.574 | 166 | ok, 745 | **pass** |
| steady-1000 | 12.3 (not quiet) | 33 | 5,942 | 26 | 1,645 | 2,592 | 2.90 | 0.488 | 153 | ok, 1,488 | p99 |
| steady-2000 | — | — | — | — | — | — | — | — | — | — | not run (series stopped) |
| busy-300 | 12.5 (not quiet) | 10 | 4,491 | 46 | 1,724 | 2,003 | 1.82 | 0.405 | 196 | ok, 447 | p99 |
| burst-100 | 10.6 (not quiet) | 100 | 2,372 | 15 | 98 | 114 | 1.63 | 0.688 | 295 | ok, 100 | **pass** |
| burst-500 | 9.8 (not quiet) | 499 | 9,577 | 293 | 745 | 802 | 4.62 | 0.483 | 185 | ok, 500 | **pass** |
| burst-1000 | 9.6 (not quiet) | 878 | 8,754 | 1,989 | 2,469 | 2,578 | 4.13 | 0.472 | 150 | ok, 1,000 | p99 |
| burst-2000 | — | — | — | — | — | — | — | — | — | — | not run (series stopped) |
| busy-burst-300 | 10.0 (not quiet) | 300 | 14,960 | 2,843 | 4,946 | 4,960 | 4.29 | 0.287 | 216 | ok, 300 | p99 |
| idle-1000 | 9.9 (not quiet) | — | — | — | — | — | 0.12 | — | 157 | ok | **pass** |
| idle-2000 | 8.9 (not quiet) | — | — | — | — | — | 0.26 | — | 138 | ok | **pass** |

Other figures from the same steps:
- No step had a Nack, a reconnect or a join error.
- Every steady step delivered 100% of its ephemerals. The owner echoes each Ephemeral to its sender,
  so a room of N receives N copies (09 counts N).
- 2,000 idle clients joined through 64 parallel dials: join p50 96 ms, p99 398 ms; 20,013
  goroutines (10 per connection) and 2,014 fds.
- The load tool itself used 0.03–0.92 cores on the same machine.

**Reading the ladder.**
- **CPU per message falls as the rate rises, then levels off.** It is 1.0 ms at 505/s, 0.57 at
  3,000/s, and 0.47–0.49 from 6,000/s up. A lightly loaded Go node pays scheduler wake-ups for
  each small batch of work.
- The night's runs (Appendix A) showed the same direction from the other side. On a CPU-starved
  box they measured 0.29–0.52 ms, lower than here, because a starved node handles more work per
  wake-up. Appendix A's guess that a quiet box would measure lower was wrong.
- **The latency limit comes before the CPU limit.** steady-1000 broke p99 at 2.9 cores, while
  burst-500 ran 4.6 cores and passed. So for steady traffic the first limit is latency, not cores.
  steady-1000 was not quiet (load1 12.3 at its start), and the cause is not profiled. A likely
  suspect is the Runtime's one mutex across all rooms (CLAUDE.md gotchas), which Broadcast also
  takes.

## 4. Many classes at once (09's rates)

| | many-40: 40 rooms × 25 | many-200: 200 rooms × 25 |
|---|---|---|
| load1 at start | 9.5 (not quiet: decaying from many-200) | 6.8 (near the baseline) |
| Offered | 6.7 commits/s; ≈ 5,170 messages/s to deliver | 33 commits/s; ≈ 25,800 messages/s |
| Delivered | **5,173 /s (all)** | **7,824 /s (30%)**: 608 Events/s, 7,216 Ephemerals/s |
| Node CPU | **2.83 cores, 0.548 ms per message** | 4.05 cores, 0.517 ms per message |
| commit→ack p50 / p99 / max | **19 / 380 / 664 ms** | 1,059 / 12,614 / 33,763 ms |
| delivery p50 / p99 | 19 / 367 ms | 2,963 / 73,383 ms |
| Nacks | 0 | 5,958 `UNAVAILABLE` of 11,982 commits (49.7%: the 5 s RPC timeout) |
| Reconnects, relay FROZEN/LIVE | 0, 0 | 197, 4,803 / 4,803 |
| Memory | 156 KiB/conn; peak RSS 341 MiB | 138 KiB/conn after joins; RSS grew to 2.9 GB as queues built |
| Gap check and log audit | **pass**: 1,189 commits in the log, all acked, each once | **pass**: 9,040 in the log; all 6,126 acked commits present once; 2,914 Nacked commits landed anyway (allowed for a timeout Nack); 151 events no client had reached at the end |
| Result | **every limit met** | Nack rate, p99, RSS limits broken |

Under the overload the node degraded in the designed order. Ephemerals were dropped first (70% of
them). Commits queued and were then Nacked at the RPC timeout, and the relays froze and resumed.
The audit found every acked commit in the log once, and no commit at two `room_seq`s. Another
session's 1-core test ran during minutes 2–6 of many-200. The node's own CPU stayed at 3.7–4.4
cores in every minute, so the run is kept as it is. Its CPU per message rose from 0.36–0.42 ms in
minutes 1–3 to 0.59–0.86 ms in minutes 4–6, as the deliveries fell.

**The capacity figure.** many-40 is 1,000 connections, ≈ 32 classes of 31, within every limit on
2.83 cores. The sizing in §8 uses its 0.548 ms per message.

## 5. Where the CPU goes, and the levers

Today each member holds its own Subscribe and SubscribeEphemeral stream to the owner. **Every
delivered message is therefore owner work per member**:
- a Tail or ephemeral-tail wake;
- a protobuf marshal and a gzip'd Connect stream message (the gateway's RPC client accepts gzip, and
  the handler compresses every message);
- an HTTP/2 frame over loopback, a decode on the gateway, and a WebSocket write.

A 30 s CPU profile (of the DynamoDB-backed node in §6; the stream path is the same code) shows:
- 19% of CPU under Connect's per-message gzip; `flate.(*compressor).reset` alone is 11%;
- 27% in syscalls, 17% in the AWS SDK, and the rest in the Connect/HTTP/2 stream and WebSocket
  write paths.

**Lever 1: the per-(gateway, room) fan-out** ([09](09-cost.md) §5 #2, [05](../05-design-gateway.md)
§12). One owner stream per gateway and room instead of per member. That leaves only the WebSocket
write per member. It is not built, so its gain is not measured. That is why the sizing below is an
upper bound for the recommended design.

**Lever 2: no gzip on the owner RPC.** An A/B with `connect.WithCompressMinBytes(1 << 20)` on the
owner handler (an overlay build, not a PR):
- 10 rooms × 25 at 09's rates, memory store, 60 s each, alternating;
- on a **loaded** box (load1 45–101, during another session's heavy runs), so not a quiet number.

| Run | gzip | Node cores | CPU ms/msg | ack p99 ms | Audit |
|---|---|---:|---:|---:|---|
| A1 | on (today) | 0.34 | 0.290 | 2,648 | pass |
| B1 | off | 0.21 | 0.165 | 1,913 | pass |
| A2 | on | 0.31 | 0.265 | 3,831 | pass |
| B2 | off | 0.24 | 0.183 | 2,169 | pass |

That is **35–40% less CPU per message** without gzip. Internal messages are 50–400 B on loopback or
in-VPC, so compression saves little traffic. A quiet rerun should confirm the size of the gain
before 09 counts it.

## 6. With DynamoDB: requests and CPU (DynamoDB Local)

The setup:
- the DynamoDB-wired aether-node from #152 (`fbb60b0`);
- our own DynamoDB Local (in memory, telemetry off);
- one room of 30 at 2 commits/s and 11 ephemerals/s (10 cursors + presence), 100 s;
- a request-counting proxy between the two.

Steady rates, over 70 s:

| Operation | Per second | Per commit or message |
|---|---:|---|
| Query, strongly consistent (Tail log read) | 59.1 | **29.6 per commit: one per Subscribe stream per wake** |
| GetItem (`Current()`, owner lookup) | 13.0 | 1 per Commit and per Broadcast |
| UpdateItem (`Claim`) + membership heartbeat | 14.0 | 1 per Commit and per Broadcast, + 1/s |
| TransactWriteItems (Append) | 1.97 | 1 per commit |

**Read cost therefore scales with connections, not rooms.** At this test's rate that is 212,760
strong reads per class-hour. 09 §3.1's model of the same per-stream reads, at its 10 commits per
class-minute, is 47,272 RRU per class-hour: 31 streams × (600 commit wakes + 925 idle ticks). 09
§3.1 now carries these counts as measured.

**CPU.** load1 was 10.7 at the start, so this is not a quiet figure. The node used 0.38 cores and
0.99 ms per message. The two soaks (§7) ran the same rates in the same minutes (06:25–06:30, load1
6–14): the memory store used 0.31 cores and 0.80 ms per message, and the DynamoDB node 0.49 cores
and 1.26 ms. So DynamoDB adds **25–60% CPU per message**. The extra is the SDK calls above: a lease
write and an owner lookup for every ephemeral, and a log Query per member per commit. These are 09 §5 risks 1–2 and §4 #15, so
their fixes cut CPU as well as DynamoDB cost. DynamoDB Local is a JVM on the same box, not
in-region DynamoDB, so **latency figures with DynamoDB are not production figures**.

## 7. The long class (soak)

Two soaks ran side by side, 06:24:36–08:07:57, each one room of 30 for 1 h 43 min:
- the **memory store**, node `1c2c979`;
- **DynamoDB Local**, the DynamoDB-wired node from #152 (`fbb60b0`).

The rates were 2 commits/s, 10 cursor ephemerals/s and a presence beat per client every 30 s:
4 × 09's commit rate and 2 × its ephemeral rate. They were light (≈ 0.3 cores each, no lock). A row
was written every 10 s.

**Not quiet.** Other sessions' heavy runs and crash tests shared the machine for most of the soak.
load1 averaged 6–66 per 20 minutes, and some process held the heavy lock 78% of the time while
load1 was ≥ 24. So delay is read per load band, and the memory figures are the reliable part.

| | Memory store | DynamoDB Local |
|---|---|---|
| Commits | 12,360, all acked | 12,360: 11,316 acked, 1,047 Nacked `UNAVAILABLE` |
| RSS after warm-up (10 min) | 90.0 → 92.5 MiB; peak 112 MiB | 45.4 → 96.0 MiB; peak 114 MiB |
| RSS slope after warm-up (whole; first half, second half) | 9.1 MiB/h (3.0; 15.8) | 3.4 MiB/h (25.4; −3.4) |
| Go heap slope (whole; halves) | 5.2 MiB/h (2.7; 6.9) | 0.7 MiB/h (14.8; −0.9) |
| Goroutines | 313–316 the whole run | 334–373 |
| Node CPU | 0.21 cores; 104 ms per commit; **0.53 ms per message** (0.40–0.72 per 20 min) | 0.32 cores; 161 ms per commit; **0.98 ms per message** (0.74–1.18) |
| commit→ack p50 by load1 band: < 8 / 8–24 / ≥ 24 | **7 / 10 / 26 ms** | **49 / 73 / 285 ms** |
| commit→ack p99 (worst 10 s interval) by band | 307 ms / 810 ms / 4.2 s | 1.5 s / 2.3 s / 12.6 s |
| Gap check and log audit | **pass**: 12,360 in the log, each acked commit once | **pass**: 11,357 in the log, all 11,316 acked commits once; 41 Nacked commits landed (allowed for a timeout Nack) |

**Memory: no leak signal over 1.5 h.** The memory node's RSS rose 2.5 MiB in 1.5 h. Its heap
held at 41–55 MiB, and its goroutines never moved from 313–316. The heap's slope grew from 2.7 to
6.9 MiB/h between the halves, so the memory store is not proved flat. It does keep the whole log in
memory: 12,360 events of ≈ 300 B is ≈ 4 MiB, about the rise measured. The DynamoDB node holds no
log. Its RSS climbed back after early swapping (45 MiB at warm-up end), then went flat: −3.4 MiB/h
in the second half.

**Delay depends on the load.** At load1 < 8 the memory node acked a commit in 7 ms at p50. The
DynamoDB node took 49 ms, with DynamoDB Local's JVM on the same box.

**The DynamoDB Nacks are not counted as a failure yet.** Every one of the 1,047 came in a 10 s
interval with load1 ≥ 40: 06:31–07:04 and 07:45–07:55, during other sessions' heavy slots. There
were none at load1 < 24. A quiet rerun has to repeat them before they count. The audit found no
lost or doubled commit.

## 8. Derived figures and sizing (extrapolation)

| Figure | Value | From |
|---|---|---|
| CPU per delivered message | **0.47–0.57 ms** at ≥ 3,000 msg/s (0.548 at 09's rates); 0.29 in a 300-member room; 1.0 at 505 msg/s | §3, §4 |
| CPU per class of 31 at 09's rates | 160.2 msg/s × 0.548 ms = **0.088 cores** | 31 × (10/60 + 5) messages/s |
| CPU per 1,000 idle connections | 0.12–0.13 cores (Tail ticks, pings) | idle-1000/2000 |
| Memory per connection | **138–166 KiB** at 500–5,000 connections; 295–348 KiB at 100 (fixed costs spread thin) | §3, §4 |
| Memory per class of 31 | ≈ 4.2–5 MiB, plus room state (the memory store also keeps the log; DynamoDB does not) | × 31 |
| Goroutines, fds per connection | 10, 1 | idle-2000 |

| Node | CPU budget (60%) | Classes of 31 | Connections | Memory at that count (+ base RSS ≈ 12 MiB) |
|---|---:|---:|---:|---:|
| c7g.large (2 vCPU, 4 GiB) | 1.2 cores | 13.7 | ≈ 420 | ≈ 70–80 MiB |
| **c7g.xlarge (4 vCPU, 8 GiB)** | 2.4 cores | **27.3** | **≈ 850** | ≈ 125–150 MiB |
| 09's old assumption (c7g.xlarge) | 2.4 cores | 258 | 8,000 | — |

Notes:
- **Graviton is not EPYC.** These rows assume a Graviton3 vCPU does the work of one of the VM's
  vCPUs. That is unmeasured.
- **The latency limit (§3) may bind before 60% CPU** on a bigger node. The runs met the p99 limit
  at 5,173 messages/s (many-40, ≈ 32 classes of 31) and broke it at 5,942 (steady-1000). 27.3
  classes is ≈ 4,400 messages/s.
- **27.3 is CPU-bound, and an upper bound for today's code on real DynamoDB.** The Runtime holds
  one node-wide mutex across the lease `Claim` and the log `Append`, and Broadcast holds it across
  its `Claim` too. That caps a node's rate across all its rooms near 1 / (store latency × calls
  under the lock), whatever the CPU. These runs had store latency of about 1–5 ms (memory, and
  DynamoDB Local on the same box). At 27.3 classes the lock is taken ≈ 140 times a second (≈ 137
  Broadcasts and 4.6 commits, each with a conditional write under it), so at a few ms per real
  DynamoDB call it would be busy most of the time (*extrapolation*). The figure holds only once
  the lock is per room, and it has not been measured at real DynamoDB latency.
- **The ephemeral tier is 97% of the messages** (155 of 160). Capping r_e at 2/s (09 §4 #14) cuts
  the CPU per class by ≈ 58%, and the node count with it.

## 9. Cost

09 now uses this capacity: **12 / 57 / 276 nodes at 200 / 1,000 / 5,000 classes** (was 3 / 6 / 30).
- Compute (dedicated) is **$583 / $1,671 / $6,963** a month (was $366 / $438 / $1,018).
- The recommended totals are **$1,391 / $4,827 / $21,060** (was $1,161 / $3,447 / $14,708).

The arithmetic is in 09 §1 and §3.3. The **"was" columns there keep the 8,000 figures**, so the
change is visible. The figures are an upper bound for the recommended design (§5, lever 1). With
gzip off on the owner RPC (lever 2), the 1,000-class fleet would drop to ≈ 36 nodes (≈ −$500/mo),
if a quiet rerun confirms the 35%.

## 10. Rerun

From the repo root (needs Go, jq, Linux `/proc`). Run it **under the heavy lock**, with the machine
otherwise idle. The log audit, the series CSV, presence beats and `scripts/soak.sh` are in #146;
the ladder on main today runs without the audit.

```bash
flock /tmp/dreambox-heavy.lock nice -n 10 scripts/capacity-check.sh      # the ladder, ~6 min
# 09's rates, many classes on one node:
flock /tmp/dreambox-heavy.lock env CLIENTS=1000 ROOMS=40 DURATION=3m DRAIN=30s \
  COMMITS_PER_MIN=0.4 EPH_PER_SEC=0.167 PRESENCE_EVERY=30s SAMPLE_EVERY=10s WARMUP=30s \
  scripts/soak.sh
# the long class (light): 1 room x 30, 2 commits/s, 10 cursors/s, presence every 30 s
DURATION=2h scripts/soak.sh
```

`STEPS='steady-100 burst-100'` runs a subset; `OUT=dir` keeps the per-step JSON, the node logs and
the series CSV; `AETHER_NODE_BIN` points at another node build. The machine block each script prints
first (load average, PSI, swap) says how much to trust the rest. **Rerun on a quiet c7g.xlarge**,
with DynamoDB in-region, before §8 goes into a budget.

## Appendix A. The overloaded runs of 2026-12-24/25 (superseded)

These ran on the same VM at load average 90–130 (PSI cpu `some` 83–88%, swap 88–97% full).
- **Node and tool:** aether-node from #74 at `aa3fe31` (run A) and `0de9598` (run B), driven by
  aether-load `6cd02d6`, #116's first head.
- **What that tool did not check:** it had no room ledger and no log audit. The runs checked that
  every client saw `room_seq` gap-free, with no duplicate and no reorder. They did **not** check
  whether a commit was lost or applied twice: busy-300 ended with 244 commits unacked, and nothing
  looked for them in the log.

Run A, latency in ms:

| Step | Commits/s | Delivered/s | ack p50 | ack p99 | Err % | Behind | KiB/conn | Cores | CPU ms/msg | Result | Run B ack p99 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|
| steady-100 | 3 | 505 | 31 | 431 | 0 | 0 | 264 | 0.22 | 0.44 | pass | 493 (pass) |
| steady-500 | 17 | 1,871 | 1,886 | 5,946 | 0.3 | 0 | 150 | 0.70 | 0.38 | p99 | 6,772 |
| busy-300 | 10 | 2,212 | 15,018 | 32,792 | 54.6 | 18,812 | 161 | 0.68 | 0.31 | p99, err, behind | 32,738 |
| burst-100 | 100 | 933 | 1,499 | 1,812 | 0 | 0 | 287 | 0.34 | 0.37 | p99 | 781 (pass) |
| busy-burst-300 | 296 | 3,166 | 14,856 | 26,928 | 0 | 0 | 182 | 1.05 | 0.33 | p99 | 29,509 |
| idle-1000 / idle-2000 | — | — | — | — | — | — | 142 / 128 | 0.04 / 0.06 | — | pass | (pass) |

The node got only 0.7–1.0 cores, whatever it asked for, so latency there was the machine's.
- **The memory figures hold:** 128–161 KiB per connection, against 138–166 above.
- **The CPU per message was lower than the quiet measurement** (0.29–0.52 against 0.47–0.57 ms),
  because a starved node batches more per wake-up (§3).
- **Leaks.** In separate 500-client runs, goroutines went 9 → 5,319 → 12 and fds 11 → 513 → 13
  within 2 s of the clients leaving. They were back to exactly 9 and 11 two minutes later.
