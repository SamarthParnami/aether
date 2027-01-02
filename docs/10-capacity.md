# 10 — One-node capacity

> Status: **measured on 2027-01-02** on a shared 8-vCPU cloud VM with hardly anything else running, and next to it the
> first check of 2026-12-25. The node is aether-node of main at `27eba2e`, the load tool is `aether-load` of
> the same commit. **Where this differs from production:** an x86 VM stands in for a Graviton node; loopback,
> so no TLS, load balancer or second zone; the memory store, except in §6. Rows marked *extrapolation* are
> arithmetic on the measured figures.

[09](09-cost.md) sizes its nodes from this.

## 0. Headline

- **One node with 4 vCPUs carries about 18 classes of 31 (560 connections) at 60% CPU.** December's figure was
  27, and the assumption before that 8,000 connections.
- **It is not full then.** With 40 rooms of 25 (1,000 connections, as many messages as 32 classes of 31) it
  used 3.2 of its 4 vCPUs, refused no commit, and delivered every event and 99 to 100% of the cursors. That
  was the most we tried on 4 vCPUs.
- **The code has not become slower.** December's node needs as much CPU today as today's does. December's own
  run was made while other work kept the machine busy, and came out a third too low (§3).
- **Nothing was lost, doubled or out of order** in any of the runs, the overloaded ones included.
- **Delay: half of the commits are confirmed within 15 to 80 ms.** The slowest 1% take 0.3 to 2.3 s, and that
  says more about this machine than about the node: it stands still for a moment by itself, also when idle
  (§2). The limit of 1 s for them can only be checked on a machine of our own.
- **Compressing the messages between gateway and owner costs 14 to 23% of the CPU.** Without it the same node
  would carry about 26 classes (§5). Not changed here.

| | December 25 | January 2 |
|---|---|---|
| Classes of 31 on a c7g.xlarge at 60% CPU (*extrapolation*) | 27 (850 connections) | **18 (560 connections)** |
| 40 rooms of 25 on the whole machine (8 vCPUs, load tool included) | 2.83 cores, 0.55 ms of CPU a message | 4.1 to 4.4 cores, **0.79 to 0.85 ms** |
| the same with the node held to 4 vCPUs | not run | 3.1 to 3.2 cores, **0.62 ms** |
| December's node (`1c2c979`) on that day's machine, 40 rooms of 25 | 0.55 ms | 0.81 and 0.83 ms |
| commits confirmed, 40 rooms of 25: half within / 99% within | 19 ms / 380 ms | 31 to 84 ms / 0.9 to 1.7 s |
| 200 rooms of 25, three times too many | 30% of the messages delivered, 50% of the commits refused | 23% and 52% |
| Memory for each connection (500 to 2,000 of them) | 138 to 166 KiB | 136 to 177 KiB |
| Extra CPU with DynamoDB behind it | 25 to 60% | **none** |
| Lease writes of one class, 13 messages a second | 13 a second | **0.5 a second** |
| Nodes for 200 / 1,000 / 5,000 classes at once (09) | 12 / 57 / 276 | **18 / 84 / 417** |
| Recommended setup a month (09) | $1,391 / $4,827 / $21,060 | **$1,548 / $5,513 / $24,563** |

## 1. Method

**The tool.** `aether-load` opens N WebSocket clients over R rooms. Each signs in with dev auth, joins, and
then commits `kv_set` with a value of 256 bytes at a fixed rate, sends cursor ephemerals, and a presence beat
every 30 s. Each kind starts at a random moment, the same ones in every run.

| Figure | How |
|---|---|
| commit → ack | from sending to the client's own Event (the fan-out is the ack) |
| delivery | from sending to every other member's copy of that Event |
| delivered messages a second | Events and Ephemerals received by clients, over load and drain |
| errors | Nacks by reason, Error frames, commits not confirmed when the drain ends |
| gap check | every client gets every `room_seq` after its snapshot once and in order; no commit at two `room_seq`s, no two bodies at one. Otherwise the run fails |
| log audit | one reader per room reads its log from the owner along with the run, from the first event on. The run fails if the log has a hole, or lacks or doubles a commit that was confirmed |
| node | RSS and swap, Go heap and goroutines, and CPU time (`/proc/<pid>/stat`), over load and drain |

**Limits:** more than 1% of the commits refused, one not confirmed at the end, 99% of them not within 1 s,
more than 2 GiB of memory, a client that is behind at the end.

**Rates.** The runs with many classes use 09's: in a room of 25, 10 commits a minute and 5 ephemerals a second
in all (cursors and presence). That is 129 messages a second to deliver for a room of 25, and 160 for a class
of 31. The ladder (§4) has six times as many commits.

**Each run starts a fresh node**, waits until everything else on the machine has used less than half a core
for 15 s and the load average is under 1.5, and holds the machine's lock for heavy work. In the runs of a
minute and longer, everything else took 0.03 to 0.4 cores on average.

**4 vCPUs.** In most of the many-class runs the node is pinned to CPUs 0 to 3, so Go uses 4 as on a
c7g.xlarge, and the load tool to the other 4.

## 2. The machine, and how far to trust it

| | |
|---|---|
| CPU | 8 vCPUs of a shared cloud VM (AMD EPYC), no steal reported |
| Memory | 23.5 GiB, 12 GiB free; the node never swapped |
| Go | go1.26.12 linux/amd64 |
| When | 14:53 to 18:04 CET |

**CPU figures** repeat within about 10% (three runs of 40 rooms: 0.79, 0.82 and 0.85 ms a message).

**The slowest 1% do not.** A small probe ran next to the last runs: it sleeps for 20 ms and then does a fixed
bit of work that takes 0.3 ms. On the **idle** machine it woke up more than 50 ms late in 157 of 804 seconds,
once 0.57 s late, and the bit of work once took 0.29 s. So the VM itself stands still now and then. In the
thirds of the 10 s windows where that was least and most, the slowest 1% of the commits took 0.18 s and 0.59 s
(median of the windows). The stalls come at random: of two runs with 20 rooms one had 1.24 s, the other 0.68
s. All delays here are therefore upper bounds.

## 3. Many classes at once

**The node on 4 vCPUs.** Two runs where two figures are given.

| Rooms of 25 | Delivered a second | Cores | CPU a message | half within | 99% within |
|---:|---:|---:|---:|---:|---:|
| 10 | 1,292 | 1.58 | 1.22 ms | 18 ms | 0.27 s |
| 15 | 1,926 | 1.83 | 0.95 ms | 16 ms | 1.13 s |
| 20 | 2,583 | 2.32 / 2.10 | 0.90 / 0.81 ms | 25 / 15 ms | 1.24 / 0.68 s |
| 25 | 3,230 | 2.83 | 0.88 ms | 52 ms | 1.39 s |
| 30 | 3,875 | 2.92 / 2.83 | 0.76 / 0.73 ms | 62 / 36 ms | 2.35 / 1.18 s |
| 40 | 5,168 / 5,069 | 3.22 / 3.14 | 0.62 / 0.62 ms | 82 / 61 ms | 1.11 / 2.09 s |

Every event reached everybody, and 99 to 100% of the ephemerals did. No commit was refused, no client was
behind at the end, every audit passed.

**A message costs less the more there are:** 1.2 ms at 1,300 a second, 0.62 at 5,100. A node with little to do
wakes up for each message; a busy one finds several each time. So CPU use rises more slowly than the load, and
**60% CPU is not 60% of what the node can carry**.

**On all 8 vCPUs**, shared with the load tool (about one core of its own):

| Rooms of 25 | Delivered a second | Cores | CPU a message | half within | 99% within | Refused |
|---:|---:|---:|---:|---:|---:|---:|
| 40 (three runs) | 5,119 to 5,173 | 4.10 to 4.36 | 0.79 to 0.85 ms | 31 to 84 ms | 0.89 to 1.68 s | 0 |
| 40, December's node (two runs) | 5,151 and 5,164 | 4.19 and 4.28 | 0.81 and 0.83 ms | 38 and 50 ms | 0.88 and 1.64 s | 0 |
| 60 | 7,086 (91% of what was due) | 4.82 | 0.68 ms | 0.56 s | 3.6 s | 0 |
| 80 | 5,439 (53%) | 4.78 | 0.88 ms | 2.7 s | 5.4 s | 69% |
| 120 | 4,428 (29%) | 5.06 | 1.14 ms | 4.7 s | 14 s | 99% |
| 200 | 6,030 (23%) | 5.26 | 0.87 ms | 3.7 s | 26 s | 52% |

- **The edge is between 60 and 80 rooms.** From there on ephemerals are dropped, commits wait longer than the
  5 s the gateway gives them and are refused (`UNAVAILABLE`, so the SDK sends them again), and the node
  delivers less than it could. The log still had every confirmed commit once.
- **The same node, in December and today.** In December 40 rooms took 0.55 ms a message. The very same version
  takes 0.81 to 0.83 ms on today's quiet machine, and today's version 0.79 to 0.85. The likely reason is the
  one above, not proven: in December other work kept the CPUs busy (load average 9.5 at the start), the node
  was woken less often, and did more each time. December's overloaded runs had shown the same.

## 4. The ladder

`scripts/capacity-check.sh`, all 8 vCPUs, one run each, in December's order. In the steady steps every client
commits twice a minute and sends 0.17 ephemerals a second; in a burst every client commits once within the
same second.

| Step | Delivered a second, Dec → Jan | Cores, Dec → Jan | half within, Dec → Jan | 99% within, Dec → Jan |
|---|---:|---:|---:|---:|
| steady-100 | 505 → 505 | 0.51 → 0.95 | 12 → 16 ms | 0.27 → 0.28 s |
| steady-500 | 2,991 → 2,988 | 1.72 → 3.43 | 23 → 41 ms | 0.46 → 0.66 s |
| steady-1000 | 5,942 → 5,967 | 2.90 → 4.52 | 26 → 83 ms | 1.65 → 1.59 s |
| steady-2000 | not run → 4,672 (39%) | → 5.18 | → 1.4 s | → 3.3 s, 65% refused |
| busy-300 (one room) | 4,491 → 4,493 | 1.82 → 3.06 | 46 → 42 ms | 1.72 → 2.99 s |
| burst-100 | 2,372 → 1,993 | 1.63 → 6.06 | 15 → 326 ms | 0.10 → 0.68 s |
| burst-500 | 9,577 → 11,236 | 4.62 → 5.35 | 293 → 56 ms | 0.75 → 0.36 s |
| burst-1000 | 8,754 → 7,882 | 4.13 → 5.24 | 2.0 → 1.6 s | 2.5 → 2.9 s |
| burst-2000 | not run → 8,352 | → 5.29 | → 4.8 s | → 6.2 s |
| busy-burst-300 (one room) | 14,960 → 5,916 | 4.29 → 5.92 | 2.8 → 5.9 s | 4.9 → 7.7 s |
| idle-1000 / idle-2000 | | 0.12 / 0.26 → 0.22 / 0.44 | | |

- **The steps are short**, the bursts a second or two, so a single stall of the machine decides a burst.
  December's node on today's machine: burst-100 0.03 s, burst-500 3.2 s, steady-500 0.2 s in one run and 3.6 s
  in another (99% within). Read a trend into none of them.
- Every step passed the gap check and the log audit, and every commit was confirmed but for steady-2000's. In
  busy-burst-300, 235 connections were replaced while 300 people wrote at once in one room; each came back and
  lost nothing.
- **Memory:** 148 to 177 KiB a connection at 500 to 1,000 connections, 136 to 139 at 2,000; some 300 KiB at
  100, where the node's own weighs more. A class of 31 takes 4.5 to 5.5 MiB. 9 to 10 goroutines and one file
  descriptor a connection.

## 5. Where the CPU goes

A 30 s profile of 40 rooms of 25 on 8 vCPUs (shares overlap):

| | Share |
|---|---:|
| Compressing each message from owner to gateway (gzip) | 24% |
| Decompressing it in the gateway | 5% |
| Writing to the WebSockets, one write per member and message | 22% |
| System calls in all | 21% |
| Allocating and collecting memory | 8% |

Every member has two streams of its own from the owner, events and ephemerals. So each message is packed,
sent, unpacked and written once per member, also where gateway and owner are one process.

**Without gzip** (`connect.WithCompressMinBytes(1 << 20)` on the owner's handler, a trial build, runs in
turns):

| Rooms of 25 | with | without | less |
|---:|---:|---:|---:|
| 20, 4 vCPUs | 2.10 cores | 1.72 | 18% |
| 30, 4 vCPUs | 2.83 | 2.27 | 20% |
| 40, 4 vCPUs | 3.14 | 2.69 | 14% |
| 40, 8 vCPUs | 4.10 to 4.36 | 3.26 | 23% |

At 60% CPU that is about 26 classes of 31 on 4 vCPUs in place of 18. December measured 35 to 40% on a loaded
machine. What it would cost: the messages between gateway and owner get bigger, and between zones they are
paid for. Small ones gain little from gzip, but nobody has measured the bytes yet.

**One connection or eight.** The gateway has one HTTP/2 connection to each owner. A trial build with eight did
not help: 2.71 and 2.85 cores for 20 and 30 rooms on 4 vCPUs, against 2.10 to 2.32 and 2.83 to 2.92.

**One stream per gateway and room** in place of one per member ([09](09-cost.md) §5 #2) would pack, send and
unpack each message once per gateway. But 31 members spread over 84 nodes are on 26 different gateways, so by
itself it saves little. It helps if a room's members are sent to the same few gateways. Not built, so not
measured.

## 6. With DynamoDB

DynamoDB Local on the same machine, behind a proxy that counts the requests.

**What a node asks for, a second**, for one room of 30 at 2 commits and 11 ephemerals a second:

| | December 25 | January 2 | |
|---|---:|---:|---|
| `UpdateItem` | 14.0 | **1.0** | 0.5 renew the lease, 0.5 are the node's heartbeat. In December every message claimed the lease |
| `GetItem` | 13.0 | 10.8 | who owns the room, asked for four messages in five |
| `Query` | 59.1 | 61.5 | one per stream and commit: 30 members and the auditor |
| `TransactWriteItems` | 2.0 | 2.0 | one per commit |

Ten rooms of 25 at 09's rates: 5.7 `UpdateItem`, 40 to 44 `GetItem` for 52 messages sent, 108 `Query`, 1.6
`TransactWriteItems`. In the run without added delay 2 of its 196 commits were refused.

**CPU.** DynamoDB adds none that we could measure: 1.96 ms a message against 2.19 on the memory store for one
room, 1.50 to 1.63 against 1.77 for ten. December's 25 to 60% were the lease writes.

**Delay** with DynamoDB Local is that of a Java process on the same machine: half within 131 ms for one room,
0.14 to 0.22 s for ten. With 5 ms added to each call, ten rooms did no worse (143 against 218 ms). Before the
lock per room (#169) a slow store held up the whole node; now it does not.

**Forty rooms it cannot carry on this machine:** it took up to 5.7 cores with the proxy, answered 300 to 570
calls a second, and 35 to 43% of the commits were refused. That is the limit of DynamoDB Local, not of the
node. How a full node does against real DynamoDB is still to be measured.

## 7. The long class

SOAK

## 8. Sizing (*extrapolation*)

| Figure | Value | From |
|---|---|---|
| Messages to deliver for a class of 31 | 160 a second | 31 × (10/60 + 5) |
| What 4 vCPUs deliver at 60% CPU (2.4 cores) | ≈ 2,950 a second | between 20 rooms (2.21 cores) and 30 (2.87), §3 |
| **Classes of 31 on a c7g.xlarge at 60%** | **≈ 18 (560 connections)** | 2,950 / 160 |
| Without gzip | ≈ 26 | 2.27 cores at 30 rooms, 2.69 at 40, §5 |
| The most we saw it deliver | 32 classes' worth on 3.2 cores | 40 rooms of 25, §3 |
| Memory at 18 classes | ≈ 100 MiB, and the rooms' state | § 4 |

- **Why 60%.** With one zone of three lost, the others take half as much again, and it leaves room for the
  rush at the full hour. By these figures the node then still has something left, because CPU use rises more
  slowly than the load.
- **Graviton is not EPYC.** This takes a Graviton3 vCPU to do the work of one of this VM's. Not measured.
- **A busier class costs more.** Ephemerals are 97% of the messages. At 2 a second per class and not 5, a node
  carries more than twice as many classes.
- **The prod overlay** (`infra/k8s/overlays/prod`) scales on 60% of 1 vCPU requested per pod, up to 24 pods:
  about 4 or 5 classes a pod and 110 in all. To be raised before more are expected.

## 9. Cost

09 uses this: 18 / 84 / 417 nodes for 200 / 1,000 / 5,000 classes at once, and $1,548 / $5,513 / $24,563 a
month for the recommended setup. Without gzip it would be 60 nodes at 1,000 classes, $580 a month less
compute.

**Before a budget is made from this**, the many-class runs of §3 should be repeated on a c7g.xlarge of its own
with DynamoDB in the same region. That settles the three things this machine cannot: the Graviton CPU, the
slowest 1%, and a full node on the real store.

## 10. Run it again

```bash
scripts/capacity-check.sh                                                        # the ladder
# many classes at 09's rates, here 20 rooms of 25:
CLIENTS=500 ROOMS=20 DURATION=2m DRAIN=30s COMMITS_PER_MIN=0.4 EPH_PER_SEC=0.167 \
  PRESENCE_EVERY=30s WARMUP=30s scripts/soak.sh
DURATION=1h scripts/soak.sh                                                      # the long class
```

To hold the node to 4 vCPUs, point `AETHER_NODE_BIN` at a script that does `exec taskset -c 0-3 aether-node
"$@"`, and start `soak.sh` with `taskset -c 4-7`. `STEPS='steady-100 burst-100'` runs a part of the ladder,
`OUT=dir` keeps the reports. Look at the load average before you believe a figure: a busy machine makes the
node look cheaper than it is.
