# 10 — One-node capacity

> Status: **measured on 2027-01-02** on a shared 8-vCPU cloud VM, and next to it the first check of 2026-12-25.
> The node is aether-node of main at `27eba2e`, the load tool is `aether-load` of the same commit.
> **Good enough to compare versions and to plan roughly, not to set a budget** (§2, §9). Where this differs
> from production: one node, which is its own only gateway; an x86 VM in place of a Graviton node; loopback,
> so no TLS, load balancer or second zone; the memory store, except in §6. Rows marked *extrapolation* are
> arithmetic on the measured figures.

[09](09-cost.md) sizes its nodes from this.

## 0. Headline

- **One node with 4 vCPUs carries about 18 classes of 31 (560 connections) at 60% CPU.** December's figure was
  27, and the assumption before that 8,000 connections. 18 is the careful end: the machine counts some of its
  host's time as the node's, and without that it could be as many as 32 (§2). In a real fleet it may also be
  fewer, because there a class is spread over many gateways (§8).
- **It can carry more than that.** With 40 rooms of 25 (1,000 connections, as many messages as 32 classes of
  31) the node used 3.2 of its 4 vCPUs, refused no commit, and delivered every event and 99 to 100% of the
  ephemerals. That was the most we tried on 4 vCPUs.
- **Delay is the weak side.** Half of the commits are confirmed within 15 to 80 ms, but 7 of the 9 runs on 4
  vCPUs broke the tool's limit of 1 s for the slowest 1%. This machine stands still now and then by itself,
  and the node's own load plays a part too; they cannot be told apart here (§2).
- **The code is not slower than in December.** Run in turns today, December's node and today's take the same CPU
  for steady classes, and today's gets through one big burst sooner (§4). Both take about half as much again as
  December's run showed, and we do not know which of the two days is nearer to a real server.
- **No confirmed commit was lost, and none came twice or out of order,** in the overloaded runs either.
- **Compressing the messages between gateway and owner costs 14 to 26% of the CPU.** Without it the same node
  would carry about 26 classes (§5). Not changed here.
- **A full node has not run on DynamoDB yet.** DynamoDB Local on the same machine was too slow for that (§6).

| | December 25 | January 2 |
|---|---|---|
| Classes of 31 on a c7g.xlarge at 60% CPU (*extrapolation*) | 27 (850 connections) | **18 (560 connections)**, up to 32 without the host's time |
| 40 rooms of 25 on the whole machine (8 vCPUs, load tool included) | 2.83 cores, 0.55 ms of CPU a message | 4.1 to 4.4 cores, **0.79 to 0.85 ms** |
| the same with the node held to 4 vCPUs | not run | 3.1 to 3.2 cores, **0.62 ms** |
| December's node (`1c2c979`) on that day's machine, 40 rooms of 25 | 0.55 ms | 0.81 and 0.83 ms |
| commits confirmed, 40 rooms of 25: half within / 99% within | 19 ms / 380 ms | 31 to 84 ms / 0.9 to 1.7 s |
| 200 rooms of 25, far too many | 50% of the commits refused | 52% |
| Memory for each connection (500 to 2,000 of them) | 138 to 166 KiB | 136 to 177 KiB |
| Extra CPU with DynamoDB behind it, one class | 25 to 60% | 39% in an hour side by side, none in the short runs (§6) |
| Lease writes of one class, 13 messages a second | 13 a second | **0.5 a second** |
| Nodes for 200 / 1,000 / 5,000 classes at once (09) | 12 / 57 / 276 | **18 / 84 / 417** |
| Recommended setup a month (09) | $1,391 / $4,827 / $21,060 | **$1,548 / $5,529 / $24,951** |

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

**Each run starts a fresh node** and waits until everything else on the machine has used less than half a core
for 15 s and the load average is under 1.5. Three runs did not: 60 and 120 rooms on 8 vCPUs and one steady-500
of December's node began in the wake of another run, at a load average of 6 to 7. Whether something else ran
*during* a run we cannot tell (§2).

**4 vCPUs.** In most of the many-class runs the node is pinned to CPUs 0 to 3, so Go uses 4 as on a
c7g.xlarge, and the load tool to the other 4.

## 2. The machine, and how far to trust it

| | |
|---|---|
| CPU | 8 vCPUs of a shared cloud VM (AMD EPYC). It reports no steal |
| Memory | 23.5 GiB, 12 GiB free; the node never swapped |
| Go | go1.26.12 linux/amd64 |
| When | 14:53 to 19:22 CET. The VM was restarted twice since December's run |

**The machine stands still now and then, and does not say so.** A small probe slept for 20 ms and then did a
fixed bit of work of 0.3 ms, over and over. On the **idle** machine it woke up more than 50 ms late in one
second out of five, once 0.57 s late, and the bit of work once took 0.29 s. The host gives the CPU to somebody
else meanwhile.

**So the CPU figures are upper bounds.** The time the host takes away is charged to the process that was
running. In the runs on 4 vCPUs the node and the load tool together come to 1.2 to 1.5 times what the machine
as a whole counts as used. If the node has its share of that, it really used 1.7 cores with 20 rooms and 2.3
to 2.4 with 40, and not 2.2 and 3.2. Then 60% CPU would be 40 rooms, or 32 classes. How much falls on the node
cannot be seen from inside the VM.

**And so are the delays.** In the third of the 10 s windows in which the machine was calmest, the slowest 1%
of the commits took 0.18 s, in the worst third 0.59 s (medians). But the node has a part in it as well:
without gzip, in turns and on no calmer a machine, they took half as long in all three pairs (§5), and they
grow with the load.

**How well figures repeat:** 40 rooms on 8 vCPUs within 10% (0.77 to 0.85 ms a message in four runs), 20 and
30 rooms on 4 vCPUs within 10%, steady-500 with December's node only within 28% (2.85 and 3.65 cores).

## 3. Many classes at once

**The node on 4 vCPUs.** Two runs where two figures are given.

| Rooms of 25 | Delivered a second | Cores | CPU a message | half within | 99% within | Limit of 1 s |
|---:|---:|---:|---:|---:|---:|---|
| 10 | 1,292 | 1.58 | 1.22 ms | 18 ms | 0.27 s | kept |
| 15 | 1,926 | 1.83 | 0.95 ms | 16 ms | 1.13 s | broken |
| 20 | 2,583 | 2.32 / 2.10 | 0.90 / 0.81 ms | 25 / 15 ms | 1.24 / 0.68 s | broken / kept |
| 25 | 3,230 | 2.83 | 0.88 ms | 52 ms | 1.39 s | broken |
| 30 | 3,875 | 2.92 / 2.83 | 0.76 / 0.73 ms | 62 / 36 ms | 2.35 / 1.18 s | broken twice |
| 40 | 5,168 / 5,069 | 3.22 / 3.14 | 0.62 / 0.62 ms | 82 / 61 ms | 1.11 / 2.09 s | broken twice |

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
| 60 | 7,086 (92% of all that was due) | 4.82 | 0.68 ms | 0.56 s | 3.6 s | 0 |
| 80 | 5,439 (58%) | 4.78 | 0.88 ms | 2.7 s | 5.4 s | 69% |
| 120 | 4,428 (30%) | 5.06 | 1.14 ms | 4.7 s | 14 s | 99% |
| 200 | 6,030 (27%) | 5.26 | 0.87 ms | 3.7 s | 26 s | 52% |

- **The edge is between 40 and 60 rooms.** At 60 one ephemeral in twelve was dropped and half of the commits
  took over half a second. From 80 on commits wait longer than the 5 s the gateway gives them and are refused
  (`UNAVAILABLE`, so the SDK sends them again), and the node delivers less than it could. The log still had
  every confirmed commit once.
- **The same version, in December and today.** In December 40 rooms took 0.55 ms a message on 2.83 cores. That
  very version takes 0.81 and 0.83 ms today, and today's version 0.79 to 0.85, in turns. So the difference is
  not the code. What it is we do not know: the VM was restarted twice in between, and how much of its host's
  time it charges can change from day to day.

## 4. The ladder

`scripts/capacity-check.sh`, all 8 vCPUs, one run each, in December's order. In the steady steps every client
commits twice a minute and sends 0.17 ephemerals a second; in a burst every client commits once within the
same second.

| Step | Delivered a second, Dec → Jan | Cores, Dec → Jan | half within, Dec → Jan | 99% within, Dec → Jan |
|---|---:|---:|---:|---:|
| steady-100 | 505 → 505 | 0.51 → 0.95 | 12 → 16 ms | 0.27 → 0.28 s |
| steady-500 | 2,991 → 2,988 | 1.72 → 3.43 | 23 → 41 ms | 0.46 → 0.66 s |
| steady-1000 | 5,942 → 5,967 | 2.90 → 4.52 | 26 → 83 ms | 1.65 → 1.59 s |
| steady-2000 | not run → 4,672 (47%) | → 5.18 | → 1.4 s | → 3.3 s, 65% refused |
| busy-300 (one room) | 4,491 → 4,493 | 1.82 → 3.06 | 46 → 42 ms | 1.72 → 2.99 s |
| burst-100 | 2,372 → 1,993 | 1.63 → 6.06 | 15 → 326 ms | 0.10 → 0.68 s |
| burst-500 | 9,577 → 11,236 | 4.62 → 5.35 | 293 → 56 ms | 0.75 → 0.36 s |
| burst-1000 | 8,754 → 7,882 | 4.13 → 5.24 | 2.0 → 1.6 s | 2.5 → 2.9 s |
| burst-2000 | not run → 8,352 | → 5.29 | → 4.8 s | → 6.2 s |
| busy-burst-300 (one room) | 14,960 → 5,916 | 4.29 → 5.92 | 2.8 → 5.9 s (Jan: of 169 of the 300) | 4.9 → 7.7 s (Jan: of 169 of the 300) |
| idle-1000 / idle-2000 | | 0.12 / 0.26 → 0.22 / 0.44 | | |

- **The steps are short**, the bursts a second or two, so a single stall of the machine decides a burst.
  Three more runs each, in turns with December's node, and the single ones from before: 99% of the commits
  were confirmed within

  | | December's node | today's |
  |---|---|---|
  | burst-100 | 0.03, 0.28, 0.88, 1.50 s | 0.04, 0.21, 0.29, 0.68 s |
  | burst-500 | 1.47, 1.49, 2.23, 3.20 s | 0.36, 1.18, 1.66, 4.79 s |
  | busy-burst-300: until everybody had everything | 10.6, 14.4, 15.3 s; in the last one 205 of 300 refused | 2.3, 6.2, 7.1, 8.5 s, none refused |

- **300 people who write at once in one room:** today's node is done sooner, but 101 to 287 of the 300
  connections were replaced in a run, where December's replaced 0 to 6. Most likely because the log keeps only
  a room's last 200 to 300 events by now: who is further behind than that is sent a fresh copy of the room.
  Each came back by itself and lost nothing. The tool takes no delay for a commit that is confirmed by such a
  copy, so the list shows when everybody had everything. By that measure December's own run took 6.0 s and
  today's first one 8.5 s.
- Every step passed the gap check and the log audit, and every commit of today's node was confirmed but for
  steady-2000's.
- **Memory:** 148 to 177 KiB a connection at 500 to 1,000 connections, 135 to 139 at 2,000; some 300 KiB at
  100, where the node's own weighs more. A class of 31 takes 4.1 to 5.4 MiB. 9 to 10 goroutines and one file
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

Against the earlier runs with gzip it is 16 to 26% on 4 vCPUs, so **14 to 26%** in all. The slowest 1% of the
commits took half as long without it: 0.34 against 0.68 s with 20 rooms, 0.54 against 1.18 with 30, 1.02
against 2.09 with 40. At 60% CPU that is about 26 classes of 31 on 4 vCPUs in place of 18. December measured
35 to 40% on a loaded machine. Against it stand bigger messages between gateway and owner, which are paid for
between zones; 09 counts them uncompressed already, so its figures would not go up.

**One connection or eight.** The gateway has one HTTP/2 connection to each owner. A trial build with eight
(made from main with #212 in it) took 2.71 cores with 20 rooms in place of 2.10 and 2.32, and 2.85 with 30 in
place of 2.83 and 2.92. So one connection is not what holds the node back, and **messages spread over more
connections cost more**, at least when there are few of them. That matters for a fleet (§8).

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
| `GetItem` | 13.0 | 10.6 | who owns the room, asked for four messages in five |
| `Query` | 59.1 | 61.5 | one per stream and commit: 30 members and the auditor |
| `TransactWriteItems` | 2.0 | 2.0 | one per commit |
| `Scan` | not noted | 2.0 | the list of nodes; every 0.5 s in dev mode, every 2 s in production |

Ten rooms of 25 at 09's rates: 5.7 `UpdateItem`, about 40 `GetItem` for 52 messages sent, 108 `Query`, 1.6
`TransactWriteItems`. In the run without added delay 2 of its 196 commits were refused.

**CPU.** Not settled. In the long class (§7), side by side for an hour, a message took 39% more with DynamoDB
behind the node: 2.05 against 1.48 ms. In the short runs, one after the other, it took none more: 1.96 against
2.19 ms for one room, 1.50 and 1.63 against 1.77 for ten. The hour weighs more. December had 25 to 60%.

**Delay** with DynamoDB Local is that of a Java process on the same machine: half within 131 ms for one room,
0.14 to 0.22 s for ten. With 5 ms added to each call, ten rooms did no worse (143 against 218 ms). Before the
lock per room (#169) a slow store held up the whole node; now it does not.

**Forty rooms it cannot carry on this machine:** it took up to 5.7 cores with the proxy, answered some 500
calls a second, and 35 to 43% of the commits were refused. Most likely that is the limit of DynamoDB Local and
not of the node, but it means that **a full node on DynamoDB is still to be measured**.

## 7. The long class

One room of 30 for an hour, on the memory store and on DynamoDB Local side by side, at 2 commits and 11
ephemerals a second: twelve times 09's commits and twice its ephemerals. December's ran for 1 h 43 min next to
other heavy work.

| | Memory store, Dec → Jan | DynamoDB Local, Dec → Jan |
|---|---|---|
| Commits refused | 0 of 12,360 → 0 of 7,200 | 1,047 of 12,360 → **3 of 7,200**, all in the first minute |
| Memory (RSS) after 10 min and at the end (Jan: median of the 2 minutes around minute 10 and 59) | Dec 90 and 93 MiB, Jan 93 and 92 | Dec 45 and 96 MiB, Jan 95 and 96 |
| Growth of the memory after 10 min | 9.1 → 0.8 MiB an hour | 3.4 → 2.5 MiB an hour |
| Growth of the Go heap after 10 min | 5.2 → 2.6 MiB an hour | 0.7 → 3.5 MiB an hour |
| Goroutines | 313 to 316 → 287 to 315 | 334 to 373 → 307 to 370 |
| CPU a message | 0.53 → 1.48 ms | 0.98 → 2.05 ms |
| half within / 99% within, over the whole hour | 14 ms / 0.27 s | 84 ms / 0.97 s |

- **No sign of a leak in an hour:** the memory stays where it is after ten minutes. The heap moves by a few
  MiB either way.
- **December's refused commits were most likely the busy machine** and the old node's lease write for every
  message. With today's node on a quieter one there are three, all in the first 40 seconds.
- Every commit that was confirmed is in the log once, on both. All limits were kept.

## 8. Sizing (*extrapolation*)

| Figure | Value | From |
|---|---|---|
| Messages to deliver for a class of 31 | 160 a second | 31 × (10/60 + 5) |
| What 4 vCPUs deliver at 60% CPU (2.4 cores) | ≈ 2,950 a second | between 20 rooms (2.21 cores) and 30 (2.87), §3 |
| **Classes of 31 on a c7g.xlarge at 60%** | **≈ 18 (560 connections)**; 17 to 19 by which runs one takes | 2,950 / 160 |
| The same without the host's time in the CPU figures | up to 32 | §2 |
| Without gzip | ≈ 26 | 2.27 cores at 30 rooms, 2.69 at 40, §5 |
| The most we saw it deliver | 32 classes' worth on 3.2 cores | 40 rooms of 25, §3 |
| Memory at 18 classes | 160 to 190 MiB with the memory store | peak of the runs with 20 rooms |

What can move it, apart from the host's time:

- **A fleet costs more than one node.** Here all members of a room were on one gateway, which was the owner as
  well, and everything went over one connection. Among 84 nodes the 31 of a class are on 26 gateways, and each
  node talks to many owners. Messages then travel in small batches, and a message in a small batch costs up to
  twice as much (§3). So 18 may be too many. It takes a run on several nodes to know.
- **The spare room is counted twice.** 09 already buys enough nodes for two zones to carry the peak. 60% CPU
  is room on top of that: with all zones up, a node has 12 classes at the peak. With the zones' room alone it
  would be 57 nodes at 1,000 classes and not 84, and $687 a month less (at 5,000: 279 and not 417, $3,621
  less).
- **DynamoDB may cost CPU too.** The 18 was measured on the memory store. In the long class a message cost 39%
  more with DynamoDB behind it (§6).
- **Graviton is not EPYC.** This takes a Graviton3 vCPU to do the work of one of this VM's. And on a real node
  the system's own pods and the network card use the same four.
- **A busier class costs more.** Ephemerals are 97% of the messages. At 2 a second per class and not 5, a node
  carries more than twice as many classes.
- **The prod overlay** (`infra/k8s/overlays/prod`) scales on 60% of 1 vCPU requested per pod, up to 24 pods.
  With so little to do a message costs more: about 3 classes a pod, 70 in all, not measured on 2 vCPUs. To be
  raised before more are expected.

## 9. Cost

09 uses 18: 18 / 84 / 417 nodes for 200 / 1,000 / 5,000 classes at once, and $1,548 / $5,529 / $24,951 a month
for the recommended setup. With 32 classes a node it would be $1,395 / $4,608 / $20,233.

**Before a budget is made from this**, the many-class runs of §3 should be repeated on machines of our own:
three or more c7g.xlarge with the clients spread over them, and DynamoDB in the same region. That settles what
this machine cannot: the host's time, the slowest 1%, Graviton, a class spread over many gateways, and a full
node on the real store.

## 10. Run it again

```bash
scripts/capacity-check.sh          # the ladder; a series stops at its first step over a limit, STEPS=... runs the others
# many classes at 09's rates, here 20 rooms of 25:
CLIENTS=500 ROOMS=20 DURATION=2m DRAIN=30s COMMITS_PER_MIN=0.4 EPH_PER_SEC=0.167 \
  PRESENCE_EVERY=30s WARMUP=30s scripts/soak.sh
DURATION=1h scripts/soak.sh        # the long class
```

To hold the node to 4 vCPUs, point `AETHER_NODE_BIN` at a script that does `exec taskset -c 0-3 aether-node
"$@"`, and start `soak.sh` with `taskset -c 4-7`. `STEPS='steady-100 burst-100'` runs a part of the ladder,
`OUT=dir` keeps the reports. Look at the load average first, and on a VM that is not your own let a small
timer run next to it: §2 shows what it can hide.
