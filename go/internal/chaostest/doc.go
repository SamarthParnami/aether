// Package chaostest holds the in-process fault-injection seams the deterministic chaos suites
// (the synctest full-path matrix in gateway, the sim-driven owner matrix in roomruntime) share:
//
//   - Log: one node's view of a shared logstore.LogStore that can throttle, refuse writes, report an
//     append that LANDED as failed (a timeout after commit), and kill its node at the next append or
//     the next rebuild read — every decision drawn from a seeded Rand. It stamps every successful
//     append with the lease the writer believed it held, which is what the at-most-one-owner check
//     reads.
//   - CheckedCoord / Coord: a shared coordinator that checks lease exclusivity atomically with every
//     grant, and per-node views of it that can brown out, die, or freeze (refuse to renew).
//   - Fanout / EphemeralFanout: a shared bus standing in for Redis, which can drop, duplicate and
//     delay deliveries, go down, and be WIPED (every subscription silently lost).
//   - Clocks: per-node skewed clocks over one base clock.
//   - Gate: a freeze control — callers park on it until it is thawed.
//   - Net: an in-memory Connect transport between named endpoints that drops, duplicates and
//     delays RPCs, loses replies, cuts streams, partitions links, kills hosts, and freezes them.
//   - CheckRoom: the invariant checker over the final log, the append record and every client's
//     received stream.
//
// # The rule every wrapper here obeys: never block inside the runtime
//
// roomruntime holds one Runtime-wide mutex across coord.Claim, the rebuild Read and log.Append. Under
// testing/synctest a goroutine waiting on a sync.Mutex is NOT durably blocked, so if any of those
// calls slept or parked while another goroutine wanted the lock, the bubble's fake clock could never
// advance and the test would hang instead of failing. So Log and Coord only ever fail FAST. Latency
// and freezes are injected where nothing holds that lock: on the RPC transport (Net delays requests
// and replies, and a frozen host stops accepting calls and stops delivering stream bytes), and — for
// a pause genuinely in the middle of a write — in the single-threaded sim harness, which parks the
// whole call on a goroutine handoff (Log.SetHook) and simply routes nothing else to that node while
// it is parked, the same thing a frozen process's mutex would do.
//
// Nothing here is imported by production code.
package chaostest
