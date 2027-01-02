# Debugging

How to reproduce and read a failure. The test layers are described in [TESTING.md](TESTING.md).

## Reproduce a CI failure locally

1. **Same code:** check out the PR's head commit, then run `task proto:gen`.
2. **Same seed.** Use whichever of these the failure gives you:
   - **A DST seed.** The failing subtest is named `…/seed=N`. Run only that subtest:
     `cd go && go test -race -count=1 -run 'TestDST_ChaosFailoverConvergence/seed=29$' ./internal/gateway/`.
     The fault matrix prints a ready-made `replay:` line to paste. Read the result of its `seed=N`, not
     the last line: one seed alone often misses a coverage check (`tooth …`), and that fails the whole.
   - **A shuffle seed.** `go test -shuffle=on` prints `-test.shuffle <seed>`. Replay it with
     **the same `-count`**: `go test -race -count=20 -shuffle=<seed> ./internal/…`.
     `scripts/flaky.sh` writes this command into its report, along with a focused `-run`.
   - **A chaos run.** The failing subtest names the scenario and the seed. Rerun it in
     `test/chaos`: `AETHER_CHAOS_SEEDS=7 go test -race -run '^TestCluster_W14' -v ./scenario`. The
     seed fixes the faults and the clients' choices, not the timing. What the run saw is in the
     workflow run's artifacts: every client's history, the nodes' output and the room's log.
3. **Same services.** CI runs DynamoDB Local 3.3.2 and Redis 7.4.2. `task services:start`
   runs the same images, or the local binaries if there is no docker. Then run
   `eval "$(scripts/dev-services.sh env)"` and set `AETHER_REQUIRE_INTEGRATION=1`, so a missing
   service fails instead of skipping.

### Seeds that do not reproduce

- **The owner DST** (`roomruntime`, in the `sim` kernel) is bit-for-bit deterministic. Its seeds
  are not subtests, so rerun the whole test: `-run 'TestDST_FailoverConvergence$'`. If a seed
  does not fail again, something in domain code reads real time, real randomness or a real
  socket. That is a bug in its own right (CLAUDE.md invariant 7).
- **The gateway DSTs** run real goroutines on a `testing/synctest` fake clock. Time is
  deterministic, but goroutine interleaving is not. Rerun the one seed many times:
  `go test -race -count=200 -run '…/seed=29$' ./internal/gateway/`.
  - `-cpu 1,2,8` changes the scheduling.
  - Under `nice -n 10` (other work on the machine) the gateway DSTs hit interleavings that a
    quiet machine rarely does.
- **Flaky:** `FLAKY_RUN='^TestName$' scripts/flaky.sh <pkg> 200` gives the failure rate
  and the first failure's output.

## The race detector

CI runs the Go tests with `-race` (the nightly 8-hour soak does not: it measures memory). A report shows two stacks: the access that raced and the
earlier access. Under each stack is the stack of the goroutine's creator ("Goroutine N created
at"). Start with the creator stacks: they show which loop or relay owns each goroutine.

```bash
GORACE='halt_on_error=1 history_size=7' go test -race -count=50 -run TestX ./internal/gateway/
```

- `halt_on_error=1` stops at the first race. `history_size=7` (the maximum) keeps more history, so
  "failed to restore the stack" happens less often.
- A race only shows when both accesses really happen in one run. Use a higher `-count`,
  `-cpu 1,4` or `-shuffle=on` to make it more likely.
- Do not fix a race by adding a sleep. Find the missing happens-before (a channel, a mutex, or
  `synctest.Wait` in a DST).

## Timeouts and hangs

`panic: test timed out after 10m0s` prints a `running tests:` list (with how long each has run),
then every goroutine's stack.
- The list is sorted by name. The test that hung is the one that has run longest among those with no
  subtest of theirs in the list.
- In the goroutine dump, look for goroutines that are `[chan receive]` or `[select]` for minutes,
  under `gateway.(*conn).relay`, `gateway.(*conn).ephemeralRelay`, `roomruntime.(*Runtime).Tail`
  or a test helper.
- A DST seed sweep can be slow without hanging. A slow seed shows as `…/seed=29 (9s)` while its
  parent has run for `10m`. That case is load, not a deadlock.
- `-timeout 60m` is for long local sweeps (`-count` ≥ 20). Do not raise the timeout of a test that
  fails only under load: it is a bug, so report it.
- `GOTRACEBACK=all` (the default for test timeouts) prints every goroutine. `GOTRACEBACK=crash`
  also aborts with a core dump, where `ulimit -c` allows one.

## aether-node: pprof and metrics

`aether-node` serves:

| address | default | serves |
|---|---|---|
| `AETHER_ADMIN_ADDR` | `127.0.0.1:6060` (`off` disables) | `/debug/pprof/*`, `/metrics` and `/node` too, and `/chaos/*` in chaos builds only |
| `AETHER_METRICS_ADDR` | `:9091` (`127.0.0.1:9091` with `-dev`) | Prometheus `/metrics` |

```bash
task node:dev                                                    # one dev node, in-memory, loopback
go tool pprof http://127.0.0.1:6060/debug/pprof/heap             # live heap
go tool pprof 'http://127.0.0.1:6060/debug/pprof/profile?seconds=30'   # CPU, 30 s
curl -s 'http://127.0.0.1:6060/debug/pprof/goroutine?debug=2' | less   # every goroutine's stack
curl -s http://127.0.0.1:9091/metrics | grep aether_
```

A steady climb in the goroutine count across reconnects is a leak: a relay, Tail or timer that
outlived its client. The long-class soak asserts that the count stays flat. goleak, through
`leak_main_test.go` in gateway, ownerrpc and roomruntime, fails a package whose tests leave
goroutines behind.

## Chaos failures

`test/chaos/check` compares each client's recorded history with the room's log. Each violation kind maps to an invariant:

| violation | means |
|---|---|
| `log-gap`, `log-corrupt` | the log is not room_seq 1..N, or a row does not decode |
| `duplicate-commit`, `unsubmitted-commit` | exactly-once broken: a commit is in the log twice, or a commit is in the log that its client never sent |
| `lost-confirmed`, `nacked-durable` | ack-after-persist broken: a confirmed commit is missing, or a refused commit is durable |
| `phantom-event`, `divergent-event`, `re-applied`, `out-of-order`, `not-caught-up`, `state-divergence` | delivery is not in order and gap-free, or clients did not converge |
| `reload`, `client-id-changed`, `snapshot-mismatch` | recovery broken: a client reloaded, was sent back to a snapshot or rewound instead of resuming from its cursor |
| `never-joined`, `terminal-error`, `unresolved-commit` | a client the scenario put in a room was never admitted, stopped recovering on an error, or ended with a commit neither confirmed nor refused |
| `epoch-regression`, `epoch-shared`, `duplicate-seq` | two owners interleaved writes, two writers shared one fencing epoch, or two rows hold one `room_seq` (split brain) |
| `unauthorized-delivery` | a refused client received room events |
| `node-crash`, `missing-final` | a node panicked or raced, or a client never finished |
| `harness` | the checker could not judge its input (two histories with one name, a bad option, an unreadable record): fix the scenario, not the system |

Start from the first violation for the room. The node logs of the run (which the checker scans for
panics and `DATA RACE`) show which node owned the room at that `room_seq`.

## Gotchas

- **It doesn't compile after a checkout:** run `task proto:gen`. Generated code is not checked in.
- **`buf breaking` reports dozens of "deleted" items locally:** you compared against the tip of
  `main`, which has moved on. Compare against the merge-base:
  `buf breaking --against ".git#ref=$(git merge-base HEAD origin/main)"`. test-all does this.
- **golangci-lint reports issues in another worktree's `go/gen`:** the shared cache keys on file
  content. Give each checkout its own cache, with `GOLANGCI_LINT_CACHE=$PWD/.dev/golangci-lint-cache`.
- **A DynamoDB test sees no tables that another test created:** DynamoDB Local scopes tables by
  access key and region (no `-sharedDb`). Sign every client in a test with the same credentials.
- **`dynamodb-local-metadata.json` appears in the repo:** DynamoDB Local was started from the repo
  root. dev-services.sh runs it in `.dev/`, with telemetry off.
- **`ErrNotOwner` in a gateway log is normal:** the gateway re-resolves the owner and retries.
- **Integration tests "pass" in 0.00s:** they skipped. Set `AETHER_REQUIRE_INTEGRATION=1`.
- **Leftover services:** `scripts/dev-services.sh status`. It stops only what it started:
  `scripts/dev-services.sh stop`.
- **dev-services.sh says "refusing the lock file":** `/tmp/aether-dev-services-<uid>.lock` is a
  symlink, a directory or another user's file. `/tmp` is shared, so the script will not use it.
  Remove it if you know where it came from.
- **dev-services.sh waits a long time before it starts:** another start or stop, from any
  worktree or shell of yours, holds the lock. It waits up to `2 × AETHER_DEV_START_TIMEOUT + 180` s.
