# Testing

What each test layer proves, how to run it, and where CI runs it. Debugging a failure is covered in
[DEBUGGING.md](DEBUGGING.md); releases in [RELEASING.md](RELEASING.md).

A layer marked **(#N)** comes with an open PR, and its command works once that PR is merged.

**Rules for every layer**
- No test is retried. A test that fails once in N runs has a bug, either in the code or in the test.
- A test that fails only under load is still a bug. Report it; do not raise its timeout.
- Generated code is not checked in. Run `task proto:gen` (`buf generate`) after a checkout or a
  `.proto` change, or nothing compiles.

## Everything at once

```bash
task test:all                  # every check CI runs, against real DynamoDB Local + Redis
task test:all -- --quick       # Go + proto + shellcheck only
task test:all -- --keep-services
```

`scripts/test-all.sh` starts the services, runs every step even after a failure, prints a
PASS/FAIL/SKIP table, and exits non-zero if any step failed. It stops only the services it started
itself. Logs are in `.dev/test-all/`. On a machine shared with other work, use
`GOFLAGS=-p=2 nice -n 10 task test:all`.

## The layers

| layer | what it proves | command | CI |
|---|---|---|---|
| unit | pure logic, e.g. `roomcore`'s reducer, dedup, cursor | `cd go && go test -race ./...` · `yarn test` | `go`, `ts` (required) |
| owner DST | the owner, under kills and re-homes, stays exactly-once, no-loss and in total order; **bit-for-bit replayable** | `cd go && go test -race -run TestDST_FailoverConvergence ./internal/roomruntime/` | `go` |
| gateway DST | the whole client ↔ gateway ↔ owner path under chaos, real goroutines on a `testing/synctest` fake clock | `cd go && go test -race -run 'TestDST_' ./internal/gateway/` | `go` |
| DST fault matrix (#113, #117) | every worst case (W-rows) × seeds, checked by the I1–I5 oracle | `cd go && go test -race -run TestDST_Matrix ./internal/gateway/` | `go`; nightly at thousands of seeds |
| integration | the adapters against real DynamoDB Local and Redis | `task services:start`, then `eval "$(scripts/dev-services.sh env)"`, then `cd go && go test -race ./...` | `go` (service containers) |
| chaos (#93, #96, #124) | real processes, real services and fault proxies (TCP, WebSocket, DynamoDB). A history checker compares every client's history with the room log read from DynamoDB. On main today: the fault proxies and `testenv` only. | `cd test/chaos && go test -race -count=1 ./...` | `chaos-smoke` on PRs; `chaos-nightly` runs it 20 times |
| soak (#117) | an 8-hour fake-time class: goroutines and heap stay flat | `cd go && AETHER_DST_SOAK_HOURS=8 go test -run 'TestDST_LongClassSoak$' -v ./internal/gateway/` | nightly-dst |
| flaky | tests are stable over many shuffled runs | `scripts/flaky.sh go/internal/gateway 20` | PR: the packages it changes, 20 times; nightly: all packages, 20 times (50 on Saturdays) |
| mutation (#117) | the tests can fail: each mutant breaks one guarantee and must be caught | `scripts/mutation/run.sh [filter]` | nightly-dst |
| security | no reachable Go vulnerability, no high npm advisory, no secret, CodeQL clean | see [SECURITY-CHECKS.md](SECURITY-CHECKS.md) | PRs, main, weekly |

### Unit and DST

```bash
cd go && go test -race ./...                                  # all Go tests (task test)
cd go && go test -race ./internal/roomcore/                   # one package
cd go && go test -race -count=1 -run 'TestDST_ChaosFailoverConvergence/seed=29$' ./internal/gateway/   # one gateway DST seed
```

The two DST families differ in one way that matters when you debug them:
- **The owner DST** (`roomruntime/dst_failover_test.go`) runs in the single-threaded `sim` kernel,
  with an injected clock and RNG. A seed replays **bit for bit**. Its 120 seeds are one loop, not
  subtests, so `-run` cannot pick one: a failure prints `seed N: …`, and rerunning the whole test
  (`-run 'TestDST_FailoverConvergence$'`, a few seconds) is the replay, since it fails the same way.
- **The gateway DSTs** (`gateway/dst_*_test.go`) run the real goroutines inside a `testing/synctest`
  bubble ([06-design-dst.md](../06-design-dst.md) §3, option C). Time is fake and deterministic,
  but **goroutine interleaving is not**. A seed fixes the workload and the fault schedule; to
  reproduce a rare interleaving, rerun the seed many times (see DEBUGGING.md).

In the gateway DSTs each seed is its own subtest, named `seed=N`, as in the command above. The fault
matrix (#113, #117) takes its seed range from the environment:

```bash
AETHER_DST_SEEDS=500 go test -race -run TestDST_Matrix ./internal/gateway/            # seeds 1..500
AETHER_DST_SEED_BASE=499 AETHER_DST_SEEDS=1 go test -race -run 'TestDST_Matrix/<scenario>/seeds/seed=500$' ./internal/gateway/
```

A failing matrix seed prints its exact `replay:` line. Once fixed, add it to the scenario's
regression list (`TestDST_MatrixRegressions` replays every seed that ever found a bug).

### Integration (real services)

`go/internal/testinfra` reads `AETHER_TEST_DYNAMODB_ENDPOINT` and `AETHER_TEST_REDIS_ADDR`:
- **Unset:** integration tests **skip**, so `go test ./...` works on a bare laptop.
- **`AETHER_REQUIRE_INTEGRATION=1`** (CI, test-all): a missing service **fails** the test, so a
  broken service container cannot turn the suite vacuously green.

```bash
task services:start                       # DynamoDB Local :8000 + Redis :6379 (docker, else local binaries)
AETHER_DEV_DYNAMODB_PORT=0 AETHER_DEV_REDIS_PORT=0 task services:start   # random free ports
eval "$(scripts/dev-services.sh env)"     # export AETHER_TEST_*
task services:stop
```

`scripts/dev-services.sh` never signals a process it did not start. It turns DynamoDB Local's
telemetry off (`-disableTelemetry` and `DDB_LOCAL_TELEMETRY=0`). Tables are scoped by access key and
region (neither CI's service container nor dev-services.sh uses `-sharedDb`), so a test must sign
consistently.

### Chaos (test/chaos, its own Go module)

The chaos harness runs real `aether-node` processes (#124) against real DynamoDB Local and Redis,
through fault proxies that drop, delay, cut and reset traffic. `test/chaos/check` (#93) then judges each run
against the room log in DynamoDB. Every violation kind has a negative test, because a checker that
cannot fail proves nothing.

```bash
cd test/chaos && go test -race -count=1 ./...                 # as chaos-smoke runs it
cd test/chaos && go test -race -count=20 -timeout=100m ./...  # as chaos-nightly runs it
```

With no `AETHER_TEST_*` set, `test/chaos/testenv` starts its own DynamoDB Local
(`AETHER_DYNAMODB_LOCAL_DIR`, default `~/sdk/dynamodb-local`) and redis-server on free ports, and
stops only those.

### Flaky detection

```bash
scripts/flaky.sh go/internal/gateway            # 20 runs, -race -shuffle=on
scripts/flaky.sh go/internal/roomcore 100       # 100 runs
FLAKY_RUN='TestDST_' FLAKY_P=2 nice -n 10 scripts/flaky.sh go/... 10
```

The report (`.dev/flaky/report.md`) separates tests into FLAKY (passed and failed) and FAILING
(never passed). For each failure it prints the replay command with the `-shuffle` seed, and it
lists tests that never finished (timeout or panic).

### Mutation proofs (#117)

```bash
scripts/mutation/run.sh            # every mutant in scripts/mutation/mutants/ must make its tests fail
scripts/mutation/run.sh dedup      # only mutants whose name contains "dedup"
```

Each patch breaks one invariant. Its header names the invariant and the tests that must catch it.
A mutant that survives, no longer applies, or does not build fails the run. A new guarantee ships
with a mutant, and its PR body shows that the mutant is caught.

## Adding a test

- A new invariant or worst case: a DST scenario first (fast, seeded), then a chaos scenario if it
  needs real processes. Add a mutant that breaks it.
- Domain code takes its clock, RNG and network as injected dependencies (CLAUDE.md invariant 7), so
  the sim can replay it.
- Integration tests go through `testinfra`, so they skip on a bare laptop and fail in CI.
- Run a new test `-race -count=20` before you open the PR: `scripts/flaky.sh <pkg> 20`.
