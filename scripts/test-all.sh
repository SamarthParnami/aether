#!/usr/bin/env bash
# test-all.sh — the ONE local command that runs every check CI runs, against real services.
#
#   scripts/test-all.sh                  # everything (also: task test:all)
#   scripts/test-all.sh --quick          # Go + proto only: no TS, no chaos smoke
#   scripts/test-all.sh --keep-services  # leave DynamoDB Local + Redis running afterwards
#   scripts/test-all.sh -v               # stream every step's output (default: logs to files)
#
# Steps: start services → buf lint → buf breaking → buf generate → go build → go vet → go test -race -count=1
# (integration REQUIRED: AETHER_REQUIRE_INTEGRATION=1) → golangci-lint → TS (install, lint,
# typecheck, test, format:check, dual-build) → chaos smoke → summary table. Every step runs even
# after a failure, so one run shows everything that is broken; the exit code is non-zero if any
# step failed.
#
# Environment (optional):
#   BUF_GEN_TEMPLATE   buf generate --template <file> (e.g. a local-plugin twin of buf.gen.yaml)
#   CHAOS_TEST_ARGS    extra args for the chaos smoke (default: -short -timeout 15m)
#   AETHER_TEST_DYNAMODB_ENDPOINT / AETHER_TEST_REDIS_ADDR
#                      already set → use those services and start nothing
#   AETHER_DEV_*_PORT  see scripts/dev-services.sh (0 = any free port)
#
# Portable to macOS's bash 3.2.
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT" || exit 1

QUICK=0
KEEP=0
VERBOSE=0
for arg in "$@"; do
  case "$arg" in
  --quick) QUICK=1 ;;
  --keep-services) KEEP=1 ;;
  -v | --verbose) VERBOSE=1 ;;
  -h | --help)
    awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0"
    exit 0
    ;;
  *)
    echo "test-all: unknown flag $arg (try --help)" >&2
    exit 2
    ;;
  esac
done

LOG_DIR="${AETHER_DEV_DIR:-$ROOT/.dev}/test-all"
rm -rf "$LOG_DIR"
mkdir -p "$LOG_DIR"

NAMES=()
RESULTS=()
TIMES=()
FAILED=0

# step NAME CMD... — run one check, record PASS/FAIL and wall time.
step() {
  local name="$1" log t0 rc
  shift
  log="$LOG_DIR/$(printf '%02d' "${#NAMES[@]}")-$(echo "$name" | tr ' /:' '___').log"
  printf '▶ %-28s ' "$name"
  [[ $VERBOSE == 1 ]] && echo
  t0=$(date +%s)
  if [[ $VERBOSE == 1 ]]; then
    ("$@") 2>&1 | tee "$log"
    rc=${PIPESTATUS[0]}
  else
    ("$@") >"$log" 2>&1
    rc=$?
  fi
  NAMES+=("$name")
  TIMES+=("$(($(date +%s) - t0))s")
  if [[ $rc == 0 ]]; then
    RESULTS+=(PASS)
    [[ $VERBOSE == 1 ]] || echo "PASS (${TIMES[${#TIMES[@]} - 1]})"
  else
    RESULTS+=(FAIL)
    FAILED=1
    if [[ $VERBOSE == 1 ]]; then
      echo "✗ $name FAILED (exit $rc)"
    else
      echo "FAIL (${TIMES[${#TIMES[@]} - 1]}) — last lines of $log:"
      tail -n 40 "$log" | sed 's/^/    /'
    fi
  fi
}

skip() { # skip NAME WHY
  NAMES+=("$1")
  RESULTS+=(SKIP)
  TIMES+=("-")
  printf '▶ %-28s SKIP (%s)\n' "$1" "$2"
}

# --- services -------------------------------------------------------------------------------
STARTED_SERVICES=0
cleanup() {
  if [[ $STARTED_SERVICES == 1 && $KEEP == 0 ]]; then
    scripts/dev-services.sh stop >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT
trap 'exit 130' INT TERM

if [[ -n "${AETHER_TEST_DYNAMODB_ENDPOINT:-}" && -n "${AETHER_TEST_REDIS_ADDR:-}" ]]; then
  skip "services" "using AETHER_TEST_* from the environment"
else
  # Stop afterwards only what this run started; services you started yourself stay up.
  scripts/dev-services.sh status >/dev/null 2>&1 || STARTED_SERVICES=1
  step "services: start" scripts/dev-services.sh start
  eval "$(scripts/dev-services.sh env)"
fi
export AETHER_REQUIRE_INTEGRATION=1

# --- proto + Go -----------------------------------------------------------------------------
gen() {
  if [[ -n "${BUF_GEN_TEMPLATE:-}" ]]; then
    buf generate --template "$BUF_GEN_TEMPLATE"
  else
    buf generate
  fi
}
go_mods() { # every Go module in the workspace that exists in this checkout
  echo go
  [[ -f test/chaos/go.mod ]] && echo test/chaos
  return 0
}
in_mods() { # in_mods CMD... — run CMD in each Go module, fail if any fails
  local m rc=0
  for m in $(go_mods); do
    echo "== $m: $*"
    (cd "$m" && "$@") || rc=1
  done
  return $rc
}

# Against the merge-base with origin/main (falling back to main), not its tip: once main moves on,
# a branch that is merely behind would otherwise "delete" everything main added since.
breaking() {
  local base
  base="$(git merge-base HEAD origin/main 2>/dev/null || git merge-base HEAD main)" || return 1
  buf breaking --against ".git#ref=$base"
}

step "proto: buf lint" buf lint
step "proto: buf breaking" breaking
step "proto: buf generate" gen
step "go: build" in_mods go build ./...
step "go: vet" in_mods go vet ./...
# -count=1: never serve a cached result (the cache does not know whether the services are alive).
step "go: test -race" bash -c 'cd go && go test -race -count=1 ./...'
# A cache per checkout: golangci-lint's shared cache keys on file content, so with several
# worktrees of this repo it can replay another worktree's issues (with paths into that worktree),
# defeating the generated-file exclusion and reporting phantom gofumpt findings in go/gen.
export GOLANGCI_LINT_CACHE="${GOLANGCI_LINT_CACHE:-${AETHER_DEV_DIR:-$ROOT/.dev}/golangci-lint-cache}"
step "go: golangci-lint" in_mods golangci-lint run --allow-parallel-runners

# --- TypeScript -----------------------------------------------------------------------------
if [[ $QUICK == 1 ]]; then
  skip "ts" "--quick"
else
  step "ts: yarn install" yarn install --immutable
  step "ts: lint" yarn lint
  step "ts: typecheck" yarn typecheck
  step "ts: test" yarn test
  step "ts: format:check" yarn format:check
  step "ts: dual-build" yarn verify:dual-build
fi

# --- chaos smoke ----------------------------------------------------------------------------
if [[ $QUICK == 1 ]]; then
  skip "chaos: smoke" "--quick"
elif [[ ! -f test/chaos/go.mod ]]; then
  skip "chaos: smoke" "test/chaos has no Go module yet"
else
  # shellcheck disable=SC2086 # CHAOS_TEST_ARGS is a list of flags
  step "chaos: smoke" bash -c "cd test/chaos && go test -race -count=1 ${CHAOS_TEST_ARGS:--short -timeout 15m} ./..."
fi

# --- summary --------------------------------------------------------------------------------
echo
printf '%-28s %-6s %s\n' STEP RESULT TIME
printf '%-28s %-6s %s\n' "----------------------------" "------" "-----"
i=0
while [[ $i -lt ${#NAMES[@]} ]]; do
  printf '%-28s %-6s %s\n' "${NAMES[$i]}" "${RESULTS[$i]}" "${TIMES[$i]}"
  i=$((i + 1))
done
echo
echo "logs: $LOG_DIR"
if [[ $FAILED == 1 ]]; then
  echo "test-all: FAILED"
  exit 1
fi
echo "test-all: all steps passed"
