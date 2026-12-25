#!/usr/bin/env bash
# test-all.sh — the ONE local command that runs every check CI runs, against real services.
#
#   scripts/test-all.sh                  # everything (also: task test:all)
#   scripts/test-all.sh --quick          # Go + proto + scripts only: no TS, no chaos, no infra
#   scripts/test-all.sh --keep-services  # leave DynamoDB Local + Redis running afterwards
#   scripts/test-all.sh -v               # stream every step's output (default: logs to files)
#
# Steps: services → buf lint → buf breaking → buf generate → go build → go vet → go test -race
# -count=1 (integration REQUIRED: AETHER_REQUIRE_INTEGRATION=1) → golangci-lint → shellcheck →
# TS (install, lint, typecheck, test, format:check, dual-build) → chaos → infra validate → summary
# table. Every step runs even after a failure, so one run shows everything that is broken; the
# exit code is non-zero if any step failed (130/143 if interrupted).
#
# Environment (optional):
#   BUF_GEN_TEMPLATE   buf generate --template <file> (e.g. a local-plugin twin of buf.gen.yaml)
#   CHAOS_TEST_ARGS    REPLACES the chaos step's go test flags (default: -timeout 20m, like CI)
#   AETHER_TEST_DYNAMODB_ENDPOINT / AETHER_TEST_REDIS_ADDR
#                      both set → probe and use those services, start nothing
#   AETHER_TEST_REDIS_SERVER  redis-server binary for tests that run a private one (default: found)
#   AETHER_DEV_*       see scripts/dev-services.sh (AETHER_DEV_*_PORT=0 = any free port)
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
CURRENT="" # pid (= process group) of the step running now

# --- signals and cleanup --------------------------------------------------------------------
STARTED=() # services this run started (and so may stop)
cleanup() {
  if [[ ${#STARTED[@]} -gt 0 ]]; then
    if [[ $KEEP == 0 ]]; then
      scripts/dev-services.sh stop "${STARTED[@]}" >/dev/null 2>&1 || true
    else
      echo
      echo "services left running (--keep-services):"
      scripts/dev-services.sh status "${STARTED[@]}" | sed 's/^/  /'
      echo "  use them:  eval \"\$(scripts/dev-services.sh env)\""
      echo "  stop them: scripts/dev-services.sh stop ${STARTED[*]}"
    fi
  fi
}
trap cleanup EXIT
# Each step runs in its own process group (below), so a Ctrl-C reaches only this script: forward
# it to the whole step, then exit at once instead of after the step finishes.
on_signal() {
  [[ -n "$CURRENT" ]] && kill -TERM -- "-$CURRENT" 2>/dev/null
  echo
  echo "test-all: interrupted" >&2
  exit "$1"
}
trap 'on_signal 130' INT
trap 'on_signal 143' TERM

# step NAME CMD... — run one check, record PASS/FAIL and wall time.
step() {
  local name="$1" log t0 rc
  shift
  log="$LOG_DIR/$(printf '%02d' "${#NAMES[@]}")-$(echo "$name" | tr ' /:' '___').log"
  printf '▶ %-28s ' "$name"
  [[ $VERBOSE == 1 ]] && echo
  t0=$(date +%s)
  set -m # job control: the step gets its own process group, which on_signal can kill whole
  if [[ $VERBOSE == 1 ]]; then
    ("$@") </dev/null > >(tee "$log") 2>&1 &
  else
    ("$@") </dev/null >"$log" 2>&1 &
  fi
  CURRENT=$!
  set +m
  wait "$CURRENT"
  rc=$?
  CURRENT=""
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
probe() { # probe — the AETHER_TEST_* services given by the caller accept connections
  local hp rc=0
  for hp in "${AETHER_TEST_DYNAMODB_ENDPOINT#*://}" "$AETHER_TEST_REDIS_ADDR"; do
    hp="${hp%%/*}"
    if (exec 3<>"/dev/tcp/${hp%:*}/${hp##*:}") 2>/dev/null; then echo "$hp: reachable"; else
      echo "$hp: NOT reachable"
      rc=1
    fi
  done
  return $rc
}

if [[ -n "${AETHER_TEST_DYNAMODB_ENDPOINT:-}" && -n "${AETHER_TEST_REDIS_ADDR:-}" ]]; then
  step "services: probe given" probe
else
  # Stop afterwards only the services this run starts; ones already up stay up.
  for s in dynamodb redis; do
    scripts/dev-services.sh status "$s" >/dev/null 2>&1 || STARTED+=("$s")
  done
  step "services: start" scripts/dev-services.sh start
  eval "$(scripts/dev-services.sh env 2>/dev/null)"
fi
export AETHER_REQUIRE_INTEGRATION=1
if [[ -z "${AETHER_TEST_REDIS_SERVER:-}" ]]; then
  for c in "${REDIS_SERVER:-}" "$(command -v redis-server 2>/dev/null || true)" "$HOME/sdk/bin/redis-server"; do
    if [[ -n "$c" && -x "$c" ]]; then
      export AETHER_TEST_REDIS_SERVER="$c"
      break
    fi
  done
fi

# --- proto + Go -----------------------------------------------------------------------------
gen() {
  if [[ -n "${BUF_GEN_TEMPLATE:-}" ]]; then
    buf generate --template "$BUF_GEN_TEMPLATE"
  else
    buf generate
  fi
}
# Every module go.work uses (`use ./go` or a `use ( … )` block), as a directory.
GO_MODS="$(awk '/^use[ \t]*\(/ { b = 1; next } b && /\)/ { b = 0 } b || /^use[ \t]/ {
  sub(/^use[ \t]+/, ""); sub(/\/\/.*/, ""); gsub(/[ \t]/, ""); sub(/^\.\//, ""); if ($0 != "") print }' go.work)"
in_mods() { # in_mods CMD... — run CMD in each Go module, fail if any fails
  local m rc=0
  for m in $GO_MODS; do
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
if command -v shellcheck >/dev/null 2>&1; then
  step "scripts: shellcheck" bash -c 'shellcheck scripts/*.sh'
else
  skip "scripts: shellcheck" "shellcheck not installed (CI pins 0.11.0)"
fi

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

# --- chaos + infra --------------------------------------------------------------------------
if [[ $QUICK == 1 ]]; then
  skip "chaos" "--quick"
elif [[ ! -f test/chaos/go.mod ]]; then
  skip "chaos" "test/chaos has no Go module yet"
else
  # Same as CI's chaos job (go test -race -count=1 ./...), plus a timeout.
  step "chaos" bash -c "cd test/chaos && go test -race -count=1 ${CHAOS_TEST_ARGS:--timeout 20m} ./..."
fi
if [[ $QUICK == 1 ]]; then
  skip "infra: validate" "--quick"
elif [[ ! -x infra/validate.sh ]]; then
  skip "infra: validate" "no infra/validate.sh yet"
else
  step "infra: validate" infra/validate.sh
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
