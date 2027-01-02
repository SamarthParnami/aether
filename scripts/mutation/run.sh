#!/usr/bin/env bash
# Mutation proofs: show that the tests can fail.
#
# Every file in scripts/mutation/mutants/ is a patch that breaks ONE guarantee on purpose. For each,
# this script applies it to a throwaway git worktree of HEAD, runs the tests its header names, and
# REQUIRES them to fail. It exits non-zero if any mutant survives (its tests still pass), no longer
# applies (stale: the code it breaks has moved; regenerate the patch), does not build (a build
# error is not a caught bug), or times out (a hang is not a caught bug either: it proves nothing
# about the guarantee, and it hides whether the tests would have caught it).
#
# First it runs every selected test command on the UNMUTATED tree and requires each to pass: a
# mutant "killed" by tests that fail anyway proves nothing. Everything runs under -race, as CI does.
#
#   scripts/mutation/run.sh               # every mutant
#   scripts/mutation/run.sh dedup         # only mutants whose name contains "dedup"
#
# Env: AETHER_DST_SEEDS (seeds per DST scenario, default 2), MUTANT_TIMEOUT (seconds per test run,
# baseline or mutant, default 2700; go test's own -timeout is set 60 s below it so a hang ends with a
# goroutine dump, and either way it is reported as TIMEOUT), MUTATION_LOG_DIR (keep every run's full
# test log there), BUF_TEMPLATE (passed to `buf generate --template`; unset = repo buf.gen.yaml).
#
# A patch header carries:   # guarantee: <the invariant it breaks>
#                           # run: <go test -run regex>
#                           # pkgs: <packages, relative to go/; default ./internal/gateway/>
# Only HEAD is tested: commit before running.
set -uo pipefail

root=$(git rev-parse --show-toplevel)
filter=${1:-}
seeds=${AETHER_DST_SEEDS:-2}
limit=${MUTANT_TIMEOUT:-2700}
if ((limit < 120)); then
  echo "MUTANT_TIMEOUT must be at least 120 seconds" >&2
  exit 2
fi
gotimeout="$((limit - 60))s"

work=$(mktemp -d "${TMPDIR:-/tmp}/aether-mutation-XXXXXX")
cleanup() {
  git -C "$root" worktree remove --force "$work/wt" >/dev/null 2>&1 || true
  rm -rf "$work"
}
trap cleanup EXIT

git -C "$root" worktree add --quiet --detach "$work/wt" HEAD
mutants="$work/wt/scripts/mutation/mutants" # HEAD's mutants, never the (possibly switched) live tree
shopt -s nullglob
patches=()
for patch in "$mutants"/*.patch; do
  name=$(basename "$patch" .patch)
  [[ -n $filter && $name != *"$filter"* ]] && continue
  patches+=("$patch")
done
if [[ ${#patches[@]} -eq 0 ]]; then
  if [[ -n $filter ]]; then
    echo "no mutant matched '$filter'" >&2
  else
    echo "no mutants in $mutants" >&2
  fi
  exit 2
fi
(cd "$work/wt" && buf generate ${BUF_TEMPLATE:+--template "$BUF_TEMPLATE"}) || {
  echo "buf generate failed in the mutation worktree" >&2
  exit 2
}
# Build the unmutated tree once, so a mutant that "fails" because the baseline is broken is not
# mistaken for a caught bug.
if ! (cd "$work/wt/go" && go vet ./... >"$work/vet.log" 2>&1); then
  echo "the unmutated tree does not build/vet; fix that first:" >&2
  cat "$work/vet.log" >&2
  exit 2
fi

header() { sed -n "s/^# $2: //p" "$1"; }
pkgs_of() {
  local p
  p=$(header "$1" pkgs)
  echo "${p:-./internal/gateway/}"
}

# run_tests <log> <run regex> <pkgs...>: one go test under -race, bounded twice (go's -timeout, then
# a hard kill). Sets rc.
run_tests() {
  local log=$1 run=$2
  shift 2
  (cd "$work/wt/go" && AETHER_DST_SEEDS=$seeds timeout -k 30 "$limit" \
    go test -race -count=1 -timeout "$gotimeout" -run "$run" "$@") >"$log" 2>&1
  rc=$?
}

timed_out() { [[ $1 -eq 124 || $1 -eq 137 ]] || grep -q 'panic: test timed out' "$2"; }

keep_log() {
  [[ -n ${MUTATION_LOG_DIR:-} ]] && mkdir -p "$MUTATION_LOG_DIR" && cp "$1" "$MUTATION_LOG_DIR/$2.log"
  return 0
}

# Baseline: every distinct test command the selected mutants use must pass on the unmutated tree.
declare -A seen=()
echo "Baseline (unmutated HEAD $(git -C "$work/wt" rev-parse --short HEAD), -race, AETHER_DST_SEEDS=$seeds):"
echo
echo "| test command | result |"
echo "|---|---|"
i=0
for patch in "${patches[@]}"; do
  run=$(header "$patch" run)
  pkgs=$(pkgs_of "$patch")
  key="$run|$pkgs"
  [[ -n ${seen[$key]:-} ]] && continue
  seen[$key]=1
  i=$((i + 1))
  log="$work/baseline-$i.log"
  start=$(date +%s)
  # shellcheck disable=SC2086 # pkgs is a word list on purpose
  run_tests "$log" "$run" $pkgs
  took=$(($(date +%s) - start))
  keep_log "$log" "baseline-$i"
  if [[ $rc -eq 0 ]]; then
    echo "| \`go test -race -run '$run' $pkgs\` | pass (${took}s) |"
    continue
  fi
  if timed_out "$rc" "$log"; then
    echo "| \`go test -race -run '$run' $pkgs\` | **TIMEOUT** (${took}s) |"
  else
    echo "| \`go test -race -run '$run' $pkgs\` | **FAIL** (${took}s) |"
  fi
  echo
  echo "the unmutated tree fails '$run' in $pkgs, so no mutant result would mean anything; fix that first:" >&2
  grep -E -- '--- FAIL|violation|tooth|DATA RACE|panic:|^(FAIL|ok)\s' "$log" | head -40 >&2
  exit 2
done
echo

status=0
echo "| mutant | guarantee broken | result | caught by |"
echo "|---|---|---|---|"
killpat='violation\(s\)|false LIVE|did not converge|panic:|DATA RACE|goroutines trend up|goroutines are not flat|live heap grew'
for patch in "${patches[@]}"; do
  name=$(basename "$patch" .patch)
  guarantee=$(header "$patch" guarantee)
  run=$(header "$patch" run)
  pkgs=$(pkgs_of "$patch")

  git -C "$work/wt" checkout --quiet -- .
  if ! git -C "$work/wt" apply "$patch" 2>"$work/$name.apply"; then
    echo "| $name | $guarantee | **STALE** (no longer applies) | |"
    status=1
    continue
  fi
  log="$work/$name.log"
  start=$(date +%s)
  # shellcheck disable=SC2086 # pkgs is a word list on purpose
  run_tests "$log" "$run" $pkgs
  took=$(($(date +%s) - start))
  keep_log "$log" "$name"

  if grep -qE '\[build failed\]|\[setup failed\]|^# ' "$log"; then
    echo "| $name | $guarantee | **INVALID** (does not build) | |"
    status=1
  elif [[ $rc -eq 0 ]]; then
    echo "| $name | $guarantee | **SURVIVED** (${took}s) | nothing — the tests do not guard this |"
    status=1
  elif timed_out "$rc" "$log"; then
    # Not a kill: the run hung (or was too slow for the limit), so nothing says the guarantee's
    # tests caught the mutant. Raise MUTANT_TIMEOUT or find the hang.
    echo "| $name | $guarantee | **TIMEOUT** (${took}s, inconclusive) | nothing — the run did not finish |"
    status=1
  elif ! grep -qE "$killpat" "$log" &&
    ! grep -E '^\s*--- FAIL' "$log" | grep -qvE 'TestDST_Matrix' &&
    grep -qE 'tooth ".*" did not hold' "$log"; then
    # Only a fault-coverage check (a scenario's "tooth") failed: no guarantee was seen broken, the
    # sweep was just too short for some fault to fire. That is not a kill.
    echo "| $name | $guarantee | **SURVIVED** (${took}s; only a fault-coverage tooth failed, raise AETHER_DST_SEEDS) | nothing |"
    status=1
  else
    # The deepest failing tests (leaf subtests), at most three, plus the first violation line.
    caught=$(grep -E '^\s*--- FAIL' "$log" | sed -E 's/^ *--- FAIL: //; s/ \(.*//' |
      awk -F/ 'NF>=3 {print $1"/"$2} NF<3 {print}' | sort -u | head -3 | paste -sd, -)
    why=$(grep -m1 -E "$killpat" "$log")
    [[ -z $why ]] && why=$(grep -m1 -E '^\s+[[:alnum:]_]+_test\.go:[0-9]+: ' "$log")
    why=$(printf '%s' "$why" | sed -E 's/^[[:space:]]+//; s/\|/\\|/g' | cut -c1-140)
    echo "| $name | $guarantee | killed (${took}s) | ${caught} — ${why} |"
  fi
done
exit $status
