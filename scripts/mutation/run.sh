#!/usr/bin/env bash
# Mutation proofs: show that the tests can fail.
#
# Every file in scripts/mutation/mutants/ is a patch that breaks ONE guarantee on purpose. For each,
# this script applies it to a throwaway git worktree of HEAD, runs the tests its header names, and
# REQUIRES them to fail. It exits non-zero if any mutant survives (its tests still pass), no longer
# applies (stale: the code it breaks has moved; regenerate the patch), or does not build (a build
# error is not a caught bug).
#
#   scripts/mutation/run.sh               # every mutant
#   scripts/mutation/run.sh dedup         # only mutants whose name contains "dedup"
#
# Env: AETHER_DST_SEEDS (seeds per DST scenario, default 2), MUTANT_TIMEOUT (seconds per mutant,
# default 1200; a timeout counts as killed and is marked so), MUTATION_LOG_DIR (keep each mutant's
# full test log there), BUF_TEMPLATE (passed to `buf generate --template`; unset = repo buf.gen.yaml).
#
# A patch header carries:   # guarantee: <the invariant it breaks>
#                           # run: <go test -run regex>
#                           # pkgs: <packages, relative to go/; default ./internal/gateway/>
# Only HEAD is tested: commit before running.
set -uo pipefail

root=$(git rev-parse --show-toplevel)
filter=${1:-}
seeds=${AETHER_DST_SEEDS:-2}
limit=${MUTANT_TIMEOUT:-1200}

work=$(mktemp -d "${TMPDIR:-/tmp}/aether-mutation-XXXXXX")
cleanup() {
  git -C "$root" worktree remove --force "$work/wt" >/dev/null 2>&1 || true
  rm -rf "$work"
}
trap cleanup EXIT

git -C "$root" worktree add --quiet --detach "$work/wt" HEAD
mutants="$work/wt/scripts/mutation/mutants" # HEAD's mutants, never the (possibly switched) live tree
shopt -s nullglob
patches=("$mutants"/*.patch)
if [[ ${#patches[@]} -eq 0 ]]; then
  echo "no mutants in $mutants" >&2
  exit 2
fi
(cd "$work/wt" && buf generate ${BUF_TEMPLATE:+--template "$BUF_TEMPLATE"}) || {
  echo "buf generate failed in the mutation worktree" >&2
  exit 2
}
# Build the unmutated tree once, so a mutant that "fails" because the baseline is broken is not
# mistaken for a caught bug.
if ! (cd "$work/wt/go" && go vet ./... >"$work/baseline.log" 2>&1); then
  echo "the unmutated tree does not build/vet; fix that first:" >&2
  cat "$work/baseline.log" >&2
  exit 2
fi

status=0
echo "| mutant | guarantee broken | result | caught by |"
echo "|---|---|---|---|"
ran=0
for patch in "${patches[@]}"; do
  name=$(basename "$patch" .patch)
  [[ -n $filter && $name != *"$filter"* ]] && continue
  guarantee=$(sed -n 's/^# guarantee: //p' "$patch")
  run=$(sed -n 's/^# run: //p' "$patch")
  pkgs=$(sed -n 's/^# pkgs: //p' "$patch")
  pkgs=${pkgs:-./internal/gateway/}

  ran=$((ran + 1))
  git -C "$work/wt" checkout --quiet -- .
  if ! git -C "$work/wt" apply "$patch" 2>"$work/$name.apply"; then
    echo "| $name | $guarantee | **STALE** (no longer applies) | |"
    status=1
    continue
  fi
  log="$work/$name.log"
  start=$(date +%s)
  # shellcheck disable=SC2086 # pkgs is a word list on purpose
  (cd "$work/wt/go" && AETHER_DST_SEEDS=$seeds timeout "$limit" go test -count=1 -run "$run" $pkgs) >"$log" 2>&1
  rc=$?
  took=$(($(date +%s) - start))
  [[ -n ${MUTATION_LOG_DIR:-} ]] && mkdir -p "$MUTATION_LOG_DIR" && cp "$log" "$MUTATION_LOG_DIR/$name.log"

  if grep -qE '\[build failed\]|\[setup failed\]|^# ' "$log"; then
    echo "| $name | $guarantee | **INVALID** (does not build) | |"
    status=1
  elif [[ $rc -eq 0 ]]; then
    echo "| $name | $guarantee | **SURVIVED** (${took}s) | nothing — the tests do not guard this |"
    status=1
  elif ! grep -qE 'violation\(s\)|false LIVE|did not converge|panic:|DATA RACE' "$log" &&
    ! grep -E '^\s*--- FAIL' "$log" | grep -qvE 'TestDST_Matrix' &&
    grep -qE 'tooth ".*" did not hold' "$log"; then
    # Only a fault-coverage check (a scenario's "tooth") failed: no guarantee was seen broken, the
    # sweep was just too short for some fault to fire. That is not a kill.
    echo "| $name | $guarantee | **SURVIVED** (${took}s; only a fault-coverage tooth failed, raise AETHER_DST_SEEDS) | nothing |"
    status=1
  elif [[ $rc -eq 124 ]]; then
    echo "| $name | $guarantee | killed (timeout after ${took}s) | the run hung |"
  else
    # The deepest failing tests (leaf subtests), at most three, plus the first violation line.
    caught=$(grep -E '^\s*--- FAIL' "$log" | sed -E 's/^ *--- FAIL: //; s/ \(.*//' |
      awk -F/ 'NF>=3 {print $1"/"$2} NF<3 {print}' | sort -u | head -3 | paste -sd, -)
    why=$(grep -m1 -E 'violation\(s\)|false LIVE|did not converge|panic:|DATA RACE' "$log" |
      sed -E 's/^[[:space:]]+//; s/\|/\\|/g' | cut -c1-140)
    echo "| $name | $guarantee | killed (${took}s) | ${caught} — ${why} |"
  fi
done
if [[ $ran -eq 0 ]]; then
  echo "no mutant matched '$filter'" >&2
  exit 2
fi
exit $status
