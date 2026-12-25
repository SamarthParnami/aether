#!/usr/bin/env bash
# flaky.sh — run Go packages many times, in a shuffled order, under the race detector, and report
# every test that ever failed. A flake is a bug: there are no retries anywhere in this repo.
#
#   scripts/flaky.sh <pkg>... [count]      count defaults to 20
#
#   scripts/flaky.sh go/internal/gateway            # 20 runs of one package
#   scripts/flaky.sh go/internal/roomcore 100       # 100 runs
#   scripts/flaky.sh go/internal/sim go/internal/fanout 50
#   scripts/flaky.sh test/chaos/faultproxy          # a package of the chaos module
#   scripts/flaky.sh go/...                         # every package of a module
#
# Packages are paths from the repo root (go/… or test/chaos/…); ./internal/… means go/internal/….
#
# Environment (optional):
#   FLAKY_RUN       only tests matching this -run regexp
#   FLAKY_P         go test -p (package binaries at once); on a shared machine also run under
#                   nice: FLAKY_P=2 nice -n 10 scripts/flaky.sh …  (a test that fails only under
#                   load is still a bug: report it, do not raise its timeout)
#   FLAKY_CHAOS_SHORT  default 1: test/chaos packages run with -short (their smoke subset; a full
#                   chaos scenario repeated 20-50x would take hours, and the chaos soak covers that)
#   FLAKY_TIMEOUT   go test -timeout for each package binary (default 60m: it covers all runs)
#   FLAKY_OUT       report directory (default <repo>/.dev/flaky): run-*.jsonl, report.md
#   AETHER_TEST_DYNAMODB_ENDPOINT / AETHER_TEST_REDIS_ADDR — real services for integration tests;
#                   unset → taken from scripts/dev-services.sh if it is running, else they skip.
#
# Replaying a failure: the report prints each package's -shuffle seed. Rerun with that seed (and
# the same -count) to get the same test order.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

COUNT=20
PKGS=()
for a in "$@"; do
  if [[ "$a" =~ ^[0-9]+$ ]]; then COUNT="$a"; else PKGS+=("$a"); fi
done
if [[ ${#PKGS[@]} -eq 0 ]]; then
  awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0" >&2
  exit 2
fi

OUT="${FLAKY_OUT:-$ROOT/.dev/flaky}"
mkdir -p "$OUT"
rm -f "$OUT"/run-*.jsonl "$OUT/report.md"

if [[ -z "${AETHER_TEST_DYNAMODB_ENDPOINT:-}${AETHER_TEST_REDIS_ADDR:-}" ]]; then
  if [[ -x scripts/dev-services.sh ]] && scripts/dev-services.sh status >/dev/null 2>&1; then
    eval "$(scripts/dev-services.sh env)"
  else
    echo "flaky: no AETHER_TEST_* services; integration tests will skip (scripts/dev-services.sh start)" >&2
  fi
fi

# Group the packages by Go module: go test must run from inside the module that owns them.
MODS=()
add_pkg() { # add_pkg MODULE PKG
  local i=0
  while [[ $i -lt ${#MODS[@]} ]]; do
    if [[ "${MODS[$i]}" == "$1" ]]; then
      MOD_PKGS[i]="${MOD_PKGS[$i]} $2"
      return
    fi
    i=$((i + 1))
  done
  MODS+=("$1")
  MOD_PKGS+=("$2")
}
MOD_PKGS=()
for p in "${PKGS[@]}"; do
  p="${p#./}"
  p="${p%/}"
  case "$p" in
  test/chaos) add_pkg test/chaos ./... ;;
  test/chaos/*) add_pkg test/chaos "./${p#test/chaos/}" ;;
  go) add_pkg go ./... ;;
  go/*) add_pkg go "./${p#go/}" ;;
  internal/* | cmd/*) add_pkg go "./$p" ;;
  *)
    echo "flaky: $p is not under go/ or test/chaos/" >&2
    exit 2
    ;;
  esac
done

rc=0
i=0
while [[ $i -lt ${#MODS[@]} ]]; do
  mod="${MODS[$i]}"
  # shellcheck disable=SC2086 # the package list is word-split on purpose
  set -- ${MOD_PKGS[$i]}
  short=""
  [[ "$mod" == test/chaos && "${FLAKY_CHAOS_SHORT:-1}" == 1 ]] && short="-short"
  echo "flaky: $mod: go test -race -count=$COUNT -shuffle=on ${FLAKY_P:+-p $FLAKY_P }$short $*" >&2
  # -json for the report; the human-readable failures are in the report and the jsonl.
  (cd "$mod" && go test -race -count="$COUNT" -shuffle=on -timeout "${FLAKY_TIMEOUT:-60m}" ${FLAKY_P:+-p "$FLAKY_P"} $short \
    ${FLAKY_RUN:+-run "$FLAKY_RUN"} -json "$@") >"$OUT/run-$(echo "$mod" | tr / _).jsonl" || rc=1
  i=$((i + 1))
done

node scripts/flaky-report.mjs "$OUT"/run-*.jsonl --count "$COUNT" --md "$OUT/report.md" || rc=1
echo "flaky: report at $OUT/report.md" >&2
exit "$rc"
