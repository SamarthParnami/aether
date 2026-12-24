#!/usr/bin/env bash
# dev-services.test.sh — regression test for dev-services.sh's process-safety guard: `stop` must
# never signal a process it did not start, even when its pid files point at one that names the
# same service and port (pid reuse on a machine where other DynamoDB Locals / Redises run).
# Needs neither DynamoDB nor Redis: the impostors are `sleep` processes renamed with exec -a.
#
#   scripts/dev-services.test.sh      # exit 0 = every impostor survived
set -euo pipefail

SCRIPT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/dev-services.sh"
WORK="$(mktemp -d)"
export AETHER_DEV_DIR="$WORK/dev"
mkdir -p "$AETHER_DEV_DIR"
R="" J=""
# shellcheck disable=SC2317,SC2329 # only ever invoked by the EXIT trap, which shellcheck cannot see
cleanup() {
  kill ${R:+"$R"} ${J:+"$J"} 2>/dev/null || true
  rm -rf "$WORK"
}
trap cleanup EXIT

FAILED=0
LAST=""
impostor() { # impostor ARGV0 — start a sleep that calls itself ARGV0; its pid lands in LAST
  bash -c "exec -a '$1' sleep 300" >/dev/null 2>&1 </dev/null &
  LAST=$!
}
write_state() { # write_state NAME PID PORT [STARTED]
  echo "$2" >"$AETHER_DEV_DIR/$1.pid"
  echo "$3" >"$AETHER_DEV_DIR/$1.port"
  if [[ -n "${4:-}" ]]; then echo "$4" >"$AETHER_DEV_DIR/$1.started"; fi
}
expect_alive() { # expect_alive CASE PID...
  local c="$1" p
  shift
  for p in "$@"; do
    if kill -0 "$p" 2>/dev/null; then echo "ok   $c: impostor $p survived"; else
      echo "FAIL $c: impostor $p was killed"
      FAILED=1
    fi
  done
}

impostor 'redis-server *:6379'
R=$LAST
impostor 'java -jar /x/DynamoDBLocal.jar -inMemory -port 8000'
J=$LAST
sleep 0.3

# A: pid files only, no recorded start time (a hand-written or pre-guard state).
write_state redis "$R" 6379
write_state dynamodb "$J" 8000
"$SCRIPT" stop
expect_alive "pid file only" "$R" "$J"

# B: pid reuse. The files are from an earlier run (an old start time); the pid now belongs to a
# process that names the same service and the same port.
write_state redis "$R" 6379 "Thu Jan  1 00:00:00 2026"
write_state dynamodb "$J" 8000 "Thu Jan  1 00:00:00 2026"
"$SCRIPT" stop
expect_alive "reused pid" "$R" "$J"

# C: the right start time, but the process is for a different port than the one recorded.
write_state redis "$R" 6390 "$(ps -p "$R" -o lstart=)"
write_state dynamodb "$J" 8001 "$(ps -p "$J" -o lstart=)"
"$SCRIPT" stop
expect_alive "other port" "$R" "$J"

# status must not report an impostor as our running service.
write_state redis "$R" 6379
if "$SCRIPT" status >/dev/null; then
  echo "FAIL status: reported an impostor as running"
  FAILED=1
else
  echo "ok   status: impostor not reported as running"
fi

# A lock left by a dead holder is broken, not waited on forever.
mkdir -p "$AETHER_DEV_DIR/.lock"
echo 999999 >"$AETHER_DEV_DIR/.lock/pid"
if AETHER_DEV_START_TIMEOUT=2 "$SCRIPT" stop; then echo "ok   stale lock: broken"; else
  echo "FAIL stale lock: stop did not get the lock"
  FAILED=1
fi

[[ $FAILED == 0 ]] && echo "dev-services.test: PASS" || echo "dev-services.test: FAIL"
exit "$FAILED"
