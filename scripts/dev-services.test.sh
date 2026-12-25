#!/usr/bin/env bash
# dev-services.test.sh — regression test for dev-services.sh's process-safety guard and its lock.
#   - `stop` never signals a process it did not start, even when its pid files point at one that
#     names the same service and port (pid reuse on a machine where other DynamoDB Locals /
#     Redises run), and it does stop the one it did start.
#   - start/stop are serialised by an exclusive lock that no daemon inherits.
# The guard cases need neither DynamoDB nor Redis: the processes are `sleep`s renamed with exec -a.
# The live cases need redis-server (REDIS_SERVER or on PATH) and are skipped without it.
#
#   scripts/dev-services.test.sh      # exit 0 = PASS
set -euo pipefail

SCRIPT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/dev-services.sh"
WORK="$(mktemp -d)"
export AETHER_DEV_DIR="$WORK/dev"
mkdir -p "$AETHER_DEV_DIR"
KILL=() # every process this test starts
# shellcheck disable=SC2317,SC2329 # only ever invoked by the EXIT trap, which shellcheck cannot see
cleanup() {
  AETHER_DEV_REDIS_PORT=0 "$SCRIPT" stop redis >/dev/null 2>&1 || true
  if [[ ${#KILL[@]} -gt 0 ]]; then kill "${KILL[@]}" 2>/dev/null || true; fi
  rm -rf "$WORK"
}
trap cleanup EXIT

FAILED=0
ok() { echo "ok   $*"; }
fail() {
  echo "FAIL $*"
  FAILED=1
}
LAST=""
impostor() { # impostor ARGV0 — start a sleep that calls itself ARGV0; its pid lands in LAST
  bash -c "exec -a '$1' sleep 300" >/dev/null 2>&1 </dev/null &
  LAST=$!
  KILL+=("$LAST")
}
started_of() { TZ=UTC LC_ALL=C ps -p "$1" -o lstart=; } # as dev-services.sh records it
write_state() { # write_state NAME PID PORT [STARTED]
  echo "$2" >"$AETHER_DEV_DIR/$1.pid"
  echo "$3" >"$AETHER_DEV_DIR/$1.port"
  if [[ -n "${4:-}" ]]; then echo "$4" >"$AETHER_DEV_DIR/$1.started"; else rm -f "$AETHER_DEV_DIR/$1.started"; fi
}
expect_alive() { # expect_alive CASE PID...
  local c="$1" p
  shift
  for p in "$@"; do
    if kill -0 "$p" 2>/dev/null; then ok "$c: $p survived"; else fail "$c: $p was killed"; fi
  done
}
expect_dead() { # expect_dead CASE PID...
  local c="$1" p
  shift
  for p in "$@"; do
    for _ in $(seq 1 20); do
      kill -0 "$p" 2>/dev/null || break
      sleep 0.1
    done
    if kill -0 "$p" 2>/dev/null; then fail "$c: $p was not stopped"; else ok "$c: $p stopped"; fi
  done
}

impostor 'redis-server *:6379'
R=$LAST
impostor 'java -jar /x/DynamoDBLocal.jar -inMemory -port 8000'
J=$LAST
sleep 0.3

# --- the guard ------------------------------------------------------------------------------

# A: pid files only, no recorded start time (a hand-written or pre-guard state).
write_state redis "$R" 6379
write_state dynamodb "$J" 8000
"$SCRIPT" stop
expect_alive "pid file only" "$R" "$J"

# B: pid reuse. The files are from an earlier run (an old start time); the pid now belongs to a
# process that names the same service and the same port. Ambiguous: warn, touch nothing, and keep
# the state so the user can still act on it.
write_state redis "$R" 6379 "Thu Jan  1 00:00:00 2026"
write_state dynamodb "$J" 8000 "Thu Jan  1 00:00:00 2026"
out="$("$SCRIPT" stop 2>&1)"
expect_alive "reused pid" "$R" "$J"
if [[ -f "$AETHER_DEV_DIR/redis.pid" && -f "$AETHER_DEV_DIR/dynamodb.pid" && "$out" == *"may not be ours"* ]]; then
  ok "reused pid: warned and kept the state files"
else fail "reused pid: state files dropped or no warning (output: $out)"; fi
if AETHER_DEV_REDIS_PORT=0 "$SCRIPT" start redis >/dev/null 2>&1; then fail "reused pid: start went ahead"; else
  ok "reused pid: start refuses rather than launch a second redis"
fi

# C: the right start time, but the process is for a different port than the one recorded.
write_state redis "$R" 6390 "$(started_of "$R")"
write_state dynamodb "$J" 8001 "$(started_of "$J")"
"$SCRIPT" stop
expect_alive "other port" "$R" "$J"

# status must not report an impostor as our running service.
write_state redis "$R" 6379
if "$SCRIPT" status >/dev/null; then fail "status: reported an impostor as running"; else
  ok "status: impostor not reported as running"
fi

# D: a pid that cannot exist (above any pid_max): stop succeeds and clears the state.
write_state redis 99999999 6379 "Thu Jan  1 00:00:00 2026"
if "$SCRIPT" stop redis && [[ ! -f "$AETHER_DEV_DIR/redis.pid" ]]; then ok "dead pid: state cleared"; else
  fail "dead pid: stop failed or left the state"
fi

# E (positive): the process start recorded, exactly — stop must stop it. Without this case a guard
# that refused everything would pass A-D.
impostor 'redis-server 127.0.0.1:6391'
R2=$LAST
impostor 'java -jar /x/DynamoDBLocal.jar -inMemory -port 8002'
J2=$LAST
sleep 0.3
write_state redis "$R2" 6391 "$(started_of "$R2")"
write_state dynamodb "$J2" 8002 "$(started_of "$J2")"
# In another time zone and locale than the start was recorded in: the start time still matches.
TZ=Asia/Kolkata LANG=de_DE.UTF-8 "$SCRIPT" stop
expect_dead "ours" "$R2" "$J2"
if [[ -e "$AETHER_DEV_DIR/redis.pid" || -e "$AETHER_DEV_DIR/dynamodb.pid" ]]; then
  fail "ours: state files left after stop"
else ok "ours: state cleared"; fi
expect_alive "ours (bystanders)" "$R" "$J"

# --- the lock -------------------------------------------------------------------------------

# F: stop waits for a held lock instead of running alongside its holder.
hold_lock() { # hold_lock SECONDS — hold $AETHER_DEV_DIR/lock from a background process
  if command -v flock >/dev/null 2>&1; then
    flock "$AETHER_DEV_DIR/lock" sleep "$1" &
  else
    perl -MFcntl=:flock -e 'open(my $f, ">>", $ARGV[0]) or die; flock($f, LOCK_EX) or die; sleep $ARGV[1]' \
      "$AETHER_DEV_DIR/lock" "$1" &
  fi
  KILL+=("$!")
  sleep 0.5
}
hold_lock 3
t0=$SECONDS
"$SCRIPT" stop >/dev/null 2>&1
if ((SECONDS - t0 >= 2)); then ok "lock: stop waited for the holder ($((SECONDS - t0))s)"; else
  fail "lock: stop did not wait for the holder ($((SECONDS - t0))s)"
fi

# --- live (real redis-server) ---------------------------------------------------------------
if ! command -v "${REDIS_SERVER:-redis-server}" >/dev/null 2>&1; then
  echo "skip live cases: no redis-server (set REDIS_SERVER)"
else
  export AETHER_DEV_RUNTIME=local AETHER_DEV_REDIS_PORT=0
  # G: three concurrent starts launch exactly one redis; the others find it running.
  starts=()
  for i in 1 2 3; do
    "$SCRIPT" start redis >"$WORK/start$i.log" 2>&1 &
    starts+=("$!")
  done
  wait "${starts[@]}" || true # not a bare wait: the impostors above are children too
  launched="$(cat "$WORK"/start?.log | grep -c 'redis up on' || true)"
  reused="$(cat "$WORK"/start?.log | grep -c 'redis already running' || true)"
  if [[ "$launched" == 1 && "$reused" == 2 ]]; then ok "lock: 3 concurrent starts, 1 launch"; else
    fail "lock: 3 concurrent starts: $launched launched, $reused reused"
    cat "$WORK"/start?.log
  fi
  pid="$(cat "$AETHER_DEV_DIR/redis.pid" 2>/dev/null || true)"
  # H: the daemon does not hold the lock (it would block every later start/stop until it exits).
  if [[ -d /proc/$pid/fd ]]; then
    held=no
    for fd in "/proc/$pid/fd"/*; do
      if [[ "$(readlink "$fd" 2>/dev/null || true)" == "$AETHER_DEV_DIR/lock" ]]; then held=yes; fi
    done
    if [[ $held == yes ]]; then fail "lock: redis inherited the lock fd"; else
      ok "lock: redis does not hold the lock fd"
    fi
  elif command -v lsof >/dev/null 2>&1; then
    if lsof -p "$pid" 2>/dev/null | grep -q "$AETHER_DEV_DIR/lock"; then fail "lock: redis inherited the lock fd"; else
      ok "lock: redis does not hold the lock fd"
    fi
  fi
  if "$SCRIPT" status redis >/dev/null && "$SCRIPT" stop redis && ! kill -0 "$pid" 2>/dev/null; then
    ok "live: status up, stop stopped pid $pid"
  else fail "live: status/stop of a real redis (pid $pid)"; fi

  # I: with port 0, a redis that dies at once (it lost the port to someone between the probe and
  # the bind) is retried on another port. The wrapper fails its first run, then is the real thing.
  real="$(command -v "${REDIS_SERVER:-redis-server}")"
  mkdir -p "$WORK/bin"
  cat >"$WORK/bin/redis-server" <<WRAPPER
#!/usr/bin/env bash
n="\$(cat "$WORK/tries" 2>/dev/null || echo 0)"
echo "\$((n + 1))" >"$WORK/tries"
if [[ "\$n" -ge 1 ]]; then exec "$real" "\$@"; fi
echo "simulated: bind: Address already in use" >&2
exit 1
WRAPPER
  chmod +x "$WORK/bin/redis-server"
  if REDIS_SERVER="$WORK/bin/redis-server" "$SCRIPT" start redis >"$WORK/retry.log" 2>&1 &&
    grep -q 'retrying on another port' "$WORK/retry.log" && [[ "$(cat "$WORK/tries")" == 2 ]]; then
    ok "port 0: an early exit is retried on another port"
  else
    fail "port 0: early exit not retried"
    cat "$WORK/retry.log"
  fi
  "$SCRIPT" stop redis >/dev/null 2>&1

  # J: a port the user asked for is not swapped for another behind their back.
  echo 0 >"$WORK/tries"
  fixed=""
  for p in 23456 23457 23458 23459; do
    if ! (exec 3<>"/dev/tcp/127.0.0.1/$p") 2>/dev/null; then
      fixed=$p
      break
    fi
  done
  if REDIS_SERVER="$WORK/bin/redis-server" AETHER_DEV_REDIS_PORT="$fixed" "$SCRIPT" start redis >"$WORK/fixed.log" 2>&1; then
    fail "fixed port: start succeeded after the service exited"
  elif grep -q 'retrying' "$WORK/fixed.log" || [[ "$(cat "$WORK/tries")" != 1 ]]; then
    fail "fixed port: retried on another port"
  else ok "fixed port: an early exit fails, no retry"; fi

  # K: a start killed while its redis was still coming up leaves that redis running. The next start
  # must wait for it to answer, not report it up at once. The wrapper holds redis "starting" until
  # the test creates $WORK/go, so the case does not depend on how loaded the machine is.
  cat >"$WORK/bin/redis-server" <<WRAPPER
#!/usr/bin/env bash
while [[ ! -e "$WORK/go" ]]; do sleep 0.1; done
exec "$real" "\$@"
WRAPPER
  REDIS_SERVER="$WORK/bin/redis-server" "$SCRIPT" start redis >/dev/null 2>&1 &
  first=$!
  for _ in $(seq 1 300); do # until the first start has launched it and recorded it
    if [[ -s "$AETHER_DEV_DIR/redis.started" ]]; then break; fi
    sleep 0.1
  done
  kill "$first" 2>/dev/null || true
  wait "$first" 2>/dev/null || true
  "$SCRIPT" start redis >"$WORK/again.log" 2>&1 &
  second=$!
  for _ in $(seq 1 100); do # 10s+: a start that does not wait has long returned by then
    if ! kill -0 "$second" 2>/dev/null; then break; fi
    sleep 0.1
  done
  if kill -0 "$second" 2>/dev/null; then
    touch "$WORK/go" # it is waiting, as it should: now let redis come up
    if wait "$second" && grep -q 'already running' "$WORK/again.log" && "$SCRIPT" status redis >/dev/null; then
      ok "still starting: start waited until it answered"
    else
      fail "still starting: start failed once redis came up"
      cat "$WORK/again.log"
    fi
  else
    fail "still starting: start returned while redis was not answering yet"
    cat "$WORK/again.log"
  fi
  touch "$WORK/go"
  "$SCRIPT" stop redis >/dev/null 2>&1
fi

[[ $FAILED == 0 ]] && echo "dev-services.test: PASS" || echo "dev-services.test: FAIL"
exit "$FAILED"
