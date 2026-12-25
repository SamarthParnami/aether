#!/usr/bin/env bash
# dev-services.test.sh — regression test for dev-services.sh's process-safety guard and its lock.
#   - `stop` never signals a process it did not start, even when its pid files point at one that
#     names the same service and port (pid reuse on a machine where other DynamoDB Locals /
#     Redises run), and it does stop the one it did start.
#   - start/stop are serialised by an exclusive per-user lock that no daemon inherits, at a fixed
#     path, and a lock file that is a symlink or not a plain file is refused.
#   - every DynamoDB Local start path turns telemetry off (fake java and fake docker record it).
# The guard and fake cases need neither DynamoDB nor Redis: the processes are `sleep`s renamed with
# exec -a, or fake java/docker scripts.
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
  restore_lock
  AETHER_DEV_REDIS_PORT=0 "$SCRIPT" stop redis >/dev/null 2>&1 || true
  if [[ ${#KILL[@]} -gt 0 ]]; then kill "${KILL[@]}" 2>/dev/null || true; fi
  rm -rf "$WORK"
}
LOCKF="/tmp/aether-dev-services-$(id -u).lock" # as dev-services.sh computes it
LOCK_SAVED="$LOCKF.test-$$"                      # case Q moves the real one here for a while
# shellcheck disable=SC2317,SC2329 # also run by the EXIT trap
restore_lock() {
  if [[ -e "$LOCK_SAVED" ]]; then
    rm -rf "$LOCKF" 2>/dev/null || sudo -n rm -f "$LOCKF" || true # case Q's root-owned file
    mv -f "$LOCK_SAVED" "$LOCKF"
  fi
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
  bash -c "exec -a '$1' sleep 3600" >/dev/null 2>&1 </dev/null & # outlives any run; cleanup kills it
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
# One per user, wherever the state dir is and whatever $TMPDIR / $XDG_RUNTIME_DIR say: LOCKF.
holds_lock() { # holds_lock PID — the process has the lock file open (matched by name: macOS
  local fd #    lsof prints /private/tmp/… for /tmp/…)
  if [[ -d /proc/$1/fd ]]; then
    for fd in "/proc/$1/fd"/*; do
      if [[ "$(readlink "$fd" 2>/dev/null || true)" == */"${LOCKF##*/}" ]]; then return 0; fi
    done
    return 1
  fi
  lsof -p "$1" 2>/dev/null | grep -qF "${LOCKF##*/}"
}
expect_no_lock_fd() { # expect_no_lock_fd WHAT PID
  if [[ -z "$2" ]]; then fail "lock: $1: no pid to check"; elif holds_lock "$2"; then
    fail "lock: $1 inherited the lock fd (every later start/stop would wait for it to exit)"
  else ok "lock: $1 does not hold the lock fd"; fi
}

# F: stop waits for a held lock instead of running alongside its holder, even from another state
# dir (another worktree) and with other $TMPDIR / $XDG_RUNTIME_DIR (a terminal and a sandboxed
# agent): the lock is per user, at a fixed path.
hold_lock() { # hold_lock SECONDS — hold the lock from a background process
  if command -v flock >/dev/null 2>&1; then
    flock "$LOCKF" sleep "$1" &
  else
    perl -MFcntl=:flock -e 'open(my $f, ">>", $ARGV[0]) or die; flock($f, LOCK_EX) or die; sleep $ARGV[1]' \
      "$LOCKF" "$1" &
  fi
  KILL+=("$!")
  sleep 0.5
}
hold_lock 3
mkdir -p "$WORK/other-xdg" "$WORK/other-tmp"
t0=$SECONDS
AETHER_DEV_DIR="$WORK/other-worktree" XDG_RUNTIME_DIR="$WORK/other-xdg" TMPDIR="$WORK/other-tmp" \
  "$SCRIPT" stop >/dev/null 2>&1
if ((SECONDS - t0 >= 2)); then ok "lock: a stop from another state dir and env waited for the holder ($((SECONDS - t0))s)"; else
  fail "lock: a stop from another state dir and env did not wait for the holder ($((SECONDS - t0))s)"
fi

# Q: /tmp is shared by every user, so a lock file that is a symlink, or not a plain file, is
# refused with the reason on stderr: no file is created through the link and nothing is launched.
# The real lock file is moved aside for the case (a rename keeps its inode, so anyone holding it
# keeps the lock) and put back after, also by the EXIT trap.
mkdir -p "$WORK/fakeredis"
cat >"$WORK/fakeredis/redis-server" <<FAKE
#!/usr/bin/env bash
touch "$WORK/fakeredis/launched"
exit 1
FAKE
chmod +x "$WORK/fakeredis/redis-server"
refused() { # refused WHAT REASON — start redis must refuse the lock file, saying REASON
  local out rc=0
  out="$(AETHER_DEV_RUNTIME=local REDIS_SERVER="$WORK/fakeredis/redis-server" AETHER_DEV_REDIS_PORT=0 \
    AETHER_DEV_START_TIMEOUT=3 "$SCRIPT" start redis 2>&1)" || rc=$?
  if [[ $rc == 0 ]]; then fail "lock: $1: start succeeded"; elif [[ "$out" != *"refusing the lock file"*"$2"* ]]; then
    fail "lock: $1: start failed without saying \"$2\": $out"
  elif [[ -e "$WORK/fakeredis/launched" ]]; then fail "lock: $1: redis was launched anyway"; else
    ok "lock: $1 is refused ($2)"
  fi
  rm -f "$WORK/fakeredis/launched"
}
: >>"$LOCKF"
mv "$LOCKF" "$LOCK_SAVED"
ln -s "$WORK/lock-target" "$LOCKF"
refused "a symlink" "it is a symlink"
if [[ -e "$WORK/lock-target" ]]; then fail "lock: a symlink: its target was created"; else
  ok "lock: a symlink is not followed"
fi
rm -f "$LOCKF"
mkdir "$LOCKF"
refused "a directory" "it is not a regular file"
rmdir "$LOCKF"
if sudo -n true 2>/dev/null; then # CI runners; not on a workstation
  : >"$LOCKF"
  sudo -n chown 0:0 "$LOCKF"
  refused "another user's file" "it belongs to another user"
  sudo -n rm -f "$LOCKF"
else echo "skip lock: another user's file (needs passwordless sudo to make one)"; fi
restore_lock
if [[ -f "$LOCKF" && ! -L "$LOCKF" && -O "$LOCKF" ]]; then ok "lock: the real lock file is back"; else
  fail "lock: the real lock file was not put back"
fi

# --- fakes: how each DynamoDB Local start path launches it -------------------------------------
unused_port() { # unused_port — print a port nothing listens on (random: test runs may overlap)
  local p
  for _ in $(seq 1 100); do
    p=$((20000 + RANDOM % 12768))
    if ! (exec 3<>"/dev/tcp/127.0.0.1/$p") 2>/dev/null; then
      echo "$p"
      return 0
    fi
  done
  echo "unused_port: no free port found" >&2
  return 1
}
mkdir -p "$WORK/bin" "$WORK/ddb" "$WORK/fakedocker"

# L: the jar path. A fake java records its argv, env and cwd, then idles without answering: start
# must have turned telemetry off both ways, run it from the state dir, not leaked the lock into
# it, and, when it never answers, stopped it again.
: >"$WORK/ddb/DynamoDBLocal.jar"
cat >"$WORK/bin/java" <<FAKE
#!/usr/bin/env bash
{ echo "argv: \$*"; echo "env: DDB_LOCAL_TELEMETRY=\${DDB_LOCAL_TELEMETRY:-unset}"; echo "cwd: \$PWD"; } >"$WORK/java.rec"
while :; do sleep 1; done
FAKE
chmod +x "$WORK/bin/java"
JAVA="$WORK/bin/java" DYNAMODB_LOCAL_JAR="$WORK/ddb/DynamoDBLocal.jar" AETHER_DEV_RUNTIME=local \
  AETHER_DEV_DYNAMODB_PORT=0 AETHER_DEV_START_TIMEOUT=5 "$SCRIPT" start dynamodb >"$WORK/fakejava.log" 2>&1 &
st=$!
while kill -0 "$st" 2>/dev/null && ! [[ -s "$WORK/java.rec" && -s "$AETHER_DEV_DIR/dynamodb.started" ]]; do
  sleep 0.1 # (the start may first wait for the lock)
done
jpid="$(cat "$AETHER_DEV_DIR/dynamodb.pid" 2>/dev/null || true)"
rec="$(cat "$WORK/java.rec" 2>/dev/null || true)"
if [[ "$rec" == *" -disableTelemetry "* && "$rec" == *"DDB_LOCAL_TELEMETRY=0"* && "$rec" == *"cwd: $AETHER_DEV_DIR"* ]]; then
  ok "jar path: -disableTelemetry, DDB_LOCAL_TELEMETRY=0, run in the state dir"
else fail "jar path: telemetry or cwd wrong: $rec"; fi
expect_no_lock_fd "DynamoDB Local (jar)" "$jpid"
if wait "$st"; then fail "jar path: start reported a DynamoDB that never answered"; else
  ok "jar path: start fails when DynamoDB never answers"
fi
expect_dead "jar path: stopped after the timeout" "$jpid"

# M: the docker path. A fake docker records `docker run`; its container never comes up.
cat >"$WORK/fakedocker/docker" <<FAKE
#!/usr/bin/env bash
case "\$1" in
info) exit 0 ;;
run) echo "\$*" >>"$WORK/docker.rec" && sleep "\${FAKE_RUN_SECONDS:-0}" && echo 0123456789abcdef ;;
inspect) if [[ -e "$WORK/container.up" ]]; then echo true; else echo false; fi ;;
stop) exit 1 ;;
esac
FAKE
chmod +x "$WORK/fakedocker/docker"
PATH="$WORK/fakedocker:$PATH" AETHER_DEV_RUNTIME=docker AETHER_DEV_DYNAMODB_PORT="$(unused_port)" \
  "$SCRIPT" start dynamodb >/dev/null 2>&1 || true
rec="$(cat "$WORK/docker.rec" 2>/dev/null || true)"
if [[ "$rec" == *"-e DDB_LOCAL_TELEMETRY=0 "* && "$rec" == *" -disableTelemetry"* && "$rec" == *"-p 127.0.0.1:"* ]]; then
  ok "docker path: -e DDB_LOCAL_TELEMETRY=0, -disableTelemetry, published on 127.0.0.1 only"
else fail "docker path: docker run was: $rec"; fi

# O: a start killed during `docker run` (say, a long pull). The CLI goes on, and holds the lock
# until it has written the container id, so the next start finds that container rather than
# launching a second one.
: >"$WORK/docker.rec"
touch "$WORK/container.up"
PATH="$WORK/fakedocker:$PATH" AETHER_DEV_RUNTIME=docker AETHER_DEV_REDIS_PORT="$(unused_port)" \
  FAKE_RUN_SECONDS=4 "$SCRIPT" start redis >/dev/null 2>&1 &
st=$!
while kill -0 "$st" 2>/dev/null && [[ ! -s "$WORK/docker.rec" ]]; do sleep 0.1; done # until the CLI runs
kill "$st" 2>/dev/null || true
wait "$st" 2>/dev/null || true
PATH="$WORK/fakedocker:$PATH" AETHER_DEV_RUNTIME=docker AETHER_DEV_REDIS_PORT="$(unused_port)" \
  AETHER_DEV_START_TIMEOUT=2 "$SCRIPT" start redis >/dev/null 2>&1 || true
runs="$(grep -c . "$WORK/docker.rec" || true)"
if [[ "$runs" == 1 && "$(cat "$AETHER_DEV_DIR/redis.container" 2>/dev/null)" == 0123456789abcdef ]]; then
  ok "killed mid docker run: the next start found its container, no second docker run"
else fail "killed mid docker run: $runs docker runs, container file: $(cat "$AETHER_DEV_DIR/redis.container" 2>/dev/null)"; fi
rm -f "$WORK/container.up"
PATH="$WORK/fakedocker:$PATH" "$SCRIPT" stop redis >/dev/null 2>&1 || true

# P: AETHER_DEV_START_TIMEOUT is seconds, even when each probe is slow: a "container" whose port
# accepts connections and never answers (a perl listener) is given up on after ~3s, not after
# 12 probes of 2s each.
sink="$(unused_port)"
perl -MIO::Socket::INET -e 'my $s = IO::Socket::INET->new(LocalAddr => "127.0.0.1", LocalPort => $ARGV[0],
  Listen => 16, ReuseAddr => 1) or die "listen: $!\n"; my @held; while (my $c = $s->accept) { push @held, $c }' \
  "$sink" >/dev/null 2>&1 &
KILL+=("$!")
sleep 0.5
touch "$WORK/container.up"
echo 0123456789abcdef >"$AETHER_DEV_DIR/redis.container"
echo "$sink" >"$AETHER_DEV_DIR/redis.port"
t0=$SECONDS
PATH="$WORK/fakedocker:$PATH" AETHER_DEV_START_TIMEOUT=3 "$SCRIPT" start redis >/dev/null 2>&1 || true
if ((SECONDS - t0 <= 8)); then ok "start timeout: 3s took $((SECONDS - t0))s with slow probes"; else
  fail "start timeout: 3s took $((SECONDS - t0))s with slow probes"
fi
rm -f "$WORK/container.up"
PATH="$WORK/fakedocker:$PATH" "$SCRIPT" stop redis >/dev/null 2>&1 || true

# N: a container that docker fails to stop: stop says so, exits 1, and keeps the state.
touch "$WORK/container.up"
echo 0123456789abcdef >"$AETHER_DEV_DIR/redis.container"
echo 6399 >"$AETHER_DEV_DIR/redis.port"
if PATH="$WORK/fakedocker:$PATH" "$SCRIPT" stop redis >/dev/null 2>&1; then
  fail "docker stop failed: stop exited 0"
elif [[ ! -f "$AETHER_DEV_DIR/redis.container" ]]; then fail "docker stop failed: state dropped"; else
  ok "docker stop failed: stop exits 1 and keeps the state"
fi
rm -f "$WORK/container.up"
PATH="$WORK/fakedocker:$PATH" "$SCRIPT" stop redis >/dev/null 2>&1 || true # gone now: clears it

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
  expect_no_lock_fd "redis" "$pid"
  if "$SCRIPT" status redis >/dev/null && "$SCRIPT" stop redis && ! kill -0 "$pid" 2>/dev/null; then
    ok "live: status up, stop stopped pid $pid"
  else fail "live: status/stop of a real redis (pid $pid)"; fi

  # I: with port 0, a redis that dies at once (it lost the port to someone between the probe and
  # the bind) is retried on another port. The wrapper fails its first run, then is the real thing.
  real="$(command -v "${REDIS_SERVER:-redis-server}")"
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
  fixed="$(unused_port)"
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
  while kill -0 "$first" 2>/dev/null && [[ ! -s "$AETHER_DEV_DIR/redis.started" ]]; do
    sleep 0.1 # until the first start has launched it and recorded it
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
