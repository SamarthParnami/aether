#!/usr/bin/env bash
# dev-services.sh — start/stop the real services the integration tests need: DynamoDB Local
# (in-memory) and Redis. Mirrors CI's service containers (.github/workflows/ci.yml).
#
#   scripts/dev-services.sh start  [dynamodb|redis]...  # idempotent: a running service is left alone
#   scripts/dev-services.sh stop   [dynamodb|redis]...  # stops only what this script started
#   scripts/dev-services.sh status [dynamodb|redis]...  # exit 0 iff all named are up
#   scripts/dev-services.sh env    [dynamodb|redis]...  # AETHER_TEST_* exports: eval "$(… env)"
# No service named = both. Each daemon runs in its own process group, so a Ctrl-C in the terminal
# that started it (e.g. during test-all --keep-services) does not take it down.
#
# How each service runs (AETHER_DEV_RUNTIME):
#   auto (default) — docker if it is available, else local binaries, else print how to install
#   docker         — amazon/dynamodb-local and redis images (same tags as CI), published on 127.0.0.1
#   local          — DynamoDB Local's jar + java, and redis-server (bound to 127.0.0.1)
# Docker is preferred because DynamoDB Local's jar has no bind option: run locally it listens on
# ALL interfaces, unauthenticated, with CORS '*'. Off a trusted network, firewall its port.
#
# Telemetry: DynamoDB Local phones home to AWS unless told not to, so every start passes
# -disableTelemetry AND DDB_LOCAL_TELEMETRY=0, and runs in .dev/ (it writes a metadata file to cwd).
#
# Environment (all optional):
#   AETHER_DEV_DYNAMODB_PORT  default 8000; 0 = pick a free port (recorded in .dev/dynamodb.port)
#   AETHER_DEV_REDIS_PORT     default 6379; 0 = pick a free port (recorded in .dev/redis.port)
#   AETHER_DEV_RUNTIME        auto | docker | local (see above)
#   AETHER_DEV_START_TIMEOUT  seconds to wait for a service to answer, default 60
#   AETHER_DEV_DIR            state dir for pid/port/log files, default <repo>/.dev (gitignored)
#   DYNAMODB_LOCAL_JAR        path to DynamoDBLocal.jar (its DynamoDBLocal_lib/ must sit next to it)
#   JAVA                      java binary (default: java on PATH, then $JAVA_HOME/bin/java)
#   REDIS_SERVER              redis-server binary (default: redis-server on PATH)
#
# Safety: a process is signalled only if its pid, its start time (ps lstart, read in UTC) AND its
# command line (service + port) all match what start recorded, so a recycled pid or another agent's
# DynamoDB/Redis is never touched. If the command and port match but the start time does not, the
# script warns and keeps the state files rather than guess. start and stop hold an exclusive
# per-user lock, /tmp/aether-dev-services-<uid>.lock (flock(1), or perl's flock where flock(1) is
# missing, as on macOS), so concurrent starts, from any worktree and any shell environment, cannot
# both launch a service. A lock file that is a symlink or belongs to another user is refused.
#
# Portable to macOS's bash 3.2: no associative arrays, no /proc, no setsid.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DEV_DIR="${AETHER_DEV_DIR:-$ROOT/.dev}"
DDB_IMAGE="amazon/dynamodb-local:3.3.2" # keep in step with ci.yml
REDIS_IMAGE="redis:7.4.2"               # keep in step with ci.yml
START_TIMEOUT="${AETHER_DEV_START_TIMEOUT:-60}"
CR=$'\r'

log() { printf 'dev-services: %s\n' "$*" >&2; }

# --- probes ---------------------------------------------------------------------------------

# port_open PORT — something accepts TCP connections on 127.0.0.1:PORT.
port_open() { (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null; }

# free_port — a port nothing listens on, from 20000-32767: below the kernel's ephemeral range
# (Linux 32768-60999, macOS 49152-65535), so an outgoing connection cannot be holding it either.
free_port() {
  local p
  for _ in $(seq 1 50); do
    p=$((20000 + RANDOM % 12768))
    port_open "$p" || {
      echo "$p"
      return 0
    }
  done
  log "could not find a free port"
  return 1
}

# ask PORT REQUEST — send REQUEST, print the whole reply (each read waits at most 2s).
ask() {
  (
    exec 3<>"/dev/tcp/127.0.0.1/$1" || exit 1
    printf '%s' "$2" >&3
    l=""
    while IFS= read -r -t 2 l <&3 || [[ -n "$l" ]]; do
      printf '%s\n' "$l"
      l=""
    done
  ) 2>/dev/null || true
}

# ready NAME PORT — the service answers its own protocol, not merely accepts TCP (docker's port
# proxy accepts connections long before the container's server is up).
ready() {
  local reply
  case "$1" in
  redis)
    reply="$(ask "$2" "PING$CR"$'\n'"QUIT$CR"$'\n')" # QUIT: redis closes, so no 2s read timeout
    [[ "$reply" == "+PONG"* ]]
    ;;
  dynamodb)
    # A real DynamoDB call. DynamoDB Local parses the credential scope but never checks the signature.
    reply="$(ask "$2" "POST / HTTP/1.1${CR}
Host: 127.0.0.1${CR}
X-Amz-Target: DynamoDB_20120810.ListTables${CR}
Content-Type: application/x-amz-json-1.0${CR}
Authorization: AWS4-HMAC-SHA256 Credential=devservices/20260101/us-east-1/dynamodb/aws4_request, SignedHeaders=host, Signature=0${CR}
Content-Length: 2${CR}
Connection: close${CR}
${CR}
{}")"
    [[ "$reply" == "HTTP/1.1 200"* && "$reply" == *'"TableNames"'* ]]
    ;;
  *) return 1 ;;
  esac
}

# wait_ready NAME PORT — 0 once it answers; 2 if its process or container exited; 1 on timeout.
wait_ready() {
  local name="$1" port="$2" cid end=$((SECONDS + START_TIMEOUT))
  while ((SECONDS < end)); do # a deadline, not a loop count: one probe can take seconds
    ready "$name" "$port" && return 0
    if [[ -f "$DEV_DIR/$name.pid" ]] && ! kill -0 "$(cat "$DEV_DIR/$name.pid")" 2>/dev/null; then
      log "$name exited during startup; last lines of $DEV_DIR/$name.log:"
      tail -n 20 "$DEV_DIR/$name.log" >&2 || true
      return 2
    fi
    cid="$(cat "$DEV_DIR/$name.container" 2>/dev/null || true)"
    if [[ -n "$cid" && "$(docker inspect -f '{{.State.Running}}' "$cid" 2>/dev/null || true)" != true ]]; then
      log "$name container ${cid:0:12} exited during startup"
      docker logs "$cid" 2>&1 | tail -n 20 >&2 || true
      return 2
    fi
    sleep 0.25
  done
  log "$name did not answer on :$port within ${START_TIMEOUT}s (AETHER_DEV_START_TIMEOUT); see $DEV_DIR/$name.log"
  return 1
}

# --- binary discovery -----------------------------------------------------------------------

first_file() { # first_file TEST CANDIDATE... — print the first candidate passing `test TEST`
  local t="$1" c
  shift
  for c in "$@"; do
    if [[ -n "$c" ]] && test "$t" "$c"; then
      echo "$c"
      return 0
    fi
  done
  return 1
}

find_ddb_jar() {
  first_file -f "${DYNAMODB_LOCAL_JAR:-}" \
    "${AETHER_DYNAMODB_LOCAL_DIR:+$AETHER_DYNAMODB_LOCAL_DIR/DynamoDBLocal.jar}" \
    "$HOME/sdk/dynamodb-local/DynamoDBLocal.jar" "$HOME/.local/share/dynamodb-local/DynamoDBLocal.jar" \
    /opt/dynamodb-local/DynamoDBLocal.jar
}
find_java() {
  first_file -x "${JAVA:-}" "$(command -v java 2>/dev/null || true)" \
    "${JAVA_HOME:+$JAVA_HOME/bin/java}" "$HOME/sdk/jre21/bin/java"
}
find_redis() {
  first_file -x "${REDIS_SERVER:-}" "$(command -v redis-server 2>/dev/null || true)" \
    "$HOME/sdk/bin/redis-server" /opt/homebrew/bin/redis-server /usr/local/bin/redis-server
}

DOCKER="" # yes/no, probed once
have_docker() {
  if [[ -z "$DOCKER" ]]; then
    DOCKER=no
    if command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1; then DOCKER=yes; fi
  fi
  [[ "$DOCKER" == yes ]]
}

# --- per-service state ----------------------------------------------------------------------
# .dev/<name>.port       the port it listens on
# .dev/<name>.pid        pid of a locally started process
# .dev/<name>.started    that process's start time (ps -o lstart=), recorded at start
# .dev/<name>.container  docker container id

state_port() { cat "$DEV_DIR/$1.port" 2>/dev/null || true; }
clear_state() { rm -f "$DEV_DIR/$1".{pid,started,container,port}; }
pattern_of() { case "$1" in dynamodb) echo DynamoDBLocal.jar ;; redis) echo redis-server ;; esac; }
# lstart PID — the process's start time, in UTC and the C locale so a TZ or LANG change between
# start and stop cannot make our own process look like a stranger.
lstart() { TZ=UTC LC_ALL=C ps -p "$1" -o lstart= 2>/dev/null || true; }

# ours_pid NAME — print the pid and return 0 iff it is still exactly the process start recorded:
# alive, a command line naming this service and its port, and the same start time. Returns 2 when
# command and port match but the start time does not (ambiguous: ours, recorded under an older
# version of this script, or a recycled pid), else 1.
ours_pid() {
  local name="$1" pid started port cmd
  pid="$(cat "$DEV_DIR/$name.pid" 2>/dev/null)" || return 1
  started="$(cat "$DEV_DIR/$name.started" 2>/dev/null)" || return 1
  port="$(state_port "$name")"
  [[ -n "$pid" && -n "$started" && -n "$port" ]] || return 1
  kill -0 "$pid" 2>/dev/null || return 1
  cmd="$(ps -p "$pid" -o command= 2>/dev/null || true)"
  [[ "$cmd" == *"$(pattern_of "$name")"* && "$cmd" =~ (^|[^0-9])$port([^0-9]|$) ]] || return 1
  [[ "$(lstart "$pid")" == "$started" ]] || return 2
  echo "$pid"
}

# ambiguous NAME — warn about an ours_pid 2 and leave the process and the state files alone.
ambiguous() {
  log "$1: pid $(cat "$DEV_DIR/$1.pid") runs $(pattern_of "$1") on :$(state_port "$1") but did not start at the"
  log "  recorded time, so it may not be ours; not touching it. If it is yours: kill it, then rm $DEV_DIR/$1.*"
}

ours_container() { # ours_container NAME — print the container id iff it is running
  local cid
  cid="$(cat "$DEV_DIR/$1.container" 2>/dev/null)" || return 1
  [[ -n "$cid" && "$(docker inspect -f '{{.State.Running}}' "$cid" 2>/dev/null || true)" == true ]] || return 1
  echo "$cid"
}

running() { ours_pid "$1" >/dev/null || ours_container "$1" >/dev/null; }
pid_state() { # pid_state NAME — ours_pid's return code, without its output
  local rc=0
  ours_pid "$1" >/dev/null || rc=$?
  return "$rc"
}

record_pid() { # record_pid NAME PID
  echo "$2" >"$DEV_DIR/$1.pid"
  lstart "$2" >"$DEV_DIR/$1.started"
}

# --- start ----------------------------------------------------------------------------------

ddb_local() {
  local port="$1" jar java
  jar="$(find_ddb_jar)" || return 1
  java="$(find_java)" || {
    log "found $jar but no java (set JAVA or JAVA_HOME)"
    return 1
  }
  # 9>&- on every daemon: the start lock is fd 9, and a daemon holding it would hold the lock. It
  # goes on the subshell: on the exec inside it, macOS's bash 3.2 keeps a saved copy of fd 9 open.
  # In-memory and NOT -sharedDb, like CI's amazon/dynamodb-local container: tables are scoped by
  # access key + region, so tests must sign consistently (go/internal/testinfra explains).
  set -m # job control: the daemon gets its own process group (no setsid on macOS)
  (cd "$DEV_DIR" && DDB_LOCAL_TELEMETRY=0 exec nohup "$java" \
    "-Djava.library.path=$(dirname "$jar")/DynamoDBLocal_lib" -jar "$jar" \
    -inMemory -disableTelemetry -port "$port") >"$DEV_DIR/dynamodb.log" 2>&1 </dev/null 9>&- &
  record_pid dynamodb $!
  set +m
}

# docker run keeps fd 9 on purpose: if start is killed during a pull, the CLI goes on and writes
# the container id when it is done; holding the lock until then keeps the next start from
# launching a second container. The CLI exits once the container is up, so it never holds it long.
ddb_docker() {
  docker run -d --rm -e DDB_LOCAL_TELEMETRY=0 -p "127.0.0.1:$1:8000" "$DDB_IMAGE" \
    -jar DynamoDBLocal.jar -inMemory -disableTelemetry >"$DEV_DIR/dynamodb.container" \
    2>"$DEV_DIR/dynamodb.log"
}

redis_local() {
  local port="$1" bin
  bin="$(find_redis)" || return 1
  # No persistence: the fan-out bus is disposable by design (CLAUDE.md invariant 1).
  set -m # own process group, as for DynamoDB Local
  nohup "$bin" --port "$port" --bind 127.0.0.1 --save '' --appendonly no \
    >"$DEV_DIR/redis.log" 2>&1 </dev/null 9>&- &
  record_pid redis $!
  set +m
}

redis_docker() {
  docker run -d --rm -p "127.0.0.1:$1:6379" "$REDIS_IMAGE" >"$DEV_DIR/redis.container" \
    2>"$DEV_DIR/redis.log"
}

launch() { # launch NAME RUNTIME PORT
  case "$1-$2" in
  dynamodb-local) ddb_local "$3" ;;
  dynamodb-docker) ddb_docker "$3" ;;
  redis-local) redis_local "$3" ;;
  redis-docker) redis_docker "$3" ;;
  esac
}

install_hint() {
  case "$1" in
  dynamodb)
    log "DynamoDB Local: no docker and no jar found. Install one of:"
    log "  - docker (preferred; uses $DDB_IMAGE)"
    log "  - the jar: https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/DynamoDBLocal.DownloadingAndRunning.html"
    log "    unpacked to ~/.local/share/dynamodb-local (or set DYNAMODB_LOCAL_JAR), plus Java 17+"
    ;;
  redis)
    log "Redis: no docker and no redis-server found. Install one of:"
    log "  - docker (preferred; uses $REDIS_IMAGE)"
    log "  - brew install redis | apt install redis-server | https://redis.io/download (or set REDIS_SERVER)"
    ;;
  esac
}

resolve_runtime() { # print the runtime to use, or fail with why
  local runtime="${AETHER_DEV_RUNTIME:-auto}"
  [[ "$runtime" == auto ]] && { if have_docker; then runtime=docker; else runtime=local; fi; }
  case "$runtime" in
  docker) have_docker || {
    log "AETHER_DEV_RUNTIME=docker but docker is not available"
    return 1
  } ;;
  local) ;;
  *)
    log "AETHER_DEV_RUNTIME=$runtime: want auto, docker or local"
    return 1
    ;;
  esac
  echo "$runtime"
}

# start_one NAME WANTED_PORT. With WANTED_PORT 0 a free port is picked, and if the service dies at
# once (someone took the port between the probe and the bind) it is retried on another, 3 tries.
start_one() {
  local name="$1" want="$2" port runtime rc=0 attempt
  pid_state "$name" || rc=$?
  if [[ $rc == 2 ]]; then
    ambiguous "$name"
    return 1
  fi
  if running "$name"; then
    # Up, or still starting (a start that another invocation is waiting on, or a slow container).
    wait_ready "$name" "$(state_port "$name")" || return 1
    log "$name already running on :$(state_port "$name")"
    return 0
  fi
  clear_state "$name" # stale files from a crashed or killed run
  runtime="$(resolve_runtime)" || return 1
  for attempt in 1 2 3; do
    if [[ "$want" == 0 ]]; then
      port="$(free_port)" || return 1
    elif port_open "$want"; then
      log "port $want is in use by a process this script did not start (needed for $name)."
      log "stop it, or pick another: AETHER_DEV_$(echo "$name" | tr '[:lower:]' '[:upper:]')_PORT=<port> (0 = any free port)"
      return 1
    else
      port="$want"
    fi
    echo "$port" >"$DEV_DIR/$name.port"
    if ! launch "$name" "$runtime" "$port"; then
      if [[ "$runtime" == docker ]] && grep -qiE 'address already in use|port is already allocated' "$DEV_DIR/$name.log" 2>/dev/null; then
        rc=2 # docker reports a lost port race at launch
      else
        [[ "$runtime" == local ]] && install_hint "$name"
        [[ "$runtime" == docker ]] && { cat "$DEV_DIR/$name.log" >&2 || true; }
        clear_state "$name"
        return 1
      fi
    else
      rc=0
      wait_ready "$name" "$port" || rc=$?
      if [[ $rc == 0 ]]; then
        log "$name up on :$port ($runtime)"
        return 0
      fi
    fi
    stop_one "$name" || return 1 # could not clean up: do not launch another on top
    [[ $rc == 2 && "$want" == 0 && $attempt -lt 3 ]] || return 1
    log "$name exited during startup on :$port; retrying on another port"
  done
}

# --- stop / status --------------------------------------------------------------------------

stop_one() { # stop_one NAME
  local name="$1" pid cid rc=0
  pid_state "$name" || rc=$?
  if [[ $rc == 2 ]]; then
    ambiguous "$name"
    return 0 # state kept: a later stop, after the user decides, still finds it
  fi
  if pid="$(ours_pid "$name")"; then
    kill "$pid" 2>/dev/null || true
    local end=$((SECONDS + 10))
    while ((SECONDS < end)) && kill -0 "$pid" 2>/dev/null; do sleep 0.25; done
    # Re-check the identity before escalating: the pid may have been recycled during the wait.
    if pid="$(ours_pid "$name")"; then kill -9 "$pid" 2>/dev/null || true; fi
    log "$name stopped (pid $(cat "$DEV_DIR/$name.pid"))"
  fi
  if cid="$(ours_container "$name")"; then
    if docker stop "$cid" >/dev/null 2>&1; then log "$name stopped (container ${cid:0:12})"; else
      log "$name: docker stop ${cid:0:12} failed; state kept in $DEV_DIR so a later stop can retry"
      return 1
    fi
  fi
  clear_state "$name"
}

up() { running "$1" && [[ -n "$(state_port "$1")" ]] && ready "$1" "$(state_port "$1")"; }

# --- lock -----------------------------------------------------------------------------------
# One lock per user, not per state dir: two worktrees starting the same fixed port must not both
# launch (one would then read the other's answer as its own). The path is fixed, never taken from
# $TMPDIR or $XDG_RUNTIME_DIR: a terminal and a sandboxed agent often see different values of
# those, and then they would not exclude each other.
LOCK_FILE="/tmp/aether-dev-services-$(id -u).lock"
# /tmp is shared by every user, so the lock file must be a plain file of ours: anyone can plant a
# symlink or a file there under our name. Checked before the open (for a clear message, and so one
# planted beforehand is never followed) and again after it, on the open file (so a swap in between
# does not get through).
lock_file_bad() { # lock_file_bad — print why LOCK_FILE must not be used, if it must not
  if [[ -L "$LOCK_FILE" ]]; then
    echo "it is a symlink"
  elif [[ -e "$LOCK_FILE" && ! -f "$LOCK_FILE" ]]; then
    echo "it is not a regular file"
  elif [[ -e "$LOCK_FILE" && ! -O "$LOCK_FILE" ]]; then
    echo "it belongs to another user"
  fi
}
# An exclusive flock on fd 9 (LOCK_FILE). The lock belongs to the open file, so it outlives the
# flock/perl helper that took it and goes away when this script exits, however it exits: there is
# no stale lock to break. Daemons are started with 9>&- so they never inherit it (the docker CLI
# keeps it on purpose, see ddb_docker). The wait covers both services' start timeouts plus a
# first docker pull.
lock() {
  local wait=$((2 * START_TIMEOUT + 180)) bad
  bad="$(lock_file_bad)"
  if [[ -n "$bad" ]]; then
    log "refusing the lock file $LOCK_FILE: $bad (remove it if you know where it came from)"
    return 1
  fi
  if ! : 2>/dev/null >>"$LOCK_FILE"; then
    log "cannot open the lock file $LOCK_FILE"
    return 1
  fi
  exec 9>>"$LOCK_FILE"
  bad="$(lock_file_bad)"
  if [[ -z "$bad" ]] && ! [[ /dev/fd/9 -ef "$LOCK_FILE" ]]; then bad="it was replaced while being opened"; fi
  if [[ -n "$bad" ]]; then
    exec 9>&-
    log "refusing the lock file $LOCK_FILE: $bad (remove it if you know where it came from)"
    return 1
  fi
  if command -v flock >/dev/null 2>&1; then
    flock -w "$wait" 9 && return 0
  elif command -v perl >/dev/null 2>&1; then
    perl -MFcntl=:flock -e 'open(my $f, ">&=", 9) or die "fd 9: $!\n"; my $end = time + $ARGV[0];
      until (flock($f, LOCK_EX | LOCK_NB)) { exit 1 if time >= $end; select(undef, undef, undef, 0.25) }' \
      "$wait" && return 0
  else
    log "neither flock(1) nor perl found: concurrent starts are not serialised"
    return 0
  fi
  log "timed out after ${wait}s waiting for $LOCK_FILE (another dev-services.sh start/stop)"
  return 1
}

want_port() { case "$1" in dynamodb) echo "${AETHER_DEV_DYNAMODB_PORT:-8000}" ;; redis) echo "${AETHER_DEV_REDIS_PORT:-6379}" ;; esac; }
env_line() {
  case "$1" in
  dynamodb) echo "export AETHER_TEST_DYNAMODB_ENDPOINT=http://127.0.0.1:$(state_port dynamodb)" ;;
  redis) echo "export AETHER_TEST_REDIS_ADDR=127.0.0.1:$(state_port redis)" ;;
  esac
}
usage() {
  echo "usage: $0 start|stop|status|env [dynamodb|redis]..." >&2
  exit 2
}

cmd="${1:-}"
[[ $# -gt 0 ]] && shift
SERVICES=("$@")
[[ ${#SERVICES[@]} -eq 0 ]] && SERVICES=(dynamodb redis)
for s in "${SERVICES[@]}"; do
  case "$s" in dynamodb | redis) ;; *) usage ;; esac
done
mkdir -p "$DEV_DIR"
rc=0
case "$cmd" in
start)
  lock
  for s in "${SERVICES[@]}"; do start_one "$s" "$(want_port "$s")" || rc=1; done
  ;;
stop)
  lock
  for s in "${SERVICES[@]}"; do stop_one "$s" || rc=1; done
  ;;
status)
  for s in "${SERVICES[@]}"; do
    if up "$s"; then echo "$s: running on :$(state_port "$s")"; else
      echo "$s: not running"
      rc=1
    fi
  done
  ;;
env)
  for s in "${SERVICES[@]}"; do
    if up "$s"; then env_line "$s"; else
      log "$s is not running (scripts/dev-services.sh start)"
      rc=1
    fi
  done
  ;;
*) usage ;;
esac
exit "$rc"
