#!/usr/bin/env bash
# dev-services.sh — start/stop the real services the integration tests need: DynamoDB Local
# (in-memory) and Redis. Mirrors CI's service containers (.github/workflows/ci.yml).
#
#   scripts/dev-services.sh start     # idempotent: a running service is left alone
#   scripts/dev-services.sh stop      # stops only what this script started (pid / container files)
#   scripts/dev-services.sh status    # exit 0 iff both are up
#   scripts/dev-services.sh env       # print the AETHER_TEST_* exports: eval "$(scripts/dev-services.sh env)"
#
# How each service is run, first match wins:
#   1. local binaries — DynamoDB Local's jar + java, and redis-server
#   2. docker         — amazon/dynamodb-local and redis images (same tags as CI)
#   3. neither        — print how to install, exit 1
#
# Environment (all optional):
#   AETHER_DEV_DYNAMODB_PORT  default 8000; 0 = pick a free port (recorded in .dev/dynamodb.port)
#   AETHER_DEV_REDIS_PORT     default 6379; 0 = pick a free port (recorded in .dev/redis.port)
#   AETHER_DEV_DIR            state dir for pid/port/log files, default <repo>/.dev (gitignored)
#   DYNAMODB_LOCAL_JAR        path to DynamoDBLocal.jar (its DynamoDBLocal_lib/ must sit next to it)
#   JAVA                      java binary (default: java on PATH, then $JAVA_HOME/bin/java)
#   REDIS_SERVER              redis-server binary (default: redis-server on PATH)
#   AETHER_DEV_USE_DOCKER=1   skip local binaries and use docker
#
# Portable to macOS's bash 3.2: no associative arrays, no /proc, no setsid.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DEV_DIR="${AETHER_DEV_DIR:-$ROOT/.dev}"
DDB_IMAGE="amazon/dynamodb-local:3.3.2" # keep in step with ci.yml
REDIS_IMAGE="redis:7.4.2"               # keep in step with ci.yml
START_TIMEOUT=30

log() { printf 'dev-services: %s\n' "$*" >&2; }

# --- probes ---------------------------------------------------------------------------------

# port_open PORT — something accepts TCP connections on 127.0.0.1:PORT.
port_open() { (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null; }

free_port() {
  local p
  for _ in $(seq 1 50); do
    p=$((20000 + RANDOM % 40000))
    port_open "$p" || {
      echo "$p"
      return 0
    }
  done
  log "could not find a free port"
  return 1
}

# pid_matches PID PATTERN — PID is alive and its command line contains PATTERN (guards against a
# recycled pid: we never signal a process we did not start).
pid_matches() {
  local cmd
  kill -0 "$1" 2>/dev/null || return 1
  cmd="$(ps -p "$1" -o command= 2>/dev/null || true)"
  [[ "$cmd" == *"$2"* ]]
}

# ready NAME PORT — the service answers its own protocol, not merely accepts TCP: docker's port
# proxy accepts connections long before the container's server is up.
ready() {
  local line=""
  case "$1" in
  redis) line="$( (exec 3<>"/dev/tcp/127.0.0.1/$2" && printf 'PING\r\n' >&3 && read -r -t 2 l <&3 && echo "$l") 2>/dev/null)" ;;
  dynamodb) line="$( (exec 3<>"/dev/tcp/127.0.0.1/$2" && printf 'GET / HTTP/1.0\r\n\r\n' >&3 && read -r -t 2 l <&3 && echo "$l") 2>/dev/null)" ;;
  esac
  [[ "$line" == +PONG* || "$line" == HTTP/* ]]
}

wait_port() {
  local port="$1" name="$2" pid="${3:-}"
  for _ in $(seq 1 $((START_TIMEOUT * 4))); do
    ready "$name" "$port" && return 0
    if [[ -n "$pid" ]] && ! kill -0 "$pid" 2>/dev/null; then
      log "$name exited during startup; see $DEV_DIR/$name.log"
      tail -n 20 "$DEV_DIR/$name.log" >&2 || true
      return 1
    fi
    sleep 0.25
  done
  log "$name did not accept connections on :$port within ${START_TIMEOUT}s; see $DEV_DIR/$name.log"
  return 1
}

# --- binary discovery -----------------------------------------------------------------------

find_ddb_jar() {
  local c
  for c in "${DYNAMODB_LOCAL_JAR:-}" \
    "${AETHER_DYNAMODB_LOCAL_DIR:+$AETHER_DYNAMODB_LOCAL_DIR/DynamoDBLocal.jar}" \
    "$HOME/sdk/dynamodb-local/DynamoDBLocal.jar" \
    "$HOME/.local/share/dynamodb-local/DynamoDBLocal.jar" \
    "/opt/dynamodb-local/DynamoDBLocal.jar"; do
    [[ -n "$c" && -f "$c" ]] && {
      echo "$c"
      return 0
    }
  done
  return 1
}

find_java() {
  local c
  for c in "${JAVA:-}" "$(command -v java 2>/dev/null || true)" \
    "${JAVA_HOME:+$JAVA_HOME/bin/java}" "$HOME/sdk/jre21/bin/java"; do
    [[ -n "$c" && -x "$c" ]] && {
      echo "$c"
      return 0
    }
  done
  return 1
}

find_redis() {
  local c
  for c in "${REDIS_SERVER:-}" "$(command -v redis-server 2>/dev/null || true)" \
    "$HOME/sdk/bin/redis-server" "/opt/homebrew/bin/redis-server" "/usr/local/bin/redis-server"; do
    [[ -n "$c" && -x "$c" ]] && {
      echo "$c"
      return 0
    }
  done
  return 1
}

have_docker() { command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1; }

# --- per-service state ----------------------------------------------------------------------
# .dev/<name>.pid       pid of a locally started process
# .dev/<name>.container docker container id
# .dev/<name>.port      the port it listens on

state_port() { cat "$DEV_DIR/$1.port" 2>/dev/null || true; }

# running NAME PATTERN — the service we started is still up.
running() {
  local name="$1" pattern="$2" pid cid
  if [[ -f "$DEV_DIR/$name.pid" ]]; then
    pid="$(cat "$DEV_DIR/$name.pid")"
    pid_matches "$pid" "$pattern" && return 0
  fi
  if [[ -f "$DEV_DIR/$name.container" ]]; then
    cid="$(cat "$DEV_DIR/$name.container")"
    [[ "$(docker inspect -f '{{.State.Running}}' "$cid" 2>/dev/null || true)" == "true" ]] && return 0
  fi
  return 1
}

clear_state() { rm -f "$DEV_DIR/$1.pid" "$DEV_DIR/$1.container" "$DEV_DIR/$1.port"; }

pick_port() { # pick_port REQUESTED NAME
  local want="$1" name="$2"
  if [[ "$want" == "0" ]]; then
    free_port
    return
  fi
  if port_open "$want"; then
    log "port $want is already in use by a process this script did not start (needed for $name)."
    log "stop it, or choose another: AETHER_DEV_$(echo "$name" | tr '[:lower:]' '[:upper:]')_PORT=<port> (0 = any free port)"
    return 1
  fi
  echo "$want"
}

start_one() { # start_one NAME PATTERN PORT_ENV_DEFAULT local_fn docker_fn
  local name="$1" pattern="$2" want="$3" local_fn="$4" docker_fn="$5" port
  if running "$name" "$pattern"; then
    log "$name already running on :$(state_port "$name")"
    return 0
  fi
  clear_state "$name" # stale files from a crashed or killed run
  port="$(pick_port "$want" "$name")" || return 1
  if [[ "${AETHER_DEV_USE_DOCKER:-}" != "1" ]] && "$local_fn" "$port"; then
    :
  elif have_docker; then
    "$docker_fn" "$port" || return 1
  else
    install_hint "$name"
    return 1
  fi
  echo "$port" >"$DEV_DIR/$name.port"
  wait_port "$port" "$name" "$(cat "$DEV_DIR/$name.pid" 2>/dev/null || true)" || {
    stop_one "$name" "$pattern"
    return 1
  }
  log "$name up on :$port"
}

ddb_local() {
  local port="$1" jar java
  jar="$(find_ddb_jar)" || return 1
  java="$(find_java)" || {
    log "found $jar but no java (set JAVA or JAVA_HOME)"
    return 1
  }
  # In-memory and NOT -sharedDb, like CI's amazon/dynamodb-local container: tables are scoped by
  # access key + region, so tests must sign consistently (go/internal/testinfra explains).
  # -disableTelemetry: DynamoDB Local otherwise phones home to AWS (nothing here may leave the
  # machine). cwd = DEV_DIR: it writes dynamodb-local-metadata.json into its working directory.
  (cd "$DEV_DIR" && exec nohup "$java" "-Djava.library.path=$(dirname "$jar")/DynamoDBLocal_lib" \
    -jar "$jar" -inMemory -disableTelemetry -port "$port" >dynamodb.log 2>&1 </dev/null) &
  echo $! >"$DEV_DIR/dynamodb.pid"
}

ddb_docker() {
  docker run -d --rm -p "127.0.0.1:$1:8000" "$DDB_IMAGE" \
    -jar DynamoDBLocal.jar -inMemory -disableTelemetry >"$DEV_DIR/dynamodb.container"
}

redis_local() {
  local port="$1" bin
  bin="$(find_redis)" || return 1
  # No persistence: the fan-out bus is disposable by design (CLAUDE.md invariant 1).
  nohup "$bin" --port "$port" --bind 127.0.0.1 --save '' --appendonly no \
    >"$DEV_DIR/redis.log" 2>&1 </dev/null &
  echo $! >"$DEV_DIR/redis.pid"
}

redis_docker() {
  docker run -d --rm -p "127.0.0.1:$1:6379" "$REDIS_IMAGE" >"$DEV_DIR/redis.container"
}

install_hint() {
  case "$1" in
  dynamodb)
    log "DynamoDB Local not found and docker is unavailable. Install one of:"
    log "  - the jar: https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/DynamoDBLocal.DownloadingAndRunning.html"
    log "    unpack to ~/.local/share/dynamodb-local (or set DYNAMODB_LOCAL_JAR) and install Java 17+"
    log "  - or docker, then rerun (uses $DDB_IMAGE)"
    ;;
  redis)
    log "redis-server not found and docker is unavailable. Install one of:"
    log "  - brew install redis | apt install redis-server | build from https://redis.io/download (set REDIS_SERVER)"
    log "  - or docker, then rerun (uses $REDIS_IMAGE)"
    ;;
  esac
}

stop_one() { # stop_one NAME PATTERN
  local name="$1" pattern="$2" pid cid
  if [[ -f "$DEV_DIR/$name.pid" ]]; then
    pid="$(cat "$DEV_DIR/$name.pid")"
    if pid_matches "$pid" "$pattern"; then
      kill "$pid" 2>/dev/null || true
      for _ in $(seq 1 40); do
        kill -0 "$pid" 2>/dev/null || break
        sleep 0.25
      done
      if kill -0 "$pid" 2>/dev/null; then kill -9 "$pid" 2>/dev/null || true; fi
      log "$name stopped (pid $pid)"
    fi
  fi
  if [[ -f "$DEV_DIR/$name.container" ]]; then
    cid="$(cat "$DEV_DIR/$name.container")"
    if docker stop "$cid" >/dev/null 2>&1; then log "$name stopped (container ${cid:0:12})"; fi
  fi
  clear_state "$name"
}

status_one() { # status_one NAME PATTERN
  local port
  port="$(state_port "$1")"
  if running "$1" "$2" && [[ -n "$port" ]] && ready "$1" "$port"; then
    echo "$1: running on :$port"
    return 0
  fi
  echo "$1: not running"
  return 1
}

cmd="${1:-}"
mkdir -p "$DEV_DIR"
case "$cmd" in
start)
  rc=0
  start_one dynamodb DynamoDBLocal "${AETHER_DEV_DYNAMODB_PORT:-8000}" ddb_local ddb_docker || rc=1
  start_one redis redis-server "${AETHER_DEV_REDIS_PORT:-6379}" redis_local redis_docker || rc=1
  exit "$rc"
  ;;
stop)
  stop_one dynamodb DynamoDBLocal
  stop_one redis redis-server
  ;;
status)
  rc=0
  status_one dynamodb DynamoDBLocal || rc=1
  status_one redis redis-server || rc=1
  exit "$rc"
  ;;
env)
  status_one dynamodb DynamoDBLocal >/dev/null && echo "export AETHER_TEST_DYNAMODB_ENDPOINT=http://127.0.0.1:$(state_port dynamodb)"
  status_one redis redis-server >/dev/null && echo "export AETHER_TEST_REDIS_ADDR=127.0.0.1:$(state_port redis)"
  ;;
*)
  echo "usage: $0 start|stop|status|env" >&2
  exit 2
  ;;
esac
