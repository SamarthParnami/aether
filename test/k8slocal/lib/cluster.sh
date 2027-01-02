# shellcheck shell=bash
# up / down / status. Sourced by run.sh.

cmd_status() {
  [ -f "$STATE/pids" ] || {
    echo "nothing started (state $STATE)"
    return 0
  }
  echo "state: $STATE"
  [ -f "$STATE/ports.env" ] && cat "$STATE/ports.env"
  local name pid since
  while read -r name pid since; do
    if running "$pid" "$since"; then echo "  $name pid $pid running"; else echo "  $name pid $pid gone"; fi
  done <"$STATE/pids"
}

# cmd_down stops every recorded process in reverse start order: the proclet first gets SIGTERM, which
# kills its pods' process groups; then the LB, the services and the control plane. Nothing else. The cluster's
# own data goes too, so that the next up starts a new one; runs/, results.tsv and the logs stay.
cmd_down() {
  [ -f "$STATE/pids" ] || {
    log "nothing to stop"
    return 0
  }
  local lines name pid since i t
  mapfile -t lines < <(tac "$STATE/pids")
  for i in "${lines[@]}"; do
    read -r name pid since <<<"$i"
    running "$pid" "$since" || continue
    kill -TERM "$pid" 2>/dev/null || true
    log "SIGTERM $name pid $pid"
    for ((t = 0; t < 50; t++)); do
      running "$pid" "$since" || break
      sleep 0.2
    done
    if running "$pid" "$since"; then
      kill -KILL "$pid" 2>/dev/null || true
      log "SIGKILL $name pid $pid"
    fi
  done
  rm -rf "${STATE:?}/pids" "${STATE:?}/ports.env" "${STATE:?}/etcd" "${STATE:?}/pki" "${STATE:?}/kubeconfig"
}

# build_tools compiles the proclet and the LB (their own module: client-go never enters go/).
build_tools() {
  mkdir -p "$STATE/bin"
  if [ -n "${TOOLS_DIR:-}" ]; then
    # Prebuilt (e.g. when a time slot is short): proclet and k8slb from TOOLS_DIR.
    cp "$TOOLS_DIR/proclet" "$TOOLS_DIR/k8slb" "$STATE/bin/" || die "TOOLS_DIR=$TOOLS_DIR lacks proclet/k8slb"
    return 0
  fi
  log "build proclet + k8slb"
  (cd "$HERE" && GOWORK=off GOTOOLCHAIN=local nice -n 10 go build -o "$STATE/bin/" ./cmd/proclet ./cmd/k8slb) ||
    die "build proclet/k8slb"
}

# build_images builds two aether-node binaries from NODE_SRC that differ only in their version
# stamp: "image" aether-node:local-a and :local-b, for the image-change rollout. IMAGES_DIR reuses
# binaries built elsewhere (aether-node-a, aether-node-b in that dir).
build_images() {
  if [ -n "${IMAGES_DIR:-}" ]; then
    IMG_A=$IMAGES_DIR/aether-node-a IMG_B=$IMAGES_DIR/aether-node-b
    if [ ! -x "$IMG_A" ] || [ ! -x "$IMG_B" ]; then die "IMAGES_DIR=$IMAGES_DIR lacks aether-node-a/-b"; fi
    return 0
  fi
  mkdir -p "$STATE/images"
  local sha v
  sha=$(git -C "$NODE_SRC" rev-parse --short HEAD)
  [ -d "$NODE_SRC/go/gen" ] || die "$NODE_SRC/go/gen missing: run buf generate there first"
  for v in a b; do
    log "build aether-node:local-$v from $NODE_SRC@$sha"
    (cd "$NODE_SRC/go" && nice -n 10 go build -trimpath \
      -ldflags "-X github.com/SamarthParnami/aether/go/internal/buildinfo.Version=$sha-local-$v" \
      -o "$STATE/images/aether-node-$v" ./cmd/aether-node) || die "build aether-node"
  done
  IMG_A=$STATE/images/aether-node-a IMG_B=$STATE/images/aether-node-b
  echo "NODE_SRC=$NODE_SRC NODE_SHA=$sha" >>"$STATE/ports.env"
}

# start_services starts DynamoDB Local (telemetry off: flag AND env, scratch cwd, shared db so
# every signer sees the same tables) and, with REDIS=1, a redis-server, both on random ports.
start_services() {
  if [ "$NODE_STORE" = dynamodb ]; then
    DDB_PORT=$(free_port)
    local ddb=${DDB_LOCAL_DIR:-$HOME/sdk/dynamodb-local} cwd
    cwd=$(mktemp -d -p "$STATE" ddb.XXXX)
    (cd "$cwd" && DDB_LOCAL_TELEMETRY=0 start_bg dynamodb-local java -Xmx384m \
      -Djava.library.path="$ddb/DynamoDBLocal_lib" -jar "$ddb/DynamoDBLocal.jar" \
      -inMemory -sharedDb -port "$DDB_PORT" -disableTelemetry)
    echo "DDB_PORT=$DDB_PORT" >>"$STATE/ports.env"
    wait_for dynamodb-local 60 python3 -I -c "import socket;socket.create_connection(('127.0.0.1',$DDB_PORT),1)"
    log "create tables"
    # -dev only so the one-shot passes config validation (loopback listeners, dev auth); the store
    # settings are explicit and win.
    AETHER_STORE=dynamodb AETHER_DYNAMODB_ENDPOINT="http://127.0.0.1:$DDB_PORT" AWS_REGION=ap-south-1 AETHER_ALLOW_DEV_AUTH=1 \
      "$IMG_A" -dev -create-tables >"$STATE/logs/create-tables.log" 2>&1 || die "create tables (log $STATE/logs/create-tables.log)"
  fi
  if [ "$REDIS" = 1 ]; then
    REDIS_PORT=$(free_port)
    start_bg redis-server "${REDIS_SERVER:-redis-server}" --port "$REDIS_PORT" --bind 127.0.0.1 \
      --save '' --appendonly no --maxmemory-policy noeviction --dir "$STATE"
    echo "REDIS_PORT=$REDIS_PORT" >>"$STATE/ports.env"
  fi
}

# render stages this checkout's infra/k8s next to a copy of the overlay, so the overlay's ../../../infra/k8s/base resolves and nothing is written
# into the repo, then writes the per-run local.env.
render() {
  local r=$STATE/render
  rm -rf "$r" && mkdir -p "$r/test/k8slocal"
  mkdir "$r/infra" && cp -r "$REPO/infra/k8s" "$r/infra/k8s"
  cp -r "$HERE/overlay" "$r/test/k8slocal/overlay"
  {
    echo "AETHER_STORE=$NODE_STORE"
    if [ "$NODE_STORE" = dynamodb ]; then echo "AETHER_DYNAMODB_ENDPOINT=http://127.0.0.1:$DDB_PORT"; fi
    if [ "$REDIS" = 1 ]; then echo "AETHER_REDIS_ADDR=127.0.0.1:$REDIS_PORT"; else echo "AETHER_REDIS_ADDR="; fi
    echo "AETHER_AUTH_MODE=dev"
    echo "AETHER_ALLOW_DEV_AUTH=1"
    echo "AETHER_JWT_ISSUER="
    echo "AETHER_JWT_AUDIENCE="
    echo "AETHER_JWT_PUBLIC_KEY_FILE="
  } >"$r/test/k8slocal/overlay/local.env"
  "$KUBECTL" kustomize "$r/test/k8slocal/overlay" >"$STATE/manifests.yaml" || die "kustomize"
}

cmd_up() {
  mkdir -p "$STATE"
  if [ -f "$STATE/pids" ]; then die "already up (state $STATE); run down first"; fi
  : >"$STATE/ports.env"
  build_tools
  build_images
  start_controlplane
  start_services
  start_bg proclet "$STATE/bin/proclet" -kubeconfig "$STATE/kubeconfig" -state "$STATE" \
    -node k8slocal-a=a -node k8slocal-b=b -node k8slocal-c=c \
    -image "aether-node:local-a=$IMG_A" -image "aether-node:local-b=$IMG_B"
  LB_PORT=${LB_PORT:-$(free_port)} LB_STATS_PORT=$(free_port)
  echo "LB_PORT=$LB_PORT LB_STATS_PORT=$LB_STATS_PORT" >>"$STATE/ports.env"
  start_bg k8slb "$STATE/bin/k8slb" -kubeconfig "$STATE/kubeconfig" -namespace "$NS" -service "$DEPLOY" \
    -port-name http -listen "127.0.0.1:$LB_PORT" -stats "127.0.0.1:$LB_STATS_PORT"
  wait_for "3 Ready nodes" 60 sh -c "[ \$('$KUBECTL' --kubeconfig '$STATE/kubeconfig' get nodes --no-headers 2>/dev/null | grep -c ' Ready ') = 3 ]"
  render
  k apply -f "$STATE/manifests.yaml" >"$STATE/logs/apply.log" 2>&1 || die "apply (log $STATE/logs/apply.log)"
  # The aether-node Secret is not in any kustomization (examples/secret.example.yaml): a fresh
  # random cluster HMAC key per run. Until it exists the pods wait in ContainerCreating.
  head -c 48 /dev/urandom | base64 | tr -d '\n' >"$STATE/pki/client-id-secret"
  k -n "$NS" create secret generic aether-node-secrets --from-file=client-id-secret="$STATE/pki/client-id-secret" >/dev/null
  if [ "$REPLICAS" != 3 ]; then k -n "$NS" scale "deployment/$DEPLOY" --replicas "$REPLICAS" >/dev/null; fi
  k -n "$NS" rollout status "deployment/$DEPLOY" --timeout 300s || die "rollout status"
  k -n "$NS" get pods -o wide
  log "up: LB ws://127.0.0.1:$LB_PORT/v1/ws  stats http://127.0.0.1:$LB_STATS_PORT/stats  state $STATE"
}

# pods_settled: exactly REPLICAS pods, all Running and Ready, none terminating, all on the
# deployment's current template.
pods_settled() {
  local want=$1 out
  out=$(k -n "$NS" get pods -l app.kubernetes.io/name=aether-node --no-headers 2>/dev/null) || return 1
  [ "$(printf '%s\n' "$out" | grep -c .)" = "$want" ] || return 1
  [ "$(printf '%s\n' "$out" | awk '$2=="1/1" && $3=="Running"' | grep -c .)" = "$want" ]
}

pod_names() { k -n "$NS" get pods -l app.kubernetes.io/name=aether-node -o name | sort; }

# timed_rollout CMD...: runs CMD (a kubectl change), then rollout status, then waits until the old pods are
# gone. Prints "status_s settled_s". It dies if that was no rollout, or the subshell it runs in does: the
# caller has to look.
timed_rollout() {
  local t0 t1 t2 before
  before=$(pod_names) || die "list the pods"
  t0=$(date +%s.%N)
  "$@" >/dev/null || die "$*"
  k -n "$NS" rollout status "deployment/$DEPLOY" --timeout 900s >/dev/null || die "rollout status"
  t1=$(date +%s.%N)
  local i
  for ((i = 0; i < 300; i++)); do
    pods_settled "$REPLICAS" && break
    sleep 0.5
  done
  pods_settled "$REPLICAS" || die "the old pods are still there 150 s after the rollout"
  [ -z "$(comm -12 <(echo "$before") <(pod_names))" ] || die "not every pod was replaced"
  t2=$(date +%s.%N)
  echo "$(echo "$t1 - $t0" | bc) $(echo "$t2 - $t0" | bc)"
}

# scrape_metrics OUT: every METRICS_EVERY s, each pod's aether_* series from its metrics port
# (9091 on the pod IP) into OUT/metrics/<pod>/<unix>.prom. Takeovers (lease claims won/lost) and
# DynamoDB trouble (append conflicts/errors, heartbeat errors) come from these.
scrape_metrics() {
  local dir=$1/metrics ts pod ip
  while :; do
    ts=$(date +%s)
    while read -r pod ip; do
      [ -n "$ip" ] || continue
      mkdir -p "$dir/$pod"
      curl -fsS -m 2 "http://127.${ip#10.}:9091/metrics" 2>/dev/null | grep '^aether_' >"$dir/$pod/$ts.prom" ||
        rm -f "$dir/$pod/$ts.prom"
    done < <(k -n "$NS" get pods -l app.kubernetes.io/name=aether-node \
      -o jsonpath='{range .items[*]}{.metadata.name} {.status.podIP}{"\n"}{end}' 2>/dev/null)
    sleep "${METRICS_EVERY:-5}"
  done
}

# metrics_summary OUT: per counter, the sum over pods of (last scrape - baseline). The baseline is
# the first scrape for a pod that was already up, 0 for one created during the run.
metrics_summary() {
  python3 -I - "$1/metrics" <<'PY'
import json, os, sys
root, tot, pods = sys.argv[1], {}, {}
ts = lambda f: int(f.split(".")[0])
names = sorted(os.listdir(root)) if os.path.isdir(root) else []
start = min((ts(f) for p in names for f in os.listdir(os.path.join(root, p))), default=0)
for pod in names:
    files = sorted(os.listdir(os.path.join(root, pod)), key=ts)
    def read(f):
        m = {}
        for line in open(os.path.join(root, pod, f)):
            k, _, v = line.rpartition(" ")
            try:
                m[k] = float(v)
            except ValueError:
                pass
        return m
    if not files:
        continue
    # A pod first seen after the first round was created during the run: its baseline is 0.
    first, last = (read(files[0]) if ts(files[0]) <= start + 8 else {}), read(files[-1])
    d = {k: v - first.get(k, 0) for k, v in last.items() if k.split("{")[0].endswith("_total")}
    pods[pod] = {"scrapes": len(files), "span_s": ts(files[-1]) - ts(files[0]), "baseline": bool(first),
                 "delta": {k: v for k, v in d.items() if v}}
    for k, v in d.items():
        tot[k.split("{")[0]] = tot.get(k.split("{")[0], 0) + v
print(json.dumps({"total": {k: v for k, v in sorted(tot.items()) if v}, "pods": pods}, indent=1))
PY
}

classes_bin() {
  if [ -n "${CLASSES_BIN:-}" ]; then
    echo "$CLASSES_BIN"
    return
  fi
  (cd "$HERE/classes" && GOWORK=off GOTOOLCHAIN=local nice -n 10 go build -o "$STATE/bin/classes" .) >&2 ||
    die "build classes"
  echo "$STATE/bin/classes"
}

# die_in_run MESSAGE ends cmd_rollout, and with it the run's class driver and metrics: left alone, they would
# be extra load for the next rollout.
die_in_run() {
  kill "$cpid" "$spid" 2>/dev/null || true
  forget "classes-$n"
  forget "metrics-$n"
  die "$1"
}

# cmd_rollout [RUNS]: per run, live classes through the LB (ROOMS x CLIENTS, a commit per client
# every INTERVAL) while the Deployment goes through `rollout restart` and then an image change
# (local-a <-> local-b); then the checker. One row per run in $STATE/results.tsv.
# Heavy: it keeps several cores busy for about three minutes a run.
cmd_rollout() {
  local runs=${1:-3}
  [ -f "$STATE/ports.env" ] || die "not up (state $STATE)"
  # shellcheck disable=SC1090
  . <(tr ' ' '\n' <"$STATE/ports.env" | grep '=')
  [ -n "${DDB_PORT:-}" ] || die "rollout needs NODE_STORE=dynamodb (the checker reads the log)"
  local bin
  bin=$(classes_bin)
  REPLICAS=$(k -n "$NS" get "deployment/$DEPLOY" -o jsonpath='{.spec.replicas}')
  local res=$STATE/results.tsv
  [ -f "$res" ] || printf 'run\tstarted\tload1\treplicas\trooms\tclients\trestart_status_s\trestart_settled_s\timage\timage_status_s\timage_settled_s\tcommits\treconnects\tdial_failures\twin_p99_ms\twin_max_ms\tall_max_ms\tnacks\tviolations\tunconfirmed\tskipped\tdrain_errors\tok\tout\n' >"$res"
  local n
  for ((n = 1; n <= runs; n++)); do
    # DEADLINE (unix seconds): start no run that could not finish by then (RUN_BUDGET s each).
    if [ -n "${DEADLINE:-}" ] && [ $(($(date +%s) + ${RUN_BUDGET:-270})) -gt "$DEADLINE" ]; then
      log "run $n: skipped, it would end after DEADLINE $(date -d "@$DEADLINE" +%H:%M:%S)"
      break
    fi
    local out
    out=$STATE/runs/$(date +%H%M%S)-$n
    mkdir -p "$out"
    local load
    load=$(cut -d' ' -f1 /proc/loadavg)
    log "run $n/$runs: classes ${ROOMS:-20}x${CLIENTS:-5} every ${INTERVAL:-1s} (load1 $load) -> $out"
    nice -n 10 "$bin" -url "ws://127.0.0.1:$LB_PORT/v1/ws" -rooms "${ROOMS:-20}" -clients "${CLIENTS:-5}" \
      -interval "${INTERVAL:-1s}" -ddb "http://127.0.0.1:$DDB_PORT" -out "$out" -seed "$n" -settle "${SETTLE:-120s}" \
      -max-outstanding "${MAX_OUTSTANDING:-3}" -node-logs "$STATE/pods/*/aether-node.log" >"$out/classes.log" 2>&1 9>&- &
    local cpid=$!
    record "classes-$n" "$cpid"
    local i
    for ((i = 0; i < 120; i++)); do
      [ -f "$out/ready" ] && break
      kill -0 "$cpid" 2>/dev/null || die "classes exited early: $(tail -3 "$out/classes.log")"
      sleep 0.5
    done
    scrape_metrics "$out" 9>&- &
    local spid=$!
    record "metrics-$n" "$spid"
    sleep "${WARMUP:-10}"
    date +%s%N >"$out/window-start"
    local restart image cur next
    restart=$(timed_rollout k -n "$NS" rollout restart "deployment/$DEPLOY") || die_in_run "run $n: rollout restart"
    log "run $n: rollout restart: status/settled ${restart// //}s"
    cur=$(k -n "$NS" get "deployment/$DEPLOY" -o jsonpath='{.spec.template.spec.containers[0].image}')
    next=aether-node:local-b
    [ "$cur" = aether-node:local-b ] && next=aether-node:local-a
    image=$(timed_rollout k -n "$NS" set image "deployment/$DEPLOY" "aether-node=$next") || die_in_run "run $n: image change"
    log "run $n: image $cur -> $next: status/settled ${image// //}s"
    date +%s%N >"$out/window-end"
    sleep "${COOLDOWN:-10}"
    kill "$spid" 2>/dev/null || true
    wait "$spid" 2>/dev/null || true
    forget "metrics-$n"
    metrics_summary "$out" >"$out/metrics-summary.json" 2>&1 || true
    curl -fsS "http://127.0.0.1:$LB_STATS_PORT/stats" >"$out/lb-stats.json" || true
    k -n "$NS" get events --sort-by=.lastTimestamp >"$out/events.txt" 2>&1 || true
    touch "$out/stop"
    local rc=0
    wait "$cpid" || rc=$?
    forget "classes-$n"
    # Pods whose drain ended with an error, such as a lease that DynamoDB Local was too slow to take back.
    local drains
    drains=$({ find "$STATE/pods" -name aether-node.log -newer "$out/ready" -exec grep -l 'drain finished with errors' {} + || true; } | wc -l)
    python3 -I - "$out/report.json" "$n" "$load" "$REPLICAS" "$restart" "$next" "$image" "$out" "$rc" "$drains" >>"$res" <<'PY'
import json, sys
p, n, load, repl, restart, img, image, out, rc, drains = sys.argv[1:]
try:
    r = json.load(open(p))
except Exception as e:
    r = {"error": str(e)}
st = r.get("checker_stats", {})
nacks = ",".join(f"{k}:{v}" for k, v in sorted((st.get("Nacks") or {}).items())) or "0"
w, a = r.get("latency_window", {}), r.get("latency_all", {})
import time
row = [n, time.strftime("%H:%M:%S"), load, repl, r.get("rooms"), r.get("clients"), *restart.split(), img, *image.split(),
       r.get("commits_sent"), r.get("reconnects"), r.get("dial_failures"), w.get("p99_ms"), w.get("max_ms"), a.get("max_ms"),
       nacks, len(r.get("violations") or []), r.get("unconfirmed"), r.get("skipped_backpressure"), drains,
       r.get("ok", False) and rc == "0", out]
print("\t".join(str(x) for x in row))
PY
    tail -1 "$res" >&2
    [ "$rc" = 0 ] || log "run $n: classes exit $rc (see $out/report.json)"
  done
  column -t -s $'\t' "$res" >&2 || cat "$res" >&2
}
