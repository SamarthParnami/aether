# shellcheck shell=bash
# up / down / status. Sourced by run.sh.

cmd_status() {
  [ -f "$STATE/pids" ] || {
    echo "nothing started (state $STATE)"
    return 0
  }
  echo "state: $STATE"
  [ -f "$STATE/ports.env" ] && cat "$STATE/ports.env"
  local name pid
  while read -r name pid; do
    if kill -0 "$pid" 2>/dev/null; then echo "  $name pid $pid running"; else echo "  $name pid $pid gone"; fi
  done <"$STATE/pids"
}

# cmd_down stops every recorded pid in reverse start order: the proclet first gets SIGTERM, which
# kills its pods' process groups; then the LB, the services and the control plane. Nothing else.
cmd_down() {
  [ -f "$STATE/pids" ] || {
    log "nothing to stop"
    return 0
  }
  local lines name pid i
  mapfile -t lines < <(tac "$STATE/pids")
  for i in "${lines[@]}"; do
    read -r name pid <<<"$i"
    if kill -0 "$pid" 2>/dev/null; then
      kill -TERM "$pid" 2>/dev/null || true
      log "SIGTERM $name pid $pid"
      local t
      for ((t = 0; t < 50; t++)); do
        kill -0 "$pid" 2>/dev/null || break
        sleep 0.2
      done
      if kill -0 "$pid" 2>/dev/null; then
        kill -KILL "$pid" 2>/dev/null || true
        log "SIGKILL $name pid $pid"
      fi
    fi
  done
  mv "$STATE/pids" "$STATE/pids.stopped.$(date +%s)"
  rm -f "$STATE/ports.env"
}

# build_tools compiles the proclet and the LB (their own module: client-go never enters go/).
build_tools() {
  mkdir -p "$STATE/bin"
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
    [ -x "$IMG_A" ] && [ -x "$IMG_B" ] || die "IMAGES_DIR=$IMAGES_DIR lacks aether-node-a/-b"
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
    AETHER_STORE=dynamodb AETHER_DYNAMODB_ENDPOINT="http://127.0.0.1:$DDB_PORT" AWS_REGION=ap-south-1 \
      "$IMG_A" -create-tables >"$STATE/logs/create-tables.log" 2>&1 || die "create tables (log $STATE/logs/create-tables.log)"
  fi
  if [ "$REDIS" = 1 ]; then
    REDIS_PORT=$(free_port)
    start_bg redis-server "${REDIS_SERVER:-redis-server}" --port "$REDIS_PORT" --bind 127.0.0.1 \
      --save '' --appendonly no --maxmemory-policy noeviction --dir "$STATE"
    echo "REDIS_PORT=$REDIS_PORT" >>"$STATE/ports.env"
  fi
}

# render stages #104's infra/k8s (from this checkout when present, else from K8S_BASE_REF) next to
# a copy of the overlay, so the overlay's ../../../infra/k8s/base resolves and nothing is written
# into the repo, then writes the per-run local.env.
render() {
  local r=$STATE/render
  rm -rf "$r" && mkdir -p "$r/test/k8slocal"
  if [ -d "$REPO/infra/k8s/base" ]; then
    cp -r "$REPO/infra" "$r/infra"
    echo "K8S_BASE=$REPO/infra/k8s" >>"$STATE/ports.env"
  else
    git -C "$REPO" archive "$K8S_BASE_REF" infra/k8s | tar -x -C "$r" || die "no infra/k8s in $K8S_BASE_REF"
    echo "K8S_BASE=$K8S_BASE_REF@$(git -C "$REPO" rev-parse --short "$K8S_BASE_REF")" >>"$STATE/ports.env"
  fi
  cp -r "$HERE/overlay" "$r/test/k8slocal/overlay"
  {
    echo "AETHER_STORE=$NODE_STORE"
    if [ "$NODE_STORE" = dynamodb ]; then echo "AETHER_DYNAMODB_ENDPOINT=http://127.0.0.1:$DDB_PORT"; fi
    if [ "$REDIS" = 1 ]; then echo "AETHER_REDIS_ADDR=127.0.0.1:$REDIS_PORT"; else echo "AETHER_REDIS_ADDR="; fi
    echo "AETHER_AUTH_MODE=dev"
    echo "AETHER_ALLOW_DEV_AUTH=1"
    echo "AETHER_JWT_ISSUER="
    echo "AETHER_JWT_AUDIENCE="
    echo "AETHER_JWT_JWKS_URL="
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

cmd_rollout() { die "rollout: not wired yet"; }
