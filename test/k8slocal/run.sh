#!/usr/bin/env bash
# Local Kubernetes for rolling-update tests: a real control plane (etcd, kube-apiserver,
# kube-controller-manager, kube-scheduler) as unprivileged processes on 127.0.0.1, a process kubelet
# (proclet) that runs each pod's container as a local aether-node process, and a userspace load
# balancer in front of the Service's ready endpoints. No containers, no root, no network access
# beyond downloading the pinned release binaries and the Go modules once. See README.md.
#
#   test/k8slocal/run.sh up        # control plane + proclet + LB + infra/k8s (local overlay)
#   test/k8slocal/run.sh rollout   # classes through the LB, rollout restart + image change, check I1-I5
#   test/k8slocal/run.sh status    # what runs, pids, ports
#   test/k8slocal/run.sh kubectl … # kubectl against the local cluster
#   test/k8slocal/run.sh down      # stop every process this script started (by recorded pid)
#
# Environment (all optional):
#   K8SLOCAL_STATE   state dir (pids, logs, certs, etcd data). Default ${TMPDIR:-/tmp}/aether-k8slocal-$USER
#   K8SLOCAL_BIN     where the release binaries live (outside the repo). Default ~/sdk/k8s/bin
#   NODE_SRC         a checkout of the repo to build aether-node from. Default: this checkout
#   NODE_STORE       memory | dynamodb (default dynamodb; memory only makes sense with REPLICAS=1)
#   REPLICAS         default 3
#   REDIS            1 = start a local redis-server and set AETHER_REDIS_ADDR (default 0)
set -euo pipefail

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
REPO=$(cd "$HERE/../.." && pwd)
STATE=${K8SLOCAL_STATE:-${TMPDIR:-/tmp}/aether-k8slocal-$USER}
BIN=${K8SLOCAL_BIN:-$HOME/sdk/k8s/bin}
KUBECTL=${KUBECTL:-$(command -v kubectl || echo "$HOME/sdk/bin/kubectl")}
NODE_SRC=${NODE_SRC:-$REPO}
NODE_STORE=${NODE_STORE:-dynamodb}
REPLICAS=${REPLICAS:-3}
REDIS=${REDIS:-0}
NS=aether
DEPLOY=aether-node

log() { printf '%s k8slocal: %s\n' "$(date +%H:%M:%S)" "$*" >&2; }
die() {
  log "FATAL: $*"
  exit 1
}

free_port() {
  python3 -I -c 'import socket;s=socket.socket();s.bind(("127.0.0.1",0));print(s.getsockname()[1])'
}

# started_at PID is when the process started, in clock ticks since boot ("" = there is none). With the pid
# it names one process: a pid alone may belong to somebody else's by the time of a down.
started_at() { sed -n 's/^.*) //p' "/proc/$1/stat" 2>/dev/null | cut -d' ' -f20; }

# record NAME PID adds a process to $STATE/pids, one "name pid started_at" line each. down stops exactly these.
record() { echo "$1 $2 $(started_at "$2")" >>"$STATE/pids"; }

# forget NAME drops a process that has ended from the list.
forget() { sed -i "/^$1 /d" "$STATE/pids"; }

# running PID STARTED_AT: that very process still runs.
running() { [ -n "$2" ] && [ "$(started_at "$1")" = "$2" ]; }

# start_bg NAME CMD... runs CMD detached, logs to $STATE/logs/NAME.log and records it.
start_bg() {
  local name=$1
  shift
  mkdir -p "$STATE/logs"
  # 9>&-: the per-state run lock must not be inherited by long-lived servers.
  nohup nice -n 10 "$@" >"$STATE/logs/$name.log" 2>&1 9>&- &
  local pid=$!
  record "$name" "$pid"
  log "started $name pid $pid (log $STATE/logs/$name.log)"
}

# wait_for WHAT SECONDS CMD... polls CMD once a second until it succeeds.
wait_for() {
  local what=$1 secs=$2
  shift 2
  local i
  for ((i = 0; i < secs; i++)); do
    if "$@" >/dev/null 2>&1; then return 0; fi
    sleep 1
  done
  die "$what not up after ${secs}s"
}

k() { "$KUBECTL" --kubeconfig "$STATE/kubeconfig" "$@"; }

# shellcheck source=lib/controlplane.sh
. "$HERE/lib/controlplane.sh"
# shellcheck source=lib/cluster.sh
. "$HERE/lib/cluster.sh"

cmd=${1:-}
shift || true
# One up/rollout per state dir at a time.
if [ "$cmd" = up ] || [ "$cmd" = rollout ]; then
  mkdir -p "$STATE"
  exec 9>"$STATE/.run.lock"
  flock -n 9 || die "another run.sh up/rollout is using $STATE"
fi
case "$cmd" in
  up) cmd_up "$@" ;;
  rollout) cmd_rollout "$@" ;;
  status) cmd_status ;;
  kubectl) k "$@" ;;
  down) cmd_down ;;
  *)
    sed -n '2,25p' "$0"
    exit 2
    ;;
esac
