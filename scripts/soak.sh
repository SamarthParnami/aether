#!/usr/bin/env bash
# Long-class soak: one fresh dev aether-node (memory store unless NODE_ENV says otherwise, dev auth,
# loopback, random ports) driven by aether-load for DURATION, with a CSV row every SAMPLE_EVERY
# (node RSS, Go heap, CPU, load average, latency per interval, and with LOCK_FILE whether some process
# holds a lock on that file: other heavy work on a shared machine), a
# memory growth fit after WARMUP, and a log audit that reads along over the owner RPC.
#
#   scripts/soak.sh                                   # 1 room x 30 clients for 2 h at class rates
#   DURATION=10m ROOMS=50 CLIENTS=1250 scripts/soak.sh
#   NODE_ENV='AETHER_STORE=dynamodb AETHER_DYNAMODB_ENDPOINT=http://127.0.0.1:8000 AWS_REGION=local' scripts/soak.sh
#
# Default rates, per room of 30: 2 commits/s (4 per client-minute), 10 cursor ephemerals/s
# (0.333 per client-second) and a presence beat per client every 30 s. The node pid is written to
# $OUT/node.pid as soon as it starts, so a supervisor can stop it; the script stops it at the end.
set -euo pipefail
command -v jq >/dev/null || { echo "soak needs jq" >&2; exit 1; }
root=$(cd "$(dirname "$0")/.." && pwd)
out=${OUT:-$(mktemp -d)}
mkdir -p "$out/bin"
(cd "$root/go" && go build -o "$out/bin/aether-load" ./cmd/aether-load)
node=${AETHER_NODE_BIN:-$out/bin/aether-node}
[[ -n ${AETHER_NODE_BIN:-} ]] || (cd "$root/go" && go build -o "$node" ./cmd/aether-node)

clients=${CLIENTS:-30} rooms=${ROOMS:-1}
pid=
cleanup() { if [[ -n $pid ]]; then kill -TERM "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; fi; }
trap cleanup EXIT
trap 'cleanup; exit 130' INT TERM
{
	echo "started $(date -Is); nproc $(nproc); $(go version); $(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2-)"
	echo "node $node ($(sha256sum "$node" | cut -c1-12)); repo $(git -C "$root" rev-parse --short HEAD)"
	echo "load average before: $(cut -d' ' -f1-3 /proc/loadavg)"
	grep -H avg300 /proc/pressure/* 2>/dev/null || true
	free -m
} | tee "$out/machine.txt"
log=$out/node.log
# shellcheck disable=SC2086 # NODE_ENV is a list of VAR=value words
env AETHER_DEV=1 AETHER_AUTH_MODE=dev AETHER_ALLOW_DEV_AUTH=1 AETHER_NODE_ID=soak \
	AETHER_HTTP_ADDR=127.0.0.1:0 AETHER_RPC_ADDR=127.0.0.1:0 AETHER_METRICS_ADDR=127.0.0.1:0 \
	AETHER_ADMIN_ADDR=off ${NODE_ENV:-} nice -n "${NICE:-10}" "$node" -dev >"$log" 2>&1 &
pid=$!
echo "$pid" >"$out/node.pid"
http=
for _ in $(seq 100); do
	http=$(grep -so 'http=127.0.0.1:[0-9]*' "$log" | head -1 | cut -d= -f2) && [[ -n $http ]] && break
	sleep 0.1
done
[[ -n $http ]] || { echo "node did not start:" >&2; cat "$log" >&2; exit 1; }
rpc=$(grep -so 'rpc=127.0.0.1:[0-9]*' "$log" | head -1 | cut -d= -f2)
metrics=$(grep -so 'metrics=127.0.0.1:[0-9]*' "$log" | head -1 | cut -d= -f2) || true
echo "node pid $pid on http=$http rpc=$rpc metrics=${metrics:-none}; $clients clients in $rooms rooms for ${DURATION:-2h}" | tee -a "$out/machine.txt"
rc=0
# shellcheck disable=SC2086 # EXTRA_ARGS is meant to split
nice -n "${NICE:-10}" "$out/bin/aether-load" -url "ws://$http/v1/ws" -pid "$pid" -metrics "http://${metrics:-$http}/metrics" \
	-audit-rpc "http://$rpc" -clients "$clients" -rooms "$rooms" -duration "${DURATION:-2h}" -drain "${DRAIN:-60s}" \
	-commits-per-min "${COMMITS_PER_MIN:-4}" -eph-per-sec "${EPH_PER_SEC:-0.333}" -presence-every "${PRESENCE_EVERY:-30s}" \
	-sample-every "${SAMPLE_EVERY:-10s}" -csv "$out/series.csv" -warmup "${WARMUP:-10m}" \
	${LOCK_FILE:+-lock-file "$LOCK_FILE"} -max-p99 "${MAX_P99:-1s}" -json-out "$out/report.json" \
	${EXTRA_ARGS:-} >"$out/summary.txt" 2>"$out/load.stderr" || rc=$?
cat "$out/summary.txt"
cleanup
pid=
{
	echo "load average after: $(cut -d' ' -f1-3 /proc/loadavg); finished $(date -Is); aether-load exit $rc"
	grep -H avg300 /proc/pressure/* 2>/dev/null || true
} | tee -a "$out/machine.txt"
echo "results in $out"
exit "$rc"
