#!/usr/bin/env bash
# One-node capacity check. Each step starts a FRESH dev aether-node (memory
# store, dev auth, loopback, random ports), drives it with aether-load, samples it, and stops it.
# A steady series stops at its first step that breaks a limit; a failed gap check or log audit stops everything.
#
#   scripts/capacity-check.sh                               # every step in the doc
#   STEPS='steady-100 burst-100' scripts/capacity-check.sh  # some of them
#   AETHER_NODE_BIN=/path/to/aether-node OUT=/some/dir scripts/capacity-check.sh
set -euo pipefail
command -v jq >/dev/null || { echo "capacity-check needs jq" >&2; exit 1; }
root=$(cd "$(dirname "$0")/.." && pwd)
out=${OUT:-$(mktemp -d)}
mkdir -p "$out/bin"
(cd "$root/go" && go build -o "$out/bin/aether-load" ./cmd/aether-load)
node=${AETHER_NODE_BIN:-$out/bin/aether-node}
[[ -n ${AETHER_NODE_BIN:-} ]] || (cd "$root/go" && go build -o "$node" ./cmd/aether-node)

# Class rates: 2 commits per client per minute (6x the cost model's 10 per class-minute), and the
# cost model's 5 ephemerals per room-second. A burst is one commit per client within one second.
# An idle step only connects and joins: memory and goroutines per connection at scale.
steady='-duration 45s -commits-per-min 2'
burst='-duration 1s -commits-per-min 60 -drain 30s'
declare -A args=(
	[steady-100]="-clients 100 $steady -eph-per-sec 0.17" [steady-500]="-clients 500 $steady -eph-per-sec 0.17"
	[steady-1000]="-clients 1000 $steady -eph-per-sec 0.17" [steady-2000]="-clients 2000 $steady -eph-per-sec 0.17"
	[busy-300]="-clients 300 -rooms 1 $steady -eph-per-sec 0.017"
	[burst-100]="-clients 100 $burst" [burst-500]="-clients 500 $burst"
	[burst-1000]="-clients 1000 $burst" [burst-2000]="-clients 2000 $burst"
	[busy-burst-300]="-clients 300 -rooms 1 $burst"
	[idle-1000]="-clients 1000 -duration 30s -commits-per-min 0" [idle-2000]="-clients 2000 -duration 30s -commits-per-min 0"
)
order='steady-100 steady-500 steady-1000 steady-2000 busy-300 burst-100 burst-500 burst-1000 burst-2000 busy-burst-300
	idle-1000 idle-2000'

pid=
cleanup() { if [[ -n $pid ]]; then kill -TERM "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; fi; }
trap cleanup EXIT
trap 'cleanup; exit 130' INT TERM
{
	echo "nproc $(nproc); $(go version); $(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2-)"
	echo "load average before: $(cut -d' ' -f1-3 /proc/loadavg)"
	grep -H avg300 /proc/pressure/* 2>/dev/null || true
	free -m
} | tee "$out/machine.txt"
broken=
for step in ${STEPS:-$order}; do
	series=${step%-*}
	[[ " $broken " == *" $series "* ]] && { echo "skip $step: an earlier $series step broke a limit"; continue; }
	log=$out/$step.node.log
	AETHER_DEV=1 AETHER_AUTH_MODE=dev AETHER_ALLOW_DEV_AUTH=1 AETHER_NODE_ID=capacity \
		AETHER_HTTP_ADDR=127.0.0.1:0 AETHER_RPC_ADDR=127.0.0.1:0 AETHER_METRICS_ADDR=127.0.0.1:0 \
		AETHER_ADMIN_ADDR=off "$node" -dev >"$log" 2>&1 &
	pid=$! http=
	for _ in $(seq 100); do
		http=$(grep -so 'http=127.0.0.1:[0-9]*' "$log" | head -1 | cut -d= -f2) && [[ -n $http ]] && break
		sleep 0.1
	done
	[[ -n $http ]] || { echo "node did not start:" >&2; cat "$log" >&2; exit 1; }
	# /metrics has its own listener; a node that predates it serves it on the client listener.
	metrics=$(grep -so 'metrics=127.0.0.1:[0-9]*' "$log" | head -1 | cut -d= -f2) || true
	# At the end of each step aether-load reads every room's log from the owner and checks it against
	# what the clients saw: nothing acked missing, nothing applied twice (see Audit in the tool).
	rpc=$(grep -so 'rpc=127.0.0.1:[0-9]*' "$log" | head -1 | cut -d= -f2) || true
	echo "== $step (node pid $pid on $http, load average $(cut -d' ' -f1 /proc/loadavg))"
	rc=0
	# shellcheck disable=SC2086 # the step's flags are meant to split
	"$out/bin/aether-load" -url "ws://$http/v1/ws" -pid "$pid" ${rpc:+-audit-rpc "http://$rpc"} \
		-metrics "http://${metrics:-$http}/metrics" -json ${args[$step]} >"$out/$step.json" || rc=$?
	kill -TERM "$pid" || true
	wait "$pid" || true
	pid=
	jq -r --arg step "$step" 'def r(n): (. // 0) * n | round / n; [$step, .Config.Clients, .Config.Rooms,
		(.Rates | .commits_per_s, .events_per_s, .eph_received_per_s | r(1)),
		(.Latency.commit_ack | .P50, .P95, .P99, .Max | r(10)), (.Latency.delivery | .P50, .P99 | r(10)),
		(.ErrorRate * 100 | r(10)), (.Counts | .reconnects, .join_errors | r(1)),
		(if .GapCheckOK then "ok" else "FAIL \(.Gaps)/\(.Duplicates)/\(.Reordered)" end), .Behind,
		(.Node | (.mem_joined_mib, .rss_mib, .swap_mib, .kib_per_conn, .go_sys_kib_per_conn | r(1)),
			(.cpu_cores | r(100)), (.cpu_ms_per_message | r(1000)), (.go_goroutines, .process_open_fds | r(1))),
		(.Breaches | join("; ")), (.Node.cpu_ms_per_commit | r(1000)),
		(if .Audit == null then "-" elif .Audit.OK then "ok \(.Audit.LogEvents)" else "FAIL \(.Audit)" end)] | @tsv' \
		"$out/$step.json" | tee -a "$out/results.tsv"
	((rc == 1)) && { echo "GAP CHECK OR LOG AUDIT FAILED in $step: stopping (see $out/$step.json)"; exit 1; }
	((rc == 2)) && broken="$broken $series"
done
{
	echo "load average after: $(cut -d' ' -f1-3 /proc/loadavg)"
	grep -H avg300 /proc/pressure/* 2>/dev/null || true
} | tee -a "$out/machine.txt"
echo "columns: step clients rooms commits/s events/s eph/s ack_p50 ack_p95 ack_p99 ack_max delivery_p50 delivery_p99 (ms)" \
	"err% reconnects join_errors gap(holes/dups/reorders) behind mem_joined rss_peak swap_peak (MiB)" \
	"KiB/conn go_KiB/conn cores cpu_ms/message goroutines fds breaches cpu_ms/commit audit(events in log)"
echo "results in $out"
