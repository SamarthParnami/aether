#!/usr/bin/env bash
# How fast one node makes sign-in tokens, and takes one-off calls. It starts a fresh aether-node with AETHER_AUTH_MODE=secret
# (memory store, loopback, random ports, a secret and a key made for this run), asks it for tokens at
# each rate, then sends it 200 calls a second, and stops it. The targets are 2,000 tokens a second, 95%
# within 10 ms, and 5 ms for a call.
#
#   scripts/token-load.sh                    # 2,000 a second for 15 s
#   scripts/token-load.sh 1000:10s 5000:5s   # other rates, one after the other
#
# The node and the load share this machine. "an empty answer" in the output is what the machine alone
# takes at that rate: if that is slow, the run says little about the tokens.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
dir=$(mktemp -d)
pid=
cleanup() {
	if [[ -n $pid ]]; then kill -TERM "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; fi
	rm -rf "$dir" # the secret and the key with it
}
trap cleanup EXIT
trap 'exit 130' INT TERM
umask 077
(cd "$root/go" && go build -o "$dir/" ./cmd/aether-node ./cmd/aether-load)

made=$("$dir/aether-node" new-secret -backend token-load -roles student,admin)
grep -oE 'aether_sk_[0-9A-Za-z]+' <<<"$made" >"$dir/secret.txt"
echo "{\"secrets\":[$(grep -E '^ *\{' <<<"$made")]}" >"$dir/secrets.json"
echo "{\"keys\":[$("$dir/aether-node" new-signing-key | grep -E '^ *\{')]}" >"$dir/keys.json"
head -c 48 /dev/urandom | base64 >"$dir/client-id-secret"

AETHER_NODE_ID=token-load AETHER_AUTH_MODE=secret AETHER_LOG_FORMAT=text \
	AETHER_SECRETS_FILE=$dir/secrets.json AETHER_SIGNING_KEYS_FILE=$dir/keys.json \
	AETHER_CLIENT_ID_SECRET_FILE=$dir/client-id-secret \
	AETHER_HTTP_ADDR=127.0.0.1:0 AETHER_RPC_ADDR=127.0.0.1:0 AETHER_METRICS_ADDR=127.0.0.1:0 \
	AETHER_TOKEN_ADDR=127.0.0.1:0 AETHER_ADMIN_ADDR=off "$dir/aether-node" >"$dir/node.log" 2>&1 &
pid=$!
address() { grep -so " $1=127.0.0.1:[0-9]*" "$dir/node.log" | head -1 | cut -d= -f2; }
for _ in $(seq 100); do
	tokens=$(address tokens) && [[ -n $tokens ]] && break
	sleep 0.1
done
[[ -n ${tokens:-} ]] || { echo "node did not start:" >&2; cat "$dir/node.log" >&2; exit 1; }
http=$(address http)

echo "$(nproc) cores:$(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2-), load average $(cut -d' ' -f1-3 /proc/loadavg)"
rc=0
for step in "${@:-2000:15s}"; do
	echo
	"$dir/aether-load" -token-url "http://$tokens/v1/token" -token-secret-file "$dir/secret.txt" \
		-baseline-url "http://$http/healthz" -tokens-per-sec "${step%:*}" -duration "${step#*:}" || rc=$?
	echo "CPU time of the node so far: $(ps -o cputimes= -p "$pid" | tr -d ' ') s"
done
echo
"$dir/aether-load" -calls -token-url "http://$tokens/v1/service-token" -token-secret-file "$dir/secret.txt" \
	-baseline-url "http://$http/healthz" -tokens-per-sec 200 -duration 10s -max-token-p95 5ms || rc=$?
(exit "$rc")
