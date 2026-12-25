#!/usr/bin/env bash
# Validate infra/ offline — the same checks CI's `infra` job runs.
#
# Nothing here talks to AWS or a cluster: there is no plan and no apply, `init` skips the backend,
# the `terraform test` suites run against a mock provider, and the Kubernetes manifests are only
# rendered and checked. AWS credentials are stripped from the environment so an accidental real
# call fails instead of reaching an account. (kubeconform downloads JSON schemas from GitHub.)
#
# Needs on PATH: terraform (>= 1.11), kubectl (for kustomize), kubeconform, python3 with PyYAML.
set -euo pipefail

cd "$(dirname "$0")"

unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN AWS_PROFILE AWS_DEFAULT_PROFILE
export AWS_CONFIG_FILE=/dev/null AWS_SHARED_CREDENTIALS_FILE=/dev/null AWS_EC2_METADATA_DISABLED=true
export TF_IN_AUTOMATION=1 TF_INPUT=0
export TF_PLUGIN_CACHE_DIR="${TF_PLUGIN_CACHE_DIR:-$HOME/.terraform.d/plugin-cache}"
mkdir -p "$TF_PLUGIN_CACHE_DIR"

tf_init() {
  local out
  if ! out=$(terraform -chdir="$1" init -backend=false -no-color "${@:2}" 2>&1); then
    printf '%s\n' "$out" >&2
    return 1
  fi
}

echo "== terraform fmt -check -recursive"
terraform fmt -check -recursive -diff terraform

echo "== terraform validate: root (committed lock file, read-only)"
tf_init terraform -lockfile=readonly
terraform -chdir=terraform validate -no-color

for dir in terraform/modules/*/; do
  dir=${dir%/}
  echo "== terraform validate: $dir"
  # Same provider pin as the root; reusing its lock lets init take the provider from the cache.
  [ -f "$dir/.terraform.lock.hcl" ] || cp terraform/.terraform.lock.hcl "$dir/"
  tf_init "$dir"
  terraform -chdir="$dir" validate -no-color
done

echo "== terraform test (mock provider, plan only)"
terraform -chdir=terraform test -no-color

# --- Kubernetes manifests (infra/k8s) -------------------------------------------------------------
for tool in kubectl kubeconform python3; do
  command -v "$tool" >/dev/null || { echo "validate.sh: $tool not found on PATH (see infra/README.md)" >&2; exit 1; }
done
python3 -I -c 'import yaml' 2>/dev/null || { echo "validate.sh: python3 needs PyYAML (pip install pyyaml)" >&2; exit 1; }

# The oldest and the newest Kubernetes minor the manifests are checked against.
K8S_VERSIONS=${K8S_VERSIONS:-"1.33.0 1.35.0"}
# Schemas come from GitHub once, then from this cache (CI caches it too).
KUBECONFORM_CACHE=${KUBECONFORM_CACHE:-$HOME/.cache/kubeconform}
mkdir -p "$KUBECONFORM_CACHE"
rendered=$(mktemp -d)
trap 'rm -rf "$rendered"' EXIT

# kubeconform -strict with the schema cache. A schema *download* that fails on the network is
# retried (up to 3 tries); a manifest that fails validation is never retried.
kconform() {
  local out attempt
  for attempt in 1 2 3; do
    if out=$(kubeconform -strict -summary -cache "$KUBECONFORM_CACHE" "$@" 2>&1); then
      printf '%s\n' "$out"
      return 0
    fi
    if ! grep -Eq 'failed (parsing|downloading) schema from https://.*(connection reset|i/o timeout|TLS handshake|EOF|no such host|connection refused)' <<<"$out" ||
      grep -Eq 'Invalid: [1-9]' <<<"$out"; then
      printf '%s\n' "$out" >&2
      return 1
    fi
    echo "kubeconform: schema download failed on the network (try $attempt/3), retrying" >&2
    sleep $((attempt * 5))
  done
  printf '%s\n' "$out" >&2
  return 1
}

for overlay in base overlays/dev overlays/prod; do
  name=$(basename "$overlay")
  echo "== kubectl kustomize k8s/$overlay"
  kubectl kustomize "k8s/$overlay" > "$rendered/$name.yaml"
  for v in $K8S_VERSIONS; do
    echo "== kubeconform -strict ($name, Kubernetes $v)"
    kconform -kubernetes-version "$v" "$rendered/$name.yaml"
  done
  echo "== policy_check.py $name"
  python3 -I -B k8s/policy_check.py "$name" "$rendered/$name.yaml"
done

for v in $K8S_VERSIONS; do
  echo "== kubeconform -strict (examples, Kubernetes $v)"
  kconform -kubernetes-version "$v" k8s/examples/
done

echo "== kubectl kustomize k8s/addons/descheduler"
kubectl kustomize k8s/addons/descheduler > "$rendered/descheduler.yaml"
for v in $K8S_VERSIONS; do
  echo "== kubeconform -strict (descheduler, Kubernetes $v)"
  kconform -kubernetes-version "$v" "$rendered/descheduler.yaml"
done
echo "== descheduler policy re-balances the aether zone spread"
python3 -I -B - "$rendered/descheduler.yaml" <<'PY'
import sys, yaml
docs = [d for d in yaml.safe_load_all(open(sys.argv[1])) if d]
cm = next(d for d in docs if d["kind"] == "ConfigMap")
pol = yaml.safe_load(cm["data"]["policy.yaml"])
prof = pol["profiles"][0]
args = {c["name"]: c.get("args", {}) for c in prof["pluginConfig"]}
ts = args["RemovePodsViolatingTopologySpreadConstraint"]
assert pol["apiVersion"] == "descheduler/v1alpha2", pol["apiVersion"]
assert "RemovePodsViolatingTopologySpreadConstraint" in prof["plugins"]["balance"]["enabled"]
assert ts["constraints"] == ["DoNotSchedule"] and ts["namespaces"]["include"] == ["aether"], ts
assert "PodsWithLocalStorage" in args["DefaultEvictor"]["podProtections"]["defaultDisabled"]
cj = next(d for d in docs if d["kind"] == "CronJob")
vol = cj["spec"]["jobTemplate"]["spec"]["template"]["spec"]["volumes"][0]["configMap"]["name"]
assert vol == cm["metadata"]["name"], (vol, cm["metadata"]["name"])
print("descheduler: zone spread re-balanced in namespace aether, emptyDir pods evictable, policy mounted")
PY

echo "== policy_check_test.py (the policy check can fail)"
python3 -I -B k8s/policy_check_test.py "$rendered/prod.yaml"

echo "infra: all checks passed"
