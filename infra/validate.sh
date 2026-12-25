#!/usr/bin/env bash
# Validate infra/ offline — the same checks CI's `infra` job runs.
#
# Nothing here talks to AWS: there is no plan and no apply, `init` skips the backend, and the
# `terraform test` suites run against a mock provider. AWS credentials are stripped from the
# environment so an accidental real call fails instead of reaching an account.
#
# Needs terraform (>= 1.11) on PATH.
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

echo "infra: all checks passed"
