"""Checks the rendered descheduler add-on: it re-balances only the aether zone spread, can evict
when the thin zone has no existing node with room (one pod per node, Karpenter removes empty
nodes), and evicts at most one pod per run. usage: descheduler_check.py <rendered.yaml>"""
import sys

import yaml

docs = [d for d in yaml.safe_load_all(open(sys.argv[1])) if d]
cm = next(d for d in docs if d["kind"] == "ConfigMap")
pol = yaml.safe_load(cm["data"]["policy.yaml"])
prof = pol["profiles"][0]
args = {c["name"]: c.get("args", {}) for c in prof["pluginConfig"]}
ts = args["RemovePodsViolatingTopologySpreadConstraint"]
ev = args["DefaultEvictor"]
assert pol["apiVersion"] == "descheduler/v1alpha2", pol["apiVersion"]
assert len(pol["profiles"]) == 1, "one profile only"
assert prof["plugins"]["balance"]["enabled"] == ["RemovePodsViolatingTopologySpreadConstraint"], prof["plugins"]
assert set(prof["plugins"]) == {"balance"}, f"only the balance extension point: {sorted(prof['plugins'])}"
assert ts["constraints"] == ["DoNotSchedule"] and ts["namespaces"]["include"] == ["aether"], ts
assert "PodsWithLocalStorage" in ev["podProtections"]["defaultDisabled"]
# One pod per node and Karpenter removes empty nodes: with either fit check on, nothing is evicted.
assert ev.get("nodeFit") is False, "DefaultEvictor nodeFit must be false (no existing node has room)"
assert ts.get("topologyBalanceNodeFit") is False, "topologyBalanceNodeFit must be false (it defaults to true)"
# The PDB does not cap not-ready pods (unhealthyPodEvictionPolicy AlwaysAllow), so the policy must.
for cap in ("maxNoOfPodsToEvictPerNode", "maxNoOfPodsToEvictPerNamespace", "maxNoOfPodsToEvictTotal"):
    assert pol.get(cap) == 1, f"{cap} must be 1, got {pol.get(cap)}"
cj = next(d for d in docs if d["kind"] == "CronJob")
vol = cj["spec"]["jobTemplate"]["spec"]["template"]["spec"]["volumes"][0]["configMap"]["name"]
assert vol == cm["metadata"]["name"], (vol, cm["metadata"]["name"])
assert cj["spec"]["concurrencyPolicy"] == "Forbid", "two runs at once would double the cap"
print("descheduler: zone spread re-balanced in namespace aether, evicts without an existing fit, "
      "at most 1 pod per run, policy mounted")
