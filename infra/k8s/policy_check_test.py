#!/usr/bin/env python3
"""Proves policy_check.py can fail: the rendered prod manifests pass, and each mutation below,
one guarantee broken at a time, makes it report the matching rule.

usage: policy_check_test.py <rendered prod.yaml>   (validate.sh passes the kustomize output)
"""

from __future__ import annotations

import copy
import os
import sys
import unittest

import yaml

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import policy_check  # noqa: E402

RENDERED: list[dict] = []


def find(docs: list[dict], kind: str, name: str | None = None) -> dict:
    return next(d for d in docs if d and d["kind"] == kind and (name is None or d["metadata"]["name"] == name))


def pod(docs: list[dict]) -> dict:
    return find(docs, "Deployment", "aether-node")["spec"]["template"]["spec"]


def container(docs: list[dict]) -> dict:
    return pod(docs)["containers"][0]


def config(docs: list[dict]) -> dict:
    return next(d for d in docs if d and d["kind"] == "ConfigMap")["data"]


def nlb(docs: list[dict]) -> dict:
    return find(docs, "Service", "aether-node-public")["metadata"]["annotations"]


P = "service.beta.kubernetes.io/aws-load-balancer-"

# rule that must fire -> mutation (in place on a deep copy of the rendered prod docs)
MUTATIONS = {
    "az-spread": lambda d: pod(d)["topologySpreadConstraints"][0].update(whenUnsatisfiable="ScheduleAnyway"),
    "no-spot": lambda d: pod(d)["affinity"].pop("nodeAffinity"),
    "graviton": lambda d: pod(d)["affinity"]["nodeAffinity"]["requiredDuringSchedulingIgnoredDuringExecution"][
        "nodeSelectorTerms"][0]["matchExpressions"].pop(),
    "drain": lambda d: pod(d).update(terminationGracePeriodSeconds=20),
    "units": lambda d: container(d)["resources"]["limits"].update(memory="1.5Gi"),
    "env": lambda d: config(d).update(AETHER_LEASE_TIL="6s"),
    "auth": lambda d: config(d).update(AETHER_AUTH_MODE="dev"),
    "pdb": lambda d: find(d, "PodDisruptionBudget")["spec"].update(maxUnavailable=""),
    "hpa": lambda d: find(d, "HorizontalPodAutoscaler")["spec"].update(minReplicas=4),
    "replicas": lambda d: find(d, "Deployment", "aether-node")["spec"].update(replicas=6),
    "services": lambda d: find(d, "Service", "aether-node-rpc")["spec"].update(publishNotReadyAddresses=False),
    "netpol": lambda d: find(d, "NetworkPolicy")["spec"]["ingress"][1].pop("from"),
    "edge": lambda d: nlb(d).update({P + "attributes": "load_balancing.cross_zone.enabled=true"}),
    "security": lambda d: container(d)["securityContext"].update(readOnlyRootFilesystem=False),
    "iam": lambda d: find(d, "ServiceAccount")["metadata"]["annotations"].clear(),
    "probes": lambda d: container(d)["readinessProbe"]["httpGet"].update(path="/healthz"),
    "wiring": lambda d: next(e for e in container(d)["env"] if e["name"] == "AETHER_NODE_ID").update(value="node-1"),
}


def env_entry(docs: list[dict], name: str) -> dict:
    return next(e for e in container(docs)["env"] if e["name"] == name)


# More guarantees, from the #104 review's mutants: (rule that must fire, what breaks, mutation).
MORE_MUTATIONS = [
    ("taint-eviction", "default 300 s eviction after a node dies",
     lambda d: pod(d).update(tolerations=[t for t in pod(d)["tolerations"] if t["key"] != "node.kubernetes.io/unreachable"])),
    ("taint-eviction", "not-ready pods kept 300 s",
     lambda d: next(t for t in pod(d)["tolerations"] if t["key"] == "node.kubernetes.io/not-ready").update(tolerationSeconds=300)),
    ("taint-eviction", "evicted on any blip (0 s)",
     lambda d: next(t for t in pod(d)["tolerations"] if t["key"] == "node.kubernetes.io/unreachable").update(tolerationSeconds=0)),
    ("taint-eviction", "unreachable pods kept forever (no tolerationSeconds)",
     lambda d: next(t for t in pod(d)["tolerations"] if t["key"] == "node.kubernetes.io/unreachable").pop("tolerationSeconds")),
    # From the day-2 review (F2): a keyless toleration tolerates every taint, and the two rules
    # above look tolerations up by key.
    ("tolerations", "keyless Exists tolerates every taint",
     lambda d: pod(d)["tolerations"].append({"operator": "Exists"})),
    ("tolerations", "keyless Exists for NoSchedule (a dead AZ stays a spread domain)",
     lambda d: pod(d)["tolerations"].append({"operator": "Exists", "effect": "NoSchedule"})),
    ("taint-eviction", "unreachable NoSchedule tolerated (a dead AZ stays a spread domain)",
     lambda d: pod(d)["tolerations"].append({"key": "node.kubernetes.io/unreachable", "operator": "Exists", "effect": "NoSchedule"})),
    ("az-spread", "minDomains back (an AZ outage blocks recovery)",
     lambda d: pod(d)["topologySpreadConstraints"][0].update(minDomains=3)),
    ("az-spread", "taints ignored (a dead AZ stays a domain)",
     lambda d: pod(d)["topologySpreadConstraints"][0].pop("nodeTaintsPolicy")),
    ("edge", "drain raised in the container env past the deregistration delay",
     lambda d: (container(d)["env"].append({"name": "AETHER_DRAIN_TIMEOUT", "value": "60s"}),
                pod(d).update(terminationGracePeriodSeconds=70))),
    ("no-spot", "nodeSelector picks Spot", lambda d: pod(d).update(nodeSelector={"karpenter.sh/capacity-type": "spot"})),
    ("no-spot", "Spot preferred", lambda d: pod(d)["affinity"]["nodeAffinity"].update(
        preferredDuringSchedulingIgnoredDuringExecution=[{"weight": 100, "preference": {"matchExpressions": [
            {"key": "karpenter.sh/capacity-type", "operator": "In", "values": ["spot"]}]}}])),
    ("probes", "readiness too slow to leave the NLB", lambda d: container(d)["readinessProbe"].update(periodSeconds=60, failureThreshold=10)),
    ("probes", "startup crash-loops a slow start", lambda d: container(d)["startupProbe"].update(failureThreshold=1)),
    ("netpol", "metrics open to every source", lambda d: find(d, "NetworkPolicy")["spec"]["ingress"][2].pop("from")),
    ("netpol", "http rule also opens metrics", lambda d: find(d, "NetworkPolicy")["spec"]["ingress"][0].update(
        ports=[{"port": 8080, "protocol": "TCP"}, {"port": 9091}])),
    ("netpol", "port range", lambda d: find(d, "NetworkPolicy")["spec"]["ingress"].append(
        {"ports": [{"port": 9000, "endPort": 9100, "protocol": "TCP"}]})),
    ("env", "admin port on every interface", lambda d: config(d).update(AETHER_ADMIN_ADDR=":6060")),
    ("auth", "credentials in the JWKS URL", lambda d: config(d).update(AETHER_JWT_JWKS_URL="https://u:p@auth.example.com/jwks")),
    ("env", "lease TTL too short to renew", lambda d: config(d).update(AETHER_LEASE_TTL="1s")),
    ("env", "plain Redis without TLS/AUTH", lambda d: config(d).update(AETHER_REDIS_ADDR="redis.example.internal:6379")),
    ("env", "zone hard-coded", lambda d: env_entry(d, "AETHER_ZONE").update(value="ap-south-1a") or env_entry(d, "AETHER_ZONE").pop("valueFrom")),
    ("env", "metrics on another port", lambda d: config(d).update(AETHER_METRICS_ADDR=":8081")),
    ("ports", "scrape points at the http port", lambda d: find(d, "Deployment", "aether-node")["spec"]["template"]["metadata"]["annotations"].update(
        {"prometheus.io/port": "8080"})),
    ("hpa", "CPU target leaves no N-1 headroom", lambda d: find(d, "HorizontalPodAutoscaler")["spec"]["metrics"][0]["resource"]["target"].update(
        averageUtilization=90)),
    ("hpa", "ceiling not a multiple of 3", lambda d: find(d, "HorizontalPodAutoscaler")["spec"].update(maxReplicas=7)),
    ("services", "client Service as NodePort", lambda d: find(d, "Service", "aether-node")["spec"].update(type="NodePort")),
    ("security", "capability added", lambda d: container(d)["securityContext"]["capabilities"].update(add=["SYS_ADMIN"])),
    ("security", "privileged", lambda d: container(d)["securityContext"].update(privileged=True)),
    ("security", "host network", lambda d: pod(d).update(hostNetwork=True)),
    ("security", "root in the container", lambda d: container(d)["securityContext"].update(runAsUser=0, runAsNonRoot=False)),
    ("edge", "TLS 1.0 still accepted", lambda d: nlb(d).update({P + "ssl-negotiation-policy": "ELBSecurityPolicy-TLS13-1-0-2021-06"})),
    ("edge", "health check on the RPC port", lambda d: nlb(d).update({P + "healthcheck-port": "9090"})),
    ("edge", "client IP not preserved", lambda d: nlb(d).update({P + "target-group-attributes": "deregistration_delay.timeout_seconds=30"})),
    ("edge", "NLB cuts sockets at deregistration", lambda d: nlb(d).update({P + "target-group-attributes":
        "deregistration_delay.timeout_seconds=30,preserve_client_ip.enabled=true,deregistration_delay.connection_termination.enabled=true"})),
    ("iam", "IRSA annotation not a role ARN", lambda d: find(d, "ServiceAccount")["metadata"]["annotations"].update(
        {"eks.amazonaws.com/role-arn": "aether-node"})),
]


class PolicyCheckCanFail(unittest.TestCase):
    def test_rendered_prod_passes(self) -> None:
        self.assertEqual(policy_check.Checker("prod", copy.deepcopy(RENDERED)).run(), [])

    def test_each_mutation_is_caught_by_its_rule(self) -> None:
        for rule, mutate in MUTATIONS.items():
            with self.subTest(rule=rule):
                docs = copy.deepcopy(RENDERED)
                mutate(docs)
                errors = policy_check.Checker("prod", docs).run()
                self.assertTrue(any(f"] {rule}:" in e for e in errors), f"{rule} not reported; got {errors}")

    def test_each_review_mutation_is_caught_by_its_rule(self) -> None:
        for rule, what, mutate in MORE_MUTATIONS:
            with self.subTest(rule=rule, what=what):
                docs = copy.deepcopy(RENDERED)
                mutate(docs)
                errors = policy_check.Checker("prod", docs).run()
                self.assertTrue(any(f"] {rule}:" in e for e in errors), f"{what}: no {rule} error in {errors}")

    def test_pod_identity_needs_no_irsa_annotation(self) -> None:
        docs = copy.deepcopy(RENDERED)
        find(docs, "ServiceAccount")["metadata"]["annotations"] = {"aether.example.com/aws-auth": "pod-identity"}
        self.assertEqual(policy_check.Checker("prod", docs).run(), [])

    def test_an_ingress_is_refused_in_prod(self) -> None:
        docs = copy.deepcopy(RENDERED) + [{"kind": "Ingress", "metadata": {"name": "aether-node"}, "spec": {}}]
        self.assertTrue(any("] edge:" in e for e in policy_check.Checker("prod", docs).run()))


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print(__doc__.strip().splitlines()[-1], file=sys.stderr)
        sys.exit(2)
    with open(sys.argv[1], encoding="utf-8") as f:
        RENDERED.extend(d for d in yaml.safe_load_all(f) if d)
    unittest.main(argv=[sys.argv[0], "-v"])
