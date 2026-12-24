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
