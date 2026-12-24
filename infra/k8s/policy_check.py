#!/usr/bin/env python3
"""Policy checks on rendered aether-node manifests (kubectl kustomize output).

kubeconform proves the manifests are valid Kubernetes. This proves they are the aether-node the
design and NODE-CONTRACT describe: spread over 3 AZs, drained cleanly, never on Spot, sized in
Mi/Gi, with a real disruption budget, the contract's env names, and (prod) a TLS NLB with
cross-zone off. Each rule names the guarantee it protects.

usage: policy_check.py <base|dev|prod> <rendered.yaml> [<rendered.yaml> ...]
Exit 0 when every rule holds, 1 with one line per violation otherwise, 2 on usage errors.
Offline and read-only: it parses YAML, nothing else.
"""

from __future__ import annotations

import re
import sys

import yaml

APP = "aether-node"
SELECTOR = {"app.kubernetes.io/name": APP}

# NODE-CONTRACT env names (plus the pod-level helpers the Deployment sets). An unknown AETHER_*
# name is a typo the binary would silently ignore, so it fails the check.
KNOWN_ENV = {
    "AETHER_HTTP_ADDR", "AETHER_RPC_ADDR", "AETHER_ADVERTISE_RPC_URL", "AETHER_ADMIN_ADDR",
    "AETHER_NODE_ID", "AETHER_ZONE", "AETHER_STORE", "AWS_REGION", "AETHER_DYNAMODB_ENDPOINT",
    "AETHER_DYNAMODB_LOG_TABLE", "AETHER_DYNAMODB_SNAPSHOT_TABLE", "AETHER_DYNAMODB_LEASE_TABLE",
    "AETHER_DYNAMODB_MEMBERSHIP_TABLE", "AETHER_REDIS_ADDR", "AETHER_AUTH_MODE",
    "AETHER_JWT_ISSUER", "AETHER_JWT_AUDIENCE", "AETHER_JWT_HS256_SECRET_FILE",
    "AETHER_JWT_PUBLIC_KEY_FILE", "AETHER_JWT_JWKS_URL", "AETHER_CLIENT_ID_SECRET_FILE",
    "AETHER_LEASE_TTL", "AETHER_DRAIN_TIMEOUT", "AETHER_HEARTBEAT_INTERVAL", "AETHER_MEMBERSHIP_TTL",
    "AETHER_VIEW_REFRESH", "AETHER_DRAIN_CLOSE_SPREAD", "AETHER_RPC_TIMEOUT", "AETHER_MAX_ROOMS",
    "AETHER_RPC_MAX_STREAMS", "AETHER_LOG_LEVEL", "AETHER_LOG_FORMAT", "AETHER_LOG_RETENTION",
    "POD_NAME", "POD_IP", "GOMEMLIMIT",
}
# Never in a deployed config: dev auth, dev defaults, chaos hooks.
FORBIDDEN_ENV = {"AETHER_DEV", "AETHER_ALLOW_DEV_AUTH", "AETHER_CHAOS_CLOCK_SKEW"}
REQUIRED_ENV = {
    "AETHER_STORE", "AETHER_DYNAMODB_LOG_TABLE", "AETHER_DYNAMODB_SNAPSHOT_TABLE",
    "AETHER_DYNAMODB_LEASE_TABLE", "AETHER_DYNAMODB_MEMBERSHIP_TABLE", "AETHER_AUTH_MODE",
    "AETHER_JWT_ISSUER", "AETHER_JWT_AUDIENCE", "AETHER_CLIENT_ID_SECRET_FILE", "AETHER_LEASE_TTL",
    "AETHER_DRAIN_TIMEOUT", "AETHER_NODE_ID", "AETHER_ADVERTISE_RPC_URL", "AETHER_ZONE",
}
JWT_KEY_SOURCES = ("AETHER_JWT_HS256_SECRET_FILE", "AETHER_JWT_PUBLIC_KEY_FILE", "AETHER_JWT_JWKS_URL")

DURATION = re.compile(r"^(\d+)(ms|s|m)$")
# Memory in Mi/Gi only, whole numbers: Devtron and Helm values like "1.5G" or "512M" are decimal
# units (or fractional) and have caused silent mis-sizing (design §6.5).
MEMORY = re.compile(r"^[1-9][0-9]*(Mi|Gi)$")
CPU = re.compile(r"^([1-9][0-9]*m|[1-9][0-9]*)$")
GOMEMLIMIT = re.compile(r"^([1-9][0-9]*)(MiB|GiB)$")


def seconds(value: str) -> float:
    m = DURATION.match(value)
    if not m:
        raise ValueError(value)
    n, unit = int(m.group(1)), m.group(2)
    return {"ms": n / 1000, "s": n, "m": n * 60}[unit]


def mebibytes(value: str) -> int:
    m = re.match(r"^([0-9]+)(Mi|Gi|MiB|GiB)$", value)
    if not m:
        raise ValueError(value)
    return int(m.group(1)) * (1024 if m.group(2).startswith("G") else 1)


class Checker:
    def __init__(self, overlay: str, docs: list[dict]):
        self.overlay = overlay
        self.docs = [d for d in docs if d]
        self.errors: list[str] = []

    def fail(self, rule: str, msg: str) -> None:
        self.errors.append(f"[{self.overlay}] {rule}: {msg}")

    def kind(self, kind: str) -> list[dict]:
        return [d for d in self.docs if d.get("kind") == kind]

    def one(self, kind: str, name: str | None = None) -> dict | None:
        found = [d for d in self.kind(kind) if name is None or d["metadata"]["name"] == name]
        return found[0] if len(found) == 1 else None

    # --- the checks -------------------------------------------------------------------------

    def run(self) -> list[str]:
        dep = self.one("Deployment", APP)
        if dep is None:
            self.fail("deployment", f"exactly one Deployment {APP} expected")
            return self.errors
        pod = dep["spec"]["template"]["spec"]
        containers = pod.get("containers", [])
        if len(containers) != 1:
            self.fail("deployment", "exactly one container expected (no sidecars)")
            return self.errors
        c = containers[0]
        config = self.config(c)
        self.check_selector(dep)
        self.check_replicas(dep)
        self.check_scheduling(pod)
        self.check_lifecycle(dep, pod, c, config)
        self.check_resources(c)
        self.check_env(c, config)
        self.check_security(pod, c)
        self.check_wiring(pod, c, config)
        self.check_disruption(dep)
        self.check_services()
        self.check_network()
        if self.overlay == "prod":
            self.check_prod_edge()
        return self.errors

    def config(self, c: dict) -> dict[str, str]:
        """Effective env: the generated ConfigMap(s) referenced by envFrom, then explicit env."""
        env: dict[str, str] = {}
        cms = {d["metadata"]["name"]: d.get("data", {}) for d in self.kind("ConfigMap")}
        for src in c.get("envFrom", []):
            ref = src.get("configMapRef", {}).get("name")
            if ref is None:
                self.fail("env", f"envFrom must be configMapRef only, got {src}")
                continue
            if ref not in cms:
                self.fail("env", f"envFrom references a missing ConfigMap {ref}")
                continue
            env.update(cms[ref])
        for e in c.get("env", []):
            env[e["name"]] = e.get("value", "<valueFrom>") if "valueFrom" not in e else "<valueFrom>"
        return env

    def check_selector(self, dep: dict) -> None:
        sel = dep["spec"]["selector"].get("matchLabels", {})
        if sel != SELECTOR:
            self.fail("selector", f"Deployment selector must be exactly {SELECTOR}, got {sel}")
        labels = dep["spec"]["template"]["metadata"].get("labels", {})
        if any(labels.get(k) != v for k, v in SELECTOR.items()):
            self.fail("selector", "pod template labels must carry the selector")

    def check_replicas(self, dep: dict) -> None:
        hpas = self.kind("HorizontalPodAutoscaler")
        replicas = dep["spec"].get("replicas")
        if self.overlay == "prod":
            # The HPA owns the count; a fixed spec.replicas would reset it on every apply.
            if replicas is not None:
                self.fail("replicas", "prod must not set spec.replicas (the HPA owns it)")
            if len(hpas) != 1:
                self.fail("hpa", "prod needs exactly one HPA")
                return
            spec = hpas[0]["spec"]
            ref = spec.get("scaleTargetRef", {})
            if ref.get("kind") != "Deployment" or ref.get("name") != APP:
                self.fail("hpa", f"HPA must target Deployment {APP}")
            lo, hi = spec.get("minReplicas", 1), spec["maxReplicas"]
            # 3 AZs, N-1 headroom; a multiple of 3 keeps AZs even for the cross-zone-off NLB.
            if lo < 3 or lo % 3:
                self.fail("hpa", f"minReplicas must be >= 3 and a multiple of 3 (one+ per AZ), got {lo}")
            if hi < lo:
                self.fail("hpa", f"maxReplicas {hi} < minReplicas {lo}")
            down = spec.get("behavior", {}).get("scaleDown", {})
            pols = down.get("policies", [])
            if down.get("stabilizationWindowSeconds", 300) < 300 or not pols or any(
                p.get("type") != "Pods" or p.get("value", 0) > 1 for p in pols
            ):
                self.fail("hpa", "scale-down must remove at most 1 pod per period after >= 300 s (each removal re-homes rooms)")
        else:
            if hpas:
                self.fail("hpa", f"{self.overlay} must not have an HPA")
            if replicas is None or replicas < 3:
                self.fail("replicas", f"at least 3 replicas (one per AZ), got {replicas}")
        strat = dep["spec"].get("strategy", {})
        ru = strat.get("rollingUpdate", {})
        if strat.get("type") != "RollingUpdate" or str(ru.get("maxUnavailable")) != "0" or str(ru.get("maxSurge")) != "1":
            self.fail("rollout", "RollingUpdate with maxSurge 1, maxUnavailable 0 (one re-home at a time, no capacity gap)")
        if dep["spec"].get("minReadySeconds", 0) < 10:
            self.fail("rollout", "minReadySeconds >= 10 so re-homed rooms settle between steps")

    def check_scheduling(self, pod: dict) -> None:
        spreads = pod.get("topologySpreadConstraints", [])
        zone = [s for s in spreads if s.get("topologyKey") == "topology.kubernetes.io/zone"]
        if len(zone) != 1:
            self.fail("az-spread", "exactly one zone topologySpreadConstraint")
        else:
            z = zone[0]
            if z.get("whenUnsatisfiable") != "DoNotSchedule":
                self.fail("az-spread", "zone spread must be DoNotSchedule (a hard rule)")
            if z.get("maxSkew") != 1:
                self.fail("az-spread", "zone spread maxSkew must be 1")
            if z.get("minDomains", 0) < 3:
                self.fail("az-spread", "zone spread minDomains must be >= 3 (3 AZs)")
            if z.get("labelSelector", {}).get("matchLabels") != SELECTOR:
                self.fail("az-spread", "zone spread must select the aether-node pods")
        anti = pod.get("affinity", {}).get("podAntiAffinity", {})
        terms = anti.get("preferredDuringSchedulingIgnoredDuringExecution", []) + [
            {"podAffinityTerm": t} for t in anti.get("requiredDuringSchedulingIgnoredDuringExecution", [])
        ]
        if not any(t["podAffinityTerm"].get("topologyKey") == "kubernetes.io/hostname"
                   and t["podAffinityTerm"].get("labelSelector", {}).get("matchLabels") == SELECTOR for t in terms):
            self.fail("anti-affinity", "pod anti-affinity on kubernetes.io/hostname for the aether-node pods")
        # No Spot for owners (cost model §4 #11): every node selector term must exclude it.
        node_terms = (pod.get("affinity", {}).get("nodeAffinity", {})
                      .get("requiredDuringSchedulingIgnoredDuringExecution", {}).get("nodeSelectorTerms", []))
        if not node_terms:
            self.fail("no-spot", "required nodeAffinity excluding Spot is missing")
        for t in node_terms:
            exprs = {(e["key"], e["operator"], tuple(e.get("values", []))) for e in t.get("matchExpressions", [])}
            if ("karpenter.sh/capacity-type", "NotIn", ("spot",)) not in exprs or (
                "eks.amazonaws.com/capacityType", "NotIn", ("SPOT",)) not in exprs:
                self.fail("no-spot", "each nodeSelectorTerm must exclude karpenter spot and EKS SPOT capacity")
            if self.overlay == "prod" and ("kubernetes.io/arch", "In", ("arm64",)) not in exprs:
                self.fail("graviton", "prod pods must require kubernetes.io/arch=arm64 (Graviton)")

    def check_lifecycle(self, dep: dict, pod: dict, c: dict, config: dict) -> None:
        try:
            drain = seconds(config.get("AETHER_DRAIN_TIMEOUT", ""))
        except ValueError:
            self.fail("drain", f"AETHER_DRAIN_TIMEOUT must be a duration, got {config.get('AETHER_DRAIN_TIMEOUT')!r}")
            return
        grace = pod.get("terminationGracePeriodSeconds", 30)
        pre = c.get("lifecycle", {}).get("preStop")
        pre_s = pre.get("sleep", {}).get("seconds", 0) if pre else 0
        if pre and "sleep" not in pre:
            self.fail("drain", "preStop must be absent (the binary drains itself) or a native sleep")
        # NODE-CONTRACT: grace >= AETHER_DRAIN_TIMEOUT + 5 s, and a preStop eats into the grace.
        if grace < pre_s + drain + 5:
            self.fail("drain", f"terminationGracePeriodSeconds {grace} < preStop {pre_s} + AETHER_DRAIN_TIMEOUT {drain:g} + 5")
        rp = c.get("readinessProbe", {}).get("httpGet", {})
        lp = c.get("livenessProbe", {}).get("httpGet", {})
        if rp.get("path") != "/readyz" or rp.get("port") not in ("http", 8080):
            self.fail("probes", "readinessProbe must be GET /readyz on the http port (false from drain start)")
        if lp.get("path") != "/healthz" or lp.get("port") not in ("http", 8080):
            self.fail("probes", "livenessProbe must be GET /healthz on the http port")
        lv = c.get("livenessProbe", {})
        if lv.get("periodSeconds", 10) * lv.get("failureThreshold", 3) < 20:
            self.fail("probes", "liveness must tolerate >= 20 s (a GC pause must not become a restart = a re-home)")

    def check_resources(self, c: dict) -> None:
        res = c.get("resources", {})
        req, lim = res.get("requests", {}), res.get("limits", {})
        for where, d in (("requests", req), ("limits", lim)):
            if "memory" in d and not MEMORY.match(str(d["memory"])):
                self.fail("units", f"{where}.memory must be whole Mi or Gi, got {d['memory']!r}")
            if "cpu" in d and not CPU.match(str(d["cpu"])):
                self.fail("units", f"{where}.cpu must be whole millicores or cores, got {d['cpu']!r}")
        if "cpu" not in req or "memory" not in req or "memory" not in lim:
            self.fail("resources", "cpu + memory requests and a memory limit are required")
            return
        if "cpu" in lim:
            self.fail("resources", "no CPU limit (CFS throttling stalls the drain and heartbeats)")
        if req["memory"] != lim["memory"]:
            self.fail("resources", "memory request must equal the limit (no overcommit OOM kills)")
        gml = {e["name"]: e.get("value") for e in c.get("env", [])}.get("GOMEMLIMIT")
        if gml is None or not GOMEMLIMIT.match(gml):
            self.fail("resources", f"GOMEMLIMIT must be set in MiB/GiB, got {gml!r}")
        elif MEMORY.match(str(lim["memory"])):
            ratio = mebibytes(gml) / mebibytes(lim["memory"])
            if not 0.8 <= ratio < 1:
                self.fail("resources", f"GOMEMLIMIT must be 80-99% of the memory limit, got {ratio:.0%}")

    def check_env(self, c: dict, config: dict) -> None:
        for name in config:
            if name in FORBIDDEN_ENV:
                self.fail("env", f"{name} must never be set in a deployed config")
            elif name not in KNOWN_ENV:
                self.fail("env", f"unknown env {name} (not in NODE-CONTRACT; a typo is silently ignored)")
        for name in sorted(REQUIRED_ENV - config.keys()):
            self.fail("env", f"required env {name} is missing")
        if config.get("AETHER_AUTH_MODE") != "jwt":
            self.fail("auth", f"AETHER_AUTH_MODE must be jwt, got {config.get('AETHER_AUTH_MODE')!r}")
        keys = [k for k in JWT_KEY_SOURCES if config.get(k)]
        if len(keys) != 1:
            self.fail("auth", f"exactly one JWT key source must be set, got {keys}")
        if config.get("AETHER_STORE") != "dynamodb":
            self.fail("store", "AETHER_STORE must be dynamodb (memory is single-node, no durability)")
        if config.get("AETHER_DYNAMODB_ENDPOINT"):
            self.fail("store", "AETHER_DYNAMODB_ENDPOINT is for DynamoDB Local only")
        for k in ("AETHER_LEASE_TTL", "AETHER_DRAIN_TIMEOUT"):
            try:
                seconds(config.get(k, ""))
            except ValueError:
                self.fail("env", f"{k} must be a duration like 6s, got {config.get(k)!r}")
        if self.overlay == "prod" and config.get("AETHER_LOG_LEVEL", "info") == "debug":
            self.fail("cost", "debug logging in prod (≥ $560/mo of CloudWatch at 1,000 classes)")

    def check_security(self, pod: dict, c: dict) -> None:
        psc, csc = pod.get("securityContext", {}), c.get("securityContext", {})
        if not psc.get("runAsNonRoot"):
            self.fail("security", "runAsNonRoot")
        if psc.get("seccompProfile", {}).get("type") != "RuntimeDefault":
            self.fail("security", "seccompProfile RuntimeDefault")
        if csc.get("allowPrivilegeEscalation") is not False or not csc.get("readOnlyRootFilesystem"):
            self.fail("security", "no privilege escalation, read-only root filesystem")
        if csc.get("capabilities", {}).get("drop") != ["ALL"]:
            self.fail("security", "drop ALL capabilities")
        if pod.get("automountServiceAccountToken") is not False:
            self.fail("security", "automountServiceAccountToken: false (the node never calls the API server)")
        image = c.get("image", "")
        if ":" not in image.rsplit("/", 1)[-1] or image.endswith(":latest"):
            self.fail("image", f"image must carry an explicit tag, not latest: {image!r}")
        ns = self.one("Namespace")
        if ns is None or ns["metadata"].get("labels", {}).get("pod-security.kubernetes.io/enforce") != "restricted":
            self.fail("security", "namespace must enforce Pod Security restricted")

    def check_wiring(self, pod: dict, c: dict, config: dict) -> None:
        ports = {p["name"]: p["containerPort"] for p in c.get("ports", [])}
        if ports.get("http") != 8080 or ports.get("rpc") != 9090:
            self.fail("ports", f"ports http=8080 and rpc=9090 (NODE-CONTRACT), got {ports}")
        env = {e["name"]: e for e in c.get("env", [])}
        adv = env.get("AETHER_ADVERTISE_RPC_URL", {}).get("value", "")
        if adv not in ("http://$(POD_IP):9090", "$(POD_IP):9090"):
            self.fail("wiring", f"AETHER_ADVERTISE_RPC_URL must be the pod IP and the RPC port, got {adv!r}")
        if env.get("POD_IP", {}).get("valueFrom", {}).get("fieldRef", {}).get("fieldPath") != "status.podIP":
            self.fail("wiring", "POD_IP must come from status.podIP")
        if env.get("AETHER_NODE_ID", {}).get("value") != "$(POD_NAME)":
            self.fail("wiring", "AETHER_NODE_ID must be $(POD_NAME) (unique, stable for the pod's life)")
        names = list(env)
        for dep, user in (("POD_IP", "AETHER_ADVERTISE_RPC_URL"), ("POD_NAME", "AETHER_NODE_ID")):
            if dep in names and user in names and names.index(dep) > names.index(user):
                self.fail("wiring", f"{dep} must be defined before {user} for $({dep}) to expand")
        mounts = {m["mountPath"]: m for m in c.get("volumeMounts", [])}
        vols = {v["name"]: v for v in pod.get("volumes", [])}
        for k, v in config.items():
            if k.endswith("_FILE") and v:
                mount = next((m for p, m in mounts.items() if v.startswith(p.rstrip("/") + "/")), None)
                if mount is None or "secret" not in vols.get(mount["name"], {}):
                    self.fail("secrets", f"{k}={v} must live on a mounted Secret volume")
        sa_name = pod.get("serviceAccountName")
        sa = self.one("ServiceAccount", sa_name)
        if sa is None:
            self.fail("iam", f"ServiceAccount {sa_name!r} missing")
        elif not re.match(r"^arn:aws:iam::[0-9]{12}:role/.+$",
                          sa["metadata"].get("annotations", {}).get("eks.amazonaws.com/role-arn", "")):
            self.fail("iam", "ServiceAccount needs the IRSA eks.amazonaws.com/role-arn annotation")

    def check_disruption(self, dep: dict) -> None:
        pdbs = self.kind("PodDisruptionBudget")
        if len(pdbs) != 1:
            self.fail("pdb", "exactly one PodDisruptionBudget")
            return
        spec = pdbs[0]["spec"]
        if spec.get("selector", {}).get("matchLabels") != SELECTOR:
            self.fail("pdb", "PDB must select the aether-node pods")
        # The Devtron trap: minAvailable "" (or any non-integer) silently disables the budget.
        mu, ma = spec.get("maxUnavailable"), spec.get("minAvailable")
        if (mu is None) == (ma is None):
            self.fail("pdb", "set exactly one of maxUnavailable / minAvailable")
        elif mu is not None and (not isinstance(mu, int) or mu != 1):
            self.fail("pdb", f"maxUnavailable must be the integer 1 (one re-home at a time), got {mu!r}")
        elif ma is not None and (not isinstance(ma, int) or ma < 1):
            self.fail("pdb", f"minAvailable must be a positive integer, got {ma!r}")

    def check_services(self) -> None:
        svcs = {s["metadata"]["name"]: s for s in self.kind("Service")}
        client, rpc = svcs.get(APP), svcs.get(f"{APP}-rpc")
        for s in svcs.values():
            if s["spec"].get("selector") != SELECTOR:
                self.fail("services", f"Service {s['metadata']['name']} must select exactly the aether-node pods")
        if client is None or [p.get("targetPort") for p in client["spec"]["ports"]] != ["http"]:
            self.fail("services", f"Service {APP} must target the http port only")
        if rpc is None:
            self.fail("services", f"headless Service {APP}-rpc missing")
            return
        if rpc["spec"].get("clusterIP") != "None" or not rpc["spec"].get("publishNotReadyAddresses"):
            # A draining owner still serves RPC for its rooms until it releases their leases.
            self.fail("services", "RPC Service must be headless and publish not-ready addresses")
        if [(p.get("port"), p.get("targetPort")) for p in rpc["spec"]["ports"]] != [(9090, "rpc")]:
            self.fail("services", "RPC Service must expose 9090 -> rpc only")
        lbs = [s for s in svcs.values() if s["spec"].get("type") == "LoadBalancer"]
        if self.overlay != "prod" and lbs:
            self.fail("services", f"{self.overlay} must not create a load balancer")
        if any(p.get("targetPort") == "rpc" or p.get("port") == 9090 for s in lbs for p in s["spec"]["ports"]):
            self.fail("services", "the owner RPC must never be exposed through a load balancer")

    def check_network(self) -> None:
        nps = self.kind("NetworkPolicy")
        if len(nps) != 1:
            self.fail("netpol", "exactly one NetworkPolicy")
            return
        spec = nps[0]["spec"]
        if spec.get("podSelector", {}).get("matchLabels") != SELECTOR or "Ingress" not in spec.get("policyTypes", []):
            self.fail("netpol", "NetworkPolicy must govern ingress to the aether-node pods")
        for rule in spec.get("ingress", []):
            ports = {p.get("port") for p in rule.get("ports", [])}
            if not ports:
                self.fail("netpol", "every ingress rule must name its ports")
            if ports & {"rpc", 9090}:
                peers = rule.get("from", [])
                if not peers or any(p.get("podSelector", {}).get("matchLabels") != SELECTOR or len(p) != 1 for p in peers):
                    self.fail("netpol", "the RPC port may be reached only from aether-node pods")

    def check_prod_edge(self) -> None:
        if self.kind("Ingress"):
            self.fail("edge", "prod uses an NLB Service, not an (ALB) Ingress (cost model §4 #9)")
        lbs = [s for s in self.kind("Service") if s["spec"].get("type") == "LoadBalancer"]
        if len(lbs) != 1:
            self.fail("edge", "prod needs exactly one LoadBalancer Service")
            return
        s = lbs[0]
        a = s["metadata"].get("annotations", {})
        p = "service.beta.kubernetes.io/aws-load-balancer-"
        if s["spec"].get("loadBalancerClass") != "service.k8s.aws/nlb" or a.get(p + "nlb-target-type") != "ip":
            self.fail("edge", "NLB via the AWS Load Balancer Controller with ip targets")
        if a.get(p + "scheme") != "internet-facing":
            self.fail("edge", "the client NLB must be internet-facing")
        if not re.match(r"^arn:aws:acm:", a.get(p + "ssl-cert", "")) or a.get(p + "ssl-ports") != "443":
            self.fail("edge", "TLS listener on 443 with an ACM certificate")
        if not a.get(p + "ssl-negotiation-policy", "").startswith("ELBSecurityPolicy-TLS13"):
            self.fail("edge", "TLS 1.3 negotiation policy")
        if [(q.get("port"), q.get("targetPort")) for q in s["spec"]["ports"]] != [(443, "http")]:
            self.fail("edge", "only 443 -> http may be exposed")
        attrs = dict(kv.split("=", 1) for kv in a.get(p + "attributes", "").split(",") if "=" in kv)
        if attrs.get("load_balancing.cross_zone.enabled") != "false":
            self.fail("edge", "cross-zone load balancing must be off (no cross-AZ LB charges)")
        if a.get(p + "healthcheck-protocol") != "http" or a.get(p + "healthcheck-path") != "/readyz":
            self.fail("edge", "NLB health check must be HTTP /readyz (a draining pod leaves at once)")
        tg = dict(kv.split("=", 1) for kv in a.get(p + "target-group-attributes", "").split(",") if "=" in kv)
        cms = [d.get("data", {}) for d in self.kind("ConfigMap")]
        drain = max((seconds(d["AETHER_DRAIN_TIMEOUT"]) for d in cms if "AETHER_DRAIN_TIMEOUT" in d), default=0)
        delay = tg.get("deregistration_delay.timeout_seconds")
        if delay is None or not delay.isdigit() or int(delay) < drain:
            self.fail("edge", f"deregistration delay {delay!r} must be >= AETHER_DRAIN_TIMEOUT ({drain:g} s)")
        ns = self.one("Namespace")
        if ns is None or ns["metadata"].get("labels", {}).get("elbv2.k8s.aws/pod-readiness-gate-inject") != "enabled":
            self.fail("edge", "namespace must enable load-balancer pod readiness gates")


def main(argv: list[str]) -> int:
    if len(argv) < 3 or argv[1] not in ("base", "dev", "prod"):
        print(__doc__.strip().splitlines()[2], file=sys.stderr)
        return 2
    docs: list[dict] = []
    for path in argv[2:]:
        with open(path, encoding="utf-8") as f:
            docs.extend(yaml.safe_load_all(f))
    errors = Checker(argv[1], docs).run()
    for e in errors:
        print(e)
    if not errors:
        print(f"[{argv[1]}] policy: all checks passed ({len([d for d in docs if d])} resources)")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
