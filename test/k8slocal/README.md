# test/k8slocal: a rolling update on a real control plane, without containers

The question this answers: **does a `kubectl rollout restart` (or an image change) of the repo's own
Deployment lose, duplicate or reorder anything for classes that are running?** It runs the real
Kubernetes control plane, applies `infra/k8s` through a small local overlay, runs every pod as
a local `aether-node` process, and drives live classes through a load balancer during the rollout.
The chaos checker (test/chaos/check) then judges I1–I5 against the DynamoDB log.

It needs no root, no containers and no network namespaces. It goes to the network the first time only:
for the pinned release binaries (into `~/sdk/k8s/bin`, outside the repo) and the Go modules.

What has to be there: Linux on amd64, Go, `buf`, `kubectl` (or `~/sdk/bin/kubectl`), `java` with DynamoDB
Local in `~/sdk/dynamodb-local` (or `DDB_LOCAL_DIR`), `python3`, `openssl`, `curl`, `bc`, `flock`. Everything
listens on 127.0.0.1 but DynamoDB Local, which takes every interface and cannot be told otherwise.

```bash
# once: generate code, so the node and the class driver build
buf generate

# everything: control plane, DynamoDB Local, proclet (3 nodes, zones a/b/c), LB, manifests, 3 Ready pods
K8SLOCAL_STATE=/tmp/k8slocal test/k8slocal/run.sh up

# 3 runs: 20 rooms x 5 clients commit every 1 s through the LB while the Deployment does
# `rollout restart`, then an image change (local-a <-> local-b); then the checker. Heavy.
K8SLOCAL_STATE=/tmp/k8slocal nice -n 10 test/k8slocal/run.sh rollout 3

K8SLOCAL_STATE=/tmp/k8slocal test/k8slocal/run.sh status        # pids, ports
K8SLOCAL_STATE=/tmp/k8slocal test/k8slocal/run.sh kubectl -n aether get pods -o wide
K8SLOCAL_STATE=/tmp/k8slocal test/k8slocal/run.sh down          # stops what it started; the next up is a new cluster
```

Each rollout run writes `$STATE/runs/<time>-<n>/`: `report.json` (the checker's verdict and stats,
latency, reconnects, Nacks), `latency.tsv` (worst commit latency per second), `histories.json`,
`classes.log`, `lb-stats.json` (each endpoint change with its time), `events.txt`, and
`metrics/<pod>/<unix>.prom` (each pod's `aether_*` series every `METRICS_EVERY` s, default 5) with
`metrics-summary.json` (each counter's increase over the run, summed over pods: lease claims won and
lost, append conflicts and errors, drain closes). Each run is
also one row of `$STATE/results.tsv`, with the number of pods whose drain ended with an error. Pod logs are
in `$STATE/pods/<ns>_<pod>_<uid>/<container>.log`.

A run passes only if the checker finds nothing, every commit was confirmed, and both changes replaced every
pod. One violation may be false in a long run: an owner shortens the log of a room with more than some 300
events, and a client that is away while 200 go by is then rightly sent to a snapshot, which the checker calls a
`reload`.

Knobs: `NODE_SRC` (checkout to build the node from), `IMAGES_DIR` (prebuilt `aether-node-a`/`-b`),
`NODE_STORE` (`dynamodb`, or `memory` with `REPLICAS=1` for a bring-up only: state dies with
each pod), `REPLICAS`, `REDIS=1` (local redis-server, `AETHER_REDIS_ADDR`), `ROOMS`, `CLIENTS`,
`INTERVAL`, `MAX_OUTSTANDING` (a client skips its tick while this many of its commits are
unconfirmed, default 3; 0 = no cap), `SETTLE` (how long the driver waits for the last
confirmations), `WARMUP`, `COOLDOWN`, `DEADLINE`/`RUN_BUDGET` (start no run that would end after
the unix time `DEADLINE`), `CLASSES_BIN`, `TOOLS_DIR` (prebuilt `proclet`/`k8slb`).

## Pieces

| piece | what it is |
|---|---|
| control plane | etcd v3.7.5, kube-apiserver / kube-controller-manager (`--controllers=*`) / kube-scheduler v1.38.0, release binaries with checked sha256, on 127.0.0.1, random ports. A throwaway openssl CA; one admin client cert (`system:masters`) is used by every component (no Node authorizer). |
| [`proclet/`](proclet) | a process kubelet. It registers the Nodes (zone labels, capacity, Ready, Lease heartbeat) and runs every container of the pods bound to them as a local process (image → binary map). It resolves env (`value` with `$(VAR)`, `configMapKeyRef`, `secretKeyRef`, `fieldRef`, `resourceFieldRef`, `envFrom`), materializes secret/configMap/emptyDir volumes, and runs the startup/readiness/liveness probes (`httpGet`, `tcpSocket`). It restarts per `restartPolicy` with the kubelet's back-off and writes pod status (phase, conditions, `podIP`, `containerStatuses`). Graceful deletion is preStop, then SIGTERM to the process group, the grace period, SIGKILL, and a delete with grace 0. |
| [`cmd/k8slb`](cmd/k8slb) | a userspace TCP load balancer, the stand-in for kube-proxy / the NLB. It watches the Service's EndpointSlices and sends each new connection to a **ready** endpoint, round robin. It never cuts an established connection; the node's own drain closes those, as in production. |
| [`overlay/`](overlay) | the local kustomize overlay over `infra/k8s/base`, which it does not change. |
| [`classes/`](classes) | the class driver: the Go chaos clients and the checker of `test/chaos` (its own module). |

### Choices forced by the machine

- **Pod network.** Every pod needs its own IP, because all pods use the same container ports. All of
  127/8 is local on Linux, so a pod binds `127.244.<node>.<n>` with no root. But the API server
  refuses loopback addresses in EndpointSlices ("may not be in the loopback range"), so pod status
  carries the twin `10.244.<node>.<n>`. Consumers that dial an endpoint (the LB, the probes) map it
  back. Inside the pod, `status.podIP` resolves to the 127.244 side, so the node binds and
  advertises an address its peers can dial. That is what a pod IP is in a real cluster, seen from
  inside the pod network. (A network namespace would avoid the map, but unprivileged user
  namespaces are blocked here by `kernel.apparmor_restrict_unprivileged_userns=1`.)
- **Volumes.** There is no mount namespace, so volumes live in the pod's directory. An env value
  that names a path under a `mountPath` (e.g. `AETHER_CLIENT_ID_SECRET_FILE=/etc/aether/secrets/…`)
  is rewritten to that directory. A `/tmp` mount becomes `TMPDIR`.
- **Listeners.** Pods share one host's ports, so the overlay binds every listener to `$(POD_IP)`
  instead of `:8080`. It appends these with JSON-patch `add …/env/-`: a strategic merge put them
  before `POD_IP`, and the kubelet only expands variables defined earlier in the list.
- **client-go v0.37.4**, not v0.38: v0.38 needs Go 1.27, and the repo pins 1.26. It is a supported
  skew against a 1.38 API server.
- **DynamoDB Local** runs with `-sharedDb` (any signer sees the same tables), `-disableTelemetry`,
  `DDB_LOCAL_TELEMETRY=0` and a scratch working directory.

## Which manifest features are effective here

| feature (of `infra/k8s/base`) | locally | why |
|---|---|---|
| RollingUpdate maxSurge 1 / maxUnavailable 0, minReadySeconds 20, progressDeadlineSeconds | **yes** | the real Deployment controller. minReadySeconds counts from the Ready condition's lastTransitionTime that the proclet writes. |
| terminationGracePeriodSeconds 40 | **yes** | the proclet sends SIGTERM, then SIGKILL at the deadline |
| readiness `/readyz` 2 s × 2 (timeout 1 s), liveness `/healthz` 10 s × 3, startup `/healthz` 1 s × 30 | **yes** | the proclet's prober, with the same thresholds |
| topology spread on zone, DoNotSchedule, `nodeTaintsPolicy: Honor`, `matchLabelKeys: pod-template-hash` | **yes** | the real scheduler; nodes `k8slocal-a/b/c` carry `topology.kubernetes.io/zone` a/b/c. Checked: a cordoned node drops out of the spread (Honor), so drained pods land in the remaining zones; with two nodes cordoned all 3 pods sit in zone c, and nothing moves them back after uncordon (the descheduler addon would). |
| hostname spread (ScheduleAnyway), preferred podAntiAffinity, nodeAffinity NotIn spot | **yes** | the scheduler; the nodes have no capacity-type label, so NotIn matches |
| tolerations not-ready / unreachable 30 s | **yes, not exercised** | the node lifecycle controller would taint a proclet node that stops its Lease and evict after 30 s |
| `AETHER_ZONE` from `metadata.labels['topology.kubernetes.io/zone']` | **yes** | 1.38's PodTopologyLabelsAdmission copies the node's zone label onto the pod at binding (observed: `zone: a`) |
| Pod Security `restricted` namespace label | **yes, at admission** | the API server checks the pod spec; nothing enforces it at run time (next row) |
| securityContext (runAsNonRoot/65532, readOnlyRootFilesystem, drop ALL, seccomp) | **no** (admission only) | processes run as the invoking user with a writable filesystem and no seccomp |
| resources: requests | **yes** | the scheduler's fit (nodes report 8 CPU / 16 GiB) |
| resources: memory limit 512Mi, emptyDir sizeLimit | **no** | no cgroups. `GOMEMLIMIT=460MiB` still applies inside Go. |
| configMapGenerator hash (a config change rolls the pods) | **yes** | |
| Secret volume `defaultMode: 0440` | partly | files are written with the owner read bit forced on (the process is the owner, not fsGroup) |
| PodDisruptionBudget maxUnavailable 1, unhealthyPodEvictionPolicy | **yes, under `kubectl drain`** (checked) | a drain of a node holding 2 of the 3 pods evicted one, was refused the second ("Cannot evict pod as it would violate the pod's disruption budget") until the replacement was Ready, then finished (12.4 s). A rolling update is not an eviction: the Deployment's maxUnavailable 0 governs it. |
| Service (ClusterIP) | via k8slb | there is no kube-proxy. k8slb proxies the `http` port's ready endpoints from a fixed local port. |
| headless `aether-node-rpc`, publishNotReadyAddresses | published, unused | peers dial the lease's address, not the Service |
| NetworkPolicy | **no** | accepted by the API server, but no CNI enforces it |
| HPA (prod overlay), NLB Service (prod), descheduler addon | not applied | the overlay builds on base. An HPA would do nothing without metrics-server. |
| ServiceAccount, IRSA annotation | SA yes, IRSA removed | nothing here talks to AWS |
