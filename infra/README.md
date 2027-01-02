# infra — deployment files for aether-node

> **Never applied.** Everything under `infra/` is written and validated offline only. No `plan` has
> been run against real credentials, no `apply` has been run, and no AWS resource exists because of
> it. Every account id, ARN, VPC, subnet and hostname here is a placeholder (`123456789012`,
> `vpc-0123…`, `example.com`).
> Standing any of it up needs the owner's AWS access and the steps in
> [Before the first apply](#before-the-first-apply-owner-only).

```
infra/
├── validate.sh                  # offline checks — what CI's `infra` job runs
├── terraform/                   # root module (one per environment, via tfvars)
│   ├── main.tf                  #   wires the modules
│   ├── variables.tf outputs.tf  #   inputs (existing VPC/EKS) · outputs incl. node_config
│   ├── providers.tf versions.tf #   aws ~> 6.75, random ~> 3.7, terraform >= 1.11; lock file pinned
│   ├── backend.tf               #   S3 backend — commented-out example only
│   ├── terraform.tfvars.example #   placeholder inputs
│   ├── modules/
│   │   ├── dynamodb/            #   aether-log, -snapshots, -leases, -members
│   │   ├── dynamodb-endpoint/   #   the mandatory DynamoDB gateway VPC endpoint
│   │   ├── redis/               #   optional Valkey fan-out cache + its security group + AUTH secret
│   │   └── node-iam/            #   pod role (IRSA or Pod Identity), least privilege
│   └── tests/*.tftest.hcl       #   `terraform test` with a mock provider (no AWS)
└── k8s/                         # aether-node manifests (kustomize)
    ├── base/                    #   Deployment, Services, PDB, NetworkPolicy, SA, Namespace, ConfigMap
    ├── overlays/dev/            #   3 pods, debug logs, dev issuer, no load balancer
    ├── overlays/prod/           #   HPA 6-24, 1 vCPU / 2Gi on Graviton, TLS NLB, readiness gates
    ├── examples/                #   Secret example (placeholders; never commit real values)
    ├── policy_check.py          #   design/contract rules on the rendered manifests
    └── policy_check_test.py     #   proves each rule can fail
```

The VPC (subnets, route tables, NAT gateways) and the EKS cluster are **inputs**, never created
here (`vpc_id`, `private_route_table_ids`, `private_subnet_ids`, `node_security_group_ids`,
`eks_oidc_provider_arn` or `eks_cluster_name`).

## What the Terraform builds

### DynamoDB — the truth ([modules/dynamodb](terraform/modules/dynamodb/))

Exactly the four tables of the aether-node runtime contract, all on-demand (`PAY_PER_REQUEST`):

| table            | PK             | SK              | PITR | deletion protection | TTL attr |
| ---------------- | -------------- | --------------- | ---- | ------------------- | -------- |
| aether-log       | `room_id` (S)  | `room_seq` (N)  | on   | on                  | `expires_at` (15 d by default) |
| aether-snapshots | `room_id` (S)  | `snap_seq` (N)  | on   | on                  | `expires_at` (15 d by default) |
| aether-leases    | `room_id` (S)  | —               | off  | on                  | — (never deleted) |
| aether-members   | `node_id` (S)  | —               | off  | off                 | `ttl`    |

- **log + snapshots are the truth** (design D2) — the only rows that cannot be rebuilt. Both get
  PITR (35 days by default) and deletion protection. Snapshots are protected like the log because
  once compaction raises the log floor, the newest snapshot is the only record of the state below it.
- **Log retention: 15 days (D-RET).** TTL is enabled on `expires_at` (epoch seconds) on the log and
  snapshot tables. The logstore adapter stamps every item it writes (each event, the META row, each
  snapshot) with the owner's clock + `AETHER_LOG_RETENTION` (default 360h; 0 writes no expiry and
  keeps everything). META's expiry only moves forward and outlives the room's other items. While a
  class is being written to, its events and newest snapshot are re-stamped, so a room is deleted only
  after the whole retention period without a write (at most 2 days less, the refresh lag). Opening a
  class to look at it does not keep it. An expired room id can be
  reused: it starts a new, empty room. Cost (Mumbai, `docs/09-cost.md` §4 #7): ≈ $6/month of
  storage + PITR at 1,000 classes, against ≈ $19 at 30 days and +$26/month for every month kept
  forever. TTL deletes are free.
- **leases are never deleted, so they have no TTL.** A lease row's `token` is the room's fencing
  epoch on the log and must rise forever. If a TTL reaped the row, the next claim would re-seed the
  token, and safety would then rest on the clock instead of on the stored value. Keeping every row
  costs ~100 B per room ever leased (10M rooms ≈ 1 GB ≈ $0.25/month). Deletion protection, which is
  free, guards the tokens against a mistaken table delete. There is no PITR, because restoring old
  leases would move tokens back. If the coord adapter writes a `ttl` attribute, it has no effect here.
- **members are soft state.** Liveness comes from `expiry_ms`. The DynamoDB TTL on `ttl` only
  garbage-collects rows of long-dead nodes (TTL deletion is lazy, often hours late), so it never
  decides membership.
- Encrypted at rest with the AWS-owned key, or a customer-managed key via `dynamodb_kms_key_arn`.
- `name_prefix` (default `aether`) gives the contract names; `aether-dev` would give `aether-dev-log`…
  for a shared account. The root output `node_config` carries the resulting `AETHER_DYNAMODB_*_TABLE`
  values for the Kubernetes ConfigMap.

### ElastiCache Valkey — fan-out accelerator ([modules/redis](terraform/modules/redis/))

One cache, `aether-fanout`, for the durable wake channel (`aether:{room}:ev`) and the ephemeral
channel (`aether:{room}:eph`). **It is off by default (`redis_enabled = false`).** The cache is only
an accelerator: with `AETHER_REDIS_ADDR` empty the node runs on direct push plus log poll, which is
correct, just slower for a reader on a non-owner node (≤ 3 s instead of sub-second). Today every
Subscribe stream ends at the room's owner, whose in-process bus already wakes it, so the cache buys
nothing until gateway-side subscriptions land (docs/09-cost.md §4 #2). Two shapes
(`redis_deployment`):

- **`node`** (default when on): **Valkey 8, cluster mode off**, a primary + 1 replica
  (`redis_replicas`) of **`cache.m7g.large`**, **Multi-AZ with automatic failover**, on at least 3
  private subnets. One primary endpoint, which is what the redisfanout client (#73/#83) dials: it
  has no cluster-mode slot routing. ≈ $192/mo. `cache.t4g.small` (≈ $48/mo for the pair) is a
  documented choice for dev and staging only: the cache is turned on at the scale where class-hour
  pub/sub load is sustained, which is exactly when T-class CPU credits run out. See [Cost](#cost).
- **`serverless`**: ElastiCache Serverless Valkey 8, with hard caps on data (1 GB) and ECPU/s
  (5,000) so the bill is bounded. ≈ $5 / $9 / $29 a month at 200 / 1,000 / 5,000 classes. **Not
  usable with the current client:** its endpoint is cluster-mode, so the plan refuses it unless
  `redis_serverless_client_verified = true`, to be set only once the client is cluster-aware or
  verified against it. TLS is always on. It has no AUTH token, so the module requires an RBAC
  user group (`redis_serverless_user_group_id`): without one, the security group would be the
  only gate.

For both:

- **`maxmemory-policy noeviction`** (node shape, its own `valkey8` parameter group; design Q10): a
  full instance fails writes loudly — which trips the node's degrade-to-direct-push path — instead
  of silently evicting.
- **TLS required** (`transit_encryption_mode = required`) and at-rest encryption. For the node
  shape, an **AUTH token in Secrets Manager**, **never in plan or state**, with the secret as its
  **only source**. Terraform generates it as an *ephemeral* value (`random_password`, 64
  alphanumerics, nothing to escape in a URL) and writes it write-only to the secret
  `aether-fanout/valkey-auth-token`. The replication group is then given what that secret version
  holds, read back ephemerally, and is re-sent it whenever the secret gets a new version. So the
  pods and the cache cannot end up with different tokens after a partial first apply, a replaced
  replication group or a recreated secret version. Rotate by bumping `redis_auth_token_version`:
  the secret gets a new token and the cache gets the same one in that apply. Because
  `auth_token_update_strategy = ROTATE`, the previous token **stays valid until the next
  rotation**: ElastiCache keeps the two most recent, so pods still on the old value keep working
  while they roll. To retire a leaked token, rotate twice, letting the pods roll in between. Never
  edit the secret by hand: the pods would read a value the cache was never given. **A failed
  rotation**: the AWS provider (SDKv2) saves the new `auth_token_wo_version` to state even when
  the cache update fails, so the next plan shows no change and the cache keeps the old token while
  the secret holds the new one. Pods that read the new value then fail AUTH and run without the
  cache (direct push; no state is lost, only the accelerator). Recover by bumping
  `redis_auth_token_version` again once the cause is fixed: that writes a new secret version, whose
  derived version differs, so the token is re-sent. Do not hand-edit state. The secret has no
  recovery window, so turning the cache off and on again does not hit a reserved name. The node
  role may `GetSecretValue`/`DescribeSecret` on that one secret, for the pod itself or a Secrets
  Store CSI / External Secrets sync acting as the pod; the node then dials
  `rediss://:<token>@<AETHER_REDIS_ADDR>` (`redisfanout.NewURL`).
- **No public access**: VPC-only, a dedicated security group whose only rules admit TCP 6379 from
  `node_security_group_ids` — no CIDR rules, no egress.
- **No backups** (`snapshot_retention_limit = 0`): the cache is an accelerator, never truth (design
  D4). Losing it entirely is the "wipe Redis" chaos case: slower, still correct.

The design splits Redis by role (coord/lease · stream+ephem). Under the runtime contract leases
live in DynamoDB, so only the fan-out role exists; a second role would be a second instance of the
module, keeping blast radii apart. The design's sharded pub/sub across shards (cluster mode) is
not used: the client speaks to one primary. `cache.m7g.large` is the default and `cache.t4g.small`
is for dev and staging only. At about 5,000 classes with gateway-side subscriptions, the limit is
the primary's **network bandwidth, not its CPU**: [docs/09-cost.md](../docs/09-cost.md) works out
≈ 116 MB/s of pushes from one m7g.large primary (≈ 25,833 publishes/s × 19.5 gateways × ≈ 230 B),
close to its ≈ 0.94 Gbps baseline. Check it with the capacity lane's test before relying on one
primary at that scale (its write-up is not on `main` yet).

### DynamoDB gateway VPC endpoint — mandatory ([modules/dynamodb-endpoint](terraform/modules/dynamodb-endpoint/))

Every DynamoDB request from a private subnet otherwise goes out through NAT at $0.056/GB processed:
≈ $42/mo at 1,000 classes with the recommended request path, up to ≈ $1,178/mo with today's code
(docs/09-cost.md §3.4). A gateway endpoint is **free**, and it takes NAT off the DynamoDB data
path. It does not take NAT off the pods' path entirely: the pod role's credentials are refreshed
from STS (IRSA) or the EKS Auth API (Pod Identity) through NAT, so a NAT outage still bites once the
cached credentials expire (≈ 1 h with IRSA). An STS interface endpoint would close that (≈ $24/mo
for 3 AZs at $0.011/AZ-hour, + $0.01/GB; optional, not done). The DynamoDB endpoint is mandatory
(§4 #13): the root creates one on `private_route_table_ids`, or — because a route table takes one
gateway endpoint per service — takes the VPC's existing one as `existing_dynamodb_vpc_endpoint_id`
and checks at plan that it is a DynamoDB **gateway** endpoint in `vpc_id` attached to **every**
private route table (an interface endpoint, an S3 endpoint, another VPC's endpoint, or one that
misses a private route table — whose DynamoDB traffic would go through NAT — is refused).
`private_route_table_ids` is required either way.

The endpoint keeps its default full-access policy on purpose: it serves every workload on those
route tables, and least privilege lives on the pod role. Not done, on purpose: an
`aws:SourceVpce` condition on the pod role. It would turn a routing mistake (a new node group on
a route table without the endpoint) into a write outage instead of a NAT bill.

### IAM — the pod role ([modules/node-iam](terraform/modules/node-iam/))

- `eks_auth_mode = "irsa"` (default): trust is `sts:AssumeRoleWithWebIdentity` from the cluster's
  OIDC provider, pinned to `system:serviceaccount:aether:aether-node` and audience
  `sts.amazonaws.com`. The role ARN goes in the service account's `eks.amazonaws.com/role-arn`.
- `eks_auth_mode = "pod_identity"`: trust is `pods.eks.amazonaws.com`, plus an
  `aws_eks_pod_identity_association` for the same namespace and service account.
- `eks_auth_mode = "pod_identity"` trust is further conditioned on the session tags
  `eks-cluster-name`, `kubernetes-namespace` and `kubernetes-service-account`. Without them, any
  Pod Identity association in the account could assume the role.
- **Least privilege, per table**: one statement per table with exactly the item actions its adapter
  calls, on that table's ARN only:

  | table     | actions | why (adapter call) |
  | --------- | ------- | ------------------ |
  | log       | `GetItem` `PutItem` `Query` `UpdateItem` | `Append` = one `TransactWriteItems` of an Update of the room's META row (`room_seq` 0) + a Put of the event; `Fence` updates META; `Head` gets META; reads are Queries |
  | snapshots | `DeleteItem` `PutItem` `Query` `UpdateItem` | `WriteSnapshot` = `TransactWriteItems` (Update META on the log + Put here); `ReadSnapshot` is a Query; `PruneSnapshots` deletes the older ones; the refresh pass re-stamps the newest |
  | leases    | `GetItem` `UpdateItem` | `Claim`/`Renew`/`Release` are conditional UpdateItems; `Current` is a GetItem. No Put/Delete: the token must never be reset. |
  | members   | `DeleteItem` `GetItem` `PutItem` `Scan` `UpdateItem` | heartbeat, deregister, fleet view |

  There is no `dynamodb:TransactWriteItems` IAM action: a transaction is authorised item by item,
  as the Put, Update, Delete or ConditionCheck it contains. There is no table management, no streams
  and no wildcards; validation only accepts exact table ARNs for the four roles. With a CMK, the role
  can use the key only via `kms:ViaService = dynamodb.<region>.amazonaws.com` from the tables'
  account (`kms:CallerAccount`). Change a list in the same PR that makes an adapter call a new API.

## The Kubernetes manifests (infra/k8s)

One Deployment, because one binary is both gateway and room owner (design 05 §2). Render with
`kubectl kustomize infra/k8s/overlays/<dev|prod>`; nothing here has been applied to a cluster.

- **3 AZs, hard.** A zone `topologySpreadConstraint` with `maxSkew: 1`, `DoNotSchedule`,
  `nodeTaintsPolicy: Honor` and **no** `minDomains`, plus a soft per-node spread and pod
  anti-affinity: a dead AZ takes at most a third of the owners, a dead node one. In an AZ outage
  the dead AZ's nodes go NotReady and carry the not-ready/unreachable `NoSchedule` taints, which
  the pods do not tolerate, so with `Honor` that AZ leaves the spread and replacements and HPA
  scale-up land in the two survivors. With `minDomains: 3`, or the default taint policy, the dead
  AZ counted as an empty domain and held every new pod Pending — the outage would have blocked its
  own recovery. Karpenter balances new nodes over its NodePool's zones without `minDomains`.
  Pods tolerate the `NoExecute` not-ready/unreachable taints for **30 s** instead of the default
  300 s, so a dead AZ's pods are evicted and replaced about 4.5 minutes sooner (rooms re-home on
  lease expiry either way; this is about capacity). Cost: a node unreachable for 30-300 s now
  loses its pod, i.e. one pod start; `policy_check.py` requires 10-60 s.
  *Not tested against a real scheduler here* (no cluster on this machine); `policy_check.py`
  enforces the fields.
- **Clean drain, no preStop.** The binary drains on SIGTERM (deregister → `/readyz` false → wait
  2 × view refresh → close sockets over `AETHER_DRAIN_CLOSE_SPREAD` → release leases).
  `terminationGracePeriodSeconds: 40` ≥ `AETHER_DRAIN_TIMEOUT` (25 s) + 5 s, as NODE-CONTRACT
  asks. Readiness is `/readyz`, liveness `/healthz` with ≥ 20 s of tolerance (a GC pause must not
  turn into a restart, which is a re-home).
- **Rolling deploy mid-class:** `maxSurge: 1`, `maxUnavailable: 0`, `minReadySeconds: 20`: one
  pod's rooms re-home at a time and settle before the next pod drains. In prod, load-balancer pod
  readiness gates (namespace label) make "ready" mean "healthy in the NLB target group".
- **A real PodDisruptionBudget:** `maxUnavailable: 1` (an integer; see the chart trap under "Mapping onto a GitOps CD tool") and
  `unhealthyPodEvictionPolicy: AlwaysAllow`.
- **No Spot for owners** (docs/09-cost.md §4 #11): required node affinity `NotIn` Spot for both
  Karpenter (`karpenter.sh/capacity-type`) and EKS managed node groups
  (`eks.amazonaws.com/capacityType`). NotIn also matches nodes without the label. On-demand costs
  ≈ $42/mo more at 1,000 classes and saves a reclaim-driven owner failover at peak.
- **Graviton in prod** (`kubernetes.io/arch In [arm64]`, §4 #10: c7g is 45% cheaper than c7i).
  The image must be published for `linux/arm64` (see Contract gaps).
- **Sizes in Mi/Gi only**, whole numbers; memory request = limit; no CPU limit (CFS throttling
  would stall the drain and the heartbeats); `GOMEMLIMIT` ≈ 90% of the limit.
- **Env per NODE-CONTRACT** from a generated ConfigMap (`base/node.env`; a change rolls the pods),
  plus `AETHER_NODE_ID=$(POD_NAME)` and `AETHER_ADVERTISE_RPC_URL=http://$(POD_IP):9090` from the
  downward API. Secrets are files on a Secret volume (`/etc/aether/secrets`), never env values;
  see `examples/secret.example.yaml`.
- **`AETHER_ZONE`:** the downward API cannot read node labels. The Deployment reads
  `metadata.labels['topology.kubernetes.io/zone']`, which is the AZ where the cluster copies node
  topology labels onto pods (KEP-4742, `PodTopologyLabelsAdmission`), and `""` elsewhere. NODE-CONTRACT
  allows `""`: the zone is a placement and chaos hint, never a correctness input. The fallback,
  on the follow-ups list below: the downward API value starts working by itself once the
  cluster enables KEP-4742; until then the binary can read the AZ from IMDS
  (`placement/availability-zone`, IMDSv2, hop limit 2 for pods) when `AETHER_ZONE` is empty. An
  init container would need a shell image, so it is not used.
- **Services:** `aether-node` (ClusterIP, port 80 → http) for in-cluster use; `aether-node-rpc`
  (headless, `publishNotReadyAddresses`, 9090) because a draining owner still serves RPC for its
  rooms until it releases their leases. Gateways dial the pod IP from the lease, not the Service.
- **NetworkPolicy:** the WebSocket port from anywhere (the NLB), the RPC port only from aether-node
  pods, the metrics port (9091, `AETHER_METRICS_ADDR`) only from the `monitoring` namespace.
  Egress stays open (DynamoDB, the JWKS endpoint, DNS, peer RPC, the cache). **The cluster must
  enforce NetworkPolicy** — the VPC CNI with `enableNetworkPolicy=true`, or Calico/Cilium. The
  owner RPC on 9090 is unauthenticated h2c, and this policy is its only guard; on a CNI that does
  not enforce it, any pod in the cluster can call `Commit` on any room.
- **ServiceAccount** with the IRSA annotation (placeholder role ARN; use the Terraform output
  `node_role_arn`), `automountServiceAccountToken: false` (the node never calls the API server).
- **Security:** Pod Security `restricted` on the namespace, non-root, read-only root filesystem,
  all capabilities dropped, `RuntimeDefault` seccomp.
- **HPA (prod only):** CPU 60%, min 6, max 24, scale up 100%/min, scale down one pod per 5 minutes
  after 10 quiet minutes (each removal re-homes rooms).
- **Client edge (prod only): an NLB with a TLS listener, cross-zone off** (docs/09-cost.md §4 #9),
  via the AWS Load Balancer Controller: ip targets, ACM certificate on 443 (placeholder ARN), TLS
  1.3 policy, HTTP health check on `/readyz` every 5 s, deregistration delay 30 s ≥ the drain.
  Cross-zone off means each AZ's NLB node only sends to its own AZ's pods, so pod counts per AZ
  should stay even. The zone spread alone does **not** keep them even: it applies only when a pod
  is scheduled, and HPA scale-down and rollouts delete pods without regard to zone. The #104
  review's simulation: a 24 → 6 scale-down empties an AZ 17.7% of the time and ends at skew ≥ 2
  84% of the time; a 6-pod rollout empties one 6.6% of the time. An uneven AZ overloads its pods
  (each AZ gets a third of the connections); an empty one drops out of the NLB's DNS, so its
  clients reconnect elsewhere (resume, no lost state, but a blip). **Mitigation: the descheduler
  add-on** (`k8s/addons/descheduler`, a cluster add-on): every 2 minutes it evicts pods that
  violate the hard zone spread in the `aether` namespace, through the Eviction API (the PDB is
  honoured for Ready pods), and the replacement lands in the thin AZ. **`nodeFit` and
  `topologyBalanceNodeFit` are off**: prod runs one pod per node and Karpenter removes empty
  nodes, so no existing node in the thin zone ever has room, and with either fit check on it would
  never evict. Off, the evicted pod goes Pending in the thin zone and Karpenter adds a node there
  (one c7g.large, ≈ $0.05/h, replacing the node the pod left). **At most one eviction per run**
  (`maxNoOfPodsToEvictPerNode/PerNamespace/Total: 1`, `concurrencyPolicy: Forbid`), because
  the PDB's `unhealthyPodEvictionPolicy: AlwaysAllow` does not limit not-ready pods. It costs
  ≈ $0.1/mo; each correction is one extra re-home. Rejected: cross-zone **on** (no skew problem,
  but ≈ 2/3 of the NLB's bytes cross AZs at $0.01/GB each way: ≈ +$55 / +$276 / +$1,380 a month
  at 200 / 1,000 / 5,000 classes on docs/09-cost.md's 20.7 TB/mo at 1,000), and one Deployment
  per AZ ($0, but three rollouts at once break one-re-home-at-a-time).

### Kubernetes cost, next to each choice (Mumbai; docs/09-cost.md)

| choice | value | ≈ $/month | gain |
| --- | --- | --- | --- |
| pod size (prod) | 1 vCPU / 2Gi, **one pod per node** | $36 per pod (c7g.large $0.0491/h, 2 vCPU / 4 GiB) | Karpenter treats the preferred anti-affinity as required when it provisions, so each pod gets its own node; a node's death costs one owner. Packing 3 per c7g.xlarge ($18/pod) would save ≈ $107/mo at the floor but triple a node failure's blast radius, so it is not taken. docs/09-cost.md §1 assumes packing; this is the correction. |
| HPA floor | 6 pods | $215 | two owners per AZ: a crash re-homes 1/6 of the rooms, not 1/3; a lost AZ leaves 4 pods (+$107 over a floor of 3) |
| HPA ceiling | 24 pods | ≤ $860 if pinned all month | the spend ceiling — raise it, never the floor, before a bigger launch; re-derive it from the capacity test |
| descheduler add-on | every 2 min | ≈ $0.1 | re-balances AZs after zone-blind scale-down and rollouts, which the cross-zone-off NLB needs (cross-zone on would cost +$276 at 1,000) |
| dev | 3 × 250m / 512Mi | $13 on existing shared nodes | one pod per AZ, the minimum that survives an AZ |
| On-demand, no Spot | — | +$42 at 1,000 classes (+$381 at 5,000) | no reclaim-driven owner failovers at peak (§4 #11) |
| Graviton (arm64) | c7g | −45% vs c7i | the cheapest compute that keeps the Kubernetes platform (§4 #10) |
| 3 AZs + N−1 headroom | — | +$248 at 1,000 classes | an AZ loss freezes ~1/3 of rooms briefly instead of a total outage (§4 #8) |
| NLB, TLS listener, cross-zone off | — | $54 / $157 / $672 at 200 / 1,000 / 5,000 classes | an ALB would be +$43 at 1,000 with no use for L7; no cross-AZ LB data charges (§4 #9; cross-zone on ≈ +$276 at 1,000) |
| STS interface endpoint | not done | ≈ $24 (3 AZs) + $0.01/GB | credential refresh without NAT; optional |
| PDB `maxUnavailable: 1` | — | $0 (node drains take a little longer) | voluntary disruptions re-home one owner at a time |
| `AETHER_LOG_LEVEL=info` | info (debug only in dev) | debug fleet-wide ≥ $560 | — |
| `AETHER_LEASE_TTL=6s` | 6 s | $230 of lease writes at 1,000 classes | 10 s saves $92 but adds 4 s to every hard-crash freeze (§4 #3) |

### The network the cluster needs (inputs; documented, not created)

- **3 AZs**, private subnets per AZ for the nodes and the cache, public subnets for the NLB.
- **NAT: one gateway per AZ** (≈ $137/mo flat with the EIPs and image pulls, docs/09-cost.md
  §3.4). The single-NAT alternative saves ≈ $89/mo, but when the NAT's AZ fails the other two AZs
  lose egress too: Karpenter cannot pull images for the new nodes that re-homed rooms need,
  exactly during an AZ loss, and JWKS refreshes fail. On a VPC shared with other workloads the
  three NATs usually already exist ($0 incremental). With the DynamoDB gateway endpoint, NAT
  carries image pulls, the JWKS fetch and credential refresh (STS or EKS Auth) — no DynamoDB
  traffic.
- **The DynamoDB gateway endpoint** on the private route tables (Terraform, above).
- Optional, not done: an S3 gateway endpoint (also free) takes ECR image-layer pulls off NAT.

### Mapping onto a GitOps CD tool

The manifests map onto any GitOps / chart-based CD tool (Argo CD, Flux, Devtron, a plain Helm
chart): one app, deployed from these files or from a chart rendered to the same objects. Key
names vary by chart and version, so check the chart's values schema; what must survive the
mapping:

| here | in the chart / app config |
| --- | --- |
| one Deployment, rolling update `maxSurge: 1`, `maxUnavailable: 0`, `minReadySeconds: 20` | one app with a rolling strategy and the same values; no blue-green (both colours would own rooms during the switch) |
| `replicas: 3` (dev) / the HPA (prod, min 6, max 24, CPU 60%, the scale-down behaviour) | the replica count / autoscaling values |
| PDB `maxUnavailable: 1` | a **real integer**: a chart default such as `minAvailable: ""` renders a budget that protects nothing (design §6.5) |
| requests/limits in `Mi`/`Gi` | never `1.5G` or `512M` (decimal units, or fractional) |
| `terminationGracePeriodSeconds: 40`, no preStop | the grace-period value; leave a chart's default preStop sleep unset, or add it to the grace |
| probes `/readyz` (readiness) and `/healthz` (liveness, startup) | the probe values, port 8080 |
| topology spread + anti-affinity + node affinity (no Spot, arm64 in prod) | the scheduling / affinity values (or raw YAML) |
| `node.env` ConfigMap | the app's environment config; secrets as a Secret mounted at `/etc/aether/secrets`, synced from a secret store |
| ServiceAccount + IRSA annotation | the service account name and annotations |
| `aether-node-public` NLB Service | a dedicated LoadBalancer Service with the same annotations |
| headless `aether-node-rpc` | an extra Service (`clusterIP: None`, `publishNotReadyAddresses: true`) |
| NetworkPolicy | raw YAML (most charts have no value for it) |

Run `policy_check.py` on the chart's rendered output (`helm template …`, or the tool's manifest
preview) before the first deploy: it catches the traps above.

## How it maps to the design

| design point                                    | where it lives                                                  |
| ----------------------------------------------- | --------------------------------------------------------------- |
| Mumbai `ap-south-1`, 3 AZs (§6.5, D6)           | `region` default; hard zone spread (taints honoured, no `minDomains`); ≥3 subnets for the cache |
| N−1 AZ headroom (Q9)                            | HPA CPU target 60%; floor a multiple of 3                       |
| a pod termination is a re-homing event (Q5)     | drain within the grace period; PDB 1; one-at-a-time rollout     |
| per-room log is the only truth (D2), PITR       | `aether-log` + `aether-snapshots`: PITR + deletion protection   |
| conditional append = split-brain guard (§6.4)   | conditional `PutItem` granted on the log; no extra schema needed |
| fencing token rises forever (§6.4)              | lease rows never deleted: no TTL, no Put/Delete grant, deletion protection |
| lease/membership liveness                       | `expiry_ms` in the adapters; `ttl` only reaps member rows       |
| Redis is an accelerator (D4), Multi-AZ (Q6)     | off by default; when on, Multi-AZ + failover, no backups        |
| eviction disabled on the stream instance (Q10)  | `noeviction` parameter group (tested)                           |
| sharded pub/sub (§6.5)                          | deferred: cluster mode off to match the client (tested); see Cost |

## Cost

Estimates only, since nothing has been bought. Mumbai (`ap-south-1`) on-demand list prices, 730 h a
month, from [docs/09-cost.md](../docs/09-cost.md) (prices of 2026-12-10). "1,000 classes" is that
doc's reference load.

| choice | default | ≈ monthly cost | what it buys / why this one |
| --- | --- | --- | --- |
| DynamoDB billing | `PAY_PER_REQUEST` | $0.71/M WRU, $0.1425/M RRU, $0.285/GB (25 GB free) | No throttle-induced FROZEN at the :00 join storm or a reconnect storm (Q11). Provisioned with autoscaling would save ≈ $238/mo at 1,000 classes, 7% of the bill (09-cost §4 #1); revisit past ~$2k/mo of DynamoDB. |
| PITR | log + snapshots only | $0.228/GB-month of those tables; storage + PITR ≈ $6/mo at 1,000 classes with 15-day retention (D-RET) | 35-day restore of the only data that can't be rebuilt. The window does not change the price (priced by table size). Members are soft state. On leases a restore would rewind the fencing tokens, so no PITR there. |
| log retention (`expires_at` TTL) | 15 days (D-RET) | ≈ $6/mo storage + PITR at 1,000 classes; 0 (forever) grows ≈ +$26/mo each month | A running class never loses events (re-stamped while it is written to); an ended one is deleted 15 days after its last write. Stamping and TTL deletes are free. |
| lease rows kept forever (no TTL) | on | ~100 B per room ever leased: 10M rooms ≈ 1 GB ≈ $0.25 | The fencing token never resets, so safety never depends on clocks. Deletion protection is free. |
| Valkey on/off | **off** | $0 | The node is correct without it, and every Subscribe stream ends at the owner today. Turn it on when gateway-side subscriptions land (05 §12). |
| Valkey node type when on | `cache.m7g.large`, cluster mode off | 2 × $0.1312/h ≈ **$192** | Pub/sub needs CPU and network, not RAM; no CPU credits to run out when class-hour load is sustained. Valkey is ≈ $48/mo cheaper than the Redis OSS pair ($239) for the same protocol. |
| dev/staging node type | `cache.t4g.small` (set it) | 2 × $0.0328/h ≈ $48 | Fine for bursty, low traffic; a trap in prod because its credits drain under sustained pub/sub. |
| Valkey replica | 1 | +$96 of the $192 | Multi-AZ automatic failover in seconds instead of a node replacement in minutes spent on the slower degrade path. A 2nd replica (+$96) only adds tolerance of a double failure of a non-truth cache. |
| AUTH token store | Secrets Manager | $0.40 + $0.05 per 10,000 reads | Token never in state or a tfvars file; rotation without downtime. |
| Valkey alternative | `serverless` (refused until the client is cluster-aware) | ≈ $5 / $9 / $29 at 200 / 1,000 / 5,000 classes | Cheapest managed option ($0.054/GB-h with a 100 MB minimum ≈ $3.94, + $0.0015/M ECPU). Usage caps bound the bill. |
| rejected | 2 shards × 3 nodes `cache.r7g.large` Redis OSS | ≈ $981 | The first version of this PR. Memory-optimised nodes for a cache that holds no keys, and it needs a cluster client. |

Watch item at scale: pub/sub between AZs is billed as cross-AZ traffic ($0.01/GB each way). That
follows the message rate, not the cache size, so it is a binary/placement concern, not a Terraform
knob.

## Validate

```bash
infra/validate.sh          # or: task infra:validate
```

Needs `terraform` (≥ 1.11), `kubectl` (kustomize), `kubeconform` and `python3` with PyYAML on
PATH. CI pins terraform 1.17.3, kubectl v1.38.0 and kubeconform v0.8.0 by checksum. It runs,
offline, with AWS credentials stripped from the environment:

1. `terraform fmt -check -recursive`
2. `terraform init -backend=false` + `terraform validate` in the root (against the committed lock
   file, read-only) and in each module on its own
3. `terraform test` — 62 runs in `terraform/tests/` against a **mock provider** (plan only; no
   credentials, no AWS calls). Module runs assert the table names, keys, billing, PITR and its
   window, deletion protection and TTL; the DynamoDB gateway endpoint; Valkey with cluster mode
   off, Multi-AZ failover, TLS, `noeviction`, no backups, security-group-only ingress (and, from
   the module source, no other network rule), the write-only AUTH token in Secrets Manager with the
   secret as the cache's only source (checked in the module source, since no plan shows a
   write-only value) and the cache re-sent it for every new secret version, and the Serverless
   shape with its usage caps, its RBAC user group and its refusal with the current client; the
   IRSA and Pod Identity trusts, the exact per-table and per-secret grants and the KMS scoping.
   Root runs override the ARNs at plan time and assert that the root wires every table, the
   endpoint (created, or an existing one checked), the KMS key, the namespace, the service account
   and the auth mode into the role, and that the cache is off by default and feeds
   `AETHER_REDIS_ADDR` when on, with the pods able to read exactly its AUTH secret. They pin the
   costed root defaults (when on, a `cache.m7g.large` primary + 1 replica, AUTH token version 1)
   and check that the node type, replica count and token version reach the cache. Bad inputs are
   rejected: wildcard or missing table or secret ARNs, IRSA without an OIDC provider, Pod Identity
   without a cluster, an out-of-range PITR window, missing or malformed `allowed_account_ids`, no
   VPC, no private route tables, an existing endpoint of the wrong type, service or VPC or one
   missing a private route table, fewer than 3 subnets, a CIDR given as a security group, zero
   replicas, a Redis 7 engine, an unknown shape, a fractional token version, Serverless with the
   current client or without a user group.
4. `kubectl kustomize` of `base`, `overlays/dev` and `overlays/prod`, then `kubeconform -strict`
   against Kubernetes 1.33 and 1.35 schemas (cached in `~/.cache/kubeconform`; a schema download
   that fails on the network is retried, a manifest that fails validation never is), and
   `policy_check.py` on each rendering: the rules in the section above, one line per violation.
5. `kubectl kustomize` of `addons/descheduler` and `kubeconform -strict`, plus a check that its
   policy re-balances the hard zone spread in `aether`, may evict the emptyDir pods, evicts with
   no existing fit (`nodeFit`/`topologyBalanceNodeFit` false), evicts at most one pod per run, and
   is mounted (`k8s/descheduler_check.py`).
6. `policy_check_test.py`: the prod rendering passes, and 17 + 33 in-memory mutations (one
   guarantee each; 29 come from the #104 review's mutants, 4 from the delta review's toleration) each make the matching rule fire —
   so a rule that silently stopped checking fails CI. A Pod Identity ServiceAccount (no IRSA
   annotation, declared with `aether.example.com/aws-auth: pod-identity`) passes.

CI runs the same script in the `infra` job (informational, not a required check).

## Follow-ups

Not done here, each owned elsewhere or waiting on a decision:

1. **Multi-arch image** (release / binary lane): prod runs on Graviton, so the image must be
   published for `linux/arm64` (and `linux/amd64` for x86 dev clusters). See the contract gaps
   below.
2. **`AETHER_ZONE`**: `""` until the cluster enables KEP-4742 (`PodTopologyLabelsAdmission`), then
   the existing downward-API env carries the AZ with no change here. Before that, the binary can
   fall back to IMDS (`placement/availability-zone`) when the variable is empty.
3. **Redis TLS/AUTH env** in the binary (`AETHER_REDIS_TLS`, `AETHER_REDIS_PASSWORD_FILE`,
   proposed) before `redis_enabled = true` is useful.
4. **Capacity number**: replace the cost model's 8,000-connections-per-c7g.xlarge assumption with
   the capacity test's result and re-derive the HPA ceiling.
5. **Log retention** (`AETHER_LOG_RETENTION`, the inert `expires_at` TTL): a product decision.
6. **Alarms** (cache evictions/memory/connections, DynamoDB throttles and system errors) and an
   optional S3 gateway endpoint for image pulls; an optional STS interface endpoint (≈ $24/mo).
7. **Pod CPU request vs node**: one pod per c7g.large leaves ≈ 0.9 vCPU of its node unrequested
   (the pod may burst into it: there is no CPU limit, but the HPA scales on the request). Size
   the request to the node (≈ 1.5 vCPU) once the capacity test gives a number.
8. **IPv6 clusters**: `AETHER_ADVERTISE_RPC_URL=http://$(POD_IP):9090` is IPv4-only (an IPv6 pod
   IP needs brackets: `http://[$(POD_IP)]:9090`). EKS clusters are IPv4 unless created IPv6.
9. **Scheduler test of the AZ-outage spread** on a real cluster (kind/kwok): not run here.

## Before the first apply (owner only)

None of this has been done; each step needs the owner's AWS access.

1. Pick the account and set `allowed_account_ids` (required) so the provider refuses any other.
2. Create a private, encrypted, versioned S3 state bucket; uncomment and fill
   [terraform/backend.tf](terraform/backend.tf).
3. Copy `terraform.tfvars.example` to `<env>.tfvars` (gitignored) and fill in the real VPC,
   subnets, node security group and OIDC provider ARN (or cluster name for Pod Identity).
4. Only when turning the cache on (`redis_enabled = true`): nothing to generate by hand. The
   AUTH token is created in Secrets Manager by the apply; give the pods a way to read it (they
   have the IAM grant) and the binary the TLS/AUTH settings below.
5. `terraform init` → `terraform plan -var-file=<env>.tfvars` → review → `apply`.
6. Not included, recommended before production: CloudWatch alarms on the cache's `Evictions`,
   `DatabaseMemoryUsagePercentage` and `CurrConnections` (when on), and on DynamoDB throttled
   requests and `SystemErrors`.
7. Kubernetes: make sure the cluster **enforces NetworkPolicy** (VPC CNI `enableNetworkPolicy=true`,
   or Calico/Cilium) — it is the only guard on the owner RPC; apply `k8s/addons/descheduler` once
   per cluster; install the AWS Load Balancer Controller (NLB Services, readiness gates); create
   the ACM certificate and put its ARN in `overlays/prod/service-public.yaml`; put the Terraform
   output `node_role_arn` in `base/serviceaccount.yaml`; create the `aether-node-secrets` Secret
   (see `examples/`) from a secret store; publish an arm64 image and set its tag in
   `base/kustomization.yaml`.

### Contract gaps to close in the binary

ElastiCache here requires TLS and, on the node shape, AUTH, but the runtime contract has only
`AETHER_REDIS_ADDR`. The redisfanout client already has `NewURL("rediss://…")`; the binary needs
a way to build that URL without putting the token in an env var. The names below are **proposed**
(not in #74): `AETHER_REDIS_TLS=true` and `AETHER_REDIS_PASSWORD_FILE=<file synced from the
Secrets Manager secret>`; `policy_check.py` already knows them and requires both whenever
`AETHER_REDIS_ADDR` is set. Until the binary has them, run with `AETHER_REDIS_ADDR` empty (direct
push + log poll), which the contract already supports and the cost model recommends.

#74's binary does not serve this deployment yet: it parses and validates, then refuses with
`errNotWired` ("not available in this build yet"), `AETHER_AUTH_MODE=jwt`, `AETHER_STORE=dynamodb`
and a non-empty `AETHER_REDIS_ADDR` — all three of which these manifests set or allow. The pods
would crash-loop at start until the JWT authenticator and the DynamoDB adapters (#102, #108) are
wired into the binary.

The prod overlay runs on Graviton, so the release must publish a `linux/arm64` (ideally
multi-arch) image. The Dockerfile (`go/cmd/aether-node`, from the binary lane's PR) builds for the
build host's architecture (`GOOS=linux`, no `GOARCH`). The fix belongs with it: a
`FROM --platform=$BUILDPLATFORM golang:… AS build` stage, `ARG TARGETOS TARGETARCH`,
`GOOS=$TARGETOS GOARCH=$TARGETARCH go build`, and
`docker buildx build --platform linux/arm64,linux/amd64` in the pipeline (CI can build both without
pushing anywhere).
