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
└── terraform/                   # root module (one per environment, via tfvars)
    ├── main.tf                  #   wires the modules
    ├── variables.tf outputs.tf  #   inputs (existing VPC/EKS) · outputs incl. node_config
    ├── providers.tf versions.tf #   aws ~> 6.75, terraform >= 1.11; .terraform.lock.hcl pinned
    ├── backend.tf               #   S3 backend — commented-out example only
    ├── terraform.tfvars.example #   placeholder inputs
    ├── modules/
    │   ├── dynamodb/            #   aether-log, -snapshots, -leases, -members
    │   ├── redis/               #   ElastiCache fan-out cluster + its security group
    │   └── node-iam/            #   pod role (IRSA or Pod Identity), least-privilege DynamoDB
    └── tests/*.tftest.hcl       #   `terraform test` with a mock provider (no AWS)
```

The VPC, its subnets and the EKS cluster are **inputs**, never created here (`vpc_id`,
`private_subnet_ids`, `node_security_group_ids`, `eks_oidc_provider_arn` or `eks_cluster_name`).

## What the Terraform builds

### DynamoDB — the truth ([modules/dynamodb](terraform/modules/dynamodb/))

Exactly the four tables of the aether-node runtime contract, all on-demand (`PAY_PER_REQUEST`):

| table            | PK             | SK              | PITR | deletion protection | TTL attr |
| ---------------- | -------------- | --------------- | ---- | ------------------- | -------- |
| aether-log       | `room_id` (S)  | `room_seq` (N)  | on   | on                  | `expires_at` (inert by default) |
| aether-snapshots | `room_id` (S)  | `snap_seq` (N)  | on   | on                  | —        |
| aether-leases    | `room_id` (S)  | —               | off  | on                  | — (never deleted) |
| aether-members   | `node_id` (S)  | —               | off  | off                 | `ttl`    |

- **log + snapshots are the truth** (design D2) — the only rows that cannot be rebuilt. Both get
  PITR (35 days by default) and deletion protection. Snapshots are protected like the log because
  once compaction raises the log floor, the newest snapshot is the only record of the state below it.
- **Log retention is the owner's call, and it is off.** TTL is enabled on `expires_at`, but nothing
  is deleted until the logstore adapter writes that attribute. The adapter does so only when
  `AETHER_LOG_RETENTION` is set, and it is unset by default. Retention is a product decision: the
  audit period, and DPDP data minimisation for minors. When it is turned on, two rules hold. The
  META row (`room_seq` 0) is never stamped. No event may expire unless a retained snapshot covers
  it, or resume and re-home would lose state. Cost (Mumbai, `docs/09-cost.md` §4 #7): keeping
  everything adds ≈ 51 GB/month at 1,000 classes, so the bill grows by ≈ $26/month every month.
  30 days of retention holds it at ≈ $19/month.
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
channel (`aether:{room}:eph`). **It is off by default (`enable_redis = false`).** The cache is only
an accelerator: with `AETHER_REDIS_ADDR` empty the node runs on direct push plus log poll, which is
correct, just slower for a reader on a non-owner node (≤ 3 s instead of sub-second). Today every
Subscribe stream ends at the room's owner, whose in-process bus already wakes it, so the cache buys
nothing until gateway-side subscriptions land (docs/09-cost.md §4 #2). Two shapes
(`redis_deployment`):

- **`node`** (default when on): **Valkey 8, cluster mode off**, `cache.t4g.small` primary + 1
  replica (`redis_replicas`), **Multi-AZ with automatic failover**, on at least 3 private subnets.
  One primary endpoint, which is what the node's go-redis client (a non-cluster `redis.NewClient`)
  dials. ≈ $48/mo. See [Cost](#cost).
- **`serverless`**: ElastiCache Serverless Valkey 8, with hard caps on data (1 GB) and ECPU/s
  (5,000) so the bill is bounded; past the caps it throttles and the node degrades to direct push.
  ≈ $5 / $9 / $29 a month at 200 / 1,000 / 5,000 classes. Its endpoint is cluster-mode, so check the
  client before choosing it. TLS is always on; it has no AUTH token (an RBAC user group is optional).

For both:

- **`maxmemory-policy noeviction`** (node shape, its own `valkey8` parameter group; design Q10): a
  full instance fails writes loudly — which trips the node's degrade-to-direct-push path — instead
  of silently evicting.
- **TLS required** (`transit_encryption_mode = required`), at-rest encryption, and for the node
  shape an **AUTH token** from the sensitive variable `redis_auth_token` (feed it with
  `TF_VAR_redis_auth_token` from a secret store; it is stored in state, so the state bucket must be
  encrypted).
- **No public access**: VPC-only, a dedicated security group whose only rules admit TCP 6379 from
  `node_security_group_ids` — no CIDR rules, no egress.
- **No backups** (`snapshot_retention_limit = 0`): the cache is an accelerator, never truth (design
  D4). Losing it entirely is the "wipe Redis" chaos case: slower, still correct.

The design splits Redis by role (coord/lease · stream+ephem). Under the runtime contract leases
live in DynamoDB, so only the fan-out role exists; a second role would be a second instance of the
module, keeping blast radii apart. The design's sharded pub/sub (cluster mode, `SSUBSCRIBE`) is not
needed at Phase 1 rates: one `t4g.small` primary handles far more publishes than 5,000 classes make.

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
  | snapshots | `PutItem` `Query` | `WriteSnapshot` = `TransactWriteItems` (Update META on the log + Put here); `ReadSnapshot` is a Query. `DeleteItem` comes with pruning. |
  | leases    | `GetItem` `UpdateItem` | `Claim`/`Renew`/`Release` are conditional UpdateItems; `Current` is a GetItem. No Put/Delete: the token must never be reset. |
  | members   | `DeleteItem` `GetItem` `PutItem` `Scan` `UpdateItem` | heartbeat, deregister, fleet view |

  There is no `dynamodb:TransactWriteItems` IAM action: a transaction is authorised item by item,
  as the Put, Update, Delete or ConditionCheck it contains. There is no table management, no streams
  and no wildcards; validation only accepts exact table ARNs for the four roles. With a CMK, the role
  can use the key only via `kms:ViaService = dynamodb.<region>.amazonaws.com` from the tables'
  account (`kms:CallerAccount`). Change a list in the same PR that makes an adapter call a new API.

## How it maps to the design

| design point                                    | where it lives                                                  |
| ----------------------------------------------- | --------------------------------------------------------------- |
| Mumbai `ap-south-1`, 3 AZs (§6.5, D6)           | `region` default; DynamoDB is regional; ≥3 subnets enforced for the cache |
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
| DynamoDB billing | `PAY_PER_REQUEST` | $0.71/M WRU, $0.1425/M RRU, $0.285/GB (25 GB free) | No throttle-induced FROZEN at the :00 join storm or a reconnect storm (Q11). Provisioned with autoscaling would save ≈ $256/mo at 1,000 classes, 7% of the bill (09-cost §4 #1); revisit past ~$2k/mo of DynamoDB. |
| PITR | log + snapshots only | $0.228/GB-month of those tables; storage + PITR ≈ $19/mo at 1,000 classes with 30-day retention | 35-day restore of the only data that can't be rebuilt. The window does not change the price (priced by table size). Members are soft state. On leases a restore would rewind the fencing tokens, so no PITR there. |
| log retention (`expires_at` TTL) | inert | $0 until set; unbounded growth ≈ +$26/mo each month at 1,000 classes | Retention is a product decision. Deletion must never remove events not covered by a retained snapshot. TTL deletes are free. |
| lease rows kept forever (no TTL) | on | ~100 B per room ever leased: 10M rooms ≈ 1 GB ≈ $0.25 | The fencing token never resets, so safety never depends on clocks. Deletion protection is free. |
| Valkey on/off | **off** | $0 | The node is correct without it, and every Subscribe stream ends at the owner today. Turn it on when gateway-side subscriptions land (05 §12). |
| Valkey shape when on | `node`: `cache.t4g.small`, cluster mode off | 2 × $0.0328/h ≈ **$48** | Matches the non-cluster client as written. Pub/sub stores nothing, so it needs CPU and network, not RAM. Burstable: move to `cache.m7g.large` (pair ≈ $192) only when fan-out load is sustained. |
| Valkey replica | 1 | +$24 of the $48 | Multi-AZ automatic failover in seconds instead of a node replacement in minutes spent on the slower degrade path. A 2nd replica (+$24) only adds tolerance of a double failure of a non-truth cache. |
| Valkey alternative | `serverless` | ≈ $5 / $9 / $29 at 200 / 1,000 / 5,000 classes | Cheapest managed option ($0.054/GB-h with a 100 MB minimum ≈ $3.94, + $0.0015/M ECPU). Cluster-mode endpoint: verify the client first. Usage caps bound the bill. |
| rejected | 2 shards × 3 nodes `cache.r7g.large` Redis OSS | ≈ $981 | The first version of this PR. Memory-optimised nodes for a cache that holds no keys, and it needs a cluster client. |

Watch item at scale: pub/sub between AZs is billed as cross-AZ traffic ($0.01/GB each way). That
follows the message rate, not the cache size, so it is a binary/placement concern, not a Terraform
knob.

## Validate

```bash
infra/validate.sh          # or: task infra:validate   (needs terraform >= 1.11 on PATH)
```

It runs, offline, with AWS credentials stripped from the environment:

1. `terraform fmt -check -recursive`
2. `terraform init -backend=false` + `terraform validate` in the root (against the committed lock
   file, read-only) and in each module on its own
3. `terraform test` — 37 runs in `terraform/tests/` against a **mock provider** (plan only; no
   credentials, no AWS calls). Module runs assert the table names, keys, billing, PITR and its
   window, deletion protection and TTL; Valkey with cluster mode off, Multi-AZ failover, TLS, AUTH,
   `noeviction`, no backups and security-group-only ingress, and the Serverless shape with its usage
   caps; the IRSA and Pod Identity trusts, the
   exact per-table grants and the KMS scoping. Root runs override the table ARNs at plan time. They
   assert that the root wires every table, the KMS key, the namespace, the service account and the
   auth mode into the role, and that the cache is off by default and feeds `AETHER_REDIS_ADDR` when
   on (primary endpoint, or the Serverless endpoint). They pin the costed defaults (when on, a
   `cache.t4g.small` primary + 1 replica). Bad inputs
   are rejected: wildcard or missing table ARNs, IRSA without an OIDC provider, Pod Identity without
   a cluster, an out-of-range PITR window, missing or malformed `allowed_account_ids`, fewer than 3
   subnets, no VPC, zero replicas, a Redis 7 engine, an unknown shape, a short or illegal AUTH
   token, the node shape without a token, the cache on without a VPC.

CI runs the same script in the `infra` job (informational, not a required check).

## Before the first apply (owner only)

None of this has been done; each step needs the owner's AWS access.

1. Pick the account and set `allowed_account_ids` (required) so the provider refuses any other.
2. Create a private, encrypted, versioned S3 state bucket; uncomment and fill
   [terraform/backend.tf](terraform/backend.tf).
   (State holds the Redis AUTH token.)
3. Copy `terraform.tfvars.example` to `<env>.tfvars` (gitignored) and fill in the real VPC,
   subnets, node security group and OIDC provider ARN (or cluster name for Pod Identity).
4. Only when turning the cache on (`enable_redis = true`, `redis_deployment = "node"`): generate
   the AUTH token into a secret store and export it as `TF_VAR_redis_auth_token`.
5. `terraform init` → `terraform plan -var-file=<env>.tfvars` → review → `apply`.
6. Not included, recommended before production: CloudWatch alarms on Redis `Evictions`,
   `DatabaseMemoryUsagePercentage` and `CurrConnections`, and on DynamoDB throttled requests and
   `SystemErrors`; a DynamoDB VPC gateway endpoint on the private route tables.

### Contract gap to close in the binary

ElastiCache here requires TLS (and AUTH on the node shape), but the runtime contract has only
`AETHER_REDIS_ADDR`. The redisfanout client already takes TLS and credentials through
`WithRedisOptions`; the binary needs env to set them (proposed names) `AETHER_REDIS_TLS=true` and
`AETHER_REDIS_PASSWORD_FILE=<path to the AUTH token>`. Until it has them, run with
`AETHER_REDIS_ADDR` empty (direct push + log poll), which the contract already supports and the cost
model recommends. The Serverless shape additionally needs a check that the non-cluster client works
against its cluster-mode endpoint.
