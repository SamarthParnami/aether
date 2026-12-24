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

### ElastiCache Redis — fan-out accelerator ([modules/redis](terraform/modules/redis/))

One replication group, `aether-fanout`, for the durable wake channel (`aether:{room}:ev`) and the
ephemeral channel (`aether:{room}:eph`). **It is off by default (`redis_enabled = false`).** Redis is
only an accelerator: with `AETHER_REDIS_ADDR` empty the node runs on direct push plus log poll, which
is correct, just slower. The binary also can't use this cluster yet (see the contract gap below).
When it is on:

- **Cluster mode enabled** — sharded pub/sub (`SSUBSCRIBE`) spreads rooms over shards by the
  `{room}` hash tag, so fan-out scales with subscribers, not cluster size (design §6.5).
- **Multi-AZ with automatic failover**: 1 shard × (primary + 1 replica) of `cache.m7g.large` by
  default, on at least 3 private subnets. Shards are added online when CPU calls for it. See
  [Cost](#cost).
- **`maxmemory-policy noeviction`** in its own parameter group (design Q10): a full instance fails
  writes loudly — which trips the node's degrade-to-direct-push path — instead of silently evicting.
- **TLS required** (`transit_encryption_mode = required`), at-rest encryption, **AUTH token** from
  the sensitive variable `redis_auth_token` (feed it with `TF_VAR_redis_auth_token` from a secret
  store; it is stored in state, so the state bucket must be encrypted).
- **No public access**: VPC-only, a dedicated security group whose only rules admit TCP 6379 from
  `node_security_group_ids` — no CIDR rules, no egress.
- **No backups** (`snapshot_retention_limit = 0`): Redis is an accelerator, never truth (design D4).
  Losing it entirely is the "wipe Redis" chaos case: slower, still correct.

The design splits Redis by role (coord/lease · stream+ephem). Under the runtime contract leases
live in DynamoDB, so only the fan-out role exists; a second role would be a second instance of the
module, keeping blast radii apart.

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
| Mumbai `ap-south-1`, 3 AZs (§6.5, D6)           | `region` default; DynamoDB is regional; ≥3 subnets enforced for Redis |
| per-room log is the only truth (D2), PITR       | `aether-log` + `aether-snapshots`: PITR + deletion protection   |
| conditional append = split-brain guard (§6.4)   | conditional `PutItem` granted on the log; no extra schema needed |
| fencing token rises forever (§6.4)              | lease rows never deleted: no TTL, no Put/Delete grant, deletion protection |
| lease/membership liveness                       | `expiry_ms` in the adapters; `ttl` only reaps member rows       |
| Redis is an accelerator (D4), Multi-AZ (Q6)     | Multi-AZ + failover, no backups, nothing unrecoverable          |
| eviction disabled on the stream instance (Q10)  | `noeviction` parameter group (tested)                           |
| sharded pub/sub (§6.5)                          | cluster mode enabled (tested)                                   |

## Cost

These are estimates only, since nothing has been bought. They use on-demand list prices with
us-east-1 as the reference (ap-south-1 runs ~10–15% higher) and 730 h per month. Reconcile them
with `docs/09-cost.md`.

| choice | default | ≈ monthly cost | what it buys / why this one |
| --- | --- | --- | --- |
| DynamoDB billing | `PAY_PER_REQUEST` | $0.625/M writes, $0.125/M reads, $0.25/GB | Durable events are low-frequency (~1 per 10 s per room), well under the ~15–20% steady utilisation where provisioned capacity wins. There is also no throttling cliff in a reconnect storm (Q11). |
| PITR | log + snapshots only | ~$0.20/GB-month of those tables | 35-day restore of the only data that can't be rebuilt. Members are soft state, so PITR would buy nothing there. On leases it would be harmful, because a restore would rewind the fencing tokens. |
| lease rows kept forever (no TTL) | on | ~100 B/room ever leased: 10M rooms ≈ 1 GB ≈ $0.25 | The fencing token never resets, so safety never depends on clocks. |
| Redis on/off | **off** | $0 | The node is correct without it. Turn it on when DynamoDB poll/wake reads cost more than the cluster, roughly a few thousand concurrent rooms, and once the binary speaks TLS + AUTH + cluster mode. |
| Redis node type | `cache.m7g.large` | ~$115 per node | Pub/sub stores nothing, so it needs CPU and network, not RAM. It has the same 2 vCPU as `r7g.large` (~$160) for ~28% less. `t4g` is burstable, so dev only. |
| Redis shards | 1 | ×1 | ~100k msgs/s per shard is far above Phase 1. Cluster mode reshards online, so starting small costs no flexibility. |
| Redis replicas | 1 per shard | +$115 | Multi-AZ automatic failover in seconds instead of minutes on the degrade path. A 2nd replica (+$115 more) only adds tolerance of a double failure of a non-truth cache. |
| **Redis total when on** | | **≈ $230** | Compared with ≈ $960 for the 2-shard × 3-node `r7g.large` design-doc shape. |

Watch item at scale: Redis pub/sub between AZs is billed as inter-AZ traffic (~$0.01/GB each way).
That follows the message rate, not the cluster size, so it is a binary/placement concern. It is not
a Terraform knob.

## Validate

```bash
infra/validate.sh          # or: task infra:validate   (needs terraform >= 1.11 on PATH)
```

It runs, offline, with AWS credentials stripped from the environment:

1. `terraform fmt -check -recursive`
2. `terraform init -backend=false` + `terraform validate` in the root (against the committed lock
   file, read-only) and in each module on its own
3. `terraform test` — 32 runs in `terraform/tests/` against a **mock provider** (plan only; no
   credentials, no AWS calls). Module runs assert the table names, keys, billing, PITR and its
   window, deletion protection and TTL; Redis cluster mode, Multi-AZ failover, TLS, AUTH,
   `noeviction`, no backups and security-group-only ingress; the IRSA and Pod Identity trusts, the
   exact per-table grants and the KMS scoping. Root runs override the table ARNs at plan time. They
   assert that the root wires every table, the KMS key, the namespace, the service account and the
   auth mode into the role, and that Redis is off by default and feeds `AETHER_REDIS_ADDR` when on.
   They pin the costed Redis defaults (when on, 1 shard × 2 nodes of `cache.m7g.large`). Bad inputs
   are rejected: wildcard or missing table ARNs, IRSA without an OIDC provider, Pod Identity without
   a cluster, an out-of-range PITR window, missing or malformed `allowed_account_ids`, fewer than 3
   subnets, no VPC, zero replicas, a short or illegal AUTH token, Redis on without a token or VPC.

CI runs the same script in the `infra` job (informational, not a required check).

## Before the first apply (owner only)

None of this has been done; each step needs the owner's AWS access.

1. Pick the account and set `allowed_account_ids` (required) so the provider refuses any other.
2. Create a private, encrypted, versioned S3 state bucket; uncomment and fill
   [terraform/backend.tf](terraform/backend.tf).
   (State holds the Redis AUTH token.)
3. Copy `terraform.tfvars.example` to `<env>.tfvars` (gitignored) and fill in the real VPC,
   subnets, node security group and OIDC provider ARN (or cluster name for Pod Identity).
4. Only when turning Redis on (`redis_enabled = true`): generate the AUTH token into a secret
   store and export it as `TF_VAR_redis_auth_token`.
5. `terraform init` → `terraform plan -var-file=<env>.tfvars` → review → `apply`.
6. Not included, recommended before production: CloudWatch alarms on Redis `Evictions`,
   `DatabaseMemoryUsagePercentage` and `CurrConnections`, and on DynamoDB throttled requests and
   `SystemErrors`; a DynamoDB VPC gateway endpoint on the private route tables.

### Contract gap to close in the binary

ElastiCache here requires TLS and AUTH and runs in cluster mode, but the runtime contract has only
`AETHER_REDIS_ADDR`. The node needs (proposed names) `AETHER_REDIS_TLS=true` and
`AETHER_REDIS_PASSWORD_FILE=<path to the AUTH token>`, and a cluster-aware client pointed at the
configuration endpoint. Until it has them, run with `AETHER_REDIS_ADDR` empty (direct push + log
poll), which the contract already supports.
