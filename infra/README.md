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
| aether-log       | `room_id` (S)  | `room_seq` (N)  | on   | on                  | —        |
| aether-snapshots | `room_id` (S)  | `snap_seq` (N)  | on   | on                  | —        |
| aether-leases    | `room_id` (S)  | —               | off  | off                 | `ttl`    |
| aether-members   | `node_id` (S)  | —               | off  | off                 | `ttl`    |

- **log + snapshots are the truth** (design D2) — the only rows that cannot be rebuilt. Both get
  PITR (35 days by default) and deletion protection. Snapshots are protected like the log because
  once compaction raises the log floor, the newest snapshot is the only record of the state below it.
- **leases + members are soft state.** The adapters decide liveness from `expiry_ms`; the DynamoDB
  TTL on `ttl` only garbage-collects long-dead rows (TTL deletion is lazy, often hours late), so it
  never affects correctness.
- Encrypted at rest with the AWS-owned key, or a customer-managed key via `dynamodb_kms_key_arn`.
- `name_prefix` (default `aether`) gives the contract names; `aether-dev` would give `aether-dev-log`…
  for a shared account. The root output `node_config` carries the resulting `AETHER_DYNAMODB_*_TABLE`
  values for the Kubernetes ConfigMap.

### ElastiCache Redis — fan-out accelerator ([modules/redis](terraform/modules/redis/))

One replication group, `aether-fanout`, for the durable wake channel (`aether:{room}:ev`) and the
ephemeral channel (`aether:{room}:eph`):

- **Cluster mode enabled** — sharded pub/sub (`SSUBSCRIBE`) spreads rooms over shards by the
  `{room}` hash tag, so fan-out scales with subscribers, not cluster size (design §6.5).
- **Multi-AZ with automatic failover**, 2 replicas per shard by default (a copy of each shard in
  each of 3 AZs); at least 3 private subnets are required.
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
- **Least privilege**: one inline policy granting only `BatchWriteItem`, `ConditionCheckItem`,
  `DeleteItem`, `GetItem`, `PutItem`, `Query`, `Scan`, `TransactWriteItems`, `UpdateItem` on exactly
  the four table ARNs — no table management, no streams, no wildcards (variable validation rejects
  them). With a CMK the role also gets the key, only via `kms:ViaService = dynamodb.*`.

## How it maps to the design

| design point                                    | where it lives                                                  |
| ----------------------------------------------- | --------------------------------------------------------------- |
| Mumbai `ap-south-1`, 3 AZs (§6.5, D6)           | `region` default; DynamoDB is regional; ≥3 subnets enforced for Redis |
| per-room log is the only truth (D2), PITR       | `aether-log` + `aether-snapshots`: PITR + deletion protection   |
| conditional append = split-brain guard (§6.4)   | conditional `PutItem` granted on the log; no extra schema needed |
| lease/membership liveness                       | `expiry_ms` in the adapters; `ttl` only reaps                   |
| Redis is an accelerator (D4), Multi-AZ (Q6)     | Multi-AZ + failover, no backups, nothing unrecoverable          |
| eviction disabled on the stream instance (Q10)  | `noeviction` parameter group (tested)                           |
| sharded pub/sub (§6.5)                          | cluster mode enabled (tested)                                   |

## Validate

```bash
infra/validate.sh          # or: task infra:validate   (needs terraform >= 1.11 on PATH)
```

It runs, offline, with AWS credentials stripped from the environment:

1. `terraform fmt -check -recursive`
2. `terraform init -backend=false` + `terraform validate` in the root (against the committed lock
   file, read-only) and in each module on its own
3. `terraform test` — 20 runs in `terraform/tests/` against a **mock provider** (plan only; no
   credentials, no AWS calls). They assert the table names, keys, billing, PITR, deletion protection
   and TTL; Redis cluster mode, Multi-AZ failover, TLS, AUTH, `noeviction`, no backups and
   security-group-only ingress; the IRSA trust, the exact DynamoDB actions and table ARNs, the KMS
   scoping and the Pod Identity association; the `node_config` output; and that bad inputs (fewer
   than 3 subnets, zero replicas, a short or illegal AUTH token, wildcard actions or tables, IRSA
   without an OIDC provider, Pod Identity without a cluster, an out-of-range PITR window) are
   rejected.

CI runs the same script in the `infra` job (informational, not a required check).

## Before the first apply (owner only)

None of this has been done; each step needs the owner's AWS access.

1. Pick the account and set `allowed_account_ids` so the provider refuses any other.
2. Create a private, encrypted, versioned S3 state bucket; uncomment and fill
   [terraform/backend.tf](terraform/backend.tf).
   (State holds the Redis AUTH token.)
3. Copy `terraform.tfvars.example` to `<env>.tfvars` (gitignored) and fill in the real VPC,
   subnets, node security group and OIDC provider ARN (or cluster name for Pod Identity).
4. Generate the Redis AUTH token into a secret store; export it as `TF_VAR_redis_auth_token`.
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
