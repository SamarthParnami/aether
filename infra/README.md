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
  edit the secret by hand: the pods would read a value the cache was never given. The secret has no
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
  | snapshots | `DeleteItem` `PutItem` `Query` | `WriteSnapshot` = `TransactWriteItems` (Update META on the log + Put here); `ReadSnapshot` is a Query; `PruneSnapshots` (#123) deletes all but the newest `keep` with `DeleteItem` |
  | leases    | `GetItem` `UpdateItem` | `Claim`/`Renew`/`Release` are conditional UpdateItems; `Current` is a GetItem. No Put/Delete: the token must never be reset. |
  | members   | `DeleteItem` `GetItem` `PutItem` `Scan` `UpdateItem` | heartbeat, deregister, fleet view |

  `DeleteItem` is granted on the snapshots and members tables only, never on the log or the leases,
  and no batch or PartiQL delete action is granted anywhere; `tests/node_iam.tftest.hcl` checks both
  the plan and the source. No condition key narrows the snapshot delete (`dynamodb:LeadingKeys`
  would have to list every room id), so its scope is the table ARN. **Cost:** a delete is billed like
  a write of the deleted item, 1 WRU per KB, so one 4 KB snapshot (≈ 5 KB row) is 5 WRU, or 10 in a
  transaction. Keeping the newest 3 of 7 snapshots per class-hour deletes 4, ≈ $2.6/month at 1,000
  classes ($0.5 / $12.8 at 200 / 5,000; double if each prune is fenced in a transaction). Not
  pruning grows the table ≈ 3.6 GB/month at 1,000 classes, ≈ $1.8/month more every month (storage +
  PITR): the monthly storage that pruning saves passes the delete cost in month 2 (month 3 if fenced). A TTL instead of deletes was
  rejected: the snapshots table has no TTL by design (the newest snapshot must never expire), and
  stamping one per row costs the same write.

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
| DynamoDB billing | `PAY_PER_REQUEST` | $0.71/M WRU, $0.1425/M RRU, $0.285/GB (25 GB free) | No throttle-induced FROZEN at the :00 join storm or a reconnect storm (Q11). Provisioned with autoscaling would save ≈ $238/mo at 1,000 classes, 7% of the bill (09-cost §4 #1); revisit past ~$2k/mo of DynamoDB. |
| PITR | log + snapshots only | $0.228/GB-month of those tables; storage + PITR ≈ $19/mo at 1,000 classes with 30-day retention | 35-day restore of the only data that can't be rebuilt. The window does not change the price (priced by table size). Members are soft state. On leases a restore would rewind the fencing tokens, so no PITR there. |
| log retention (`expires_at` TTL) | inert | $0 until set; unbounded growth ≈ +$26/mo each month at 1,000 classes | Retention is a product decision. Deletion must never remove events not covered by a retained snapshot. TTL deletes are free. |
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
infra/validate.sh          # or: task infra:validate   (needs terraform >= 1.11 on PATH)
```

It runs, offline, with AWS credentials stripped from the environment:

1. `terraform fmt -check -recursive`
2. `terraform init -backend=false` + `terraform validate` in the root (against the committed lock
   file, read-only) and in each module on its own
3. `terraform test` — 48 runs in `terraform/tests/` against a **mock provider** (plan only; no
   credentials, no AWS calls). Module runs assert the table names, keys, billing, PITR and its
   window, deletion protection and TTL; Valkey with cluster mode off, Multi-AZ failover, TLS, AUTH,
   `noeviction`, no backups, security-group-only ingress (and, from the module source, no other
   network rule), the write-only AUTH token in Secrets Manager with the secret as the cache's only
   source (checked in the module source, since no plan shows a write-only value) and the cache
   re-sent it for every new secret version, and the Serverless shape with its usage caps, its RBAC
   user group and its refusal with the current client; the IRSA and Pod Identity trusts, the
   exact per-table grants and the KMS scoping. Root runs override the table ARNs at plan time. They
   assert that the root wires every table, the KMS key, the namespace, the service account and the
   auth mode into the role, and that the cache is off by default and feeds `AETHER_REDIS_ADDR` when
   on (primary endpoint, or the Serverless endpoint), and that the pods may read exactly the AUTH
   secret. They pin the costed root defaults (when on, a `cache.m7g.large` primary + 1 replica, AUTH
   token version 1) and check that the node type, replica count and token version reach the cache.
   Bad inputs are rejected: wildcard or missing table ARNs, IRSA without an OIDC provider, Pod
   Identity without a cluster, an out-of-range PITR window, missing or malformed
   `allowed_account_ids`, fewer than 3 subnets, no VPC, a CIDR given as a security group, zero
   replicas, a Redis 7 engine, an unknown shape, a fractional token version, Serverless with the
   current client or without a user group, the cache on without a VPC.

CI runs the same script in the `infra` job (informational, not a required check).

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
6. Not included, recommended before production: CloudWatch alarms on Redis `Evictions`,
   `DatabaseMemoryUsagePercentage` and `CurrConnections`, and on DynamoDB throttled requests and
   `SystemErrors`; a DynamoDB VPC gateway endpoint on the private route tables.

### Contract gap to close in the binary

ElastiCache here requires TLS and, on the node shape, AUTH, but the runtime contract has only
`AETHER_REDIS_ADDR`. The redisfanout client already has `NewURL("rediss://…")`; the binary needs
a way to build that URL without putting the token in an env var, e.g. (proposed names)
`AETHER_REDIS_TLS=true` and `AETHER_REDIS_PASSWORD_FILE=<file synced from the Secrets Manager
secret>`. Until it has them, run with `AETHER_REDIS_ADDR` empty (direct push + log poll), which the
contract already supports and the cost model recommends.
