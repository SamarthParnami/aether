# infra — deployment files for aether-node

> **Never applied.** Everything under `infra/` is written and validated offline only. No `plan` has
> been run against real credentials, no `apply` has been run, and no AWS resource exists because of
> it. Every account id, ARN and hostname here is a placeholder (`123456789012`, `example.com`).
> Standing any of it up needs the owner's AWS access and the steps in
> [Before the first apply](#before-the-first-apply-owner-only).

```
infra/
├── validate.sh                  # offline checks — what CI's `infra` job runs
└── terraform/                   # root module (one per environment, via tfvars)
    ├── main.tf                  #   wires the modules
    ├── variables.tf outputs.tf  #   inputs (existing EKS) · outputs incl. node_config
    ├── providers.tf versions.tf #   aws ~> 6.75, terraform >= 1.11; .terraform.lock.hcl pinned
    ├── backend.tf               #   S3 backend — commented-out example only
    ├── terraform.tfvars.example #   placeholder inputs
    ├── modules/
    │   ├── dynamodb/            #   aether-log, -snapshots, -leases, -members
    │   └── node-iam/            #   pod role (IRSA or Pod Identity), least-privilege DynamoDB
    └── tests/*.tftest.hcl       #   `terraform test` with a mock provider (no AWS)
```

The EKS cluster is an **input**, never created here (`eks_oidc_provider_arn`, or `eks_cluster_name`
for Pod Identity).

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
| Mumbai `ap-south-1`, multi-AZ (§6.5, D6)        | `region` default; DynamoDB is regional, replicated across AZs   |
| per-room log is the only truth (D2), PITR       | `aether-log` + `aether-snapshots`: PITR + deletion protection   |
| conditional append = split-brain guard (§6.4)   | conditional `PutItem` granted on the log; no extra schema needed |
| fencing token rises forever (§6.4)              | lease rows never deleted: no TTL, no Put/Delete grant, deletion protection |
| lease/membership liveness                       | `expiry_ms` in the adapters; `ttl` only reaps member rows       |

## Validate

```bash
infra/validate.sh          # or: task infra:validate   (needs terraform >= 1.11 on PATH)
```

It runs, offline, with AWS credentials stripped from the environment:

1. `terraform fmt -check -recursive`
2. `terraform init -backend=false` + `terraform validate` in the root (against the committed lock
   file, read-only) and in each module on its own
3. `terraform test` — 21 runs in `terraform/tests/` against a **mock provider** (plan only; no
   credentials, no AWS calls). Module runs assert the table names, keys, billing, PITR and its
   window, deletion protection and TTL, plus the IRSA and Pod Identity trusts, the exact per-table
   grants and the KMS scoping. Root runs override the table ARNs at plan time and assert that the
   root wires every table, the KMS key, the namespace, the service account and the auth mode into
   the role. Bad inputs are rejected: wildcard or missing table ARNs, IRSA without an OIDC
   provider, Pod Identity without a cluster, an out-of-range PITR window, missing or malformed
   `allowed_account_ids`.

CI runs the same script in the `infra` job (informational, not a required check).

## Before the first apply (owner only)

None of this has been done; each step needs the owner's AWS access.

1. Pick the account and set `allowed_account_ids` (required) so the provider refuses any other.
2. Create a private, encrypted, versioned S3 state bucket; uncomment and fill
   [terraform/backend.tf](terraform/backend.tf).
3. Copy `terraform.tfvars.example` to `<env>.tfvars` (gitignored) and fill in the real OIDC
   provider ARN (or cluster name for Pod Identity).
4. `terraform init` → `terraform plan -var-file=<env>.tfvars` → review → `apply`.
5. Not included, recommended before production: CloudWatch alarms on DynamoDB throttled requests
   and `SystemErrors`; a DynamoDB VPC gateway endpoint on the private route tables.
