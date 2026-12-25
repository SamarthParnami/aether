# The IAM role the aether-node pods run as, bound to one Kubernetes service account through either
# EKS IRSA (an OIDC web-identity trust) or EKS Pod Identity. Each table gets one statement with
# exactly the item-level actions its adapter calls: no table management, no wildcards, nothing
# granted "just in case". Change a list here in the same PR that makes an adapter call a new API.

locals {
  # arn:aws:iam::<account>:oidc-provider/<issuer host and path>
  # (Both trust documents are evaluated whichever mode is chosen, so this must not fail on null.)
  oidc_issuer = try(split("oidc-provider/", var.oidc_provider_arn)[1], "")

  # arn:aws:dynamodb:<region>:<account>:table/<name> — the tables' own region and account scope
  # the KMS grant, with no data source (so nothing here needs credentials to plan).
  table_region  = try(split(":", var.table_arns["log"])[3], "")
  table_account = try(split(":", var.table_arns["log"])[4], "")

  irsa_trust = {
    Version = "2012-10-17"
    Statement = [{
      Sid       = "AetherNodeServiceAccount"
      Effect    = "Allow"
      Principal = { Federated = var.oidc_provider_arn }
      Action    = "sts:AssumeRoleWithWebIdentity"
      Condition = {
        StringEquals = {
          "${local.oidc_issuer}:sub" = "system:serviceaccount:${var.namespace}:${var.service_account}"
          "${local.oidc_issuer}:aud" = "sts.amazonaws.com"
        }
      }
    }]
  }

  # Pod Identity tags every session with the cluster, namespace and service account. Without these
  # conditions any Pod Identity association in the account could assume this role.
  pod_identity_trust = {
    Version = "2012-10-17"
    Statement = [{
      Sid       = "EksPodIdentity"
      Effect    = "Allow"
      Principal = { Service = "pods.eks.amazonaws.com" }
      Action    = ["sts:AssumeRole", "sts:TagSession"]
      Condition = {
        StringEquals = {
          "aws:RequestTag/eks-cluster-name"           = var.cluster_name
          "aws:RequestTag/kubernetes-namespace"       = var.namespace
          "aws:RequestTag/kubernetes-service-account" = var.service_account
        }
      }
    }]
  }

  # What each adapter calls, per table. TransactWriteItems is not an IAM action: a transaction is
  # authorised item by item, as the Put/Update/Delete/ConditionCheck it contains.
  table_grants = {
    # logstore/dynamolog: Append and WriteSnapshot are each one TransactWriteItems of an Update of
    # the room's META row (room_seq 0) plus a Put (the event here, or the snapshot below); Fence is
    # an UpdateItem of META; Head is a GetItem of META; Read/ReadWithEpochs are Queries.
    log = { sid = "AetherLog", actions = ["dynamodb:GetItem", "dynamodb:PutItem", "dynamodb:Query", "dynamodb:UpdateItem"] }
    # The Put half of WriteSnapshot; ReadSnapshot is a Query; PruneSnapshots (#123) deletes every
    # snapshot of a room but the newest `keep` with DeleteItem. This table and the members table are
    # the only places DeleteItem is granted (tests/node_iam.tftest.hcl). No condition key narrows
    # it: dynamodb:LeadingKeys would have to list every room id. The scope is this table's ARN, with
    # no index ARN and no wildcard. Cost: a delete is billed like a write of the deleted item, 1 WRU
    # per KB, so a 4 KB snapshot (≈ 5 KB row) costs 5 WRU, or 10 inside a transaction. Pruning 4
    # snapshots per class-hour is ≈ $2.6/month at 1,000 classes ($5.1 if fenced in a transaction),
    # and stops ≈ 3.6 GB/month of growth (≈ $1.8/month more each month in storage and PITR).
    snapshots = { sid = "AetherSnapshots", actions = ["dynamodb:DeleteItem", "dynamodb:PutItem", "dynamodb:Query"] }
    # coord/dynamo: Claim, Renew and Release are conditional UpdateItems; Current is a GetItem.
    # No PutItem or DeleteItem: a lease row is never replaced or deleted, because its token is the
    # log's fencing epoch and must rise forever.
    leases = { sid = "AetherLeases", actions = ["dynamodb:GetItem", "dynamodb:UpdateItem"] }
    # membership registry: heartbeat (Put/Update), Deregister (Delete), the fleet view (Scan).
    members = { sid = "AetherMembers", actions = ["dynamodb:DeleteItem", "dynamodb:GetItem", "dynamodb:PutItem", "dynamodb:Scan", "dynamodb:UpdateItem"] }
  }

  table_statements = [for role in ["log", "snapshots", "leases", "members"] : {
    Sid      = local.table_grants[role].sid
    Effect   = "Allow"
    Action   = local.table_grants[role].actions
    Resource = var.table_arns[role]
  }]

  # A table under a customer-managed key also needs the key: only through DynamoDB, in the tables'
  # region, from the tables' account.
  kms_statement = {
    Sid      = "AetherTablesKms"
    Effect   = "Allow"
    Action   = ["kms:Decrypt", "kms:DescribeKey", "kms:Encrypt", "kms:GenerateDataKey*", "kms:ReEncrypt*"]
    Resource = var.kms_key_arns
    Condition = {
      StringEquals = {
        "kms:ViaService"    = "dynamodb.${local.table_region}.amazonaws.com"
        "kms:CallerAccount" = local.table_account
      }
    }
  }

  # The fan-out cache's AUTH token (modules/redis), read from Secrets Manager by the pod, or by the
  # Secrets Store CSI driver / External Secrets acting as the pod: exactly the given secrets.
  secret_statement = {
    Sid      = "AetherRedisAuthSecret"
    Effect   = "Allow"
    Action   = ["secretsmanager:DescribeSecret", "secretsmanager:GetSecretValue"]
    Resource = var.secret_arns
  }

  # Each statement is encoded on its own (they have different HCL types) and joined into the same
  # canonical JSON jsonencode would give: keys sorted, so Statement before Version.
  statement_jsons = concat(
    [for st in local.table_statements : jsonencode(st)],
    length(var.kms_key_arns) > 0 ? [jsonencode(local.kms_statement)] : [],
    length(var.secret_arns) > 0 ? [jsonencode(local.secret_statement)] : [],
  )
  permissions_json = "{\"Statement\":[${join(",", local.statement_jsons)}],\"Version\":\"2012-10-17\"}"
  trust_json       = var.auth_mode == "irsa" ? jsonencode(local.irsa_trust) : jsonencode(local.pod_identity_trust)
}

resource "aws_iam_role" "this" {
  name                 = var.name
  description          = "aether-node pods (${var.namespace}/${var.service_account}) via ${var.auth_mode}"
  assume_role_policy   = local.trust_json
  permissions_boundary = var.permissions_boundary_arn
  max_session_duration = 3600
  tags                 = var.tags
}

resource "aws_iam_role_policy" "tables" {
  name   = "aether-tables"
  role   = aws_iam_role.this.id
  policy = local.permissions_json
}

resource "aws_eks_pod_identity_association" "this" {
  count = var.auth_mode == "pod_identity" ? 1 : 0

  cluster_name    = var.cluster_name
  namespace       = var.namespace
  service_account = var.service_account
  role_arn        = aws_iam_role.this.arn
  tags            = var.tags
}
