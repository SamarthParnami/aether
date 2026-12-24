# The IAM role the aether-node pods run as, bound to one Kubernetes service account through either
# EKS IRSA (an OIDC web-identity trust) or EKS Pod Identity. It may touch only the aether tables,
# with only the item-level actions the adapters use: no table management, no wildcards.

locals {
  # arn:aws:iam::<account>:oidc-provider/<issuer host and path>
  # (Both trust documents are evaluated whichever mode is chosen, so this must not fail on null.)
  oidc_issuer = try(split("oidc-provider/", var.oidc_provider_arn)[1], "")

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

  pod_identity_trust = {
    Version = "2012-10-17"
    Statement = [{
      Sid       = "EksPodIdentity"
      Effect    = "Allow"
      Principal = { Service = "pods.eks.amazonaws.com" }
      Action    = ["sts:AssumeRole", "sts:TagSession"]
    }]
  }

  table_statement = {
    Sid      = "AetherTablesItemAccess"
    Effect   = "Allow"
    Action   = var.dynamodb_actions
    Resource = var.table_arns
  }

  # A table under a customer-managed key also needs the key, and only through DynamoDB.
  kms_statement = {
    Sid      = "AetherTablesKms"
    Effect   = "Allow"
    Action   = ["kms:Decrypt", "kms:DescribeKey", "kms:Encrypt", "kms:GenerateDataKey*", "kms:ReEncrypt*"]
    Resource = var.kms_key_arns
    Condition = {
      StringLike = { "kms:ViaService" = "dynamodb.*.amazonaws.com" }
    }
  }

  # Encoded per branch: the alternatives have different HCL types, their JSON strings do not.
  permissions_json = (length(var.kms_key_arns) > 0
    ? jsonencode({ Version = "2012-10-17", Statement = [local.table_statement, local.kms_statement] })
    : jsonencode({ Version = "2012-10-17", Statement = [local.table_statement] })
  )
  trust_json = var.auth_mode == "irsa" ? jsonencode(local.irsa_trust) : jsonencode(local.pod_identity_trust)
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
