# Offline: a mock provider, plan only. Nothing reaches AWS and no credentials are needed.
mock_provider "aws" {}

variables {
  name              = "aether-node"
  oidc_provider_arn = "arn:aws:iam::123456789012:oidc-provider/oidc.eks.ap-south-1.amazonaws.com/id/EXAMPLED539D4633E53DE1B71EXAMPLE"
  table_arns = [
    "arn:aws:dynamodb:ap-south-1:123456789012:table/aether-log",
    "arn:aws:dynamodb:ap-south-1:123456789012:table/aether-snapshots",
    "arn:aws:dynamodb:ap-south-1:123456789012:table/aether-leases",
    "arn:aws:dynamodb:ap-south-1:123456789012:table/aether-members",
  ]
}

run "irsa_trusts_only_the_aether_service_account" {
  command = plan

  module {
    source = "./modules/node-iam"
  }

  assert {
    # jsonencode is canonical (sorted keys), so comparing encodings compares the documents.
    condition = aws_iam_role.this.assume_role_policy == jsonencode({
      Version = "2012-10-17"
      Statement = [{
        Sid       = "AetherNodeServiceAccount"
        Effect    = "Allow"
        Principal = { Federated = var.oidc_provider_arn }
        Action    = "sts:AssumeRoleWithWebIdentity"
        Condition = {
          StringEquals = {
            "oidc.eks.ap-south-1.amazonaws.com/id/EXAMPLED539D4633E53DE1B71EXAMPLE:sub" = "system:serviceaccount:aether:aether-node"
            "oidc.eks.ap-south-1.amazonaws.com/id/EXAMPLED539D4633E53DE1B71EXAMPLE:aud" = "sts.amazonaws.com"
          }
        }
    }] })
    error_message = "IRSA trust must pin the OIDC issuer, the service account subject and the STS audience."
  }

  assert {
    condition     = length(aws_eks_pod_identity_association.this) == 0
    error_message = "IRSA mode must not create a Pod Identity association."
  }
}

run "least_privilege_on_exactly_the_tables" {
  command = plan

  module {
    source = "./modules/node-iam"
  }

  assert {
    condition = aws_iam_role_policy.tables.policy == jsonencode({
      Version = "2012-10-17"
      Statement = [{
        Sid    = "AetherTablesItemAccess"
        Effect = "Allow"
        Action = [
          "dynamodb:BatchWriteItem",
          "dynamodb:ConditionCheckItem",
          "dynamodb:DeleteItem",
          "dynamodb:GetItem",
          "dynamodb:PutItem",
          "dynamodb:Query",
          "dynamodb:Scan",
          "dynamodb:TransactWriteItems",
          "dynamodb:UpdateItem",
        ]
        Resource = var.table_arns
    }] })
    error_message = "The policy must grant only the item-level actions, only on the given tables."
  }
}

run "kms_key_is_usable_only_through_dynamodb" {
  command = plan

  module {
    source = "./modules/node-iam"
  }

  variables {
    kms_key_arns = ["arn:aws:kms:ap-south-1:123456789012:key/00000000-0000-0000-0000-000000000000"]
  }

  assert {
    condition = (length(jsondecode(aws_iam_role_policy.tables.policy).Statement) == 2 &&
      jsonencode(jsondecode(aws_iam_role_policy.tables.policy).Statement[1]) == jsonencode({
        Sid       = "AetherTablesKms"
        Effect    = "Allow"
        Action    = ["kms:Decrypt", "kms:DescribeKey", "kms:Encrypt", "kms:GenerateDataKey*", "kms:ReEncrypt*"]
        Resource  = var.kms_key_arns
        Condition = { StringLike = { "kms:ViaService" = "dynamodb.*.amazonaws.com" } }
    }))
    error_message = "A CMK must be granted, scoped to calls made through DynamoDB."
  }
}

run "pod_identity_associates_the_service_account" {
  command = plan

  module {
    source = "./modules/node-iam"
  }

  variables {
    auth_mode         = "pod_identity"
    oidc_provider_arn = null
    cluster_name      = "example-cluster"
  }

  assert {
    condition = jsonencode(jsondecode(aws_iam_role.this.assume_role_policy).Statement) == jsonencode([{
      Sid       = "EksPodIdentity"
      Effect    = "Allow"
      Principal = { Service = "pods.eks.amazonaws.com" }
      Action    = ["sts:AssumeRole", "sts:TagSession"]
    }])
    error_message = "Pod Identity trust must name the EKS Pod Identity service."
  }

  assert {
    condition = (length(aws_eks_pod_identity_association.this) == 1 &&
      aws_eks_pod_identity_association.this[0].namespace == "aether" &&
    aws_eks_pod_identity_association.this[0].service_account == "aether-node")
    error_message = "Pod Identity mode must associate the aether/aether-node service account."
  }
}

run "irsa_needs_an_oidc_provider" {
  command = plan

  module {
    source = "./modules/node-iam"
  }

  variables {
    oidc_provider_arn = null
  }

  expect_failures = [var.oidc_provider_arn]
}

run "pod_identity_needs_a_cluster" {
  command = plan

  module {
    source = "./modules/node-iam"
  }

  variables {
    auth_mode = "pod_identity"
  }

  expect_failures = [var.cluster_name]
}

run "rejects_wildcard_tables" {
  command = plan

  module {
    source = "./modules/node-iam"
  }

  variables {
    table_arns = ["arn:aws:dynamodb:ap-south-1:123456789012:table/*"]
  }

  expect_failures = [var.table_arns]
}

run "rejects_wildcard_actions" {
  command = plan

  module {
    source = "./modules/node-iam"
  }

  variables {
    dynamodb_actions = ["dynamodb:*"]
  }

  expect_failures = [var.dynamodb_actions]
}
