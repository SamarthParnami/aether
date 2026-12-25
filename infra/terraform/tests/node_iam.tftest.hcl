# Offline: a mock provider, plan only. Nothing reaches AWS and no credentials are needed.
# Policies are compared as canonical JSON (jsonencode sorts keys), i.e. as whole documents.
mock_provider "aws" {}

variables {
  name              = "aether-node"
  oidc_provider_arn = "arn:aws:iam::123456789012:oidc-provider/oidc.eks.ap-south-1.amazonaws.com/id/EXAMPLED539D4633E53DE1B71EXAMPLE"
  table_arns = {
    log       = "arn:aws:dynamodb:ap-south-1:123456789012:table/aether-log"
    snapshots = "arn:aws:dynamodb:ap-south-1:123456789012:table/aether-snapshots"
    leases    = "arn:aws:dynamodb:ap-south-1:123456789012:table/aether-leases"
    members   = "arn:aws:dynamodb:ap-south-1:123456789012:table/aether-members"
  }
}

run "irsa_trusts_only_the_aether_service_account" {
  command = plan

  module {
    source = "./modules/node-iam"
  }

  assert {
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

run "least_privilege_per_table" {
  command = plan

  module {
    source = "./modules/node-iam"
  }

  assert {
    condition = aws_iam_role_policy.tables.policy == jsonencode({
      Version = "2012-10-17"
      Statement = [
        {
          Sid      = "AetherLog"
          Effect   = "Allow"
          Action   = ["dynamodb:GetItem", "dynamodb:PutItem", "dynamodb:Query", "dynamodb:UpdateItem"]
          Resource = var.table_arns["log"]
        },
        {
          Sid      = "AetherSnapshots"
          Effect   = "Allow"
          Action   = ["dynamodb:DeleteItem", "dynamodb:PutItem", "dynamodb:Query"]
          Resource = var.table_arns["snapshots"]
        },
        {
          Sid      = "AetherLeases"
          Effect   = "Allow"
          Action   = ["dynamodb:GetItem", "dynamodb:UpdateItem"]
          Resource = var.table_arns["leases"]
        },
        {
          Sid      = "AetherMembers"
          Effect   = "Allow"
          Action   = ["dynamodb:DeleteItem", "dynamodb:GetItem", "dynamodb:PutItem", "dynamodb:Scan", "dynamodb:UpdateItem"]
          Resource = var.table_arns["members"]
        },
    ] })
    error_message = "Each table must get exactly the item actions its adapter calls, on that table only."
  }

  assert {
    condition     = !strcontains(aws_iam_role_policy.tables.policy, "*") && !strcontains(aws_iam_role_policy.tables.policy, "TransactWriteItems")
    error_message = "No wildcards, and no dynamodb:TransactWriteItems (not an IAM action)."
  }

  assert {
    condition = alltrue([for s in jsondecode(aws_iam_role_policy.tables.policy).Statement :
    !contains(s.Action, "dynamodb:DeleteItem") if s.Sid == "AetherLeases" || s.Sid == "AetherLog"])
    error_message = "Nothing may delete lease rows (the fencing token) or log rows."
  }
}

# PruneSnapshots (#123) needs DeleteItem on the snapshots table. Deletes stay where an adapter
# calls them and nowhere else: never on the log (the truth) or the leases (the fencing tokens), and
# never through a broader action that also deletes (BatchWriteItem, PartiQLDelete, DeleteTable).
run "delete_is_granted_only_to_prune_snapshots_and_deregister_members" {
  command = plan

  module {
    source = "./modules/node-iam"
  }

  assert {
    condition = toset([for s in jsondecode(aws_iam_role_policy.tables.policy).Statement : s.Sid
    if contains(s.Action, "dynamodb:DeleteItem")]) == toset(["AetherSnapshots", "AetherMembers"])
    error_message = "dynamodb:DeleteItem may be granted only on the snapshots table (pruning) and the members table (Deregister)."
  }

  assert {
    condition = alltrue([for s in jsondecode(aws_iam_role_policy.tables.policy).Statement :
    s.Resource == var.table_arns["snapshots"] if s.Sid == "AetherSnapshots"])
    error_message = "The snapshot delete must be scoped to the snapshots table ARN alone (no index, no wildcard, no list)."
  }

  assert {
    condition = alltrue([for a in ["dynamodb:BatchWriteItem", "dynamodb:PartiQLDelete", "dynamodb:DeleteTable", "dynamodb:DeleteBackup"] :
    !strcontains(aws_iam_role_policy.tables.policy, a)])
    error_message = "No action that deletes beyond one item at a time: BatchWriteItem, PartiQLDelete, DeleteTable, DeleteBackup."
  }

  # The policy is built from one map, so the string literal must appear exactly twice in the module
  # and nowhere else in the configuration (a second policy or an inline grant would bypass the map).
  assert {
    condition = (length(regexall("\"dynamodb:DeleteItem\"", file("modules/node-iam/main.tf"))) == 2 &&
      sum(concat([0], [for f in setsubtract(setunion(fileset(".", "*.tf"), fileset(".", "modules/*/*.tf")), ["modules/node-iam/main.tf"]) :
      length(regexall("dynamodb:DeleteItem|dynamodb:\\*|BatchWriteItem|PartiQLDelete", file(f)))])) == 0 &&
    aws_iam_role_policy.tables.name == "aether-tables")
    error_message = "dynamodb:DeleteItem is granted only through the node-iam table map (snapshots and members), and no other file grants a delete."
  }
}

run "kms_key_is_usable_only_through_dynamodb_in_the_tables_account" {
  command = plan

  module {
    source = "./modules/node-iam"
  }

  variables {
    kms_key_arns = ["arn:aws:kms:ap-south-1:123456789012:key/00000000-0000-0000-0000-000000000000"]
  }

  assert {
    condition = (length(jsondecode(aws_iam_role_policy.tables.policy).Statement) == 5 &&
      jsonencode(jsondecode(aws_iam_role_policy.tables.policy).Statement[4]) == jsonencode({
        Sid      = "AetherTablesKms"
        Effect   = "Allow"
        Action   = ["kms:Decrypt", "kms:DescribeKey", "kms:Encrypt", "kms:GenerateDataKey*", "kms:ReEncrypt*"]
        Resource = var.kms_key_arns
        Condition = { StringEquals = {
          "kms:ViaService"    = "dynamodb.ap-south-1.amazonaws.com"
          "kms:CallerAccount" = "123456789012"
        } }
    }))
    error_message = "A CMK must be granted only via DynamoDB in the tables' region, from the tables' account."
  }
}

run "pod_identity_trusts_only_this_cluster_namespace_and_service_account" {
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
    condition = aws_iam_role.this.assume_role_policy == jsonencode({
      Version = "2012-10-17"
      Statement = [{
        Sid       = "EksPodIdentity"
        Effect    = "Allow"
        Principal = { Service = "pods.eks.amazonaws.com" }
        Action    = ["sts:AssumeRole", "sts:TagSession"]
        Condition = { StringEquals = {
          "aws:RequestTag/eks-cluster-name"           = "example-cluster"
          "aws:RequestTag/kubernetes-namespace"       = "aether"
          "aws:RequestTag/kubernetes-service-account" = "aether-node"
        } }
    }] })
    error_message = "Pod Identity trust must be conditioned on the cluster, namespace and service account session tags."
  }

  assert {
    condition = (length(aws_eks_pod_identity_association.this) == 1 &&
      aws_eks_pod_identity_association.this[0].cluster_name == "example-cluster" &&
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

run "rejects_wildcard_table_arns" {
  command = plan

  module {
    source = "./modules/node-iam"
  }

  variables {
    table_arns = {
      log       = "arn:aws:dynamodb:ap-south-1:123456789012:table/*"
      snapshots = "arn:aws:dynamodb:ap-south-1:123456789012:table/aether-snapshots"
      leases    = "arn:aws:dynamodb:ap-south-1:123456789012:table/aether-leases"
      members   = "arn:aws:dynamodb:ap-south-1:123456789012:table/aether-members"
    }
  }

  expect_failures = [var.table_arns]
}

run "rejects_a_missing_table_role" {
  command = plan

  module {
    source = "./modules/node-iam"
  }

  variables {
    table_arns = {
      log = "arn:aws:dynamodb:ap-south-1:123456789012:table/aether-log"
    }
  }

  expect_failures = [var.table_arns]
}

run "secret_grant_is_exact" {
  command = plan

  module {
    source = "./modules/node-iam"
  }

  variables {
    secret_arns = ["arn:aws:secretsmanager:ap-south-1:123456789012:secret:aether-fanout/valkey-auth-token-AbCdEf"]
  }

  assert {
    condition = jsonencode(jsondecode(aws_iam_role_policy.tables.policy).Statement[4]) == jsonencode({
      Action   = ["secretsmanager:DescribeSecret", "secretsmanager:GetSecretValue"]
      Effect   = "Allow"
      Resource = var.secret_arns
      Sid      = "AetherRedisAuthSecret"
    })
    error_message = "The pods may read exactly the given secrets: GetSecretValue + DescribeSecret, nothing else."
  }

  assert {
    condition     = length(jsondecode(aws_iam_role_policy.tables.policy).Statement) == 5
    error_message = "Four table statements plus the secret statement, and nothing more."
  }

  assert {
    condition     = jsonencode(jsondecode(aws_iam_role_policy.tables.policy)) == aws_iam_role_policy.tables.policy
    error_message = "The joined policy must be canonical JSON (what jsonencode gives)."
  }
}

run "rejects_wildcard_secret_arns" {
  command = plan

  module {
    source = "./modules/node-iam"
  }

  variables {
    secret_arns = ["arn:aws:secretsmanager:ap-south-1:123456789012:secret:*"]
  }

  expect_failures = [var.secret_arns]
}
