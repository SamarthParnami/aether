# Offline: a mock provider, plan only. Nothing reaches AWS and no credentials are needed.
# The table ARNs (and the Redis endpoint) are overridden at plan time with distinct, realistic
# values, so these runs prove the root wires each table (and the KMS key, namespace, service
# account, auth mode and Redis) through, not just that the modules work on their own.
mock_provider "aws" {
  override_during = plan

  mock_resource "aws_elasticache_serverless_cache" {
    defaults = {
      endpoint = [{ address = "aether-fanout.serverless.example.aps1.cache.amazonaws.com", port = 6379 }]
    }
  }

  mock_resource "aws_elasticache_replication_group" {
    defaults = {
      primary_endpoint_address = "master.aether-fanout.example.aps1.cache.amazonaws.com"
    }
  }
}

override_resource {
  target          = module.fanout_redis[0].aws_secretsmanager_secret.auth[0]
  override_during = plan
  values          = { arn = "arn:aws:secretsmanager:ap-south-1:123456789012:secret:aether-fanout/valkey-auth-token-AbCdEf" }
}

override_resource {
  target          = module.dynamodb.aws_dynamodb_table.this["log"]
  override_during = plan
  values          = { arn = "arn:aws:dynamodb:ap-south-1:123456789012:table/aether-log" }
}

override_resource {
  target          = module.dynamodb.aws_dynamodb_table.this["snapshots"]
  override_during = plan
  values          = { arn = "arn:aws:dynamodb:ap-south-1:123456789012:table/aether-snapshots" }
}

override_resource {
  target          = module.dynamodb.aws_dynamodb_table.this["leases"]
  override_during = plan
  values          = { arn = "arn:aws:dynamodb:ap-south-1:123456789012:table/aether-leases" }
}

override_resource {
  target          = module.dynamodb.aws_dynamodb_table.this["members"]
  override_during = plan
  values          = { arn = "arn:aws:dynamodb:ap-south-1:123456789012:table/aether-members" }
}

override_resource {
  target          = module.dynamodb_endpoint[0].aws_vpc_endpoint.dynamodb
  override_during = plan
  values          = { id = "vpce-0c0ea7ed000000000" }
}

variables {
  environment             = "test"
  allowed_account_ids     = ["123456789012"]
  vpc_id                  = "vpc-0123456789abcdef0"
  private_route_table_ids = ["rtb-0aaaaaaaaaaaaaaa1", "rtb-0bbbbbbbbbbbbbbb2", "rtb-0ccccccccccccccc3"]
  eks_oidc_provider_arn   = "arn:aws:iam::123456789012:oidc-provider/oidc.eks.ap-south-1.amazonaws.com/id/EXAMPLED539D4633E53DE1B71EXAMPLE"
}

run "node_config_uses_contract_names" {
  command = plan

  assert {
    condition = output.node_config == {
      AETHER_STORE                     = "dynamodb"
      AWS_REGION                       = "ap-south-1"
      AETHER_DYNAMODB_LOG_TABLE        = "aether-log"
      AETHER_DYNAMODB_SNAPSHOT_TABLE   = "aether-snapshots"
      AETHER_DYNAMODB_LEASE_TABLE      = "aether-leases"
      AETHER_DYNAMODB_MEMBERSHIP_TABLE = "aether-members"
      AETHER_REDIS_ADDR                = ""
    }
    error_message = "node_config must carry the NODE-CONTRACT env names and default table names, and no Redis by default."
  }
}

run "redis_is_off_by_default" {
  command = plan

  assert {
    condition     = output.redis_auth_secret_arn == null && !strcontains(output.node_role_policy, "secretsmanager")
    error_message = "With the cache off there is no AUTH secret and no Secrets Manager grant."
  }

  assert {
    condition     = output.redis_addr == "" && output.redis_security_group_id == null
    error_message = "With redis_enabled unset there must be no cache (the node is correct without it, and today it buys nothing)."
  }
}

run "redis_enabled_feeds_the_node_config" {
  command = plan

  variables {
    redis_enabled           = true
    vpc_id                  = "vpc-0123456789abcdef0"
    private_subnet_ids      = ["subnet-0aaaaaaaaaaaaaaa1", "subnet-0bbbbbbbbbbbbbbb2", "subnet-0ccccccccccccccc3"]
    node_security_group_ids = ["sg-0123456789abcdef0"]
  }

  assert {
    condition     = output.node_config["AETHER_REDIS_ADDR"] == "master.aether-fanout.example.aps1.cache.amazonaws.com:6379"
    error_message = "With the cache on, AETHER_REDIS_ADDR must be the primary endpoint host:port (cluster mode off)."
  }
}

run "redis_root_defaults_reach_the_cache" {
  command = plan

  variables {
    redis_enabled           = true
    vpc_id                  = "vpc-0123456789abcdef0"
    private_subnet_ids      = ["subnet-0aaaaaaaaaaaaaaa1", "subnet-0bbbbbbbbbbbbbbb2", "subnet-0ccccccccccccccc3"]
    node_security_group_ids = ["sg-0123456789abcdef0"]
  }

  assert {
    condition     = module.fanout_redis[0].node_type == "cache.m7g.large"
    error_message = "The root default node type must be cache.m7g.large: cache.t4g.small runs out of CPU credits and is for dev/staging only."
  }

  assert {
    condition     = module.fanout_redis[0].auth_token_version == 1
    error_message = "The first apply must use AUTH token version 1."
  }

  assert {
    condition     = module.fanout_redis[0].cache_nodes == 2
    error_message = "The costed default is one primary + one replica (Multi-AZ failover needs the replica)."
  }
}

run "redis_root_overrides_reach_the_cache" {
  command = plan

  variables {
    redis_enabled            = true
    redis_node_type          = "cache.r7g.large"
    redis_auth_token_version = 2
    redis_replicas           = 2
    vpc_id                   = "vpc-0123456789abcdef0"
    private_subnet_ids       = ["subnet-0aaaaaaaaaaaaaaa1", "subnet-0bbbbbbbbbbbbbbb2", "subnet-0ccccccccccccccc3"]
    node_security_group_ids  = ["sg-0123456789abcdef0"]
  }

  assert {
    condition     = module.fanout_redis[0].node_type == "cache.r7g.large"
    error_message = "redis_node_type must reach the replication group."
  }

  assert {
    condition     = module.fanout_redis[0].auth_token_version == 2
    error_message = "redis_auth_token_version must reach the cache, or bumping it never rotates the token."
  }

  assert {
    condition     = module.fanout_redis[0].cache_nodes == 3
    error_message = "redis_replicas must reach the replication group (1 primary + 2 replicas)."
  }
}

run "redis_auth_secret_reaches_the_node_role" {
  command = plan

  variables {
    redis_enabled           = true
    private_subnet_ids      = ["subnet-0aaaaaaaaaaaaaaa1", "subnet-0bbbbbbbbbbbbbbb2", "subnet-0ccccccccccccccc3"]
    node_security_group_ids = ["sg-0123456789abcdef0"]
    vpc_id                  = "vpc-0123456789abcdef0"
  }

  assert {
    condition     = output.redis_auth_secret_arn == "arn:aws:secretsmanager:ap-south-1:123456789012:secret:aether-fanout/valkey-auth-token-AbCdEf"
    error_message = "redis_auth_secret_arn must be the module's Secrets Manager secret."
  }

  assert {
    condition = jsonencode([for st in jsondecode(output.node_role_policy).Statement : st if st.Sid == "AetherRedisAuthSecret"]) == jsonencode([{
      Action   = ["secretsmanager:DescribeSecret", "secretsmanager:GetSecretValue"]
      Effect   = "Allow"
      Resource = ["arn:aws:secretsmanager:ap-south-1:123456789012:secret:aether-fanout/valkey-auth-token-AbCdEf"]
      Sid      = "AetherRedisAuthSecret"
    }])
    error_message = "With the cache on, the pods may read exactly its AUTH secret, and nothing else in Secrets Manager."
  }
}

run "serverless_redis_is_refused_with_the_current_client" {
  command = plan

  variables {
    redis_enabled           = true
    redis_deployment        = "serverless"
    vpc_id                  = "vpc-0123456789abcdef0"
    private_subnet_ids      = ["subnet-0aaaaaaaaaaaaaaa1", "subnet-0bbbbbbbbbbbbbbb2", "subnet-0ccccccccccccccc3"]
    node_security_group_ids = ["sg-0123456789abcdef0"]
  }

  expect_failures = [var.redis_serverless_client_verified]
}

run "requires_a_vpc" {
  command = plan

  variables {
    vpc_id = null
  }

  expect_failures = [var.vpc_id]
}

run "serverless_redis_has_no_token" {
  command = plan

  variables {
    redis_enabled                    = true
    redis_deployment                 = "serverless"
    redis_serverless_client_verified = true
    redis_serverless_user_group_id   = "aether-fanout-users"
    vpc_id                           = "vpc-0123456789abcdef0"
    private_subnet_ids               = ["subnet-0aaaaaaaaaaaaaaa1", "subnet-0bbbbbbbbbbbbbbb2", "subnet-0ccccccccccccccc3"]
    node_security_group_ids          = ["sg-0123456789abcdef0"]
  }

  assert {
    condition     = output.node_config["AETHER_REDIS_ADDR"] == "aether-fanout.serverless.example.aps1.cache.amazonaws.com:6379"
    error_message = "With Serverless, AETHER_REDIS_ADDR must be the Serverless endpoint host:port."
  }

  assert {
    condition     = output.redis_auth_secret_arn == null && !strcontains(output.node_role_policy, "secretsmanager")
    error_message = "Serverless has no AUTH token, so no secret and no Secrets Manager grant."
  }
}

run "dynamodb_endpoint_is_created_by_default" {
  command = plan

  assert {
    condition     = length(module.dynamodb_endpoint) == 1 && length(data.aws_vpc_endpoint.existing_dynamodb) == 0
    error_message = "Without an existing endpoint id the root must create the DynamoDB gateway endpoint."
  }

  assert {
    condition     = toset(module.dynamodb_endpoint[0].route_table_ids) == toset(var.private_route_table_ids)
    error_message = "The endpoint must be attached to every private route table given."
  }

  assert {
    condition     = module.dynamodb_endpoint[0].service_name == "com.amazonaws.ap-south-1.dynamodb"
    error_message = "The endpoint must serve DynamoDB in var.region."
  }

  assert {
    condition     = output.dynamodb_vpc_endpoint_id == "vpce-0c0ea7ed000000000"
    error_message = "dynamodb_vpc_endpoint_id must be the created endpoint."
  }
}

run "dynamodb_endpoint_is_mandatory" {
  command = plan

  variables {
    private_route_table_ids = []
  }

  expect_failures = [var.private_route_table_ids]
}

run "existing_dynamodb_endpoint_is_reused" {
  command = plan

  variables {
    private_route_table_ids           = ["rtb-0aaaaaaaaaaaaaaa1"]
    existing_dynamodb_vpc_endpoint_id = "vpce-0e1157140000000ab"
  }

  override_data {
    target = data.aws_vpc_endpoint.existing_dynamodb[0]
    values = {
      id                = "vpce-0e1157140000000ab"
      vpc_endpoint_type = "Gateway"
      service_name      = "com.amazonaws.ap-south-1.dynamodb"
      vpc_id            = "vpc-0123456789abcdef0"
      route_table_ids   = ["rtb-0aaaaaaaaaaaaaaa1", "rtb-0ffffffffffffff99"]
    }
  }

  assert {
    condition     = length(module.dynamodb_endpoint) == 0
    error_message = "With an existing endpoint the root must not create a second one (a route table takes one per service)."
  }

  assert {
    condition     = output.dynamodb_vpc_endpoint_id == "vpce-0e1157140000000ab"
    error_message = "dynamodb_vpc_endpoint_id must be the existing endpoint."
  }
}

run "existing_endpoint_for_another_service_is_rejected" {
  command = plan

  # All three private route tables, the right VPC and type: only the service is wrong. (With one
  # route table this run also failed the coverage check, which hid a missing service check.)

  variables {
    existing_dynamodb_vpc_endpoint_id = "vpce-0e1157140000000ab"
  }

  override_data {
    target = data.aws_vpc_endpoint.existing_dynamodb[0]
    values = {
      id                = "vpce-0e1157140000000ab"
      vpc_endpoint_type = "Gateway"
      service_name      = "com.amazonaws.ap-south-1.s3"
      vpc_id            = "vpc-0123456789abcdef0"
      route_table_ids   = ["rtb-0aaaaaaaaaaaaaaa1", "rtb-0bbbbbbbbbbbbbbb2", "rtb-0ccccccccccccccc3"]
    }
  }

  expect_failures = [data.aws_vpc_endpoint.existing_dynamodb[0]]
}

run "existing_interface_endpoint_is_rejected" {
  command = plan

  variables {
    existing_dynamodb_vpc_endpoint_id = "vpce-0e1157140000000ab"
  }

  override_data {
    target = data.aws_vpc_endpoint.existing_dynamodb[0]
    values = {
      id                = "vpce-0e1157140000000ab"
      vpc_endpoint_type = "Interface"
      service_name      = "com.amazonaws.ap-south-1.dynamodb"
      vpc_id            = "vpc-0123456789abcdef0"
      route_table_ids   = []
    }
  }

  expect_failures = [data.aws_vpc_endpoint.existing_dynamodb[0]]
}

run "existing_endpoint_missing_a_private_route_table_is_rejected" {
  command = plan

  variables {
    existing_dynamodb_vpc_endpoint_id = "vpce-0e1157140000000ab"
  }

  # The file's three private route tables; the endpoint covers only the first.
  override_data {
    target = data.aws_vpc_endpoint.existing_dynamodb[0]
    values = {
      id                = "vpce-0e1157140000000ab"
      vpc_endpoint_type = "Gateway"
      service_name      = "com.amazonaws.ap-south-1.dynamodb"
      vpc_id            = "vpc-0123456789abcdef0"
      route_table_ids   = ["rtb-0aaaaaaaaaaaaaaa1"]
    }
  }

  expect_failures = [data.aws_vpc_endpoint.existing_dynamodb[0]]
}

run "existing_endpoint_needs_the_private_route_tables" {
  command = plan

  variables {
    private_route_table_ids           = []
    existing_dynamodb_vpc_endpoint_id = "vpce-0e1157140000000ab"
  }

  override_data {
    target = data.aws_vpc_endpoint.existing_dynamodb[0]
    values = {
      id                = "vpce-0e1157140000000ab"
      vpc_endpoint_type = "Gateway"
      service_name      = "com.amazonaws.ap-south-1.dynamodb"
      vpc_id            = "vpc-0123456789abcdef0"
      route_table_ids   = ["rtb-0aaaaaaaaaaaaaaa1"]
    }
  }

  expect_failures = [var.private_route_table_ids]
}

run "existing_interface_endpoint_with_route_tables_is_rejected" {
  command = plan

  variables {
    existing_dynamodb_vpc_endpoint_id = "vpce-0e1157140000000ab"
  }

  # Everything else right, including all three route tables: only the type is wrong.
  override_data {
    target = data.aws_vpc_endpoint.existing_dynamodb[0]
    values = {
      id                = "vpce-0e1157140000000ab"
      vpc_endpoint_type = "Interface"
      service_name      = "com.amazonaws.ap-south-1.dynamodb"
      vpc_id            = "vpc-0123456789abcdef0"
      route_table_ids   = ["rtb-0aaaaaaaaaaaaaaa1", "rtb-0bbbbbbbbbbbbbbb2", "rtb-0ccccccccccccccc3"]
    }
  }

  expect_failures = [data.aws_vpc_endpoint.existing_dynamodb[0]]
}

run "existing_gateway_endpoint_without_route_tables_is_rejected" {
  command = plan

  variables {
    existing_dynamodb_vpc_endpoint_id = "vpce-0e1157140000000ab"
  }

  override_data {
    target = data.aws_vpc_endpoint.existing_dynamodb[0]
    values = {
      id                = "vpce-0e1157140000000ab"
      vpc_endpoint_type = "Gateway"
      service_name      = "com.amazonaws.ap-south-1.dynamodb"
      vpc_id            = "vpc-0123456789abcdef0"
      route_table_ids   = []
    }
  }

  expect_failures = [data.aws_vpc_endpoint.existing_dynamodb[0]]
}

run "existing_endpoint_in_another_vpc_is_rejected" {
  command = plan

  # All three private route tables, the right service and type: only the VPC is wrong.

  variables {
    existing_dynamodb_vpc_endpoint_id = "vpce-0e1157140000000ab"
  }

  override_data {
    target = data.aws_vpc_endpoint.existing_dynamodb[0]
    values = {
      id                = "vpce-0e1157140000000ab"
      vpc_endpoint_type = "Gateway"
      service_name      = "com.amazonaws.ap-south-1.dynamodb"
      vpc_id            = "vpc-0fedcba9876543210"
      route_table_ids   = ["rtb-0aaaaaaaaaaaaaaa1", "rtb-0bbbbbbbbbbbbbbb2", "rtb-0ccccccccccccccc3"]
    }
  }

  expect_failures = [data.aws_vpc_endpoint.existing_dynamodb[0]]
}

run "every_table_is_wired_into_its_own_statement" {
  command = plan

  assert {
    condition = jsonencode([for s in jsondecode(output.node_role_policy).Statement : [s.Sid, s.Resource]]) == jsonencode([
      ["AetherLog", "arn:aws:dynamodb:ap-south-1:123456789012:table/aether-log"],
      ["AetherSnapshots", "arn:aws:dynamodb:ap-south-1:123456789012:table/aether-snapshots"],
      ["AetherLeases", "arn:aws:dynamodb:ap-south-1:123456789012:table/aether-leases"],
      ["AetherMembers", "arn:aws:dynamodb:ap-south-1:123456789012:table/aether-members"],
    ])
    error_message = "The root must hand each table's ARN to its own grant, and no KMS statement without a key."
  }
}

run "namespace_and_service_account_reach_the_trust" {
  command = plan

  variables {
    k8s_namespace       = "aether-dev"
    k8s_service_account = "aether-node-dev"
  }

  assert {
    condition = (jsondecode(output.node_role_trust).Statement[0].Condition.StringEquals[
      "oidc.eks.ap-south-1.amazonaws.com/id/EXAMPLED539D4633E53DE1B71EXAMPLE:sub"
    ] == "system:serviceaccount:aether-dev:aether-node-dev")
    error_message = "k8s_namespace and k8s_service_account must reach the IRSA subject."
  }
}

run "kms_key_reaches_the_policy" {
  command = plan

  variables {
    dynamodb_kms_key_arn = "arn:aws:kms:ap-south-1:123456789012:key/00000000-0000-0000-0000-000000000000"
  }

  assert {
    condition = jsonencode(jsondecode(output.node_role_policy).Statement[4]) == jsonencode({
      Sid      = "AetherTablesKms"
      Effect   = "Allow"
      Action   = ["kms:Decrypt", "kms:DescribeKey", "kms:Encrypt", "kms:GenerateDataKey*", "kms:ReEncrypt*"]
      Resource = ["arn:aws:kms:ap-south-1:123456789012:key/00000000-0000-0000-0000-000000000000"]
      Condition = { StringEquals = {
        "kms:ViaService"    = "dynamodb.ap-south-1.amazonaws.com"
        "kms:CallerAccount" = "123456789012"
      } }
    })
    error_message = "dynamodb_kms_key_arn must reach the node role, scoped to DynamoDB in the tables' region and account."
  }
}

run "pod_identity_mode_reaches_the_trust" {
  command = plan

  variables {
    eks_auth_mode         = "pod_identity"
    eks_oidc_provider_arn = null
    eks_cluster_name      = "aether-root-test-cluster"
  }

  assert {
    condition = jsonencode(jsondecode(output.node_role_trust).Statement[0].Condition) == jsonencode({
      StringEquals = {
        "aws:RequestTag/eks-cluster-name"           = "aether-root-test-cluster"
        "aws:RequestTag/kubernetes-namespace"       = "aether"
        "aws:RequestTag/kubernetes-service-account" = "aether-node"
      }
    })
    error_message = "eks_auth_mode, eks_cluster_name, namespace and service account must reach the Pod Identity trust."
  }
}

run "requires_allowed_account_ids" {
  command = plan

  variables {
    allowed_account_ids = []
  }

  expect_failures = [var.allowed_account_ids]
}

run "rejects_a_malformed_account_id" {
  command = plan

  variables {
    allowed_account_ids = ["12345"]
  }

  expect_failures = [var.allowed_account_ids]
}

run "rejects_a_bad_environment_name" {
  command = plan

  variables {
    environment = "Prod Env"
  }

  expect_failures = [var.environment]
}
