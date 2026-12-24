# Offline: a mock provider, plan only. Nothing reaches AWS and no credentials are needed.
# override_during = plan makes the mocked computed values (ARNs, the Redis endpoint) visible at plan.
mock_provider "aws" {
  override_during = plan

  mock_resource "aws_elasticache_replication_group" {
    defaults = {
      configuration_endpoint_address = "clustercfg.aether-fanout.example.aps1.cache.amazonaws.com"
    }
  }
}

variables {
  environment           = "test"
  eks_oidc_provider_arn = "arn:aws:iam::123456789012:oidc-provider/oidc.eks.ap-south-1.amazonaws.com/id/EXAMPLED539D4633E53DE1B71EXAMPLE"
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

  assert {
    condition     = length(output.dynamodb_table_arns) == 4
    error_message = "The root must expose all four tables (the node role is granted exactly these)."
  }
}

run "redis_is_off_by_default" {
  command = plan

  assert {
    condition     = output.redis_addr == "" && output.redis_security_group_id == null
    error_message = "With redis_enabled unset there must be no Redis (it costs ≈ $230/mo and the node is correct without it)."
  }
}

run "redis_enabled_feeds_the_node_config" {
  command = plan

  variables {
    redis_enabled           = true
    vpc_id                  = "vpc-0123456789abcdef0"
    private_subnet_ids      = ["subnet-0aaaaaaaaaaaaaaa1", "subnet-0bbbbbbbbbbbbbbb2", "subnet-0ccccccccccccccc3"]
    node_security_group_ids = ["sg-0123456789abcdef0"]
    redis_auth_token        = "placeholder-token-not-a-secret-0123"
  }

  assert {
    condition     = output.node_config["AETHER_REDIS_ADDR"] == "clustercfg.aether-fanout.example.aps1.cache.amazonaws.com:6379"
    error_message = "With Redis on, AETHER_REDIS_ADDR must be the configuration endpoint host:port."
  }
}

run "redis_enabled_needs_a_token" {
  command = plan

  variables {
    redis_enabled           = true
    vpc_id                  = "vpc-0123456789abcdef0"
    private_subnet_ids      = ["subnet-0aaaaaaaaaaaaaaa1", "subnet-0bbbbbbbbbbbbbbb2", "subnet-0ccccccccccccccc3"]
    node_security_group_ids = ["sg-0123456789abcdef0"]
  }

  expect_failures = [var.redis_auth_token]
}

run "redis_enabled_needs_a_vpc" {
  command = plan

  variables {
    redis_enabled           = true
    private_subnet_ids      = ["subnet-0aaaaaaaaaaaaaaa1", "subnet-0bbbbbbbbbbbbbbb2", "subnet-0ccccccccccccccc3"]
    node_security_group_ids = ["sg-0123456789abcdef0"]
    redis_auth_token        = "placeholder-token-not-a-secret-0123"
  }

  expect_failures = [var.vpc_id]
}

run "rejects_a_bad_environment_name" {
  command = plan

  variables {
    environment = "Prod Env"
  }

  expect_failures = [var.environment]
}
