# Offline: a mock provider, plan only. Nothing reaches AWS and no credentials are needed.
mock_provider "aws" {}

variables {
  name                       = "aether-fanout"
  vpc_id                     = "vpc-0123456789abcdef0"
  subnet_ids                 = ["subnet-0aaaaaaaaaaaaaaa1", "subnet-0bbbbbbbbbbbbbbb2", "subnet-0ccccccccccccccc3"]
  allowed_security_group_ids = ["sg-0123456789abcdef0"]
  auth_token                 = "placeholder-token-not-a-secret-0123"
}

run "node_valkey_cluster_off_multi_az_tls" {
  command = plan

  module {
    source = "./modules/redis"
  }

  assert {
    condition     = length(aws_elasticache_replication_group.this) == 1 && length(aws_elasticache_serverless_cache.this) == 0
    error_message = "The default deployment is one node-based replication group and no Serverless cache."
  }

  assert {
    condition = (aws_elasticache_replication_group.this[0].engine == "valkey" &&
    aws_elasticache_replication_group.this[0].cluster_mode == "disabled")
    error_message = "Valkey with cluster mode off: the node's go-redis client is a non-cluster client (docs/09-cost.md §4 #2)."
  }

  assert {
    condition = (aws_elasticache_replication_group.this[0].automatic_failover_enabled &&
    aws_elasticache_replication_group.this[0].multi_az_enabled)
    error_message = "The cache must be Multi-AZ with automatic failover (design Q6)."
  }

  assert {
    condition = (aws_elasticache_replication_group.this[0].transit_encryption_enabled &&
      aws_elasticache_replication_group.this[0].transit_encryption_mode == "required" &&
    aws_elasticache_replication_group.this[0].at_rest_encryption_enabled)
    error_message = "The cache must require TLS and encrypt at rest."
  }

  assert {
    condition     = aws_elasticache_replication_group.this[0].auth_token == var.auth_token
    error_message = "The cache must require the AUTH token."
  }

  assert {
    condition = (aws_elasticache_replication_group.this[0].node_type == "cache.t4g.small" &&
    aws_elasticache_replication_group.this[0].num_cache_clusters == 2)
    error_message = "Default size must stay the costed one: cache.t4g.small primary + 1 replica (≈ $48/mo)."
  }

  assert {
    condition     = aws_elasticache_replication_group.this[0].snapshot_retention_limit == 0
    error_message = "The cache is an accelerator, never truth: no backups to restore stale state from."
  }
}

run "eviction_disabled_and_cluster_off" {
  command = plan

  module {
    source = "./modules/redis"
  }

  assert {
    condition = { for p in aws_elasticache_parameter_group.this[0].parameter : p.name => p.value } == {
      "cluster-enabled"  = "no"
      "maxmemory-policy" = "noeviction"
    }
    error_message = "The parameter group must keep cluster mode off and disable eviction (design Q10)."
  }

  assert {
    condition     = aws_elasticache_parameter_group.this[0].family == "valkey8"
    error_message = "Parameter group family must match the Valkey 8.x engine."
  }
}

run "serverless_alternative" {
  command = plan

  module {
    source = "./modules/redis"
  }

  variables {
    deployment = "serverless"
    auth_token = null
  }

  assert {
    condition = (length(aws_elasticache_serverless_cache.this) == 1 &&
      length(aws_elasticache_replication_group.this) == 0 &&
      length(aws_elasticache_parameter_group.this) == 0 &&
    length(aws_elasticache_subnet_group.this) == 0)
    error_message = "deployment = serverless creates only the Serverless cache (and its security group)."
  }

  assert {
    condition = (aws_elasticache_serverless_cache.this[0].engine == "valkey" &&
    aws_elasticache_serverless_cache.this[0].major_engine_version == "8")
    error_message = "Serverless must be Valkey 8."
  }

  assert {
    condition = (aws_elasticache_serverless_cache.this[0].cache_usage_limits[0].data_storage[0].maximum == 1 &&
    aws_elasticache_serverless_cache.this[0].cache_usage_limits[0].ecpu_per_second[0].maximum == 5000)
    error_message = "Serverless must carry hard usage caps so the bill is bounded."
  }

  assert {
    condition     = aws_elasticache_serverless_cache.this[0].snapshot_retention_limit == 0
    error_message = "The cache is an accelerator, never truth: no backups."
  }

  assert {
    condition     = toset(aws_elasticache_serverless_cache.this[0].subnet_ids) == toset(var.subnet_ids)
    error_message = "Serverless endpoints go in the given private subnets."
  }
}

run "reachable_only_from_the_node_security_groups" {
  command = plan

  module {
    source = "./modules/redis"
  }

  variables {
    allowed_security_group_ids = ["sg-0123456789abcdef0", "sg-0fedcba9876543210"]
  }

  assert {
    condition = alltrue([for r in aws_vpc_security_group_ingress_rule.clients :
      r.cidr_ipv4 == null && r.cidr_ipv6 == null && r.prefix_list_id == null &&
      r.from_port == 6379 && r.to_port == 6379 && r.ip_protocol == "tcp"
    ])
    error_message = "Ingress must be the cache port from security groups only: no CIDR, no public access."
  }

  assert {
    condition     = toset([for r in aws_vpc_security_group_ingress_rule.clients : r.referenced_security_group_id]) == toset(var.allowed_security_group_ids)
    error_message = "Every allowed security group, and only those, gets an ingress rule."
  }
}

run "rejects_fewer_than_three_subnets" {
  command = plan

  module {
    source = "./modules/redis"
  }

  variables {
    subnet_ids = ["subnet-0aaaaaaaaaaaaaaa1", "subnet-0bbbbbbbbbbbbbbb2"]
  }

  expect_failures = [var.subnet_ids]
}

run "rejects_an_auth_token_with_illegal_characters" {
  command = plan

  module {
    source = "./modules/redis"
  }

  variables {
    auth_token = "has@at-and/slash-0123456789"
  }

  expect_failures = [var.auth_token]
}

run "rejects_a_short_auth_token" {
  command = plan

  module {
    source = "./modules/redis"
  }

  variables {
    auth_token = "short-token"
  }

  expect_failures = [var.auth_token]
}

run "node_deployment_needs_a_token" {
  command = plan

  module {
    source = "./modules/redis"
  }

  variables {
    auth_token = null
  }

  expect_failures = [var.auth_token]
}

run "rejects_a_missing_vpc" {
  command = plan

  module {
    source = "./modules/redis"
  }

  variables {
    vpc_id = null
  }

  expect_failures = [var.vpc_id]
}

run "rejects_zero_replicas" {
  command = plan

  module {
    source = "./modules/redis"
  }

  variables {
    replicas = 0
  }

  expect_failures = [var.replicas]
}

run "rejects_a_redis_7_engine" {
  command = plan

  module {
    source = "./modules/redis"
  }

  variables {
    engine_version = "7.1"
  }

  expect_failures = [var.engine_version]
}

run "rejects_an_unknown_deployment" {
  command = plan

  module {
    source = "./modules/redis"
  }

  variables {
    deployment = "cluster"
  }

  expect_failures = [var.deployment]
}
