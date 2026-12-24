# Offline: a mock provider, plan only. Nothing reaches AWS and no credentials are needed.
mock_provider "aws" {}

variables {
  name                       = "aether-fanout"
  vpc_id                     = "vpc-0123456789abcdef0"
  subnet_ids                 = ["subnet-0aaaaaaaaaaaaaaa1", "subnet-0bbbbbbbbbbbbbbb2", "subnet-0ccccccccccccccc3"]
  allowed_security_group_ids = ["sg-0123456789abcdef0"]
  auth_token                 = "placeholder-token-not-a-secret-0123"
}

run "cluster_mode_multi_az_failover_tls" {
  command = plan

  module {
    source = "./modules/redis"
  }

  assert {
    condition     = aws_elasticache_replication_group.this.cluster_mode == "enabled"
    error_message = "Sharded pub/sub needs cluster mode."
  }

  assert {
    condition = (aws_elasticache_replication_group.this.automatic_failover_enabled &&
    aws_elasticache_replication_group.this.multi_az_enabled)
    error_message = "Redis must be Multi-AZ with automatic failover (design Q6)."
  }

  assert {
    condition = (aws_elasticache_replication_group.this.transit_encryption_enabled &&
      aws_elasticache_replication_group.this.transit_encryption_mode == "required" &&
    aws_elasticache_replication_group.this.at_rest_encryption_enabled)
    error_message = "Redis must require TLS and encrypt at rest."
  }

  assert {
    condition     = aws_elasticache_replication_group.this.auth_token == var.auth_token
    error_message = "Redis must require the AUTH token."
  }

  assert {
    condition     = aws_elasticache_replication_group.this.replicas_per_node_group >= 1
    error_message = "Failover needs at least one replica per shard."
  }

  assert {
    condition = (aws_elasticache_replication_group.this.node_type == "cache.m7g.large" &&
      aws_elasticache_replication_group.this.num_node_groups == 1 &&
    aws_elasticache_replication_group.this.replicas_per_node_group == 1)
    error_message = "Default size must stay the costed one: 1 shard x (1 primary + 1 replica) of cache.m7g.large (≈ $230/mo)."
  }

  assert {
    condition     = aws_elasticache_replication_group.this.snapshot_retention_limit == 0
    error_message = "Redis is an accelerator, never truth: no backups to restore stale state from."
  }
}

run "eviction_disabled_and_cluster_enabled" {
  command = plan

  module {
    source = "./modules/redis"
  }

  assert {
    condition = { for p in aws_elasticache_parameter_group.this.parameter : p.name => p.value } == {
      "cluster-enabled"  = "yes"
      "maxmemory-policy" = "noeviction"
    }
    error_message = "The parameter group must enable cluster mode and disable eviction (design Q10)."
  }

  assert {
    condition     = startswith(aws_elasticache_parameter_group.this.family, "redis7")
    error_message = "Parameter group family must match the 7.x engine."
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
    error_message = "Ingress must be the Redis port from security groups only: no CIDR, no public access."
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
    replicas_per_shard = 0
  }

  expect_failures = [var.replicas_per_shard]
}
