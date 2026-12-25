# Offline: a mock provider, plan only. Nothing reaches AWS and no credentials are needed.
mock_provider "aws" {}

# A secret version's id is computed by AWS; fix it at plan time so the cache's token version
# (derived from it) can be asserted. version_id is all the override sets: the secret's ARN stays
# unknown at plan, so the ephemeral read of the token is deferred to apply, as it is for real.
override_resource {
  target          = aws_secretsmanager_secret_version.auth[0]
  override_during = plan
  values = {
    version_id = "11111111-1111-4111-8111-111111111111"
  }
}

variables {
  name                       = "aether-fanout"
  vpc_id                     = "vpc-0123456789abcdef0"
  subnet_ids                 = ["subnet-0aaaaaaaaaaaaaaa1", "subnet-0bbbbbbbbbbbbbbb2", "subnet-0ccccccccccccccc3"]
  allowed_security_group_ids = ["sg-0123456789abcdef0"]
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
    condition = (aws_elasticache_replication_group.this[0].auth_token == null &&
      aws_elasticache_replication_group.this[0].auth_token_wo_version == parseint(substr(sha256("11111111-1111-4111-8111-111111111111"), 0, 7), 16) &&
    aws_elasticache_replication_group.this[0].auth_token_update_strategy == "ROTATE")
    error_message = "AUTH must be set write-only (never in state, no plain auth_token), re-sent for each new secret version, and rotated without a gap."
  }

  assert {
    condition = (length(aws_secretsmanager_secret.auth) == 1 &&
      aws_secretsmanager_secret.auth[0].name == "aether-fanout/valkey-auth-token" &&
      aws_secretsmanager_secret.auth[0].recovery_window_in_days == 0 &&
      aws_secretsmanager_secret_version.auth[0].secret_string == null &&
    aws_secretsmanager_secret_version.auth[0].secret_string_wo_version == 1)
    error_message = "The token lives in Secrets Manager, written write-only at version 1, with no recovery window (turning the cache off and on again must not hit a reserved name)."
  }

  assert {
    condition = (aws_elasticache_replication_group.this[0].node_type == "cache.m7g.large" &&
    aws_elasticache_replication_group.this[0].num_cache_clusters == 2)
    error_message = "Default size must stay the costed one: cache.m7g.large primary + 1 replica (≈ $192/mo)."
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

  assert {
    condition = (aws_elasticache_replication_group.this[0].cluster_mode == "disabled" &&
    aws_elasticache_replication_group.this[0].num_cache_clusters == 1 + var.replicas)
    error_message = "Cluster mode must be off: one primary endpoint, sized by num_cache_clusters (no shards / num_node_groups)."
  }
}

run "serverless_alternative" {
  command = plan

  module {
    source = "./modules/redis"
  }

  variables {
    deployment                 = "serverless"
    serverless_client_verified = true
    serverless_user_group_id   = "aether-fanout-users"
  }

  assert {
    condition = (length(aws_elasticache_serverless_cache.this) == 1 &&
      length(aws_elasticache_replication_group.this) == 0 &&
      length(aws_elasticache_parameter_group.this) == 0 &&
      length(aws_elasticache_subnet_group.this) == 0 &&
    length(aws_secretsmanager_secret.auth) == 0)
    error_message = "deployment = serverless creates only the Serverless cache and its security group (it has no AUTH token)."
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

  assert {
    condition     = aws_elasticache_serverless_cache.this[0].user_group_id == "aether-fanout-users"
    error_message = "Serverless has no AUTH token, so its RBAC user group must be attached."
  }
}

run "serverless_needs_a_user_group" {
  command = plan

  module {
    source = "./modules/redis"
  }

  variables {
    deployment                 = "serverless"
    serverless_client_verified = true
  }

  expect_failures = [var.serverless_user_group_id]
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

# A plan shows the rules the module declares, but no assertion can enumerate "every rule of a type",
# so an extra rule (say 6379 from 0.0.0.0/0) would pass the run above. Check the module's source:
# the only network rules it may declare are the security-group-referencing ingress rules.
run "no_other_network_rules_in_the_module" {
  command = plan

  module {
    source = "./modules/redis"
  }

  assert {
    condition = length(aws_vpc_security_group_ingress_rule.clients) == length(var.allowed_security_group_ids) && length(regexall(
      "cidr_ipv4|cidr_ipv6|cidr_blocks|prefix_list_id|0\\.0\\.0\\.0/0|::/0|aws_security_group_rule|aws_vpc_security_group_egress_rule|(?m)^\\s*(ingress|egress)\\s*\\{",
      join("\n", [for f in fileset("modules/redis", "*.tf") : file("modules/redis/${f}")])
    )) == 0
    error_message = "modules/redis may declare no CIDR, prefix-list, egress or inline rule: only ingress from the node security groups."
  }

  assert {
    condition = length(aws_vpc_security_group_ingress_rule.clients) >= 1 && length(regexall(
      "resource\\s+\"aws_vpc_security_group_ingress_rule\"",
      join("\n", [for f in fileset("modules/redis", "*.tf") : file("modules/redis/${f}")])
    )) == 1
    error_message = "modules/redis declares exactly one ingress rule resource (the per-security-group rule)."
  }
}

run "rejects_a_cidr_as_a_security_group" {
  command = plan

  module {
    source = "./modules/redis"
  }

  variables {
    allowed_security_group_ids = ["10.0.0.0/8"]
  }

  expect_failures = [var.allowed_security_group_ids]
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

run "token_rotation_bumps_both_writes" {
  command = plan

  module {
    source = "./modules/redis"
  }

  variables {
    auth_token_version = 2
  }

  # A bumped secret_string_wo_version replaces the secret version (aws provider: write-only changes
  # force a new version, with a new version_id), and the cache's token version follows that id.
  assert {
    condition = (aws_secretsmanager_secret_version.auth[0].secret_string_wo_version == 2 &&
    aws_elasticache_replication_group.this[0].auth_token_wo_version == parseint(substr(sha256(aws_secretsmanager_secret_version.auth[0].version_id), 0, 7), 16))
    error_message = "Rotation must write a new token to the secret and re-send the cache that secret version's token in the same apply."
  }
}

run "cache_is_resent_the_token_for_every_new_secret_version" {
  command = plan

  module {
    source = "./modules/redis"
  }

  override_resource {
    target          = aws_secretsmanager_secret_version.auth[0]
    override_during = plan
    values = {
      version_id = "22222222-2222-4222-8222-222222222222"
    }
  }

  assert {
    condition = (aws_elasticache_replication_group.this[0].auth_token_wo_version == parseint(substr(sha256("22222222-2222-4222-8222-222222222222"), 0, 7), 16) &&
    aws_elasticache_replication_group.this[0].auth_token_wo_version != parseint(substr(sha256("11111111-1111-4111-8111-111111111111"), 0, 7), 16))
    error_message = "A new secret version (rotation, or the version recreated on its own) must change the cache's token version, so the cache is re-sent the token."
  }
}

# The token is write-only, so no plan or state shows which value reaches the cache. Check the
# module's source instead: the cache reads the secret version it just wrote, and the generated
# value goes to the secret only.
run "the_cache_token_has_one_source" {
  command = plan

  module {
    source = "./modules/redis"
  }

  assert {
    condition     = aws_elasticache_replication_group.this[0].auth_token == null && can(regex("auth_token_wo\\s*=\\s*ephemeral\\.aws_secretsmanager_secret_version\\.auth\\[0\\]\\.secret_string\\s", file("modules/redis/main.tf")))
    error_message = "The cache's auth_token_wo must be read from the secret (ephemeral aws_secretsmanager_secret_version), not generated separately."
  }

  assert {
    condition     = length(aws_secretsmanager_secret_version.auth) == 1 && can(regex("ephemeral\\s+\"aws_secretsmanager_secret_version\"\\s+\"auth\"\\s*\\{[^}]*version_id\\s*=\\s*aws_secretsmanager_secret_version\\.auth\\[0\\]\\.version_id\\s", file("modules/redis/main.tf")))
    error_message = "The ephemeral read must be pinned to the secret version just written; unpinned, it can read the previous token during a rotation."
  }

  assert {
    condition = (aws_secretsmanager_secret_version.auth[0].secret_string == null &&
      length(regexall("ephemeral\\.random_password\\.auth", file("modules/redis/main.tf"))) == 1 &&
    can(regex("secret_string_wo\\s*=\\s*ephemeral\\.random_password\\.auth\\[0\\]\\.result\\s", file("modules/redis/main.tf"))))
    error_message = "The generated token may feed only the secret (secret_string_wo); a second sink can diverge from it."
  }

  # The cache gets the token at apply time only (read back from the secret), so the provider's own
  # 16-128 check never sees it at plan: check the generator's settings in the source instead.
  assert {
    condition = (length(aws_secretsmanager_secret_version.auth) == 1 &&
      tonumber(regex("ephemeral\\s+\"random_password\"\\s+\"auth\"\\s*\\{[^}]*\\blength\\s*=\\s*([0-9]+)", file("modules/redis/main.tf"))[0]) >= 16 &&
      tonumber(regex("ephemeral\\s+\"random_password\"\\s+\"auth\"\\s*\\{[^}]*\\blength\\s*=\\s*([0-9]+)", file("modules/redis/main.tf"))[0]) <= 128 &&
    can(regex("ephemeral\\s+\"random_password\"\\s+\"auth\"\\s*\\{[^}]*\\bspecial\\s*=\\s*false", file("modules/redis/main.tf"))))
    error_message = "The AUTH token must be 16-128 characters (ElastiCache's limit) and alphanumeric (special = false: nothing to escape in a rediss:// URL, and ElastiCache allows only a few symbols)."
  }
}

run "rejects_a_fractional_token_version" {
  command = plan

  module {
    source = "./modules/redis"
  }

  variables {
    auth_token_version = 1.5
  }

  expect_failures = [var.auth_token_version]
}

run "serverless_is_refused_with_the_current_client" {
  command = plan

  module {
    source = "./modules/redis"
  }

  variables {
    deployment               = "serverless"
    serverless_user_group_id = "aether-fanout-users"
  }

  expect_failures = [var.deployment]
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
