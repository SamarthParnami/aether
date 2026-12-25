# ElastiCache Valkey for fan-out (NODE-CONTRACT "Redis"): the durable wake channel and the
# ephemeral channel per room. Optional and off by default at the root (docs/09-cost.md §4 #2): the
# node is correct without it, and today every Subscribe stream ends at the owner, whose in-process
# bus already wakes it.
#
# Redis is an accelerator, never truth (design D4): it holds nothing that cannot be rebuilt from
# the log, so there are no backups. Eviction is disabled (design Q10): a full instance must fail
# loudly and trip the node's degrade-to-direct-push path, not silently drop wake-ups.
#
# Cluster mode is OFF (orchestrator decision on #63): the redisfanout client speaks to one
# non-cluster endpoint (sharded pub/sub when the server has it, else classic), with no cluster-mode
# slot routing.
#
# Two shapes (var.deployment), Mumbai on-demand, 730 h/month (docs/09-cost.md §3.2):
#   node        Valkey primary + 1 replica, Multi-AZ, automatic failover, cluster mode off.
#               cache.m7g.large (default): 2 × $0.1312/h ≈ $192/mo. Valkey is the same protocol as
#               Redis OSS for ≈ $48/mo less ($239 for the Redis OSS pair). cache.t4g.small would be
#               ≈ $48/mo, but its CPU credits run out under sustained class-hour pub/sub, which is
#               exactly the load at which the cache gets turned on.
#   serverless  ElastiCache Serverless Valkey: $0.054/GB-h with a 100 MB minimum (≈ $3.94/mo)
#               + $0.0015 per million ECPU: ≈ $5 / $9 / $29 a month at 200 / 1,000 / 5,000 classes.
#               Its endpoint is cluster-mode, which the redisfanout client (#73/#83) cannot route,
#               so it is refused unless var.serverless_client_verified is set.
# The 2-shard × 3-node r7g.large cluster first proposed would have cost ≈ $981/mo.
#
# The AUTH token never enters Terraform plan or state, and it has ONE source: the Secrets Manager
# secret. A fresh value is generated ephemerally and written (write-only) to the secret on create
# and on each bump of var.auth_token_version; the replication group is then given exactly what that
# secret version holds, read back ephemerally. The pods read the same secret (see the README).

locals {
  node       = var.deployment == "node"
  serverless = var.deployment == "serverless"
}

resource "aws_elasticache_subnet_group" "this" {
  count = local.node ? 1 : 0

  name        = var.name
  description = "aether ${var.name}: private subnets, one per AZ"
  subnet_ids  = var.subnet_ids
  tags        = var.tags
}

resource "aws_elasticache_parameter_group" "this" {
  count = local.node ? 1 : 0

  name        = "${var.name}-valkey8"
  family      = "valkey8"
  description = "aether ${var.name}: cluster mode off, eviction disabled"

  parameter {
    name  = "cluster-enabled"
    value = "no"
  }

  parameter {
    name  = "maxmemory-policy"
    value = "noeviction"
  }

  tags = var.tags
}

# No egress rules: the cache never dials out. Terraform drops the AWS default allow-all egress rule.
resource "aws_security_group" "this" {
  name        = "${var.name}-valkey"
  description = "aether ${var.name}: Valkey reachable only from the aether-node pods"
  vpc_id      = var.vpc_id
  tags        = merge(var.tags, { Name = "${var.name}-valkey" })
}

resource "aws_vpc_security_group_ingress_rule" "clients" {
  for_each = toset(var.allowed_security_group_ids)

  security_group_id            = aws_security_group.this.id
  description                  = "Valkey TLS from aether-node"
  ip_protocol                  = "tcp"
  from_port                    = var.port
  to_port                      = var.port
  referenced_security_group_id = each.value
  tags                         = var.tags
}

# The token is generated ephemerally (never stored in plan or state) and written only to the secret.
# 64 alphanumeric characters: within ElastiCache's 16-128 limit, and nothing to escape in a
# rediss:// URL. Secrets Manager costs $0.40/secret-month + $0.05 per 10,000 reads.
ephemeral "random_password" "auth" {
  count = local.node ? 1 : 0

  length  = 64
  special = false
}

resource "aws_secretsmanager_secret" "auth" {
  count = local.node ? 1 : 0

  name        = "${var.name}/valkey-auth-token"
  description = "aether ${var.name}: Valkey AUTH token (rediss://:<token>@<primary endpoint>:${var.port})"
  # 0: delete at once, with no recovery window. The token is worth nothing without its cache, and a
  # 7-day window would make turning the cache off and on again fail (the name stays reserved).
  recovery_window_in_days = 0
  tags                    = var.tags
}

resource "aws_secretsmanager_secret_version" "auth" {
  count = local.node ? 1 : 0

  secret_id                = aws_secretsmanager_secret.auth[0].id
  secret_string_wo         = ephemeral.random_password.auth[0].result
  secret_string_wo_version = var.auth_token_version
}

# The cache's token is read back from the secret version just written, so the two cannot diverge:
# not after a partial first apply, not when the replication group is replaced, not when the secret
# version is recreated on its own.
ephemeral "aws_secretsmanager_secret_version" "auth" {
  count = local.node ? 1 : 0

  secret_id  = aws_secretsmanager_secret.auth[0].arn
  version_id = aws_secretsmanager_secret_version.auth[0].version_id
}

locals {
  # The cache is re-sent the token exactly when the secret gets a new version. A version is never
  # updated in place (a new value or a bumped auth_token_version replaces it, with a new
  # version_id), so a number derived from version_id changes then and only then. 28 bits fit the
  # provider's integer on every platform; two versions colliding is a 1-in-268M chance.
  cache_auth_token_version = local.node ? parseint(substr(sha256(aws_secretsmanager_secret_version.auth[0].version_id), 0, 7), 16) : null
}

resource "aws_elasticache_replication_group" "this" {
  count = local.node ? 1 : 0

  replication_group_id = var.name
  description          = "aether ${var.name}: pub/sub fan-out (accelerator, not truth)"

  engine               = "valkey"
  engine_version       = var.engine_version
  node_type            = var.node_type
  port                 = var.port
  parameter_group_name = aws_elasticache_parameter_group.this[0].name

  # Cluster mode off: one primary endpoint, which is what the node's Redis client dials.
  cluster_mode       = "disabled"
  num_cache_clusters = 1 + var.replicas

  # Cost: the replica doubles the bill (+$96/mo on m7g.large, +$24 on t4g.small) and buys Multi-AZ
  # automatic failover in seconds instead of a node replacement in minutes spent on the slower
  # degrade path.
  automatic_failover_enabled = true
  multi_az_enabled           = true

  subnet_group_name  = aws_elasticache_subnet_group.this[0].name
  security_group_ids = [aws_security_group.this.id]

  at_rest_encryption_enabled = true
  kms_key_id                 = var.kms_key_arn
  transit_encryption_enabled = true
  transit_encryption_mode    = "required"
  auth_token_wo              = ephemeral.aws_secretsmanager_secret_version.auth[0].secret_string
  auth_token_wo_version      = local.cache_auth_token_version
  # ROTATE keeps the previous token valid next to the new one (ElastiCache holds the two most
  # recent), so pods still on the old value keep working while they roll.
  auth_token_update_strategy = "ROTATE"

  snapshot_retention_limit   = 0
  auto_minor_version_upgrade = true
  maintenance_window         = var.maintenance_window
  apply_immediately          = var.apply_immediately

  tags = var.tags
}

resource "aws_elasticache_serverless_cache" "this" {
  count = local.serverless ? 1 : 0

  name                 = var.name
  description          = "aether ${var.name}: pub/sub fan-out (accelerator, not truth)"
  engine               = "valkey"
  major_engine_version = split(".", var.engine_version)[0]

  # Hard caps bound the bill: past them ElastiCache throttles, and the node degrades to direct push.
  cache_usage_limits {
    data_storage {
      maximum = var.serverless_max_data_gb
      unit    = "GB"
    }
    ecpu_per_second {
      maximum = var.serverless_max_ecpu_per_second
    }
  }

  # TLS is always on for Serverless; access is the security group plus, optionally, an RBAC user
  # group (Serverless has no AUTH token).
  security_group_ids       = [aws_security_group.this.id]
  subnet_ids               = var.subnet_ids
  user_group_id            = var.serverless_user_group_id
  kms_key_id               = var.kms_key_arn
  snapshot_retention_limit = 0

  tags = var.tags
}
