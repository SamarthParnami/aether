# ElastiCache Valkey for fan-out (NODE-CONTRACT "Redis"): the durable wake channel and the
# ephemeral channel per room. Optional and off by default at the root (docs/09-cost.md §4 #2): the
# node is correct without it, and today every Subscribe stream ends at the owner, whose in-process
# bus already wakes it.
#
# Redis is an accelerator, never truth (design D4): it holds nothing that cannot be rebuilt from
# the log, so there are no backups. Eviction is disabled (design Q10): a full instance must fail
# loudly and trip the node's degrade-to-direct-push path, not silently drop wake-ups.
#
# Two shapes (var.deployment), Mumbai on-demand, 730 h/month:
#   node        cache.t4g.small Valkey, primary + 1 replica, Multi-AZ, cluster mode OFF
#               ≈ 2 × $0.0328/h ≈ $48/mo. One non-cluster endpoint: matches the node's client.
#   serverless  ElastiCache Serverless Valkey: $0.054/GB-h with a 100 MB minimum (≈ $3.94/mo)
#               + $0.0015 per million ECPU (≈ 1 per KB moved): ≈ $5 / $9 / $29 a month at
#               200 / 1,000 / 5,000 classes. Cheapest, but its endpoint is cluster-mode: check the
#               client before choosing it.
# The 2-shard × 3-node r7g.large cluster first proposed would have cost ≈ $981/mo.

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

  # Cost: the replica doubles the bill (+$24/mo on t4g.small) and buys Multi-AZ automatic failover
  # in seconds instead of a node replacement in minutes, spent on the slower degrade path.
  automatic_failover_enabled = true
  multi_az_enabled           = true

  subnet_group_name  = aws_elasticache_subnet_group.this[0].name
  security_group_ids = [aws_security_group.this.id]

  at_rest_encryption_enabled = true
  kms_key_id                 = var.kms_key_arn
  transit_encryption_enabled = true
  transit_encryption_mode    = "required"
  auth_token                 = var.auth_token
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
