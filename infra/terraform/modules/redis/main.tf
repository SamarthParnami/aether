# ElastiCache Redis for fan-out (NODE-CONTRACT "Redis"): the durable wake channel and the
# ephemeral channel, both sharded pub/sub (SSUBSCRIBE) keyed by a {room} hash tag, so the cluster
# must run in cluster mode.
#
# Redis is an accelerator, never truth (design D4): it holds nothing that cannot be rebuilt from
# the log, so there are no backups. Eviction is disabled (design Q10): a full instance must fail
# loudly and trip the node's degrade-to-direct-push path, not silently drop wake-ups.

resource "aws_elasticache_subnet_group" "this" {
  name        = var.name
  description = "aether ${var.name}: private subnets, one per AZ"
  subnet_ids  = var.subnet_ids
  tags        = var.tags
}

resource "aws_elasticache_parameter_group" "this" {
  name        = "${var.name}-redis7-cluster"
  family      = "redis7"
  description = "aether ${var.name}: cluster mode, eviction disabled"

  parameter {
    name  = "cluster-enabled"
    value = "yes"
  }

  parameter {
    name  = "maxmemory-policy"
    value = "noeviction"
  }

  tags = var.tags
}

# No egress rules: Redis never dials out. Terraform drops the AWS default allow-all egress rule.
resource "aws_security_group" "this" {
  name        = "${var.name}-redis"
  description = "aether ${var.name}: Redis reachable only from the aether-node pods"
  vpc_id      = var.vpc_id
  tags        = merge(var.tags, { Name = "${var.name}-redis" })
}

resource "aws_vpc_security_group_ingress_rule" "clients" {
  for_each = toset(var.allowed_security_group_ids)

  security_group_id            = aws_security_group.this.id
  description                  = "Redis TLS from aether-node"
  ip_protocol                  = "tcp"
  from_port                    = var.port
  to_port                      = var.port
  referenced_security_group_id = each.value
  tags                         = var.tags
}

resource "aws_elasticache_replication_group" "this" {
  replication_group_id = var.name
  description          = "aether ${var.name}: sharded pub/sub fan-out (accelerator, not truth)"

  engine               = "redis"
  engine_version       = var.engine_version
  node_type            = var.node_type
  port                 = var.port
  parameter_group_name = aws_elasticache_parameter_group.this.name

  cluster_mode            = "enabled"
  num_node_groups         = var.num_shards
  replicas_per_node_group = var.replicas_per_shard

  automatic_failover_enabled = true
  multi_az_enabled           = true

  subnet_group_name  = aws_elasticache_subnet_group.this.name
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
