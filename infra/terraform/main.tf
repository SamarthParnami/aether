# aether Phase 1 data plane (design 01 §6.5): the DynamoDB tables that are the truth, the Redis
# that accelerates fan-out, and the IAM role the aether-node pods use. The VPC and the EKS cluster
# are inputs: this configuration never creates a cluster.

locals {
  tags = merge(
    {
      "app"                = "aether"
      "aether:environment" = var.environment
      "managed-by"         = "terraform"
    },
    var.tags,
  )
}

module "dynamodb" {
  source = "./modules/dynamodb"

  name_prefix               = var.name_prefix
  kms_key_arn               = var.dynamodb_kms_key_arn
  pitr_recovery_period_days = var.dynamodb_pitr_recovery_period_days
}

# One Redis role: fan-out (durable wake + ephemeral channels). Leases live in DynamoDB
# (NODE-CONTRACT), so the design's separate coord/lease Redis is not needed. A second role would be
# a second instance of this module, keeping blast radii apart (design D4).
#
# Off by default. Redis is an accelerator: with AETHER_REDIS_ADDR empty the node runs on direct
# push + log poll, correct but slower. The default prod size (1 shard, 1 replica, m7g.large) costs
# ≈ $230/mo. It earns that back once DynamoDB poll/wake reads cost more than that, roughly a few
# thousand concurrent rooms. Today the binary can't speak TLS + AUTH + cluster mode yet (README),
# so paying for it before then buys nothing.
module "fanout_redis" {
  source = "./modules/redis"
  count  = var.redis_enabled ? 1 : 0

  name                       = "${var.name_prefix}-fanout"
  vpc_id                     = var.vpc_id
  subnet_ids                 = var.private_subnet_ids
  allowed_security_group_ids = var.node_security_group_ids
  node_type                  = var.redis_node_type
  engine_version             = var.redis_engine_version
  num_shards                 = var.redis_num_shards
  replicas_per_shard         = var.redis_replicas_per_shard
  auth_token                 = var.redis_auth_token
}

module "node_iam" {
  source = "./modules/node-iam"

  name              = "${var.name_prefix}-node"
  auth_mode         = var.eks_auth_mode
  oidc_provider_arn = var.eks_oidc_provider_arn
  cluster_name      = var.eks_cluster_name
  namespace         = var.k8s_namespace
  service_account   = var.k8s_service_account
  table_arns        = values(module.dynamodb.table_arns)
  kms_key_arns      = var.dynamodb_kms_key_arn == null ? [] : [var.dynamodb_kms_key_arn]
}
