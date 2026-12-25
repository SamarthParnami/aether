# aether Phase 1 data plane (design 01 §6.5): the DynamoDB tables that are the truth, the Redis
# that accelerates fan-out, and the IAM role the aether-node pods use. The VPC and the EKS cluster
# are inputs: this configuration never creates a cluster.

locals {
  redis_auth_secret_arn = var.redis_enabled ? module.fanout_redis[0].auth_secret_arn : null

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

# One Valkey role: fan-out (durable wake + ephemeral channels). Leases live in DynamoDB
# (NODE-CONTRACT), so the design's separate coord/lease Redis is not needed. A second role would be
# a second instance of this module, keeping blast radii apart (design D4).
#
# Off by default (docs/09-cost.md §4 #2). Valkey is an accelerator: with AETHER_REDIS_ADDR empty
# the node runs on direct push + log poll, correct but with more DynamoDB poll reads. Today every
# Subscribe stream ends at the room's owner, whose in-process bus already wakes it, so the cache
# buys nothing until gateway-side subscriptions land. When enabled, the default is a Valkey
# cache.m7g.large primary + replica, cluster mode off ≈ $192/mo (t4g.small ≈ $48 runs out of CPU
# credits under sustained load; Serverless ≈ $5-29/mo is the alternative). The r7g cluster first
# proposed cost ≈ $981/mo.
module "fanout_redis" {
  source = "./modules/redis"
  count  = var.redis_enabled ? 1 : 0

  name                       = "${var.name_prefix}-fanout"
  deployment                 = var.redis_deployment
  vpc_id                     = var.vpc_id
  subnet_ids                 = var.private_subnet_ids
  allowed_security_group_ids = var.node_security_group_ids
  node_type                  = var.redis_node_type
  engine_version             = var.redis_engine_version
  replicas                   = var.redis_replicas
  serverless_client_verified = var.redis_serverless_client_verified
  serverless_user_group_id   = var.redis_serverless_user_group_id
  auth_token_version         = var.redis_auth_token_version
}

module "node_iam" {
  source = "./modules/node-iam"

  name              = "${var.name_prefix}-node"
  auth_mode         = var.eks_auth_mode
  oidc_provider_arn = var.eks_oidc_provider_arn
  cluster_name      = var.eks_cluster_name
  namespace         = var.k8s_namespace
  service_account   = var.k8s_service_account
  table_arns        = module.dynamodb.table_arns
  secret_arns       = local.redis_auth_secret_arn == null ? [] : [local.redis_auth_secret_arn]
  kms_key_arns      = var.dynamodb_kms_key_arn == null ? [] : [var.dynamodb_kms_key_arn]
}
