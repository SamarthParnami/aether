locals {
  host = (local.node
    ? try(aws_elasticache_replication_group.this[0].primary_endpoint_address, null)
    : try(aws_elasticache_serverless_cache.this[0].endpoint[0].address, null)
  )
}

output "id" {
  description = "Replication group id (node) or serverless cache name."
  value       = var.name
}

output "endpoint" {
  description = "Hostname the node dials: the primary endpoint (node) or the Serverless endpoint."
  value       = local.host
}

output "port" {
  description = "Port."
  value       = var.port
}

output "addr" {
  description = "host:port for AETHER_REDIS_ADDR."
  value       = "${local.host}:${var.port}"
}

output "security_group_id" {
  description = "Security group attached to the cache."
  value       = aws_security_group.this.id
}

output "auth_secret_arn" {
  description = "Secrets Manager secret holding the AUTH token (deployment = node); null for Serverless."
  value       = local.node ? aws_secretsmanager_secret.auth[0].arn : null
}

output "node_type" {
  description = "Node type of the replication group (deployment = node); null for Serverless."
  value       = local.node ? aws_elasticache_replication_group.this[0].node_type : null
}

output "auth_token_version" {
  description = "AUTH token version written to the secret, which the cache follows (bump redis_auth_token_version to rotate); null for Serverless."
  value       = local.node ? aws_secretsmanager_secret_version.auth[0].secret_string_wo_version : null
}

output "cache_nodes" {
  description = "Nodes in the replication group: 1 primary + replicas (deployment = node); null for Serverless."
  value       = local.node ? aws_elasticache_replication_group.this[0].num_cache_clusters : null
}
