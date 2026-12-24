output "replication_group_id" {
  description = "ElastiCache replication group id."
  value       = aws_elasticache_replication_group.this.id
}

output "configuration_endpoint" {
  description = "Cluster configuration endpoint hostname. Cluster-aware clients discover every shard from it."
  value       = aws_elasticache_replication_group.this.configuration_endpoint_address
}

output "port" {
  description = "Redis port."
  value       = var.port
}

output "addr" {
  description = "host:port for AETHER_REDIS_ADDR."
  value       = "${aws_elasticache_replication_group.this.configuration_endpoint_address}:${var.port}"
}

output "security_group_id" {
  description = "Security group attached to the cache nodes."
  value       = aws_security_group.this.id
}
