output "dynamodb_table_names" {
  description = "Table name by role (log, snapshots, leases, members)."
  value       = module.dynamodb.table_names
}

output "dynamodb_table_arns" {
  description = "Table ARN by role."
  value       = module.dynamodb.table_arns
}

output "redis_addr" {
  description = "Fan-out Valkey endpoint as host:port (AETHER_REDIS_ADDR); empty when redis_enabled is false."
  value       = var.redis_enabled ? module.fanout_redis[0].addr : ""
}

output "redis_security_group_id" {
  description = "Security group on the fan-out cache; null when redis_enabled is false."
  value       = var.redis_enabled ? module.fanout_redis[0].security_group_id : null
}

output "redis_auth_secret_arn" {
  description = "Secrets Manager secret with the Valkey AUTH token (the pods read it; the node role may GetSecretValue on it). Null when redis_enabled is false or for Serverless."
  value       = local.redis_auth_secret_arn
}

output "node_role_policy" {
  description = "The node role's inline policy document (per-table DynamoDB grants, and KMS when used)."
  value       = module.node_iam.policy_json
}

output "node_role_trust" {
  description = "The node role's trust policy document."
  value       = module.node_iam.trust_json
}

output "node_role_arn" {
  description = "IAM role for the aether-node pods. With irsa it goes in the service account annotation eks.amazonaws.com/role-arn."
  value       = module.node_iam.role_arn
}

output "node_config" {
  description = "Non-secret aether-node environment (NODE-CONTRACT names) for the infra/k8s ConfigMap."
  value = {
    AETHER_STORE                     = "dynamodb"
    AWS_REGION                       = var.region
    AETHER_DYNAMODB_LOG_TABLE        = module.dynamodb.table_names["log"]
    AETHER_DYNAMODB_SNAPSHOT_TABLE   = module.dynamodb.table_names["snapshots"]
    AETHER_DYNAMODB_LEASE_TABLE      = module.dynamodb.table_names["leases"]
    AETHER_DYNAMODB_MEMBERSHIP_TABLE = module.dynamodb.table_names["members"]
    AETHER_REDIS_ADDR                = var.redis_enabled ? module.fanout_redis[0].addr : ""
  }
}

output "dynamodb_vpc_endpoint_id" {
  description = "The DynamoDB gateway VPC endpoint the pods' DynamoDB traffic takes (created here, or the existing one)."
  value       = var.existing_dynamodb_vpc_endpoint_id == null ? module.dynamodb_endpoint[0].id : data.aws_vpc_endpoint.existing_dynamodb[0].id
}
