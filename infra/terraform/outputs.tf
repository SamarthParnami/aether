output "dynamodb_table_names" {
  description = "Table name by role (log, snapshots, leases, members)."
  value       = module.dynamodb.table_names
}

output "dynamodb_table_arns" {
  description = "Table ARN by role."
  value       = module.dynamodb.table_arns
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
  }
}
