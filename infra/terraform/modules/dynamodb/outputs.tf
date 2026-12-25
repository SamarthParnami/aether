output "table_names" {
  description = "Table name by role (log, snapshots, leases, members)."
  value       = { for role, t in aws_dynamodb_table.this : role => t.name }
}

output "table_arns" {
  description = "Table ARN by role (log, snapshots, leases, members)."
  value       = { for role, t in aws_dynamodb_table.this : role => t.arn }
}
