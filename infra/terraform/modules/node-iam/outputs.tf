output "role_arn" {
  description = "Role ARN. For irsa, put it in the service account's eks.amazonaws.com/role-arn annotation."
  value       = aws_iam_role.this.arn
}

output "role_name" {
  description = "Role name."
  value       = aws_iam_role.this.name
}

output "policy_json" {
  description = "The role's inline DynamoDB (and KMS) policy document."
  value       = aws_iam_role_policy.tables.policy
}

output "trust_json" {
  description = "The role's trust policy document."
  value       = aws_iam_role.this.assume_role_policy
}
