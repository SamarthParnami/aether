# aether Phase 1 data plane (design 01 §6.5): the DynamoDB tables that are the truth and the IAM
# role the aether-node pods use. The EKS cluster is an input: this configuration never creates one.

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
