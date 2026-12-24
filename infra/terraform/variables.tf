# --- Account and naming ---

variable "region" {
  description = "AWS region. The design runs in Mumbai, 3 AZs (design 01 §6.5, D6)."
  type        = string
  default     = "ap-south-1"
}

variable "allowed_account_ids" {
  description = "Account ids this configuration may run against; the provider refuses any other. null disables the guard."
  type        = list(string)
  default     = null
}

variable "environment" {
  description = "Environment name, e.g. dev or prod. Used in tags."
  type        = string

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{0,15}$", var.environment))
    error_message = "environment must be 1-16 lowercase letters, digits or hyphens, starting with a letter."
  }
}

variable "name_prefix" {
  description = "Prefix for every resource name. \"aether\" gives the NODE-CONTRACT table names (aether-log, ...); use e.g. \"aether-dev\" to share an account between environments."
  type        = string
  default     = "aether"

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{0,24}$", var.name_prefix)) && !endswith(var.name_prefix, "-")
    error_message = "name_prefix must be 1-25 lowercase letters, digits or hyphens, start with a letter and not end with a hyphen."
  }
}

variable "tags" {
  description = "Extra tags for every resource (merged over app, aether:environment and managed-by)."
  type        = map(string)
  default     = {}
}

# --- Existing network and cluster (inputs, never created here) ---

variable "vpc_id" {
  description = "VPC of the existing EKS cluster."
  type        = string
}

variable "private_subnet_ids" {
  description = "Private subnets, one per AZ (3 AZs), for the Redis nodes."
  type        = list(string)
}

variable "node_security_group_ids" {
  description = "Security groups the aether-node pods use (EKS node SG, or the pod SG with security groups for pods). They are granted Redis access."
  type        = list(string)
}

variable "eks_auth_mode" {
  description = "How the pods get their IAM role: \"irsa\" or \"pod_identity\"."
  type        = string
  default     = "irsa"
}

variable "eks_oidc_provider_arn" {
  description = "IAM OIDC provider ARN of the EKS cluster. Required when eks_auth_mode is irsa."
  type        = string
  default     = null
}

variable "eks_cluster_name" {
  description = "EKS cluster name. Required when eks_auth_mode is pod_identity."
  type        = string
  default     = null
}

variable "k8s_namespace" {
  description = "Namespace aether-node is deployed in (infra/k8s uses \"aether\")."
  type        = string
  default     = "aether"
}

variable "k8s_service_account" {
  description = "Service account aether-node runs as (infra/k8s uses \"aether-node\")."
  type        = string
  default     = "aether-node"
}

# --- DynamoDB ---

variable "dynamodb_kms_key_arn" {
  description = "Customer-managed KMS key for the tables; the node role is granted use of it through DynamoDB. null uses the AWS-owned key."
  type        = string
  default     = null
}

variable "dynamodb_pitr_recovery_period_days" {
  description = "Point-in-time recovery window for the log and snapshot tables, in days (1-35)."
  type        = number
  default     = 35
}

# --- Redis ---

variable "redis_node_type" {
  description = "ElastiCache node type for the fan-out cluster."
  type        = string
  default     = "cache.r7g.large"
}

variable "redis_engine_version" {
  description = "Redis engine version (7.x)."
  type        = string
  default     = "7.1"
}

variable "redis_num_shards" {
  description = "Fan-out cluster shards."
  type        = number
  default     = 2
}

variable "redis_replicas_per_shard" {
  description = "Replicas per shard; 2 gives one copy per AZ across 3 AZs."
  type        = number
  default     = 2
}

variable "redis_auth_token" {
  description = "Redis AUTH token (16-128 chars). Supply it from a secret store, e.g. TF_VAR_redis_auth_token; never commit it. The same value goes into the aether-node Secret."
  type        = string
  sensitive   = true
}
