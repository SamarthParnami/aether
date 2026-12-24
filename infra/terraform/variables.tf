# --- Account and naming ---

variable "region" {
  description = "AWS region. The design runs in Mumbai, 3 AZs (design 01 §6.5, D6)."
  type        = string
  default     = "ap-south-1"
}

variable "allowed_account_ids" {
  description = "Account ids this configuration may run against; the provider refuses any other. Required, so a plan can never land in the wrong account."
  type        = list(string)

  validation {
    condition     = length(var.allowed_account_ids) > 0 && alltrue([for id in var.allowed_account_ids : can(regex("^[0-9]{12}$", id))])
    error_message = "allowed_account_ids must list at least one 12-digit AWS account id."
  }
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
  description = "VPC of the existing EKS cluster. Required when redis_enabled."
  type        = string
  default     = null

  validation {
    condition     = !var.redis_enabled || var.vpc_id != null
    error_message = "redis_enabled needs vpc_id (and private_subnet_ids, node_security_group_ids)."
  }
}

variable "private_subnet_ids" {
  description = "Private subnets, one per AZ (3 AZs), for the Redis nodes. Required when redis_enabled."
  type        = list(string)
  default     = []
}

variable "node_security_group_ids" {
  description = "Security groups the aether-node pods use (EKS node SG, or the pod SG with security groups for pods). They are granted Redis access. Required when redis_enabled."
  type        = list(string)
  default     = []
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

variable "redis_enabled" {
  description = "Create the fan-out Redis cluster. Off by default: the node is correct without it (direct push + log poll), and the default size costs ≈ $230/mo. See main.tf."
  type        = bool
  default     = false
}

variable "redis_node_type" {
  description = "ElastiCache node type for the fan-out cluster (≈ $115/mo per m7g.large node)."
  type        = string
  default     = "cache.m7g.large"
}

variable "redis_engine_version" {
  description = "Redis engine version (7.x)."
  type        = string
  default     = "7.1"
}

variable "redis_num_shards" {
  description = "Fan-out cluster shards; cluster mode adds shards online, so start at 1."
  type        = number
  default     = 1
}

variable "redis_replicas_per_shard" {
  description = "Replicas per shard; 1 is the minimum for Multi-AZ automatic failover."
  type        = number
  default     = 1
}

variable "redis_auth_token" {
  description = "Redis AUTH token (16-128 chars), required when redis_enabled. Supply it from a secret store, e.g. TF_VAR_redis_auth_token; never commit it. The same value goes into the aether-node Secret."
  type        = string
  default     = null
  sensitive   = true

  validation {
    condition     = !var.redis_enabled || var.redis_auth_token != null
    error_message = "redis_enabled needs redis_auth_token (e.g. TF_VAR_redis_auth_token)."
  }
}
