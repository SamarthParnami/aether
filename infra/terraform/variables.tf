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
  description = "VPC of the existing EKS cluster (for the DynamoDB gateway endpoint, and the fan-out cache when enable_redis)."
  type        = string

  validation {
    condition     = can(regex("^vpc-[0-9a-f]+$", var.vpc_id))
    error_message = "vpc_id must look like vpc-0123456789abcdef0."
  }
}

variable "private_route_table_ids" {
  description = "Route tables of the private subnets the aether-node pods run in (one per AZ). The DynamoDB gateway endpoint is attached to them. Required unless existing_dynamodb_vpc_endpoint_id is set."
  type        = list(string)
  default     = []

  validation {
    condition     = var.existing_dynamodb_vpc_endpoint_id != null || length(var.private_route_table_ids) > 0
    error_message = "The DynamoDB gateway VPC endpoint is mandatory (free; keeps $42-1,178/mo of DynamoDB traffic off NAT): give private_route_table_ids, or existing_dynamodb_vpc_endpoint_id if the VPC already has one."
  }
}

variable "existing_dynamodb_vpc_endpoint_id" {
  description = "A DynamoDB gateway endpoint the VPC already has (a route table takes only one per service). When set, none is created; the plan checks that it is a DynamoDB gateway endpoint in vpc_id."
  type        = string
  default     = null

  validation {
    condition     = var.existing_dynamodb_vpc_endpoint_id == null || can(regex("^vpce-[0-9a-f]+$", var.existing_dynamodb_vpc_endpoint_id))
    error_message = "existing_dynamodb_vpc_endpoint_id must look like vpce-0123456789abcdef0."
  }
}

variable "private_subnet_ids" {
  description = "Private subnets, one per AZ (3 AZs), for the fan-out cache. Required when enable_redis."
  type        = list(string)
  default     = []
}

variable "node_security_group_ids" {
  description = "Security groups the aether-node pods use (EKS node SG, or the pod SG with security groups for pods). They are granted access to the fan-out cache. Required when enable_redis."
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

variable "enable_redis" {
  description = "Create the fan-out Valkey cache. Off by default: the node is correct without it (direct push + log poll), and today it buys nothing (main.tf). Enabled, the default costs ≈ $48/mo."
  type        = bool
  default     = false
}

variable "redis_deployment" {
  description = "\"node\": cache.t4g.small-class primary + replica, cluster mode off (≈ $48/mo; matches the node's non-cluster client). \"serverless\": ElastiCache Serverless Valkey (≈ $5-29/mo; cluster-mode endpoint, check the client first)."
  type        = string
  default     = "node"
}

variable "redis_node_type" {
  description = "Cache node type (redis_deployment = node). cache.t4g.small ≈ $24/mo per node in Mumbai; pub/sub needs CPU and network, not RAM."
  type        = string
  default     = "cache.t4g.small"
}

variable "redis_engine_version" {
  description = "Valkey engine version (8.x)."
  type        = string
  default     = "8.0"
}

variable "redis_replicas" {
  description = "Replicas of the primary (redis_deployment = node); 1 is the minimum for Multi-AZ automatic failover. Each adds one node (≈ $24/mo on t4g.small)."
  type        = number
  default     = 1
}

variable "redis_auth_token" {
  description = "Valkey AUTH token (16-128 chars), required when enable_redis with redis_deployment = node. Supply it from a secret store, e.g. TF_VAR_redis_auth_token; never commit it. The same value goes into the aether-node Secret."
  type        = string
  default     = null
  sensitive   = true

  validation {
    condition     = !var.enable_redis || var.redis_deployment != "node" || var.redis_auth_token != null
    error_message = "enable_redis with redis_deployment = node needs redis_auth_token (e.g. TF_VAR_redis_auth_token)."
  }
}
