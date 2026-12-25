variable "name" {
  description = "Replication group id; also names the subnet group, parameter group and security group."
  type        = string

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{0,39}$", var.name)) && !strcontains(var.name, "--") && !endswith(var.name, "-")
    error_message = "name must be 1-40 lowercase letters, digits or single hyphens, start with a letter and not end with a hyphen."
  }
}

variable "vpc_id" {
  description = "VPC the EKS cluster runs in."
  type        = string

  validation {
    # A null vpc_id would put the security group in the account's default VPC.
    condition     = can(regex("^vpc-[0-9a-f]+$", var.vpc_id))
    error_message = "vpc_id must be a VPC id (vpc-...)."
  }
}

variable "subnet_ids" {
  description = "Private subnets for the cache (nodes or Serverless endpoints), one per AZ. The design runs in 3 AZs."
  type        = list(string)

  validation {
    condition     = length(var.subnet_ids) >= 3
    error_message = "Give at least 3 private subnets (one per AZ): the design is 3-AZ with N-1 headroom."
  }
}

variable "allowed_security_group_ids" {
  description = "Security groups allowed to reach the cache (the EKS node or pod security group that aether-node runs under)."
  type        = list(string)

  validation {
    condition     = length(var.allowed_security_group_ids) >= 1
    error_message = "Give at least one security group, or no pod can reach the cache."
  }

  validation {
    condition     = alltrue([for id in var.allowed_security_group_ids : can(regex("^sg-[0-9a-f]{8,17}$", id))])
    error_message = "allowed_security_group_ids takes security group ids (sg-…): the only rules on the cache reference them, never a CIDR."
  }
}

variable "deployment" {
  description = "\"node\": Valkey primary + replica, cluster mode off (≈ $192/mo on cache.m7g.large). \"serverless\": ElastiCache Serverless Valkey (≈ $5-29/mo; cluster-mode endpoint, verify the client first)."
  type        = string
  default     = "node"

  validation {
    condition     = contains(["node", "serverless"], var.deployment)
    error_message = "deployment must be \"node\" or \"serverless\"."
  }

  validation {
    condition     = var.deployment != "serverless" || var.serverless_client_verified
    error_message = "Serverless Valkey exposes a cluster-mode endpoint, and the redisfanout client (#73/#83) has no cluster-mode slot routing. Use deployment = \"node\", or set serverless_client_verified = true once the client is verified against Serverless."
  }
}

variable "serverless_client_verified" {
  description = "Acknowledge that the node's Redis client works against a Serverless (cluster-mode) endpoint. The redisfanout client (#73/#83) has no cluster-mode slot routing, so deployment = \"serverless\" is refused until this is set after a verification."
  type        = bool
  default     = false
}

# Cost (Mumbai, Valkey, per node-hour): m7g.large $0.1312 (pair ≈ $192/mo) · t4g.medium $0.0648 ·
# t4g.small $0.0328 (pair ≈ $48/mo). Pub/sub stores nothing, so it needs CPU and network, not RAM.
# The cache is only turned on once gateway-side subscriptions make fan-out load sustained through
# class hours, and that is when a burstable t4g runs out of CPU credits and wakes slow down
# (docs/09-cost.md §4 #2). t4g.small is fine for dev/staging.
variable "node_type" {
  description = "Cache node type (deployment = node). Default cache.m7g.large ≈ $96/mo per node; cache.t4g.small ≈ $24 (dev/staging: CPU credits run out under sustained load)."
  type        = string
  default     = "cache.m7g.large"
}

variable "engine_version" {
  description = "Valkey engine version (8.x; family valkey8)."
  type        = string
  default     = "8.0"

  validation {
    condition     = startswith(var.engine_version, "8.")
    error_message = "engine_version must be 8.x to match the valkey8 parameter group family."
  }
}

variable "replicas" {
  description = "Replicas of the primary (deployment = node). 1 is the minimum for Multi-AZ automatic failover."
  type        = number
  default     = 1

  validation {
    condition     = var.replicas >= 1 && var.replicas <= 5
    error_message = "replicas must be 1-5: Multi-AZ automatic failover needs at least one replica."
  }
}

variable "auth_token_version" {
  description = "Version of the AUTH token (deployment = node). The token is generated ephemeral and written write-only to the secret and the cache; bump this to rotate it (ROTATE keeps the old token valid until the pods have the new one)."
  type        = number
  default     = 1

  validation {
    condition     = var.auth_token_version >= 1 && floor(var.auth_token_version) == var.auth_token_version
    error_message = "auth_token_version must be a whole number >= 1."
  }
}

variable "serverless_max_data_gb" {
  description = "Serverless data-storage cap in GB (deployment = serverless). Pub/sub stores nothing; the 1 GB floor of the cap is plenty."
  type        = number
  default     = 1

  validation {
    condition     = var.serverless_max_data_gb >= 1 && var.serverless_max_data_gb <= 5000
    error_message = "serverless_max_data_gb must be 1-5000."
  }
}

variable "serverless_max_ecpu_per_second" {
  description = "Serverless ECPU/s cap (deployment = serverless): bounds the bill at about $0.0015 per million ECPU; past it ElastiCache throttles and the node degrades to direct push."
  type        = number
  default     = 5000

  validation {
    condition     = var.serverless_max_ecpu_per_second >= 1000 && var.serverless_max_ecpu_per_second <= 15000000
    error_message = "serverless_max_ecpu_per_second must be 1000-15000000."
  }
}

variable "serverless_user_group_id" {
  description = "ElastiCache RBAC user group for Serverless (required for deployment = serverless): Serverless has no AUTH token, so without a user group the security group would be the only gate."
  type        = string
  default     = null

  validation {
    condition     = var.deployment != "serverless" || var.serverless_user_group_id != null
    error_message = "deployment = \"serverless\" needs serverless_user_group_id: it has no AUTH token, and the security group alone is not enough."
  }
}

variable "port" {
  description = "Redis port."
  type        = number
  default     = 6379
}

variable "kms_key_arn" {
  description = "Customer-managed KMS key ARN for at-rest encryption. null uses the AWS-managed key."
  type        = string
  default     = null
}

variable "maintenance_window" {
  description = "Weekly maintenance window (UTC, deployment = node), ddd:hh24:mi-ddd:hh24:mi. The default is Sunday 02:30-03:30 IST, outside class hours."
  type        = string
  default     = "sat:21:00-sat:22:00"
}

variable "apply_immediately" {
  description = "Apply modifications now instead of in the maintenance window."
  type        = bool
  default     = false
}

variable "tags" {
  description = "Tags added to every resource."
  type        = map(string)
  default     = {}
}
