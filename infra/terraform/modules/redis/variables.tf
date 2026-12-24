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
}

variable "deployment" {
  description = "\"node\": cache.t4g.small-class primary + replica, cluster mode off (≈ $48/mo). \"serverless\": ElastiCache Serverless Valkey (≈ $5-29/mo, cluster-mode endpoint)."
  type        = string
  default     = "node"

  validation {
    condition     = contains(["node", "serverless"], var.deployment)
    error_message = "deployment must be \"node\" or \"serverless\"."
  }
}

# Cost (Mumbai, Valkey, per node-hour): t4g.small $0.0328 (≈ $24/mo) · t4g.medium $0.0648 ·
# m7g.large $0.1312. Pub/sub stores nothing, so it needs CPU and network, not RAM. t4g is burstable;
# move to m7g.large (≈ $192/mo for the pair) only when gateway-side subscriptions make the
# fan-out load sustained (docs/09-cost.md §3.2).
variable "node_type" {
  description = "Cache node type (deployment = node)."
  type        = string
  default     = "cache.t4g.small"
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

variable "auth_token" {
  description = "AUTH token (deployment = node). Pass it from a secret store (e.g. TF_VAR_redis_auth_token), never commit it. It is stored in Terraform state, so the state backend must be encrypted."
  type        = string
  default     = null
  sensitive   = true

  validation {
    condition     = var.deployment != "node" || can(regex("^[!#-.0-?A-~]{16,128}$", var.auth_token))
    error_message = "deployment \"node\" needs an auth_token of 16-128 printable ASCII characters without spaces, '\"', '/' or '@'."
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
  description = "Optional ElastiCache RBAC user group for Serverless. Without one, access is the security group + TLS only."
  type        = string
  default     = null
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
