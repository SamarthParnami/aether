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
}

variable "subnet_ids" {
  description = "Private subnets for the cache nodes, one per AZ. The design runs in 3 AZs."
  type        = list(string)

  validation {
    condition     = length(var.subnet_ids) >= 3
    error_message = "Give at least 3 private subnets (one per AZ): the design is 3-AZ with N-1 headroom."
  }
}

variable "allowed_security_group_ids" {
  description = "Security groups allowed to reach Redis (the EKS node or pod security group that aether-node runs under)."
  type        = list(string)

  validation {
    condition     = length(var.allowed_security_group_ids) >= 1
    error_message = "Give at least one security group, or no pod can reach Redis."
  }
}

variable "node_type" {
  description = "Cache node type."
  type        = string
  default     = "cache.r7g.large"
}

variable "engine_version" {
  description = "Redis engine version (family redis7)."
  type        = string
  default     = "7.1"

  validation {
    condition     = startswith(var.engine_version, "7.")
    error_message = "engine_version must be 7.x to match the redis7 parameter group family."
  }
}

variable "port" {
  description = "Redis port."
  type        = number
  default     = 6379
}

variable "num_shards" {
  description = "Number of shards (node groups). Sharded pub/sub spreads rooms across them by hash slot."
  type        = number
  default     = 2

  validation {
    condition     = var.num_shards >= 1 && var.num_shards <= 500
    error_message = "num_shards must be between 1 and 500."
  }
}

variable "replicas_per_shard" {
  description = "Replicas per shard. 2 puts a copy of each shard in each of 3 AZs."
  type        = number
  default     = 2

  validation {
    condition     = var.replicas_per_shard >= 1 && var.replicas_per_shard <= 5
    error_message = "replicas_per_shard must be 1-5: Multi-AZ automatic failover needs at least one replica."
  }
}

variable "auth_token" {
  description = "Redis AUTH token. Pass it from a secret store (e.g. TF_VAR_redis_auth_token), never commit it. It is stored in Terraform state, so the state backend must be encrypted."
  type        = string
  sensitive   = true

  validation {
    condition     = can(regex("^[!#-.0-?A-~]{16,128}$", var.auth_token))
    error_message = "auth_token must be 16-128 printable ASCII characters without spaces, '\"', '/' or '@'."
  }
}

variable "kms_key_arn" {
  description = "Customer-managed KMS key ARN for at-rest encryption. null uses the AWS-managed key."
  type        = string
  default     = null
}

variable "maintenance_window" {
  description = "Weekly maintenance window (UTC), ddd:hh24:mi-ddd:hh24:mi. The default is Sunday 02:30-03:30 IST, outside class hours."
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
