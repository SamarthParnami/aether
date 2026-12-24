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

# Cost (on-demand, ~730 h/month, us-east-1 list prices as the reference; Mumbai is within ~10%):
#   cache.t4g.small  ≈ $0.032/h ≈ $23/mo per node   burstable: dev only (CPU credits run out under load)
#   cache.m7g.large  ≈ $0.158/h ≈ $115/mo per node  2 vCPU, 6.4 GiB: the default
#   cache.r7g.large  ≈ $0.219/h ≈ $160/mo per node  memory-optimised: not worth it here
# Pub/sub stores nothing, so the cluster is bound by CPU and network, not RAM. The m-family gives
# the same 2 vCPU as r7g for ~28% less.
variable "node_type" {
  description = "Cache node type. Pub/sub is CPU/network-bound, not memory-bound, so general-purpose (m7g) beats memory-optimised (r7g) on cost."
  type        = string
  default     = "cache.m7g.large"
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

# Cost: each shard is (1 + replicas_per_shard) nodes. One m7g.large shard carries on the order of
# 100k pub/sub messages/s, far more than Phase 1 needs. Cluster mode can add shards online when
# EngineCPUUtilization stays above ~60%, so starting at 1 costs nothing in flexibility.
variable "num_shards" {
  description = "Number of shards (node groups). Sharded pub/sub spreads rooms across them by hash slot; cluster mode reshards online, so start small."
  type        = number
  default     = 1

  validation {
    condition     = var.num_shards >= 1 && var.num_shards <= 500
    error_message = "num_shards must be between 1 and 500."
  }
}

# Cost: 1 replica doubles the node count (+$115/mo per m7g.large shard) and buys Multi-AZ automatic
# failover in seconds instead of a node replacement in minutes, during which every room runs on
# the slower degrade path. A 2nd replica (+$115/mo more) only adds tolerance of two simultaneous
# failures of an accelerator that is never truth, so the default stops at 1.
variable "replicas_per_shard" {
  description = "Replicas per shard (>= 1 for Multi-AZ automatic failover). 1 keeps a copy in a second AZ."
  type        = number
  default     = 1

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
