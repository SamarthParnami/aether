variable "name" {
  description = "IAM role name."
  type        = string
}

variable "auth_mode" {
  description = "How pods get the role: \"irsa\" (EKS OIDC web identity; annotate the service account) or \"pod_identity\" (EKS Pod Identity association)."
  type        = string
  default     = "irsa"

  validation {
    condition     = contains(["irsa", "pod_identity"], var.auth_mode)
    error_message = "auth_mode must be \"irsa\" or \"pod_identity\"."
  }
}

variable "oidc_provider_arn" {
  description = "IAM OIDC provider ARN of the EKS cluster (arn:aws:iam::<account>:oidc-provider/oidc.eks.<region>.amazonaws.com/id/<id>). Required for irsa."
  type        = string
  default     = null

  validation {
    condition     = var.auth_mode != "irsa" || can(regex("^arn:aws[a-z-]*:iam::[0-9]{12}:oidc-provider/.+$", var.oidc_provider_arn))
    error_message = "auth_mode \"irsa\" needs oidc_provider_arn set to an IAM OIDC provider ARN."
  }
}

variable "cluster_name" {
  description = "EKS cluster name. Required for pod_identity."
  type        = string
  default     = null

  validation {
    condition     = var.auth_mode != "pod_identity" || (var.cluster_name != null && var.cluster_name != "")
    error_message = "auth_mode \"pod_identity\" needs cluster_name."
  }
}

variable "namespace" {
  description = "Kubernetes namespace of the aether-node service account."
  type        = string
  default     = "aether"
}

variable "service_account" {
  description = "Kubernetes service account aether-node runs as."
  type        = string
  default     = "aether-node"
}

variable "table_arns" {
  description = "ARN of each aether table, by role: log, snapshots, leases, members. Each role gets its own least-privilege statement."
  type        = map(string)

  validation {
    condition     = toset(keys(var.table_arns)) == toset(["log", "snapshots", "leases", "members"])
    error_message = "table_arns must have exactly the keys log, snapshots, leases and members."
  }

  validation {
    condition     = alltrue([for a in values(var.table_arns) : can(regex("^arn:aws[a-z-]*:dynamodb:[a-z0-9-]+:[0-9]{12}:table/[A-Za-z0-9_.-]+$", a))])
    error_message = "table_arns must be exact DynamoDB table ARNs (no wildcards, no index or stream paths)."
  }
}

variable "kms_key_arns" {
  description = "Customer-managed KMS keys the tables are encrypted with. Empty when they use AWS-owned keys."
  type        = list(string)
  default     = []
}

variable "secret_arns" {
  description = "Secrets Manager secrets the pods may read (the fan-out cache's AUTH token). Empty when the cache is off."
  type        = list(string)
  default     = []

  validation {
    condition     = alltrue([for a in var.secret_arns : can(regex("^arn:aws[a-z-]*:secretsmanager:[a-z0-9-]+:[0-9]{12}:secret:[A-Za-z0-9/_+=.@-]+$", a))])
    error_message = "secret_arns must be exact Secrets Manager secret ARNs (no wildcards)."
  }
}

variable "permissions_boundary_arn" {
  description = "Optional permissions boundary for the role."
  type        = string
  default     = null
}

variable "tags" {
  description = "Tags added to every resource."
  type        = map(string)
  default     = {}
}
