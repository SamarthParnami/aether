terraform {
  # 1.11+ for mock providers with override_during in `terraform test`.
  required_version = ">= 1.11.0, < 2.0.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.75"
    }
    # Ephemeral random_password for the Valkey AUTH token: generated locally, never stored in plan
    # or state (it reaches AWS only through write-only attributes).
    random = {
      source  = "hashicorp/random"
      version = "~> 3.7"
    }
  }
}
