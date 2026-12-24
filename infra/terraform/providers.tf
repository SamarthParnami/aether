provider "aws" {
  region = var.region

  # Refuse to run against any account but the intended one (set it in your tfvars).
  allowed_account_ids = var.allowed_account_ids

  default_tags {
    tags = local.tags
  }
}
