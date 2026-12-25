# Remote state: an EXAMPLE, deliberately commented out. Nothing here has been applied.
#
# State can hold secrets, so the bucket must be private, versioned and encrypted. To use it,
# uncomment, replace the placeholders with the owner's real values (never commit them), then run
# `terraform init`. Until then `terraform init -backend=false` + `terraform validate` is all this
# configuration is ever run with.
#
# terraform {
#   backend "s3" {
#     bucket       = "example-aether-terraform-state"
#     key          = "aether/prod/terraform.tfstate"
#     region       = "ap-south-1"
#     encrypt      = true
#     use_lockfile = true
#   }
# }
