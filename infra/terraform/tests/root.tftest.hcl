# Offline: a mock provider, plan only. Nothing reaches AWS and no credentials are needed.
mock_provider "aws" {}

variables {
  environment           = "test"
  eks_oidc_provider_arn = "arn:aws:iam::123456789012:oidc-provider/oidc.eks.ap-south-1.amazonaws.com/id/EXAMPLED539D4633E53DE1B71EXAMPLE"
}

run "node_config_uses_contract_names" {
  command = plan

  assert {
    condition = output.node_config == {
      AETHER_STORE                     = "dynamodb"
      AWS_REGION                       = "ap-south-1"
      AETHER_DYNAMODB_LOG_TABLE        = "aether-log"
      AETHER_DYNAMODB_SNAPSHOT_TABLE   = "aether-snapshots"
      AETHER_DYNAMODB_LEASE_TABLE      = "aether-leases"
      AETHER_DYNAMODB_MEMBERSHIP_TABLE = "aether-members"
    }
    error_message = "node_config must carry the NODE-CONTRACT env names and default table names."
  }

  assert {
    condition     = length(output.dynamodb_table_arns) == 4
    error_message = "The root must expose all four tables (the node role is granted exactly these)."
  }
}

run "rejects_a_bad_environment_name" {
  command = plan

  variables {
    environment = "Prod Env"
  }

  expect_failures = [var.environment]
}
