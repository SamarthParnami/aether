# Offline: a mock provider, plan only. Nothing reaches AWS and no credentials are needed.
mock_provider "aws" {}

run "tables_match_the_node_contract" {
  command = plan

  module {
    source = "./modules/dynamodb"
  }

  assert {
    condition     = toset(keys(aws_dynamodb_table.this)) == toset(["log", "snapshots", "leases", "members"])
    error_message = "Expected exactly the four contract tables."
  }

  assert {
    condition = { for k, t in aws_dynamodb_table.this : k => t.name } == {
      log       = "aether-log"
      snapshots = "aether-snapshots"
      leases    = "aether-leases"
      members   = "aether-members"
    }
    error_message = "Default table names must be the NODE-CONTRACT defaults."
  }

  assert {
    condition = jsonencode({ for k, t in aws_dynamodb_table.this : k => [t.hash_key, t.range_key] }) == jsonencode({
      log       = ["room_id", "room_seq"]
      snapshots = ["room_id", "snap_seq"]
      leases    = ["room_id", null]
      members   = ["node_id", null]
    })
    error_message = "Key schema must match the NODE-CONTRACT."
  }

  assert {
    condition = alltrue([for t in aws_dynamodb_table.this :
      alltrue([for a in t.attribute : a.type == (a.name == t.hash_key ? "S" : "N")])
    ])
    error_message = "Partition keys must be strings and sort keys numbers."
  }

  assert {
    condition     = alltrue([for t in aws_dynamodb_table.this : t.billing_mode == "PAY_PER_REQUEST"])
    error_message = "Every table must be on-demand (PAY_PER_REQUEST)."
  }

  assert {
    condition = alltrue([for k in ["log", "snapshots"] :
      aws_dynamodb_table.this[k].point_in_time_recovery[0].enabled &&
      aws_dynamodb_table.this[k].point_in_time_recovery[0].recovery_period_in_days == 35
    ])
    error_message = "The truth tables (log, snapshots) need PITR with the 35-day window."
  }

  assert {
    condition = alltrue([for k in ["leases", "members"] :
      !aws_dynamodb_table.this[k].point_in_time_recovery[0].enabled
    ])
    error_message = "Soft-state tables get no PITR (cost with no gain; restoring old leases would rewind tokens)."
  }

  assert {
    condition = { for k, t in aws_dynamodb_table.this : k => t.deletion_protection_enabled } == {
      log = true, snapshots = true, leases = true, members = false
    }
    error_message = "Deletion protection on log, snapshots and leases (the fencing tokens); not on members."
  }

  assert {
    condition = (length(aws_dynamodb_table.this["members"].ttl) == 1 &&
      aws_dynamodb_table.this["members"].ttl[0].attribute_name == "ttl" &&
    aws_dynamodb_table.this["members"].ttl[0].enabled)
    error_message = "members must reap dead nodes' rows through the `ttl` attribute."
  }

  assert {
    condition = alltrue([for k in ["log", "snapshots"] : (length(aws_dynamodb_table.this[k].ttl) == 1 &&
      aws_dynamodb_table.this[k].ttl[0].attribute_name == "expires_at" &&
    aws_dynamodb_table.this[k].ttl[0].enabled)])
    error_message = "log retention (D-RET) must use the dedicated `expires_at` attribute on the log and snapshot tables: the adapter stamps every item of a room, snapshots included."
  }

  assert {
    condition     = length(aws_dynamodb_table.this["leases"].ttl) == 0
    error_message = "leases must never have a TTL: lease rows carry the fencing token, which must rise forever."
  }
}

run "prefix_renames_every_table" {
  command = plan

  module {
    source = "./modules/dynamodb"
  }

  variables {
    name_prefix = "aether-dev"
  }

  assert {
    condition     = alltrue([for t in aws_dynamodb_table.this : startswith(t.name, "aether-dev-")])
    error_message = "name_prefix must prefix every table."
  }
}

run "pitr_window_is_configurable" {
  command = plan

  module {
    source = "./modules/dynamodb"
  }

  variables {
    pitr_recovery_period_days = 7
  }

  assert {
    condition     = aws_dynamodb_table.this["log"].point_in_time_recovery[0].recovery_period_in_days == 7
    error_message = "pitr_recovery_period_days must reach the log table."
  }
}

run "rejects_an_out_of_range_pitr_window" {
  command = plan

  module {
    source = "./modules/dynamodb"
  }

  variables {
    pitr_recovery_period_days = 36
  }

  expect_failures = [var.pitr_recovery_period_days]
}
