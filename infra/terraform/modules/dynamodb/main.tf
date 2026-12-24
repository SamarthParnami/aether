# The four aether-node tables (NODE-CONTRACT "DynamoDB tables").
#
# log + snapshots are the truth (design D2): PITR on, deletion protection on. Once log compaction
# runs, the newest snapshot is the only record of the state below the log floor, so snapshots are
# protected exactly like the log.
#
# leases + members are soft state: correctness reads `expiry_ms`, never the TTL. DynamoDB TTL only
# garbage-collects rows that expired long ago (deletion is lazy, often hours late), so neither
# table needs PITR or deletion protection.

locals {
  tables = {
    log = {
      hash_key   = "room_id"
      range_key  = "room_seq"
      truth      = true
      ttl_reaped = false
    }
    snapshots = {
      hash_key   = "room_id"
      range_key  = "snap_seq"
      truth      = true
      ttl_reaped = false
    }
    leases = {
      hash_key   = "room_id"
      range_key  = null
      truth      = false
      ttl_reaped = true
    }
    members = {
      hash_key   = "node_id"
      range_key  = null
      truth      = false
      ttl_reaped = true
    }
  }
}

resource "aws_dynamodb_table" "this" {
  for_each = local.tables

  name         = "${var.name_prefix}-${each.key}"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = each.value.hash_key
  range_key    = each.value.range_key

  deletion_protection_enabled = each.value.truth

  attribute {
    name = each.value.hash_key
    type = "S"
  }

  dynamic "attribute" {
    for_each = each.value.range_key == null ? [] : [each.value.range_key]
    content {
      name = attribute.value
      type = "N"
    }
  }

  point_in_time_recovery {
    enabled                 = each.value.truth
    recovery_period_in_days = each.value.truth ? var.pitr_recovery_period_days : null
  }

  dynamic "ttl" {
    for_each = each.value.ttl_reaped ? [1] : []
    content {
      attribute_name = "ttl"
      enabled        = true
    }
  }

  # Without a CMK DynamoDB still encrypts at rest, with an AWS-owned key.
  server_side_encryption {
    enabled     = var.kms_key_arn != null
    kms_key_arn = var.kms_key_arn
  }

  tags = merge(var.tags, { "aether:table" = each.key })
}
