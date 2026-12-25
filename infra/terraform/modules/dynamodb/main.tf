# The four aether-node tables (NODE-CONTRACT "DynamoDB tables").
#
# log + snapshots are the truth (design D2): PITR on, deletion protection on. Once log compaction
# runs, the newest snapshot is the only record of the state below the log floor, so snapshots are
# protected exactly like the log.
#
# log retention (D-RET, docs/09-cost.md §4 #7): TTL is enabled on `expires_at` (epoch seconds) on
# both the log and the snapshots table. The logstore adapter stamps it on every item it writes
# (each event, the META row, each snapshot) at write time, at the owner's clock + retention:
# AETHER_LOG_RETENTION, default 360h (15 days); 0 writes no expiry, so nothing is ever deleted.
# META's expiry only moves forward and outlives the room's other items; while a class is running
# its events and newest snapshot are re-stamped, so DynamoDB deletes a room only once it has been
# out of use for the whole retention period. Stamping rides on writes already paid for, and TTL
# deletes are free. Cost: 15 days holds storage + PITR at ≈ $6/month at 1,000 classes (≈ 25 GB),
# against ≈ $19 at 30 days and ≈ +$26/month for every month if kept forever.

# leases: never deleted, so no TTL. A lease row's `token` is the room's fencing epoch on the log and
# must rise forever; reaping the row would reset it to whatever the next claim seeds. Keeping every
# row costs ~100 B per room ever leased: 10M rooms ≈ 1 GB ≈ $0.25/month of storage. (If coord writes
# a `ttl` attribute it is inert here.) Deletion protection (free) guards the same tokens against a
# mistaken table delete. No PITR: restoring old leases would move tokens back in time.
#
# members: soft state. Liveness is `expiry_ms`; DynamoDB TTL on `ttl` only garbage-collects rows of
# nodes long gone (deletion is lazy, often hours late), so it never decides membership. Losing the
# table only empties the fleet view until the next heartbeats: no PITR, no deletion protection.

locals {
  # pitr: point-in-time recovery · protect: deletion protection · ttl: DynamoDB TTL attribute, or null.
  tables = {
    log       = { hash_key = "room_id", range_key = "room_seq", pitr = true, protect = true, ttl = "expires_at" }
    snapshots = { hash_key = "room_id", range_key = "snap_seq", pitr = true, protect = true, ttl = "expires_at" }
    leases    = { hash_key = "room_id", range_key = null, pitr = false, protect = true, ttl = null }
    members   = { hash_key = "node_id", range_key = null, pitr = false, protect = false, ttl = "ttl" }
  }
}

resource "aws_dynamodb_table" "this" {
  for_each = local.tables

  name         = "${var.name_prefix}-${each.key}"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = each.value.hash_key
  range_key    = each.value.range_key

  deletion_protection_enabled = each.value.protect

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
    enabled                 = each.value.pitr
    recovery_period_in_days = each.value.pitr ? var.pitr_recovery_period_days : null
  }

  dynamic "ttl" {
    for_each = each.value.ttl == null ? [] : [each.value.ttl]
    content {
      attribute_name = ttl.value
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
