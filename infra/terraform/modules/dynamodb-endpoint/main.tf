# DynamoDB gateway VPC endpoint (docs/09-cost.md §4 #13: mandatory). Gateway endpoints are free.
# Without one, every DynamoDB request from a private subnet goes out through the NAT gateway at
# $0.056/GB processed: ≈ $42/mo at 1,000 classes with the recommended request path, up to ≈ $1,178
# with today's code (one request is ≈ 1 KB on the wire). It also takes NAT off the write path, so
# a NAT failure cannot stall commits.
#
# One gateway endpoint per service per route table: in a shared VPC that already has one, pass its
# id at the root (existing_dynamodb_vpc_endpoint_id) instead of creating a second.
#
# The endpoint keeps the default (full-access) policy on purpose: it serves every workload on
# these route tables, so a policy listing only the aether tables would cut the others off. The pod
# role (modules/node-iam) is where aether's least privilege lives.

resource "aws_vpc_endpoint" "dynamodb" {
  vpc_id            = var.vpc_id
  service_name      = "com.amazonaws.${var.region}.dynamodb"
  vpc_endpoint_type = "Gateway"
  route_table_ids   = var.route_table_ids

  tags = merge(var.tags, { Name = "${var.name}-dynamodb" })
}
