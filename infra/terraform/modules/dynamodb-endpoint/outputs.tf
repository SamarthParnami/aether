output "id" {
  description = "VPC endpoint id."
  value       = aws_vpc_endpoint.dynamodb.id
}

output "service_name" {
  description = "Service name the endpoint serves."
  value       = aws_vpc_endpoint.dynamodb.service_name
}

output "route_table_ids" {
  description = "Route tables the endpoint is attached to."
  value       = aws_vpc_endpoint.dynamodb.route_table_ids
}
