# Offline: a mock provider, plan only. Nothing reaches AWS and no credentials are needed.
mock_provider "aws" {}

variables {
  name            = "aether"
  region          = "ap-south-1"
  vpc_id          = "vpc-0123456789abcdef0"
  route_table_ids = ["rtb-0aaaaaaaaaaaaaaa1", "rtb-0bbbbbbbbbbbbbbb2", "rtb-0ccccccccccccccc3"]
}

run "gateway_endpoint_on_every_private_route_table" {
  command = plan

  module {
    source = "./modules/dynamodb-endpoint"
  }

  assert {
    condition     = aws_vpc_endpoint.dynamodb.vpc_endpoint_type == "Gateway"
    error_message = "It must be a gateway endpoint: free, unlike an interface endpoint (≈ $7.3/AZ-month + $0.01/GB)."
  }

  assert {
    condition     = aws_vpc_endpoint.dynamodb.service_name == "com.amazonaws.ap-south-1.dynamodb"
    error_message = "The endpoint must serve DynamoDB in the tables' region."
  }

  assert {
    condition     = toset(aws_vpc_endpoint.dynamodb.route_table_ids) == toset(var.route_table_ids) && aws_vpc_endpoint.dynamodb.vpc_id == var.vpc_id
    error_message = "Every private route table, and only those, gets the DynamoDB route."
  }
}

run "follows_the_region" {
  command = plan

  module {
    source = "./modules/dynamodb-endpoint"
  }

  variables {
    region = "ap-south-2"
  }

  assert {
    condition     = aws_vpc_endpoint.dynamodb.service_name == "com.amazonaws.ap-south-2.dynamodb"
    error_message = "The service name must follow var.region."
  }
}

run "rejects_no_route_tables" {
  command = plan

  module {
    source = "./modules/dynamodb-endpoint"
  }

  variables {
    route_table_ids = []
  }

  expect_failures = [var.route_table_ids]
}

run "rejects_a_malformed_route_table_id" {
  command = plan

  module {
    source = "./modules/dynamodb-endpoint"
  }

  variables {
    route_table_ids = ["subnet-0aaaaaaaaaaaaaaa1"]
  }

  expect_failures = [var.route_table_ids]
}

run "rejects_a_malformed_region" {
  command = plan

  module {
    source = "./modules/dynamodb-endpoint"
  }

  variables {
    region = "mumbai"
  }

  expect_failures = [var.region]
}
