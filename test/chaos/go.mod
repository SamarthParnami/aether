module github.com/SamarthParnami/aether/test/chaos

go 1.26

require (
	github.com/SamarthParnami/aether/go v0.0.0-00010101000000-000000000000
	github.com/aws/aws-sdk-go-v2 v1.51.2
	github.com/aws/aws-sdk-go-v2/credentials v1.22.3
	github.com/aws/aws-sdk-go-v2/service/dynamodb v1.76.3
	github.com/aws/smithy-go v1.32.0
	github.com/coder/websocket v1.8.15
	google.golang.org/protobuf v1.36.11
)

require (
	github.com/aws/aws-sdk-go-v2/internal/configsources v1.5.20 // indirect
	github.com/aws/aws-sdk-go-v2/internal/endpoints/v2 v2.8.20 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/accept-encoding v1.13.32 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/endpoint-discovery v1.13.20 // indirect
)

replace github.com/SamarthParnami/aether/go => ../../go
