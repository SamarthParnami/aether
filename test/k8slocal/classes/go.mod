// The class driver: its own module because it needs the chaos driver and checker (test/chaos,
// #93/#96) and must not pull client-go (../go.mod) or itself into the main module.
module github.com/SamarthParnami/aether/test/k8slocal/classes

go 1.26.0

require (
	github.com/SamarthParnami/aether/go v0.0.0-00010101000000-000000000000
	github.com/SamarthParnami/aether/test/chaos v0.0.0-00010101000000-000000000000
)

require (
	github.com/aws/aws-sdk-go-v2 v1.51.2 // indirect
	github.com/aws/aws-sdk-go-v2/internal/configsources v1.5.20 // indirect
	github.com/aws/aws-sdk-go-v2/internal/endpoints/v2 v2.8.20 // indirect
	github.com/aws/aws-sdk-go-v2/service/dynamodb v1.76.3 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/accept-encoding v1.13.32 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/endpoint-discovery v1.13.20 // indirect
	github.com/aws/smithy-go v1.32.0 // indirect
	github.com/coder/websocket v1.8.15 // indirect
	google.golang.org/protobuf v1.36.11 // indirect
)

replace (
	github.com/SamarthParnami/aether/go => ../../../go
	github.com/SamarthParnami/aether/test/chaos => ../../chaos
)
