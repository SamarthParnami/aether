module github.com/SamarthParnami/aether/go

go 1.26.0

toolchain go1.26.12

require google.golang.org/protobuf v1.36.11

require (
	connectrpc.com/connect v1.20.0
	github.com/aws/aws-sdk-go-v2 v1.51.2
	github.com/aws/aws-sdk-go-v2/service/dynamodb v1.76.3
	github.com/coder/websocket v1.8.15
	github.com/golang-jwt/jwt/v5 v5.4.0
	github.com/redis/go-redis/v9 v9.24.1
	go.uber.org/goleak v1.3.0
	pgregory.net/rapid v1.3.0
)

require (
	github.com/aws/aws-sdk-go-v2/internal/configsources v1.5.20 // indirect
	github.com/aws/aws-sdk-go-v2/internal/endpoints/v2 v2.8.20 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/accept-encoding v1.13.32 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/endpoint-discovery v1.13.20 // indirect
	github.com/aws/smithy-go v1.32.0 // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	go.uber.org/atomic v1.12.0 // indirect
	golang.org/x/sys v0.50.0 // indirect
)
