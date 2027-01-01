# syntax=docker/dockerfile:1
#
# aether-node: static binary on distroless, running as nonroot.
# Build from the REPO ROOT (the proto/ tree and buf.yaml are needed for code generation):
#
#   docker build -f go/cmd/aether-node/Dockerfile -t aether-node:dev .
#
# Optional: --build-arg VERSION=v1.2.3 stamps buildinfo.Version.
#
# Multi-arch (the prod manifests run on Graviton arm64):
#
#   docker buildx build --platform linux/amd64,linux/arm64 -f go/cmd/aether-node/Dockerfile .
#
# The build stage runs on the BUILD machine's platform, so buf, the protoc plugins and the Go
# compiler run natively (no qemu), and Go cross-compiles the binary for TARGETOS/TARGETARCH. The
# binary is static (CGO_ENABLED=0), so cross-compiling needs nothing else. The final stage is a
# multi-arch distroless image and picks the target's variant by itself.

ARG GO_VERSION=1.26
FROM --platform=$BUILDPLATFORM golang:${GO_VERSION}-bookworm AS build
ARG TARGETOS TARGETARCH

# Code generation with local plugins at the versions buf.gen.yaml pins — no BSR access needed.
ARG BUF_VERSION=v1.76.0
ARG PROTOC_GEN_GO_VERSION=v1.36.11
ARG PROTOC_GEN_CONNECT_GO_VERSION=v1.20.0
RUN --mount=type=cache,target=/root/.cache/go-build \
    --mount=type=cache,target=/go/pkg/mod \
    go install github.com/bufbuild/buf/cmd/buf@${BUF_VERSION} \
 && go install google.golang.org/protobuf/cmd/protoc-gen-go@${PROTOC_GEN_GO_VERSION} \
 && go install connectrpc.com/connect/cmd/protoc-gen-connect-go@${PROTOC_GEN_CONNECT_GO_VERSION}

WORKDIR /src
# Module download first so dependency layers cache independently of source edits.
COPY go/go.mod go/go.sum go/
RUN --mount=type=cache,target=/go/pkg/mod cd go && go mod download

COPY buf.yaml ./
COPY proto/ proto/
COPY go/ go/
RUN buf generate --template go/cmd/aether-node/buf.gen.go.yaml

ARG VERSION=0.0.0-dev
RUN --mount=type=cache,target=/root/.cache/go-build \
    --mount=type=cache,target=/go/pkg/mod \
    cd go && CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath \
      -ldflags "-s -w -X github.com/SamarthParnami/aether/go/internal/buildinfo.Version=${VERSION}" \
      -o /out/aether-node ./cmd/aether-node

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/aether-node /aether-node
# Client WebSocket + health, the owner RPC, /metrics, and the token address for backends. The admin
# listener (pprof, /node) stays on loopback unless AETHER_ADMIN_ADDR says otherwise.
EXPOSE 8080 9090 9091 9092
USER nonroot:nonroot
ENTRYPOINT ["/aether-node"]
