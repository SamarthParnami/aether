# syntax=docker/dockerfile:1
#
# aether-node: static binary on distroless, running as nonroot.
# Build from the REPO ROOT (the proto/ tree and buf.yaml are needed for code generation):
#
#   docker build -f go/cmd/aether-node/Dockerfile -t aether-node:dev .
#
# Optional: --build-arg VERSION=v1.2.3 stamps buildinfo.Version.

ARG GO_VERSION=1.26
FROM golang:${GO_VERSION}-bookworm AS build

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
    cd go && CGO_ENABLED=0 GOOS=linux go build -trimpath \
      -ldflags "-s -w -X github.com/SamarthParnami/aether/go/internal/buildinfo.Version=${VERSION}" \
      -o /out/aether-node ./cmd/aether-node

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/aether-node /aether-node
# Client WebSocket + health + metrics, and the owner RPC. The admin listener (pprof) stays on
# loopback unless AETHER_ADMIN_ADDR says otherwise.
EXPOSE 8080 9090
USER nonroot:nonroot
ENTRYPOINT ["/aether-node"]
