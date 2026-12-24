// Package testinfra locates the real infrastructure that adapter integration tests run against
// (DynamoDB Local, Redis) and decides what a test does when it is absent.
//
// The rule is "skip locally, fail in CI". A developer without DynamoDB Local gets a skipped test
// with a message saying how to run it; CI sets AETHER_REQUIRE_INTEGRATION=1, which turns that skip
// into a failure — so a broken service container can never make the integration suite pass by
// quietly testing nothing.
//
// Environment:
//
//	AETHER_TEST_DYNAMODB_ENDPOINT  e.g. http://localhost:8000 (DynamoDB Local)
//	AETHER_TEST_REDIS_ADDR         e.g. localhost:6379
//	AETHER_REQUIRE_INTEGRATION     "1" → missing or unreachable infrastructure fails the test
//
// Sharing: every package's tests talk to the same DynamoDB Local and Redis, and `go test ./...`
// runs packages in parallel. DynamoDB Local runs with SharedDb=false (tables are scoped by access
// key + region), but tests must still use a unique table name or key prefix per test and must
// never FLUSHALL / delete shared state — another package may be mid-test against it.
package testinfra

import (
	"net"
	"net/url"
	"os"
	"testing"
	"time"
)

const (
	envDynamoDB = "AETHER_TEST_DYNAMODB_ENDPOINT"
	envRedis    = "AETHER_TEST_REDIS_ADDR"
	envRequire  = "AETHER_REQUIRE_INTEGRATION"
)

// Required reports whether integration infrastructure is mandatory (CI) rather than optional.
func Required() bool { return os.Getenv(envRequire) == "1" }

// DynamoDBEndpoint returns the DynamoDB Local endpoint URL, or skips (locally) / fails (CI) the
// test when it is not configured or not accepting connections.
func DynamoDBEndpoint(tb testing.TB) string {
	tb.Helper()
	ep := os.Getenv(envDynamoDB)
	if ep == "" {
		unavailable(tb, envDynamoDB+" is not set (start DynamoDB Local and point it there)")
		return ""
	}
	u, err := url.Parse(ep)
	if err != nil || u.Host == "" || u.Port() == "" {
		// A malformed endpoint is a configuration error, not missing infrastructure: always fatal.
		tb.Fatalf("testinfra: %s=%q is not a URL with a host and port", envDynamoDB, ep)
		return "" // unreachable with a real testing.TB; kept for fakes
	}
	reachable(tb, u.Host, envDynamoDB)
	return ep
}

// RedisAddr returns the Redis host:port, or skips (locally) / fails (CI) the test when it is not
// configured or not accepting connections.
func RedisAddr(tb testing.TB) string {
	tb.Helper()
	addr := os.Getenv(envRedis)
	if addr == "" {
		unavailable(tb, envRedis+" is not set (start redis-server and point it there)")
		return ""
	}
	reachable(tb, addr, envRedis)
	return addr
}

func reachable(tb testing.TB, hostport, env string) {
	tb.Helper()
	c, err := net.DialTimeout("tcp", hostport, 2*time.Second)
	if err != nil {
		unavailable(tb, env+"="+hostport+" is not reachable: "+err.Error())
		return
	}
	_ = c.Close()
}

func unavailable(tb testing.TB, why string) {
	tb.Helper()
	if Required() {
		tb.Fatalf("testinfra: integration infrastructure required (%s=1) but %s", envRequire, why)
		return // unreachable with a real testing.TB (Fatalf exits the goroutine); kept for fakes
	}
	tb.Skipf("testinfra: skipping integration test: %s", why)
}
