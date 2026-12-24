package testinfra

import (
	"net"
	"testing"
)

// fakeTB records what a helper did instead of skipping or failing the real test.
type fakeTB struct {
	testing.TB
	skipped, failed bool
}

func (f *fakeTB) Helper()               {}
func (f *fakeTB) Skipf(string, ...any)  { f.skipped = true }
func (f *fakeTB) Fatalf(string, ...any) { f.failed = true }

func TestMissingInfraSkipsLocally(t *testing.T) {
	t.Setenv(envRequire, "")
	t.Setenv(envDynamoDB, "")
	t.Setenv(envRedis, "")

	for name, call := range map[string]func(testing.TB) string{"dynamodb": DynamoDBEndpoint, "redis": RedisAddr} {
		f := &fakeTB{TB: t}
		call(f)
		if !f.skipped || f.failed {
			t.Errorf("%s: skipped=%v failed=%v, want a skip and no failure", name, f.skipped, f.failed)
		}
	}
}

// The CI guarantee: with AETHER_REQUIRE_INTEGRATION=1 a missing or dead service is a failure, never
// a skip — otherwise a broken service container would make the integration suite vacuously green.
func TestMissingInfraFailsWhenRequired(t *testing.T) {
	t.Setenv(envRequire, "1")

	dead := deadAddr(t)
	cases := map[string]struct {
		env, val string
		call     func(testing.TB) string
	}{
		"dynamodb unset":  {envDynamoDB, "", DynamoDBEndpoint},
		"dynamodb dead":   {envDynamoDB, "http://" + dead, DynamoDBEndpoint},
		"dynamodb bad":    {envDynamoDB, "http://[::1", DynamoDBEndpoint},
		"dynamodb noport": {envDynamoDB, "http://localhost", DynamoDBEndpoint},
		"redis unset":     {envRedis, "", RedisAddr},
		"redis dead":      {envRedis, dead, RedisAddr},
	}
	for name, c := range cases {
		t.Setenv(c.env, c.val)
		f := &fakeTB{TB: t}
		c.call(f)
		if !f.failed || f.skipped {
			t.Errorf("%s: failed=%v skipped=%v, want a failure and no skip", name, f.failed, f.skipped)
		}
	}
}

func TestReachableInfraIsReturned(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	t.Setenv(envRequire, "1")
	t.Setenv(envRedis, ln.Addr().String())
	t.Setenv(envDynamoDB, "http://"+ln.Addr().String())

	f := &fakeTB{TB: t}
	if got := RedisAddr(f); got != ln.Addr().String() || f.failed || f.skipped {
		t.Errorf("RedisAddr = %q (failed=%v skipped=%v)", got, f.failed, f.skipped)
	}
	if got := DynamoDBEndpoint(f); got != "http://"+ln.Addr().String() || f.failed || f.skipped {
		t.Errorf("DynamoDBEndpoint = %q (failed=%v skipped=%v)", got, f.failed, f.skipped)
	}
}

// deadAddr returns a loopback address nothing is listening on.
func deadAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

// A malformed endpoint is a configuration error and fails even locally, where a missing one skips.
func TestMalformedDynamoDBEndpointFailsEvenLocally(t *testing.T) {
	t.Setenv(envRequire, "")
	for _, ep := range []string{"http://[::1", "http://localhost", "not a url"} {
		t.Setenv(envDynamoDB, ep)
		f := &fakeTB{TB: t}
		DynamoDBEndpoint(f)
		if !f.failed || f.skipped {
			t.Errorf("%q: failed=%v skipped=%v, want a failure and no skip", ep, f.failed, f.skipped)
		}
	}
}
