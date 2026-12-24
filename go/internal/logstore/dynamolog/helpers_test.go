package dynamolog_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"

	"github.com/SamarthParnami/aether/go/internal/logstore/dynamolog"
	"github.com/SamarthParnami/aether/go/internal/testinfra"
)

// localCreds are static fake credentials. DynamoDB Local scopes tables by access key and region
// (unless started with -sharedDb), so every client in these tests uses the same pair.
var localCreds = aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
	return aws.Credentials{AccessKeyID: "aetherlocal", SecretAccessKey: "aetherlocal", Source: "test"}, nil
})

// newClient returns a DynamoDB client for DynamoDB Local (skipping locally, failing in CI when it
// is absent). httpc, if non-nil, replaces the HTTP client — the fault-injection seam.
func newClient(t *testing.T, httpc aws.HTTPClient, opts ...func(*dynamodb.Options)) *dynamodb.Client {
	t.Helper()
	ep := testinfra.DynamoDBEndpoint(t)
	o := dynamodb.Options{
		Region:       "ap-south-1",
		BaseEndpoint: aws.String(ep),
		Credentials:  localCreds,
	}
	if httpc != nil {
		o.HTTPClient = httpc
	}
	return dynamodb.New(o, opts...)
}

var tableSeq atomic.Int64

// localSlots bounds how many tests in this package use DynamoDB Local at once. Local is one JVM
// that serialises much of its work. With every parallel test (and the racing cases' own
// goroutines) on it together, a single call can queue for tens of seconds on a loaded machine, and
// a semantic test then fails on a timeout that says nothing about the store. Timeouts have their
// own deterministic tests (faultHTTP). A test waits for its slot before it builds a store, so no
// call timeout covers the wait.
var localSlots = make(chan struct{}, 4)

var holdingSlot sync.Map // *testing.T -> struct{}: one slot per test, however many tables it makes

func useLocal(t *testing.T) {
	t.Helper()
	if _, held := holdingSlot.LoadOrStore(t, struct{}{}); held {
		return
	}
	localSlots <- struct{}{}
	t.Cleanup(func() { // registered first, so it runs after the test's table cleanup
		holdingSlot.Delete(t)
		<-localSlots
	})
}

// newTables creates a fresh, uniquely named pair of tables for one test and deletes them after.
func newTables(t *testing.T, db dynamolog.TableAdmin) dynamolog.Tables {
	t.Helper()
	useLocal(t)
	suffix := fmt.Sprintf("%d-%d", time.Now().UnixNano(), tableSeq.Add(1))
	tables := dynamolog.Tables{Log: "test-log-" + suffix, Snapshots: "test-snap-" + suffix}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := dynamolog.CreateTables(ctx, db, tables); err != nil {
		t.Fatalf("CreateTables: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := dynamolog.DeleteTables(ctx, db, tables); err != nil {
			t.Errorf("DeleteTables: %v", err)
		}
	})
	return tables
}
