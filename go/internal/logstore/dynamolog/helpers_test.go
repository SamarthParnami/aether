package dynamolog_test

import (
	"context"
	"fmt"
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

// newTables creates a fresh, uniquely named pair of tables for one test and deletes them after.
func newTables(t *testing.T, db dynamolog.TableAdmin) dynamolog.Tables {
	t.Helper()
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
