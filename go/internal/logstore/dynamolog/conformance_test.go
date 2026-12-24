package dynamolog_test

import (
	"context"
	"testing"
	"time"

	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/logstore/dynamolog"
	"github.com/SamarthParnami/aether/go/internal/logstore/logstoretest"
)

// suiteTimeout is the call timeout for the semantic suites. DynamoDB Local (an in-process SQLite
// behind a JVM) now and then stalls a single request for over a second, so the production default
// (2s) would make these semantics tests flaky without testing anything; latency and timeouts are
// tested on their own, deterministically, in faults_test.go.
const suiteTimeout = 20 * time.Second

// The DynamoDB store passes the same conformance suite as the in-memory store, against DynamoDB
// Local, with small Query pages so every multi-event Read crosses page boundaries.
func TestConformance(t *testing.T) {
	t.Parallel()
	db := newClient(t, nil)
	logstoretest.Run(t, func(t *testing.T) logstore.LogStore {
		return dynamolog.New(db, newTables(t, db), dynamolog.WithPageSize(7), dynamolog.WithCallTimeout(suiteTimeout))
	})
}

// And with DynamoDB's own (1 MB) pages, the production setting.
func TestConformanceDefaultPaging(t *testing.T) {
	t.Parallel()
	db := newClient(t, nil)
	logstoretest.Run(t, func(t *testing.T) logstore.LogStore {
		return dynamolog.New(db, newTables(t, db), dynamolog.WithCallTimeout(suiteTimeout))
	})
}

func TestCreateTablesIsIdempotent(t *testing.T) {
	db := newClient(t, nil)
	tables := newTables(t, db)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := dynamolog.CreateTables(ctx, db, tables); err != nil {
		t.Fatalf("second CreateTables: %v", err)
	}
	if err := dynamolog.DeleteTables(ctx, db, tables); err != nil {
		t.Fatalf("DeleteTables: %v", err)
	}
	if err := dynamolog.DeleteTables(ctx, db, tables); err != nil {
		t.Fatalf("DeleteTables of missing tables: %v", err)
	}
}

func TestDefaultTables(t *testing.T) {
	if got := dynamolog.DefaultTables(); got.Log != "aether-log" || got.Snapshots != "aether-snapshots" {
		t.Fatalf("DefaultTables() = %+v", got)
	}
}
