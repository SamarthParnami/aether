package dynamolog_test

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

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
// Local, with small Query pages so every multi-event Read crosses page boundaries. Its retention
// cases (R1–R6) allow the store's refresh lag plus its read skew allowance as slack.
func TestConformance(t *testing.T) {
	t.Parallel()
	db := newClient(t, nil)
	logstoretest.Run(t, func(t *testing.T) logstore.LogStore {
		return dynamolog.New(db, newTables(t, db), dynamolog.WithPageSize(7), dynamolog.WithCallTimeout(suiteTimeout))
	}, logstoretest.WithRetention(retentionStore(db), dynamolog.DefaultRefreshLag+dynamolog.DefaultClockSkew))
}

// retentionStore is the suite's RetentionFactory: a store on new tables whose clock is the case's,
// and a reaper that deletes what DynamoDB's TTL would have deleted by then (DynamoDB Local runs no
// TTL deletion), at the instant each item expires, and counts what is left.
func retentionStore(db *dynamodb.Client) logstoretest.RetentionFactory {
	return func(t *testing.T, clock func() time.Time, retention time.Duration) (logstore.LogStore, logstoretest.Reaper) {
		tables := newTables(t, db)
		s := dynamolog.New(db, tables, dynamolog.WithPageSize(7), dynamolog.WithCallTimeout(suiteTimeout),
			dynamolog.WithClock(clock), dynamolog.WithRetention(retention))
		return s, func(t *testing.T, now time.Time) int { return reapAt(t, db, tables, now) }
	}
}

// reapAt deletes every item of both tables whose expires_at is at or before now, and returns how
// many items are left.
func reapAt(t *testing.T, db *dynamodb.Client, tables dynamolog.Tables, now time.Time) (left int) {
	t.Helper()
	ctx := bg(t)
	for _, tb := range []struct{ name, sk string }{{tables.Log, "room_seq"}, {tables.Snapshots, "snap_seq"}} {
		in := &dynamodb.ScanInput{
			TableName:                aws.String(tb.name),
			ProjectionExpression:     aws.String("#r, #k, #x"),
			ExpressionAttributeNames: map[string]string{"#x": "expires_at", "#r": "room_id", "#k": tb.sk},
			ConsistentRead:           aws.Bool(true),
		}
		for {
			out, err := db.Scan(ctx, in)
			if err != nil {
				t.Fatalf("reaper scan: %v", err)
			}
			for _, it := range out.Items {
				x, ok := it["expires_at"].(*types.AttributeValueMemberN)
				if !ok {
					left++
					continue
				}
				exp, err := strconv.ParseInt(x.Value, 10, 64)
				if err != nil {
					t.Fatalf("expires_at %q: %v", x.Value, err)
				}
				if exp > now.Unix() {
					left++
					continue
				}
				k := map[string]types.AttributeValue{"room_id": it["room_id"], tb.sk: it[tb.sk]}
				if _, err := db.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: aws.String(tb.name), Key: k}); err != nil {
					t.Fatalf("reaper delete: %v", err)
				}
			}
			if len(out.LastEvaluatedKey) == 0 {
				break
			}
			in.ExclusiveStartKey = out.LastEvaluatedKey
		}
	}
	return left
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
