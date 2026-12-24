package dynamo_test

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/SamarthParnami/aether/go/internal/coord/dynamo"
)

// recorder is a fake API that records every request and answers with one canned lease held by
// node-a. It never talks to a store. These tests pin what the adapter SENDS, which DynamoDB Local
// cannot show: Local serves every read consistently, and the SDK happens to refuse a dead context
// before it sends anything.
type recorder struct {
	mu      sync.Mutex
	updates []*dynamodb.UpdateItemInput
	gets    []*dynamodb.GetItemInput
}

func heldByA() map[string]types.AttributeValue {
	return map[string]types.AttributeValue{
		"room_id":   &types.AttributeValueMemberS{Value: "room"},
		"owner":     &types.AttributeValueMemberS{Value: "node-a"},
		"addr":      &types.AttributeValueMemberS{Value: "10.0.0.1:9090"},
		"expiry_ms": &types.AttributeValueMemberN{Value: strconv.FormatInt(at(ttl).UnixMilli(), 10)},
		"token":     &types.AttributeValueMemberN{Value: "7"},
	}
}

func (r *recorder) UpdateItem(
	_ context.Context, in *dynamodb.UpdateItemInput, _ ...func(*dynamodb.Options),
) (*dynamodb.UpdateItemOutput, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.updates = append(r.updates, in)
	return &dynamodb.UpdateItemOutput{Attributes: heldByA()}, nil
}

func (r *recorder) GetItem(
	_ context.Context, in *dynamodb.GetItemInput, _ ...func(*dynamodb.Options),
) (*dynamodb.GetItemOutput, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.gets = append(r.gets, in)
	return &dynamodb.GetItemOutput{Item: heldByA()}, nil
}

// TestDeadContextNeverReachesTheStore pins requirement 2's second half on coord.Coordinator: a call
// whose ctx is already done must not take effect. The adapter checks ctx itself, before it builds
// a request, rather than trusting the SDK to: a call that never leaves the process cannot land.
func TestDeadContextNeverReachesTheStore(t *testing.T) {
	rec := &recorder{}
	c := dynamo.New(rec, "aether-leases")
	dead, cancel := context.WithCancel(context.Background())
	cancel()

	check := func(method string, err error) {
		t.Helper()
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("%s with a dead context: err = %v, want context.Canceled", method, err)
		}
	}
	_, _, err := c.Claim(dead, "room", "node-a", "10.0.0.1:9090", at(0), ttl)
	check("Claim", err)
	_, _, err = c.Renew(dead, "room", "node-a", at(0), ttl)
	check("Renew", err)
	check("Release", c.Release(dead, "room", "node-a"))
	_, _, err = c.Current(dead, "room", at(0))
	check("Current", err)

	if len(rec.updates)+len(rec.gets) != 0 {
		t.Fatalf("dead-context calls reached the store: %d UpdateItem, %d GetItem", len(rec.updates), len(rec.gets))
	}
}

// TestCurrentIsAStronglyConsistentRead pins the read-your-writes assumption coordtest.Run states:
// an eventually consistent GetItem may miss a Claim that has already returned, and route to the
// previous owner or report the room unowned. DynamoDB Local is always consistent, so only the
// request shows it.
func TestCurrentIsAStronglyConsistentRead(t *testing.T) {
	rec := &recorder{}
	c := dynamo.New(rec, "aether-leases")
	if _, _, err := c.Current(context.Background(), "room", at(0)); err != nil {
		t.Fatal(err)
	}
	if len(rec.gets) != 1 {
		t.Fatalf("Current sent %d GetItem requests, want 1", len(rec.gets))
	}
	if cr := rec.gets[0].ConsistentRead; cr == nil || !*cr {
		t.Fatalf("Current's GetItem has ConsistentRead = %v, want true", cr)
	}
}

// TestEveryWriteIsConditional pins requirement 4 at the request level: Claim, Renew and Release
// each reach the store only as UpdateItem calls that carry a ConditionExpression, so the store
// decides each write on the item it holds when the write lands. (The adapter's API has no PutItem
// or DeleteItem at all.) The behaviour behind each condition is pinned by coordtest.Run's
// StaleHolderRacingATakeoverIsOrderedByTheStore case, run against DynamoDB Local.
func TestEveryWriteIsConditional(t *testing.T) {
	rec := &recorder{}
	c := dynamo.New(rec, "aether-leases")
	ctx := context.Background()
	if _, _, err := c.Claim(ctx, "room", "node-a", "10.0.0.1:9090", at(0), ttl); err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.Renew(ctx, "room", "node-a", at(0), ttl); err != nil {
		t.Fatal(err)
	}
	if err := c.Release(ctx, "room", "node-a"); err != nil {
		t.Fatal(err)
	}
	if len(rec.updates) != 3 {
		t.Fatalf("Claim, Renew and Release sent %d UpdateItem requests, want 3", len(rec.updates))
	}
	for i, in := range rec.updates {
		if in.ConditionExpression == nil || *in.ConditionExpression == "" {
			t.Fatalf("write %d (%v) has no ConditionExpression", i, in.UpdateExpression)
		}
	}
}
