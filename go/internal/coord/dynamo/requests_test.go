package dynamo_test

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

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

// deadlineRec records how much time the ctx of each request has left when it is sent.
type deadlineRec struct {
	recorder
	left []time.Duration // -1: no deadline at all
}

func (d *deadlineRec) UpdateItem(
	ctx context.Context, in *dynamodb.UpdateItemInput, o ...func(*dynamodb.Options),
) (*dynamodb.UpdateItemOutput, error) {
	d.note(ctx)
	return d.recorder.UpdateItem(ctx, in, o...)
}

func (d *deadlineRec) GetItem(
	ctx context.Context, in *dynamodb.GetItemInput, o ...func(*dynamodb.Options),
) (*dynamodb.GetItemOutput, error) {
	d.note(ctx)
	return d.recorder.GetItem(ctx, in, o...)
}

func (d *deadlineRec) note(ctx context.Context) {
	d.mu.Lock()
	defer d.mu.Unlock()
	dl, ok := ctx.Deadline()
	if !ok {
		d.left = append(d.left, -1)
		return
	}
	d.left = append(d.left, time.Until(dl))
}

// TestDefaultBudgetReachesTheStore pins requirement 1 for the adapter production builds: one made
// with no options bounds every request it sends by DefaultCallTimeout. Each request's ctx carries a
// deadline, in the future, no further away than the default. The other budget tests all set their
// own WithCallTimeout, so without this one a default of zero (every call fails at once) or of none
// (a stalled store hangs the caller) would pass them all.
func TestDefaultBudgetReachesTheStore(t *testing.T) {
	rec := &deadlineRec{}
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
	if _, _, err := c.Current(ctx, "room", at(0)); err != nil {
		t.Fatal(err)
	}
	if len(rec.left) != 4 {
		t.Fatalf("recorded %d requests, want 4 (one per method)", len(rec.left))
	}
	for i, l := range rec.left {
		if l <= 0 || l > dynamo.DefaultCallTimeout {
			t.Fatalf("request %d: time left on its ctx = %v, want in (0, %v]", i, l, dynamo.DefaultCallTimeout)
		}
	}
	// The default must leave room for a retry inside the renewal interval: TTL/3 = 2 s at the
	// production TTL of 6 s (AETHER_LEASE_TTL).
	if dynamo.DefaultCallTimeout > 2*time.Second {
		t.Fatalf("DefaultCallTimeout = %v, want well under the 2 s renewal interval", dynamo.DefaultCallTimeout)
	}
}

// TestRefusedInputsNeverReachTheStore — an empty owner id (a node with no AETHER_NODE_ID) and a
// clock before 1970 are refused with an error that names the adapter, the method and the room, and
// with no request sent. An empty owner would be stored as "no owner", so the claimant would "win" a
// room nobody could see it holding. A pre-1970 now would seed a negative token, which no reader
// could parse back: the room would answer every later call with an error.
func TestRefusedInputsNeverReachTheStore(t *testing.T) {
	rec := &recorder{}
	c := dynamo.New(rec, "aether-leases")
	ctx := context.Background()
	before1970 := time.Unix(0, 0).Add(-time.Millisecond)

	check := func(what, method string, err error) {
		t.Helper()
		if err == nil {
			t.Fatalf("%s: nil error", what)
		}
		if want := `coord/dynamo: ` + method + ` "room": `; !strings.HasPrefix(err.Error(), want) {
			t.Fatalf("%s: error %q, want it to start %q", what, err, want)
		}
	}
	_, _, err := c.Claim(ctx, "room", "", "10.0.0.1:9090", at(0), ttl)
	check("Claim with an empty owner", "claim", err)
	_, _, err = c.Renew(ctx, "room", "", at(0), ttl)
	check("Renew with an empty owner", "renew", err)
	check("Release with an empty owner", "release", c.Release(ctx, "room", ""))

	_, _, err = c.Claim(ctx, "room", "node-a", "10.0.0.1:9090", before1970, ttl)
	check("Claim before 1970", "claim", err)
	_, _, err = c.Renew(ctx, "room", "node-a", before1970, ttl)
	check("Renew before 1970", "renew", err)
	_, _, err = c.Current(ctx, "room", before1970)
	check("Current before 1970", "current", err)

	if len(rec.updates)+len(rec.gets) != 0 {
		t.Fatalf("refused calls reached the store: %d UpdateItem, %d GetItem", len(rec.updates), len(rec.gets))
	}

	// 1970 itself is a valid instant (if an unlikely one); only BEFORE it is refused.
	if _, _, err := c.Current(ctx, "room", time.Unix(0, 0)); err != nil {
		t.Fatalf("Current at the Unix epoch: %v", err)
	}
}
