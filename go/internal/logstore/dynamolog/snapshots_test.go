package dynamolog_test

import (
	"bytes"
	"context"
	"errors"
	"math"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/logstore/dynamolog"
)

// A big snapshot that has lost a part is said to be broken, with its room_seq, so that the walk to the older ones
// can go on.
func TestASnapshotWithoutAPartIsPassedOver(t *testing.T) {
	t.Parallel()
	db := newClient(t, nil)
	tables := newTables(t, db)
	s := dynamolog.New(db, tables, dynamolog.WithCallTimeout(suiteTimeout))
	ctx, cancel := context.WithTimeout(bg(t), suiteTimeout)
	defer cancel()
	appendN(t, s, "r", 1, 20, 1)
	old, big := []byte("whole"), bytes.Repeat([]byte{0x5a}, 2*logstore.MaxEventBytes+1)
	for seq, blob := range map[uint64][]byte{10: old, 20: big} {
		if err := s.WriteSnapshot(ctx, "r", seq, 1, blob); err != nil {
			t.Fatal(err)
		}
	}

	parts, err := db.Query(ctx, &dynamodb.QueryInput{
		TableName:                 &tables.Snapshots,
		KeyConditionExpression:    aws.String("room_id = :r AND snap_seq < :zero"),
		ExpressionAttributeValues: map[string]types.AttributeValue{":r": &types.AttributeValueMemberS{Value: "r"}, ":zero": &types.AttributeValueMemberN{Value: "0"}},
	})
	if err != nil || len(parts.Items) != 3 {
		t.Fatalf("%d parts, %v; want 3", len(parts.Items), err)
	}
	gone := parts.Items[1]
	if _, err := db.DeleteItem(ctx, &dynamodb.DeleteItemInput{
		TableName: &tables.Snapshots,
		Key:       map[string]types.AttributeValue{"room_id": gone["room_id"], "snap_seq": gone["snap_seq"]},
	}); err != nil {
		t.Fatal(err)
	}

	if data, seq, ok, err := s.ReadSnapshotBefore(ctx, "r", math.MaxUint64); !errors.Is(err, logstore.ErrBrokenSnapshot) || ok || seq != 20 || data != nil {
		t.Fatalf("the newest = %d bytes @%d (ok %v), %v; want ErrBrokenSnapshot @20", len(data), seq, ok, err)
	}
	if data, seq, ok, err := s.ReadSnapshotBefore(ctx, "r", 20); err != nil || !ok || seq != 10 || !bytes.Equal(data, old) {
		t.Fatalf("the one before = %q @%d (ok %v), %v", data, seq, ok, err)
	}
}

// Snapshots that piled up while the node could not delete are all gone after one prune, and no transaction of it
// deletes more than DynamoDB's 4 MB, to which it holds the deleted items too. (DynamoDB Local does not.)
func TestAPileOfSnapshotsIsPruned(t *testing.T) {
	t.Parallel()
	fh := newFaultHTTP(nil)
	fh.record = true
	db := newClient(t, fh)
	s := dynamolog.New(db, newTables(t, db), dynamolog.WithCallTimeout(suiteTimeout))
	ctx, cancel := context.WithTimeout(bg(t), suiteTimeout)
	defer cancel()
	const n = 15
	appendN(t, s, "r", 1, n, 1)
	blob := bytes.Repeat([]byte{0x5a}, logstore.MaxEventBytes)
	for seq := range uint64(n) {
		if err := s.WriteSnapshot(ctx, "r", seq+1, 1, blob); err != nil {
			t.Fatal(err)
		}
	}
	if kept, err := s.PruneSnapshots(ctx, "r", 3, 1); err != nil || len(kept) != 3 || kept[2] != n-2 {
		t.Fatalf("PruneSnapshots(keep 3) = %v, %v", kept, err)
	}
	if _, seq, ok, err := s.ReadSnapshotBefore(ctx, "r", n-2); err != nil || ok {
		t.Fatalf("there is still one @%d, %v", seq, err)
	}
	deleted := 0
	for _, body := range fh.recorded("TransactWriteItems") {
		n := bytes.Count(body, []byte(`"Delete":`))
		if n*logstore.MaxEventBytes > 4<<20-100_000 {
			t.Errorf("one transaction deletes %d snapshots of %d bytes", n, logstore.MaxEventBytes)
		}
		deleted += n
	}
	if deleted != n-3 {
		t.Errorf("%d were deleted, want %d", deleted, n-3)
	}
}
