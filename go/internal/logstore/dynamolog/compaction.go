package dynamolog

import (
	"context"
	"errors"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/SamarthParnami/aether/go/internal/logstore"
)

// The floor lives in META next to the head and the fencing epoch, with snap_max, the newest
// snapshot's seq (written in the snapshot's own transaction, see snapshots.go). Compact's guard,
// "never above the newest snapshot, never above the head", is then a condition on that one item.
//
// Compaction deletes no event. Events at or below the floor stay until the retention TTL (D-RET)
// removes them, and Read refuses a fromSeq below the floor and checks that what it returns has no
// hole, so it never matters when that happens.

// floorAndHead reads META's floor and head with one strongly consistent GetItem (1 RRU). It is
// what makes Read exact below the floor: +1 RRU per Read, ≈ $39/mo at 1,000 classes for the
// recommended Tail reads of docs/09-cost.md §3.1 (1,525 per class-hour). A cheaper Read cannot
// tell a compacted fromSeq from a live one while the compacted events are still stored.
func (s *Store) floorAndHead(ctx context.Context, roomID string) (floor, head uint64, err error) {
	ctx, cancel := s.bounded(ctx)
	defer cancel()
	out, err := s.db.GetItem(ctx, &dynamodb.GetItemInput{
		TableName:                &s.tables.Log,
		Key:                      metaKey(roomID),
		ConsistentRead:           aws.Bool(true),
		ProjectionExpression:     aws.String("#f, #h"),
		ExpressionAttributeNames: map[string]string{"#f": attrFloor, "#h": attrHead},
	})
	if err != nil {
		return 0, 0, fail(ctx, "read floor "+roomID, err)
	}
	if floor, err = uintAttr(out.Item, attrFloor); err != nil {
		return 0, 0, fmt.Errorf("dynamolog: floor %q: %w", roomID, err)
	}
	if head, err = uintAttr(out.Item, attrHead); err != nil {
		return 0, 0, fmt.Errorf("dynamolog: floor %q: %w", roomID, err)
	}
	return floor, head, nil
}

// Floor implements logstore.Compaction.
func (s *Store) Floor(ctx context.Context, roomID string) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	floor, _, err := s.floorAndHead(ctx, roomID)
	return floor, err
}

// Compact implements logstore.Compaction. It is one conditional UpdateItem of META:
//
//	SET floor = :f, epoch = :e
//	IF (no epoch OR epoch <= :e) AND snap_max >= :f AND head >= :f AND (no floor OR floor < :f)
//
// A failed condition is classified from the old META item DynamoDB returns with it (ALL_OLD), as
// Append's are: a higher stored epoch is ErrFenced; no snapshot, or a floor above the newest one or
// above the head, is ErrNotCovered. What is left is a floor at or below the current one, where only
// the epoch may change: at the stored epoch nothing is written at all, otherwise an epoch-only
// Update (Fence) raises it. DynamoDB has no max(), so "the floor never falls" cannot share the SET.
//
// Cost: 1 WRU (META is under 1 KB), 2 for a no-op at a new epoch (a failed condition is billed as
// a write). At the runtime's 7 passes per class-hour that is ≈ $0.9/mo at 1,000 classes.
func (s *Store) Compact(ctx context.Context, roomID string, floor, epoch uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	ctx, cancel := s.bounded(ctx)
	defer cancel()
	op := fmt.Sprintf("compact %q to %d epoch %d", roomID, floor, epoch)
	names := map[string]string{"#e": attrEpoch, "#m": attrSnapMax, "#f": attrFloor}
	cond := "(attribute_not_exists(#e) OR #e <= :e) AND #m >= :f AND (attribute_not_exists(#f) OR #f < :f)"
	if floor > 0 { // an empty room has no head attribute, and every head is >= 0
		names["#h"] = attrHead
		cond += " AND #h >= :f"
	}
	err := s.retryConflicts(ctx, func() error {
		_, err := s.db.UpdateItem(ctx, &dynamodb.UpdateItemInput{
			TableName:                           &s.tables.Log,
			Key:                                 metaKey(roomID),
			UpdateExpression:                    aws.String("SET #f = :f, #e = :e"),
			ConditionExpression:                 aws.String(cond),
			ExpressionAttributeNames:            names,
			ExpressionAttributeValues:           map[string]types.AttributeValue{":e": num(epoch), ":f": num(floor)},
			ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureAllOld,
		})
		return err
	})
	var ccf *types.ConditionalCheckFailedException
	switch {
	case err == nil:
		return nil
	case !errors.As(err, &ccf):
		return fail(ctx, op, err)
	}
	old := ccf.Item
	var v [3]uint64 // stored epoch, head, newest snapshot
	for i, name := range []string{attrEpoch, attrHead, attrSnapMax} {
		if v[i], err = uintAttr(old, name); err != nil {
			return fmt.Errorf("dynamolog: %s: %w", op, err)
		}
	}
	stored, head, newest := v[0], v[1], v[2]
	_, hasSnap := old[attrSnapMax]
	switch {
	case stored > epoch:
		return fmt.Errorf("dynamolog: %s: stored epoch %d: %w", op, stored, logstore.ErrFenced)
	case !hasSnap || floor > newest || floor > head:
		return fmt.Errorf("dynamolog: %s: newest snapshot %d (any: %v), head %d: %w", op, newest, hasSnap, head, logstore.ErrNotCovered)
	case stored == epoch:
		return nil // the floor is already at or above floor, and the epoch is epoch: nothing changes
	}
	return s.Fence(ctx, roomID, epoch)
}
