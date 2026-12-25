package dynamolog

import (
	"context"
	"errors"
	"fmt"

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

// readMeta reads and decodes META with one strongly consistent GetItem (1 RRU). Read starts with
// it, which is what makes Read exact below the floor: +1 RRU per Read, ≈ $39/mo at 1,000 classes
// for the recommended Tail reads of docs/09-cost.md §3.1 (1,525 per class-hour). A cheaper Read
// cannot tell a compacted fromSeq from a live one while the compacted events are still stored.
func (s *Store) readMeta(ctx context.Context, roomID string) (meta, error) {
	ctx, cancel := s.bounded(ctx)
	defer cancel()
	item, err := s.getItem(ctx, metaKey(roomID))
	if err != nil {
		return meta{}, fail(ctx, "read META "+roomID, err)
	}
	m, err := decodeMeta(item)
	if err != nil {
		return meta{}, fmt.Errorf("META: %w", err)
	}
	return m, nil
}

// Floor implements logstore.Compaction. A room whose META has expired is gone: floor 0.
func (s *Store) Floor(ctx context.Context, roomID string) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	m, err := s.readMeta(ctx, roomID)
	if err != nil {
		return 0, fmt.Errorf("dynamolog: floor %q: %w", roomID, err)
	}
	if m.gone(s.nowSec()) {
		return 0, nil
	}
	return m.floor, nil
}

// errCompactNoop: the floor is already at or above the one asked for. Internal: Compact then
// only raises the epoch (and refreshes the room), as a Fence.
var errCompactNoop = errors.New("dynamolog: the floor is already there")

// Compact implements logstore.Compaction. It is one conditional UpdateItem of META, an owner write
// like Fence (retention.go: the same epoch and lifetime conditions, and the same refresh):
//
//	SET floor = :f, epoch = :e
//	IF (no epoch OR epoch <= :e) AND snap_max >= :f AND head >= :f AND (no floor OR floor < :f)
//
// A failed condition is classified from the old META item DynamoDB returns with it (ALL_OLD), as
// Append's are: a higher stored epoch is ErrFenced; no snapshot, or a floor above the newest one or
// above the head, is ErrNotCovered, and so is a room with no live META (none, or expired: its new
// lifetime has no snapshot yet). What is left is a floor at or below the current one, where only
// the epoch may change: a Fence raises it. DynamoDB has no max(), so "the floor never falls"
// cannot share the SET. snap_max is cleared when a lifetime starts over, so a cover is always a
// snapshot of this lifetime, and the newest snapshot is kept alive with the events (retention.go).
//
// Cost: 1 WRU (META is under 1 KB), 2 for a no-op (a failed condition is billed as a write). At
// the runtime's 7 passes per class-hour that is ≈ $0.9/mo at 1,000 classes.
func (s *Store) Compact(ctx context.Context, roomID string, floor, epoch uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	bctx, cancel := s.bounded(ctx)
	defer cancel()
	op := fmt.Sprintf("compact %q to %d epoch %d", roomID, floor, epoch)
	err := s.write(bctx, writeReq{
		op: opCompact, room: roomID, seq: floor, epoch: epoch, name: op,
		empty: fmt.Errorf("dynamolog: %s: no snapshot: %w", op, logstore.ErrNotCovered),
		check: func(m meta) error {
			switch {
			case !m.hasSnap || floor > m.snapMax || floor > m.head:
				return fmt.Errorf("dynamolog: %s: newest snapshot %d (any: %v), head %d: %w",
					op, m.snapMax, m.hasSnap, m.head, logstore.ErrNotCovered)
			case m.hasFloor && m.floor >= floor:
				return errCompactNoop
			}
			return nil
		},
		try: func(ctx context.Context, p plan, now uint64) (map[string]types.AttributeValue, bool, error) {
			x := s.compactExpr(floor, epoch, p, now)
			return s.updateMeta(ctx, op, roomID, x)
		},
	})
	if errors.Is(err, errCompactNoop) {
		cancel()
		return s.Fence(ctx, roomID, epoch)
	}
	return err
}

// compactExpr is Compact's META update: metaExpr's (epoch, lifetime, refresh), plus the floor.
func (s *Store) compactExpr(floor, epoch uint64, p plan, now uint64) *expr {
	x := s.metaExpr(opCompact, 0, epoch, p, now)
	x.n("#sm", attrSnapMax, "#fl", attrFloor).v(":f", floor)
	x.set = append(x.set, "#fl = :f")
	x.cond = append(x.cond, "#sm >= :f", "(attribute_not_exists(#fl) OR #fl < :f)")
	if floor > 0 { // an empty room has no head attribute, and every head is >= 0
		x.n("#h", attrHead)
		x.cond = append(x.cond, "#h >= :f")
	}
	return x
}

// updateMeta runs one conditional UpdateItem of META (retrying a TransactionConflict, see
// retryConflicts). It returns the old item and failed=true when the condition failed.
func (s *Store) updateMeta(ctx context.Context, op, roomID string, x *expr) (map[string]types.AttributeValue, bool, error) {
	err := s.retryConflicts(ctx, func() error {
		_, err := s.db.UpdateItem(ctx, &dynamodb.UpdateItemInput{
			TableName:                           &s.tables.Log,
			Key:                                 metaKey(roomID),
			UpdateExpression:                    x.update(),
			ConditionExpression:                 x.condition(),
			ExpressionAttributeNames:            x.names,
			ExpressionAttributeValues:           x.values,
			ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureAllOld,
		})
		return err
	})
	var ccf *types.ConditionalCheckFailedException
	switch {
	case err == nil:
		return nil, false, nil
	case errors.As(err, &ccf):
		return ccf.Item, true, nil
	default:
		return nil, false, fail(ctx, op, err)
	}
}
