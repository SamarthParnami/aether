package dynamolog

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/SamarthParnami/aether/go/internal/logstore"
)

// Snapshots of any size, in the snapshot table:
//
//   - A blob of up to MaxEventBytes is one item, its manifest at snap_seq = seq, holding the blob.
//     That is every snapshot today (a class's state is ≈ 4 KB): one transaction, nothing else.
//   - A larger blob is cut into parts of MaxEventBytes, each a plain PutItem at a negative snap_seq
//     unique to this write: -(wid·10^7 + i) for part i, wid a random number per write. Then the
//     manifest (wid, parts, size, no data) is written in the fenced transaction, last. A reader
//     reads the manifest, then exactly the parts it names, so it sees a whole blob or the snapshot
//     that was there before: never part of one, and never parts of two writes mixed. Parts sit in
//     the room's own partition, below every manifest, so they need no escaping of the room id and
//     one Query finds them all. Parts are not fenced: a deposed or failed writer's parts are named
//     by no manifest and so invisible; PruneSnapshots sweeps them.
//
// Cost: parts are written outside the transaction at 1 WRU per KB, half the transactional rate, so
// a 1 MiB snapshot is ≈ 1,030 WRU (≈ $0.00073) plus 4 WRU for META and the manifest. Reading it
// back is ≈ 260 RRU, strongly consistent.
const (
	partWidth = 10_000_000 // parts per write; part keys are wid·partWidth + i, negated
	maxPrune  = 99         // manifest deletes per TransactWriteItems (100 items, with META)
)

func partKey(wid, i uint64) types.AttributeValue {
	return &types.AttributeValueMemberN{Value: fmt.Sprintf("-%d%07d", wid, i)}
}

// errSnapMaxAbove: the room's newest snapshot is above this one, so META's snap_max must not be
// set. Internal: WriteSnapshot retries without raising snap_max.
var errSnapMaxAbove = errors.New("dynamolog: a newer snapshot exists")

// snapshotMeta is the META half of WriteSnapshot: raise the epoch, on condition the writer is not
// fenced and seq is not above the head; with raise, also set snap_max = seq, on condition it does
// not lower it. A snapshot below the newest (a late older write) takes a second attempt without
// raise: DynamoDB has no max().
func (s *Store) snapshotMeta(roomID string, seq, epoch uint64, raise bool) *types.Update {
	names := map[string]string{"#e": attrEpoch}
	values := map[string]types.AttributeValue{":e": num(epoch)}
	update, cond := "SET #e = :e", "(attribute_not_exists(#e) OR #e <= :e)"
	if seq > 0 || raise {
		values[":seq"] = num(seq)
	}
	if seq > 0 { // seq 0, the empty room, is a prefix of every log
		names["#h"] = attrHead
		cond += " AND #h >= :seq"
	}
	if raise {
		names["#m"] = attrSnapMax
		update += ", #m = :seq"
		cond += " AND (attribute_not_exists(#m) OR #m <= :seq)"
	}
	return &types.Update{
		TableName:                           &s.tables.Log,
		Key:                                 metaKey(roomID),
		UpdateExpression:                    aws.String(update),
		ConditionExpression:                 aws.String(cond),
		ExpressionAttributeNames:            names,
		ExpressionAttributeValues:           values,
		ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureAllOld,
	}
}

// snapshotState classifies a failed snapshotMeta condition that is not a fence.
func snapshotState(op string, seq uint64, raise bool) func(map[string]types.AttributeValue) error {
	return func(meta map[string]types.AttributeValue) error {
		head, err := uintAttr(meta, attrHead)
		if err != nil {
			return fmt.Errorf("dynamolog: %s: %w", op, err)
		}
		if seq > head {
			return fmt.Errorf("dynamolog: %s: above head %d: %w", op, head, logstore.ErrInvalidArgument)
		}
		if raise {
			return errSnapMaxAbove
		}
		return fmt.Errorf("dynamolog: %s: META condition failed at head %d", op, head)
	}
}

// WriteSnapshot implements logstore.LogStore.
func (s *Store) WriteSnapshot(ctx context.Context, roomID string, seq, epoch uint64, data []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	op := fmt.Sprintf("write snapshot %q seq %d epoch %d", roomID, seq, epoch)
	manifest := map[string]types.AttributeValue{attrRoom: str(roomID), attrSnapSeq: num(seq), attrToken: num(epoch)}
	if len(data) <= logstore.MaxEventBytes {
		manifest[attrData] = &types.AttributeValueMemberB{Value: append([]byte{}, data...)} // never nil
	} else {
		wid, n, err := s.writeParts(ctx, op, roomID, seq, epoch, data)
		if err != nil {
			return err
		}
		manifest[attrWID], manifest[attrParts], manifest[attrSize] = num(wid), num(n), num(uint64(len(data)))
	}
	ctx, cancel := s.bounded(ctx)
	defer cancel()
	for raise := true; ; raise = false { // optimistic: snapshots are written at rising seqs
		err := s.transact(ctx, op, rejection{epoch: epoch, state: snapshotState(op, seq, raise)},
			func() *dynamodb.TransactWriteItemsInput {
				return &dynamodb.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{
					{Update: s.snapshotMeta(roomID, seq, epoch, raise)},
					{Put: &types.Put{TableName: &s.tables.Snapshots, Item: manifest}},
				}}
			})
		if !raise || !errors.Is(err, errSnapMaxAbove) {
			return err
		}
	}
}

// writeParts writes a large blob's parts. A fenced writer or a seq above the head is refused
// before any part is written (a strongly consistent GetItem of META, 1 RRU), so the usual refusals
// leave no garbage; the transaction that follows still decides.
func (s *Store) writeParts(ctx context.Context, op, roomID string, seq, epoch uint64, data []byte) (wid, n uint64, err error) {
	bctx, cancel := s.bounded(ctx)
	meta, err := s.getItem(bctx, metaKey(roomID))
	if err != nil {
		cancel()
		return 0, 0, fail(bctx, op, err)
	}
	cancel()
	rj := rejection{epoch: epoch, meta: meta, state: snapshotState(op, seq, false)}
	if stored, err := uintAttr(meta, attrEpoch); err != nil || stored > epoch {
		return 0, 0, rejected(op, rj)
	}
	if head, err := uintAttr(meta, attrHead); err != nil || seq > head {
		return 0, 0, rejected(op, rj)
	}
	wid = rand.Uint64N(math.MaxInt64) + 1
	for ; len(data) > 0; n++ {
		part := data[:min(len(data), logstore.MaxEventBytes)]
		data = data[len(part):]
		pctx, cancel := s.bounded(ctx) // each part has the whole call timeout, like a Read page
		_, err := s.db.PutItem(pctx, &dynamodb.PutItemInput{TableName: &s.tables.Snapshots, Item: map[string]types.AttributeValue{
			attrRoom: str(roomID), attrSnapSeq: partKey(wid, n), attrWID: num(wid), attrPart: num(n),
			attrData: &types.AttributeValueMemberB{Value: part}, attrToken: num(epoch),
		}})
		if err != nil {
			err = fail(pctx, fmt.Sprintf("%s part %d", op, n), err)
		}
		cancel()
		if err != nil {
			return 0, 0, err
		}
	}
	return wid, n, nil
}

// manifest is a snapshot's manifest item.
type manifest struct {
	seq, wid, parts, size, token uint64
	data                         []byte // inline blob (parts == 0)
}

func decodeManifest(item map[string]types.AttributeValue) (manifest, error) {
	var m manifest
	var err error
	for _, f := range []struct {
		name string
		v    *uint64
	}{{attrSnapSeq, &m.seq}, {attrWID, &m.wid}, {attrParts, &m.parts}, {attrSize, &m.size}, {attrToken, &m.token}} {
		if *f.v, err = uintAttr(item, f.name); err != nil {
			return m, err
		}
	}
	m.data, err = bytesAttr(item, attrData)
	return m, err
}

// manifests queries the room's manifests (snap_seq 0..maxSeq), newest first; limit 0 is all.
func (s *Store) manifests(ctx context.Context, roomID string, maxSeq uint64, limit int32) ([]manifest, error) {
	in := &dynamodb.QueryInput{
		TableName:                &s.tables.Snapshots,
		KeyConditionExpression:   aws.String("#r = :r AND #s BETWEEN :lo AND :hi"),
		ExpressionAttributeNames: map[string]string{"#r": attrRoom, "#s": attrSnapSeq},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":r": str(roomID), ":lo": num(0), ":hi": num(maxSeq),
		},
		ScanIndexForward: aws.Bool(false), // newest first
		ConsistentRead:   aws.Bool(true),
	}
	if limit > 0 {
		in.Limit = aws.Int32(limit)
	}
	var out []manifest
	for {
		page, err := s.queryPage(ctx, in)
		if err != nil {
			return nil, fmt.Errorf("dynamolog: snapshots of %q: %w", roomID, err)
		}
		for _, item := range page.Items {
			m, err := decodeManifest(item)
			if err != nil {
				return nil, fmt.Errorf("dynamolog: snapshots of %q: %w", roomID, err)
			}
			out = append(out, m)
		}
		if len(page.LastEvaluatedKey) == 0 || (limit > 0 && len(out) >= int(limit)) {
			return out, nil
		}
		in.ExclusiveStartKey = page.LastEvaluatedKey
	}
}

// errTorn: a manifest's parts are not all there — a prune or an overwrite removed them after the
// manifest was read. The read starts again from the manifest.
var errTorn = errors.New("dynamolog: snapshot parts missing")

// blob returns the manifest's blob, reading its parts in order.
func (s *Store) blob(ctx context.Context, roomID string, m manifest) ([]byte, error) {
	if m.parts == 0 {
		return append([]byte{}, m.data...), nil
	}
	in := &dynamodb.QueryInput{
		TableName:                &s.tables.Snapshots,
		KeyConditionExpression:   aws.String("#r = :r AND #s BETWEEN :lo AND :hi"),
		ExpressionAttributeNames: map[string]string{"#r": attrRoom, "#s": attrSnapSeq},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":r": str(roomID), ":lo": partKey(m.wid, m.parts-1), ":hi": partKey(m.wid, 0),
		},
		ScanIndexForward: aws.Bool(false), // part 0 first
		ConsistentRead:   aws.Bool(true),
	}
	out := make([]byte, 0, m.size)
	var next uint64
	for {
		page, err := s.queryPage(ctx, in)
		if err != nil {
			return nil, fmt.Errorf("dynamolog: snapshot %q@%d: %w", roomID, m.seq, err)
		}
		for _, item := range page.Items {
			i, err := uintAttr(item, attrPart)
			if err != nil {
				return nil, err
			}
			data, err := bytesAttr(item, attrData)
			if err != nil {
				return nil, err
			}
			if i != next {
				return nil, errTorn
			}
			out = append(out, data...)
			next++
		}
		if len(page.LastEvaluatedKey) == 0 {
			break
		}
		in.ExclusiveStartKey = page.LastEvaluatedKey
	}
	if next != m.parts || uint64(len(out)) != m.size {
		return nil, errTorn
	}
	return out, nil
}

// snapshotAtMost returns the newest snapshot with seq <= maxSeq.
func (s *Store) snapshotAtMost(ctx context.Context, roomID string, maxSeq uint64) ([]byte, uint64, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, false, err
	}
	for attempt := 1; ; attempt++ {
		ms, err := s.manifests(ctx, roomID, maxSeq, 1)
		if err != nil || len(ms) == 0 {
			return nil, 0, false, err
		}
		data, err := s.blob(ctx, roomID, ms[0])
		if err == nil {
			return data, ms[0].seq, true, nil
		}
		if !errors.Is(err, errTorn) || attempt >= s.maxAttempts {
			return nil, 0, false, fmt.Errorf("dynamolog: read snapshot %q@%d (attempt %d): %w", roomID, ms[0].seq, attempt, err)
		}
	}
}

// ReadSnapshot implements logstore.LogStore.
func (s *Store) ReadSnapshot(ctx context.Context, roomID string) ([]byte, uint64, bool, error) {
	return s.snapshotAtMost(ctx, roomID, math.MaxUint64)
}

// ReadSnapshotBefore implements logstore.Compaction.
func (s *Store) ReadSnapshotBefore(ctx context.Context, roomID string, beforeSeq uint64) ([]byte, uint64, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, false, err
	}
	if beforeSeq == 0 {
		return nil, 0, false, nil
	}
	return s.snapshotAtMost(ctx, roomID, beforeSeq-1)
}

// PruneSnapshots implements logstore.Compaction. It lists the manifests (a Query; billed on their
// full size, ≈ 1 RRU per 4 KB snapshot), then deletes all but the keep newest in a transaction with
// META's epoch Update, so a deposed owner deletes nothing once the new owner has fenced. With
// nothing to delete it is a Fence (1 WRU). Each delete in the transaction is 2 WRU per KB: ≈ 10 WRU
// for a 4 KB snapshot, ≈ $5/mo at 1,000 classes pruning 4 per class-hour (#129 needs DeleteItem).
// Then it deletes the parts no manifest names (sweepParts). More than maxPrune snapshots take
// several transactions, each fenced.
func (s *Store) PruneSnapshots(ctx context.Context, roomID string, keep int, epoch uint64) ([]uint64, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if keep < 1 {
		return nil, fmt.Errorf("dynamolog: prune %q keep %d: the newest snapshot is never deleted: %w", roomID, keep, logstore.ErrInvalidArgument)
	}
	op := fmt.Sprintf("prune %q keep %d epoch %d", roomID, keep, epoch)
	all, err := s.manifests(ctx, roomID, math.MaxUint64, 0)
	if err != nil {
		return nil, err
	}
	kept := make([]uint64, 0, keep)
	for _, m := range all[:min(keep, len(all))] {
		kept = append(kept, m.seq)
	}
	pruned := all[min(keep, len(all)):]
	if len(pruned) == 0 {
		if err := s.Fence(ctx, roomID, epoch); err != nil {
			return nil, err
		}
	}
	gone := map[uint64]bool{} // wids of the pruned manifests: their parts go too
	for batch := range slices.Chunk(pruned, maxPrune) {
		items := []types.TransactWriteItem{{Update: s.metaUpdate(roomID, 0, epoch, false)}}
		for _, m := range batch {
			items = append(items, types.TransactWriteItem{Delete: &types.Delete{
				TableName: &s.tables.Snapshots, Key: key(roomID, attrSnapSeq, m.seq),
			}})
			if m.parts > 0 {
				gone[m.wid] = true
			}
		}
		bctx, cancel := s.bounded(ctx)
		err := s.transact(bctx, op, rejection{epoch: epoch, seqErr: logstore.ErrFenced}, func() *dynamodb.TransactWriteItemsInput {
			return &dynamodb.TransactWriteItemsInput{TransactItems: items}
		})
		cancel()
		if err != nil {
			return nil, err
		}
	}
	if err := s.sweepParts(ctx, op, roomID, epoch, gone); err != nil {
		return nil, err
	}
	return kept, nil
}

// sweepParts deletes the room's parts that no manifest names and that can never be named again:
// those of manifests just pruned (gone), and those written below epoch — PruneSnapshots has just
// fenced at epoch, so no lower writer can land a manifest any more. Parts of this epoch's own
// interrupted writes are left to a later owner's prune: they could belong to a write still in
// flight. The manifests are listed again after the fence, so a lower writer's last manifest is seen.
// Cost: one Query of the parts (empty, so ≈ 1 RRU, when every snapshot is under MaxEventBytes) and,
// only when there are parts, a second manifest listing, then 1 WRU per KB deleted.
func (s *Store) sweepParts(ctx context.Context, op, roomID string, epoch uint64, gone map[uint64]bool) error {
	in := &dynamodb.QueryInput{
		TableName:                &s.tables.Snapshots,
		KeyConditionExpression:   aws.String("#r = :r AND #s < :zero"),
		ExpressionAttributeNames: map[string]string{"#r": attrRoom, "#s": attrSnapSeq, "#w": attrWID, "#t": attrToken},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":r": str(roomID), ":zero": num(0),
		},
		ProjectionExpression: aws.String("#r, #s, #w, #t"),
		ConsistentRead:       aws.Bool(true),
	}
	var named map[uint64]bool
	for {
		page, err := s.queryPage(ctx, in)
		if err != nil {
			return fmt.Errorf("dynamolog: %s: list parts: %w", op, err)
		}
		for _, item := range page.Items {
			if named == nil {
				ms, err := s.manifests(ctx, roomID, math.MaxUint64, 0)
				if err != nil {
					return err
				}
				named = map[uint64]bool{}
				for _, m := range ms {
					named[m.wid] = m.parts > 0
				}
			}
			wid, err := uintAttr(item, attrWID)
			if err != nil {
				return err
			}
			token, err := uintAttr(item, attrToken)
			if err != nil {
				return err
			}
			if named[wid] || (token >= epoch && !gone[wid]) {
				continue
			}
			dctx, cancel := s.bounded(ctx)
			_, err = s.db.DeleteItem(dctx, &dynamodb.DeleteItemInput{
				TableName: &s.tables.Snapshots,
				Key:       map[string]types.AttributeValue{attrRoom: item[attrRoom], attrSnapSeq: item[attrSnapSeq]},
			})
			if err != nil {
				err = fail(dctx, op+": delete part", err)
			}
			cancel()
			if err != nil {
				return err
			}
		}
		if len(page.LastEvaluatedKey) == 0 {
			return nil
		}
		in.ExclusiveStartKey = page.LastEvaluatedKey
	}
}
