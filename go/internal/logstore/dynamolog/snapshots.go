package dynamolog

import (
	"context"
	"errors"
	"fmt"
	"maps"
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
//
// maxPrune: DynamoDB would take 99, but all items of a transaction count towards its 4 MB, the deleted ones at
// their full size, and a manifest can hold close to 400 KB. There are more than 9 to delete only if the node could
// not delete for a while.
const (
	partWidth = 10_000_000 // parts per write; part keys are wid·partWidth + i, negated
	maxPrune  = 9          // manifest deletes per TransactWriteItems, besides META
)

func partKey(wid, i uint64) types.AttributeValue {
	return &types.AttributeValueMemberN{Value: fmt.Sprintf("-%d%07d", wid, i)}
}

// snapshotExpr is WriteSnapshot's META half: metaExpr's (epoch, lifetime, refresh), plus seq not
// above the head and, with raise, snap_max = seq on condition it does not fall. A snapshot below
// the newest (a late older write) takes a second attempt without raise: DynamoDB has no max().
func (s *Store) snapshotExpr(seq, epoch uint64, raise bool, p plan, now uint64) *expr {
	x := s.metaExpr(opSnapshot, seq, epoch, p, now)
	if p.kind == kindReset { // seq 0 (replan): a new lifetime, whose floor and cover metaExpr clears
		if raise {
			x.remove = slices.DeleteFunc(x.remove, func(a string) bool { return a == "#sm" })
			x.v(":seq", seq)
			x.set = append(x.set, "#sm = :seq")
		}
		return x
	}
	if seq > 0 { // seq 0, the empty room, is a prefix of every log
		x.n("#h", attrHead).v(":seq", seq)
		x.cond = append(x.cond, "#h >= :seq")
	}
	if raise {
		x.n("#sm", attrSnapMax).v(":seq", seq)
		x.set = append(x.set, "#sm = :seq")
		x.cond = append(x.cond, "(attribute_not_exists(#sm) OR #sm <= :seq)")
	}
	return x
}

// WriteSnapshot implements logstore.LogStore. It is an owner write (retention.go): the manifest,
// and each part, carries the room's expiry; a write to a room whose META has expired starts a new
// lifetime at seq 0 and is ErrInvalidArgument above it (above the new lifetime's head, 0).
func (s *Store) WriteSnapshot(ctx context.Context, roomID string, seq, epoch uint64, data []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	op := fmt.Sprintf("write snapshot %q seq %d epoch %d", roomID, seq, epoch)
	manifest := map[string]types.AttributeValue{attrRoom: str(roomID), attrSnapSeq: num(seq), attrToken: num(epoch)}
	partsExp, parts := uint64(0), false // the parts' expiry: the manifest's may not be later
	if len(data) <= logstore.MaxEventBytes {
		manifest[attrData] = &types.AttributeValueMemberB{Value: append([]byte{}, data...)} // never nil
	} else {
		wid, n, exp, err := s.writeParts(ctx, op, roomID, seq, epoch, data)
		if err != nil {
			return err
		}
		manifest[attrWID], manifest[attrParts], manifest[attrSize] = num(wid), num(n), num(uint64(len(data)))
		partsExp, parts = exp, true
	}
	ctx, cancel := s.bounded(ctx)
	defer cancel()
	raise := true // optimistic: snapshots are written at rising seqs
	w := writeReq{
		op: opSnapshot, room: roomID, seq: seq, epoch: epoch, name: op,
		check: func(m meta) error {
			if seq > m.head {
				return fmt.Errorf("dynamolog: %s: above head %d: %w", op, m.head, logstore.ErrInvalidArgument)
			}
			if m.hasSnap && m.snapMax > seq {
				raise = false
			}
			return nil
		},
		try: func(ctx context.Context, p plan, now uint64) (map[string]types.AttributeValue, bool, error) {
			x := s.snapshotExpr(seq, epoch, raise, p, now)
			item := stamp(maps.Clone(manifest), p)
			if parts && partsExp > 0 && p.ret > 0 {
				item[attrExp] = num(min(p.exp, partsExp)) // never outlive the parts it names
			}
			reasons, err := s.tx(ctx, op, []types.TransactWriteItem{
				{Update: &types.Update{
					TableName:                           &s.tables.Log,
					Key:                                 metaKey(roomID),
					UpdateExpression:                    x.update(),
					ConditionExpression:                 x.condition(),
					ExpressionAttributeNames:            x.names,
					ExpressionAttributeValues:           x.values,
					ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureAllOld,
				}},
				{Put: &types.Put{TableName: &s.tables.Snapshots, Item: item}},
			})
			switch {
			case err != nil:
				return nil, false, err
			case reasons == nil:
				return nil, false, nil
			default:
				return reasons[0].Item, true, nil
			}
		},
	}
	if seq > 0 {
		w.empty = fmt.Errorf("dynamolog: %s: above head 0: %w", op, logstore.ErrInvalidArgument)
	}
	return s.write(ctx, w)
}

// writeParts writes a large blob's parts and returns their expiry. A fenced writer, a seq above
// the head or a broken room is refused before any part is written (a strongly consistent GetItem
// of META, 1 RRU), so the usual refusals leave no garbage; the transaction that follows still
// decides. The parts expire with the room as that META shows it (retention.go), and the manifest
// written after them no later.
func (s *Store) writeParts(ctx context.Context, op, roomID string, seq, epoch uint64, data []byte) (wid, n, exp uint64, err error) {
	m, err := s.readMeta(ctx, roomID)
	if err != nil {
		return 0, 0, 0, fmt.Errorf("dynamolog: %s: %w", op, err)
	}
	now := s.nowSec()
	var p plan
	switch {
	case !m.exists || m.gone(now):
		if seq > 0 {
			return 0, 0, 0, fmt.Errorf("dynamolog: %s: above head 0: %w", op, logstore.ErrInvalidArgument)
		}
		p = s.resetPlan(now) // a new room's first plan has the same expiry
	case m.epoch > epoch:
		return 0, 0, 0, fmt.Errorf("dynamolog: %s: stored epoch %d: %w", op, m.epoch, logstore.ErrFenced)
	case s.broken(m, now):
		return 0, 0, 0, fmt.Errorf("dynamolog: %s: the room's oldest events expired: %w", op, logstore.ErrTooOld)
	case seq > m.head:
		return 0, 0, 0, fmt.Errorf("dynamolog: %s: above head %d: %w", op, m.head, logstore.ErrInvalidArgument)
	case !m.stamped:
		p = plan{kind: kindPerm}
	default:
		p = s.stampedPlan(m, now)
	}
	wid = rand.Uint64N(math.MaxInt64) + 1
	for ; len(data) > 0; n++ {
		part := data[:min(len(data), logstore.MaxEventBytes)]
		data = data[len(part):]
		pctx, cancel := s.bounded(ctx) // each part has the whole call timeout, like a Read page
		_, err := s.db.PutItem(pctx, &dynamodb.PutItemInput{TableName: &s.tables.Snapshots, Item: stamp(map[string]types.AttributeValue{
			attrRoom: str(roomID), attrSnapSeq: partKey(wid, n), attrWID: num(wid), attrPart: num(n),
			attrData: &types.AttributeValueMemberB{Value: part}, attrToken: num(epoch),
		}, p)})
		if err != nil {
			err = fail(pctx, fmt.Sprintf("%s part %d", op, n), err)
		}
		cancel()
		if err != nil {
			return 0, 0, 0, err
		}
	}
	return wid, n, p.exp, nil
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

// manifests queries the room's live manifests (snap_seq 0..maxSeq), newest first; limit 0 is all.
// A manifest that expires before cut (the reader's clock plus the skew allowance) is dead and
// skipped (retention.go): it may be of an expired lifetime. cut 0 skips none.
func (s *Store) manifests(ctx context.Context, roomID string, maxSeq uint64, limit int32, cut uint64) ([]manifest, error) {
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
			isDead, err := dead(item, cut)
			if err != nil {
				return nil, fmt.Errorf("dynamolog: snapshots of %q: %w", roomID, err)
			}
			if isDead {
				continue
			}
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
// manifest was read. The read starts again from the manifest. If they are still missing then, they are gone.
var errTorn = fmt.Errorf("dynamolog: %w", logstore.ErrBrokenSnapshot)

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

// snapshotAtMost returns the newest snapshot with seq <= maxSeq. With logstore.ErrBrokenSnapshot it returns its seq.
func (s *Store) snapshotAtMost(ctx context.Context, roomID string, maxSeq uint64) ([]byte, uint64, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, false, err
	}
	cut := s.nowSec() + seconds(s.skew)
	for attempt := 1; ; attempt++ {
		ms, err := s.manifests(ctx, roomID, maxSeq, 1, cut)
		if err != nil || len(ms) == 0 {
			return nil, 0, false, err
		}
		data, err := s.blob(ctx, roomID, ms[0])
		if err == nil {
			return data, ms[0].seq, true, nil
		}
		if !errors.Is(err, errTorn) || attempt >= s.maxAttempts {
			return nil, ms[0].seq, false, fmt.Errorf("dynamolog: read snapshot %q@%d (attempt %d): %w", roomID, ms[0].seq, attempt, err)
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

// PruneSnapshots implements logstore.Compaction. It lists the live manifests (a Query; billed on
// their full size, ≈ 1 RRU per 4 KB snapshot), then deletes all but the keep newest in a
// transaction with META's epoch Update, an owner write like Fence (retention.go), so a deposed
// owner deletes nothing once the new owner has fenced. Dead manifests are neither kept nor
// deleted: the TTL removes them. With nothing to delete it is a Fence (1 WRU). Each delete in the
// transaction is 2 WRU per KB: ≈ 10 WRU for a 4 KB snapshot, ≈ $5/mo at 1,000 classes pruning 4
// per class-hour (#129 needs DeleteItem). Then it deletes the parts no manifest names
// (sweepParts). More than maxPrune snapshots take several transactions, each fenced.
func (s *Store) PruneSnapshots(ctx context.Context, roomID string, keep int, epoch uint64) ([]uint64, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if keep < 1 {
		return nil, fmt.Errorf("dynamolog: prune %q keep %d: the newest snapshot is never deleted: %w", roomID, keep, logstore.ErrInvalidArgument)
	}
	op := fmt.Sprintf("prune %q keep %d epoch %d", roomID, keep, epoch)
	all, err := s.manifests(ctx, roomID, math.MaxUint64, 0, s.nowSec()+seconds(s.skew))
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
		deletes := make([]types.TransactWriteItem, 0, len(batch))
		for _, m := range batch {
			deletes = append(deletes, types.TransactWriteItem{Delete: &types.Delete{
				TableName: &s.tables.Snapshots, Key: key(roomID, attrSnapSeq, m.seq),
			}})
			if m.parts > 0 {
				gone[m.wid] = true
			}
		}
		bctx, cancel := s.bounded(ctx)
		err := s.write(bctx, writeReq{
			op: opFence, room: roomID, epoch: epoch, name: op,
			try: func(ctx context.Context, p plan, now uint64) (map[string]types.AttributeValue, bool, error) {
				x := s.metaExpr(opFence, 0, epoch, p, now)
				reasons, err := s.tx(ctx, op, append([]types.TransactWriteItem{{Update: &types.Update{
					TableName:                           &s.tables.Log,
					Key:                                 metaKey(roomID),
					UpdateExpression:                    x.update(),
					ConditionExpression:                 x.condition(),
					ExpressionAttributeNames:            x.names,
					ExpressionAttributeValues:           x.values,
					ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureAllOld,
				}}}, deletes...))
				switch {
				case err != nil:
					return nil, false, err
				case reasons == nil:
					return nil, false, nil
				default:
					return reasons[0].Item, true, nil
				}
			},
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
// fenced at epoch, so no lower writer can land a manifest any more. A dead manifest (retention.go)
// still names its parts here: to a reader whose clock is behind this one's it may be live, and the
// TTL deletes them with it. Parts of this epoch's own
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
				ms, err := s.manifests(ctx, roomID, math.MaxUint64, 0, 0) // dead ones too: see below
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
