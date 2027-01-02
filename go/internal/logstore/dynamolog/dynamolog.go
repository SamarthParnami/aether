// Package dynamolog is the DynamoDB implementation of logstore.LogStore: the durable per-room log
// that is Aether's only source of truth.
//
// # Layout
//
//	log table (default "aether-log"): PK room_id (S), SK room_seq (N)
//	  room_seq >= 1  one item per event: ev (B, protobuf aether.v1.Event), epoch (N, the writer's
//	                 fencing epoch, kept so the chaos harness can check epochs never decrease)
//	  room_seq == 0  the room's META item: head (N, highest room_seq), epoch (N, fencing epoch),
//	                 floor (N, Read below it is ErrTooOld; absent = 0) and snap_max (N, the newest
//	                 snapshot's seq: Compact's cover; absent = no snapshot)
//	snapshot table (default "aether-snapshots"): PK room_id (S), SK snap_seq (N), every item with
//	                 token (N, the writer's fencing epoch)
//	  snap_seq >= 0  one manifest per snapshot seq: data (B, the blob) up to MaxEventBytes, or, for a
//	                 larger blob, wid (N), parts (N) and size (N), naming the parts below
//	  snap_seq < 0   a part of a large blob (see snapshots.go)
//
// # How the guards are enforced
//
// Append is one TransactWriteItems: an Update of META that sets head=seq and epoch=e on condition
// that head == seq-1 (absent for seq 1) and the stored epoch is absent or <= e, plus a Put of the
// event item on condition it does not exist. Both conditions hold or nothing is written, so the
// sequence guard (no gap, no overwrite) and the fencing guard are atomic with the write itself.
// Fence is a conditional Update of META; WriteSnapshot is a transaction of the same META epoch
// Update (with a head >= seq condition) plus the manifest Put; Compact and PruneSnapshots are fenced
// on META too (compaction.go, snapshots.go). A cancelled transaction is classified from its CancellationReasons
// codes and the old items DynamoDB returns with them (ReturnValuesOnConditionCheckFailure ALL_OLD),
// never from error strings and never from a re-read of META: the old META item is the state the
// condition was actually evaluated against, so ErrFenced vs ErrConflict cannot be confused by a
// write that lands in between. No old META item means there was no META: epoch and head 0.
// TransactionConflict (another transaction on the same item at the same moment) is retried and,
// when retries run out, is ErrUnavailable — never ErrFenced or ErrConflict. A cancellation in which
// META itself was contended is retried even if another item failed its condition: only META's own
// verdict can tell ErrFenced from ErrConflict. Fence, a plain UpdateItem, meets the same contention
// as TransactionConflictException while an Append is in flight, and is retried the same way.
//
// # A write whose answer was lost
//
// The SDK resends a request whose answer it did not get with the same ClientRequestToken, and
// DynamoDB answers a repeated token with the first attempt's success, so a lost answer within one
// Append is a success. A later, separate Append of the same event at that seq is refused like any
// other write to a taken seq (ErrConflict, or ErrFenced): the store cannot tell a writer's own
// retry from a stale owner re-deriving the same event, and the runtime relies on the refusal to
// rebuild the room from the log, where dedup answers the client's retry as a duplicate.
//
// # Cost, and why META rather than a check on the previous event
//
// A transactional write costs two write units per item, so an Append is 4 write request units
// (for items up to 1 KB) against 1 for a bare conditional Put. The cheaper designs do not meet the
// contract: a bare Put with attribute_not_exists stops overwrites but allows gaps and cannot
// fence; a ConditionCheck on "room_seq = seq-1 exists" plus the Put stops gaps too, but costs the
// same 4 units (a ConditionCheck is billed as a write) and still has nowhere to keep an epoch
// atomically with the write. The META item buys fencing at no extra cost over that, makes Head a
// single strongly consistent GetItem (1 read unit) instead of a reverse Query, and holds the
// compaction floor and cover, so Compact is one conditional UpdateItem (1 WRU) and Read's floor
// check one GetItem (1 RRU; compaction.go). The price is a hot item per room: one item takes at most about
// 1000 write units/s, so a single room tops out near 500 appends/s — far above what a classroom's
// durable events need (ephemeral traffic never touches the log).
//
// # Bounds
//
// Every method honours its context and is additionally bounded by the store's call timeout
// (WithCallTimeout, default 2s — well under the 6s lease TTL), which covers the whole call
// including retries; Read applies it per page so a long log still reads back. Transactions
// cancelled for a transient reason (TransactionConflict with a concurrent writer, throttling) are
// retried with jittered backoff inside that budget; each attempt gets a fresh idempotency token.
package dynamolog

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"strconv"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/logstore"
)

// Attribute names (NODE-CONTRACT). Every expression goes through #placeholders: "data" and others
// are DynamoDB reserved words.
const (
	attrRoom    = "room_id"
	attrSeq     = "room_seq"
	attrEvent   = "ev"
	attrEpoch   = "epoch"
	attrHead    = "head"
	attrSnapSeq = "snap_seq"
	attrData    = "data"
	attrToken   = "token"
	attrFloor   = "floor"
	attrSnapMax = "snap_max"
	attrWID     = "wid"
	attrParts   = "parts"
	attrSize    = "size"
	attrPart    = "part"

	metaSeq = 0 // room_seq of the per-room META item

	codeConditionalCheckFailed = "ConditionalCheckFailed"
)

// marshal is deterministic, so the same event is always stored as the same bytes.
var marshal = proto.MarshalOptions{Deterministic: true}

// API is the subset of the DynamoDB client the store uses. *dynamodb.Client implements it; tests
// wrap it to inject faults.
type API interface {
	GetItem(ctx context.Context, in *dynamodb.GetItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error)
	Query(ctx context.Context, in *dynamodb.QueryInput, opts ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error)
	UpdateItem(ctx context.Context, in *dynamodb.UpdateItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error)
	TransactWriteItems(ctx context.Context, in *dynamodb.TransactWriteItemsInput, opts ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error)
	PutItem(ctx context.Context, in *dynamodb.PutItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error)
	DeleteItem(ctx context.Context, in *dynamodb.DeleteItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.DeleteItemOutput, error)
}

var _ API = (*dynamodb.Client)(nil)

// Tables names the two tables the store uses.
type Tables struct {
	Log       string // events + per-room META
	Snapshots string
}

// DefaultTables are the production table names (NODE-CONTRACT).
func DefaultTables() Tables { return Tables{Log: "aether-log", Snapshots: "aether-snapshots"} }

// Store is a logstore.LogStore backed by DynamoDB. Safe for concurrent use.
type Store struct {
	db          API
	tables      Tables
	callTimeout time.Duration
	pageSize    int32
	maxAttempts int

	// retention (retention.go)
	retention    time.Duration
	now          func() time.Time
	refreshLag   time.Duration
	skew         time.Duration
	refreshChunk int
	finishAfter  time.Duration // see finishLater; 0 never
	finishMu     sync.Mutex
	finishing    map[string]*finish // rooms whose pass is to be finished in the background
}

// finish is one room's background work (finishLater).
type finish struct {
	timer   *time.Timer
	started bool
	again   bool // asked for while it was running
}

// Option configures a Store.
type Option func(*Store)

// WithCallTimeout bounds each call (each page, for Read). Default 2s; keep it well under the
// lease TTL so an owner learns about a slow store before its lease could lapse. d <= 0 is ignored.
func WithCallTimeout(d time.Duration) Option {
	return func(s *Store) {
		if d > 0 {
			s.callTimeout = d
		}
	}
}

// WithPageSize caps the items per Query page (default 0: DynamoDB's own 1 MB pages). Tests use a
// small value to exercise pagination.
func WithPageSize(n int32) Option { return func(s *Store) { s.pageSize = max(n, 0) } }

// WithMaxAttempts sets how many times a transaction cancelled for a transient reason is tried in
// total (default 8). n < 1 is ignored.
func WithMaxAttempts(n int) Option {
	return func(s *Store) {
		if n >= 1 {
			s.maxAttempts = n
		}
	}
}

// New returns a store over db (normally a *dynamodb.Client the caller built) and tables.
func New(db API, tables Tables, opts ...Option) *Store {
	s := &Store{
		db: db, tables: tables, callTimeout: 2 * time.Second, maxAttempts: 8,
		retention: DefaultRetention, now: time.Now, refreshLag: DefaultRefreshLag, skew: DefaultClockSkew,
		refreshChunk: maxRefreshChunk, finishAfter: defaultFinishAfter, finishing: map[string]*finish{},
	}
	for _, o := range opts {
		o(s)
	}
	return s
}

var _ logstore.LogStore = (*Store)(nil)

// callerKey marks a context made by bounded with the caller's own context, so fail can tell the
// caller giving up (its context done) from this store's own call timeout firing.
type callerKey struct{}

func (s *Store) bounded(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithValue(ctx, callerKey{}, callerOf(ctx)), s.callTimeout)
}

// callerOf returns the caller's context behind a bounded one (or ctx itself).
func callerOf(ctx context.Context) context.Context {
	if c, ok := ctx.Value(callerKey{}).(context.Context); ok {
		return c
	}
	return ctx
}

func num(v uint64) types.AttributeValue {
	return &types.AttributeValueMemberN{Value: strconv.FormatUint(v, 10)}
}

func str(v string) types.AttributeValue { return &types.AttributeValueMemberS{Value: v} }

func key(roomID, sortAttr string, seq uint64) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{attrRoom: str(roomID), sortAttr: num(seq)}
}

func metaKey(roomID string) map[string]types.AttributeValue { return key(roomID, attrSeq, metaSeq) }

// uintAttr reads a numeric attribute; an absent one reads as 0.
func uintAttr(item map[string]types.AttributeValue, name string) (uint64, error) {
	av, present := item[name]
	if !present {
		return 0, nil
	}
	n, isNum := av.(*types.AttributeValueMemberN)
	if !isNum {
		return 0, fmt.Errorf("dynamolog: attribute %q is %T, want a number", name, av)
	}
	v, err := strconv.ParseUint(n.Value, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("dynamolog: attribute %q: %w", name, err)
	}
	return v, nil
}

func bytesAttr(item map[string]types.AttributeValue, name string) ([]byte, error) {
	av, present := item[name]
	if !present {
		return nil, nil
	}
	b, ok := av.(*types.AttributeValueMemberB)
	if !ok {
		return nil, fmt.Errorf("dynamolog: attribute %q is %T, want binary", name, av)
	}
	return b.Value, nil
}

// fail turns a failed DynamoDB call into the error the caller sees. Each is an unknown outcome for
// a write, and none is ErrConflict or ErrFenced:
//   - the caller's own context is done: that context's error (Canceled, DeadlineExceeded), never
//     ErrUnavailable — the caller gave up; the store did not fail;
//   - this store's call timeout fired under a live caller: ErrUnavailable, with the deadline error
//     deliberately left out of the chain, so errors.Is(err, context.DeadlineExceeded) is false. An
//     RPC layer must not report "your deadline passed", and a gateway must not rank this node
//     slow, for a store that did not answer;
//   - throttling, a server error, or no answer at all (a transport failure): ErrUnavailable, with
//     the cause kept;
//   - anything else (a validation error, access denied): the plain error — a bug or a
//     misconfiguration, not something a retry clears.
func fail(ctx context.Context, op string, err error) error {
	if cerr := callerOf(ctx).Err(); cerr != nil {
		// The cause is kept as text only: the caller's error alone is in the chain.
		return fmt.Errorf("dynamolog: %s: %w (%s)", op, cerr, err.Error())
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		// As text, not wrapped: the deadline error must not be in the chain (see above).
		return fmt.Errorf("dynamolog: %s: %w: no answer within the call timeout (%s)", op, logstore.ErrUnavailable, err.Error())
	}
	if unavailable(err) {
		return fmt.Errorf("dynamolog: %s: %w: %w", op, logstore.ErrUnavailable, err)
	}
	return fmt.Errorf("dynamolog: %s: %w", op, err)
}

// unavailable reports whether err is DynamoDB (or the way to it) failing rather than the request
// being wrong: throttling, a server error, or no API answer at all.
func unavailable(err error) bool {
	var api interface{ ErrorCode() string }
	if !errors.As(err, &api) {
		return true // no answer from DynamoDB: connection refused or reset, a garbled response, the SDK's retry quota
	}
	switch api.ErrorCode() {
	case "ProvisionedThroughputExceededException", "ThrottlingException", "RequestLimitExceeded",
		"InternalServerError", "ServiceUnavailable", "TransactionInProgressException",
		"TransactionConflictException": // what retryConflicts gives up on
		return true
	}
	var status interface{ HTTPStatusCode() int }
	return errors.As(err, &status) && status.HTTPStatusCode() >= 500
}

// Fence implements logstore.LogStore. On a room whose META has expired it starts a new lifetime; on a
// live one it raises the epoch and moves no expiry (retention.go).
func (s *Store) Fence(ctx context.Context, roomID string, epoch uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	ctx, cancel := s.bounded(ctx)
	defer cancel()
	return s.write(ctx, writeReq{
		op: opFence, room: roomID, epoch: epoch, name: fmt.Sprintf("fence %q at epoch %d", roomID, epoch),
		try: func(ctx context.Context, p plan, now uint64) (map[string]types.AttributeValue, bool, error) {
			x := s.metaExpr(opFence, 0, epoch, p, now)
			err := s.retryConflicts(ctx, func() error {
				out, err := s.db.UpdateItem(ctx, &dynamodb.UpdateItemInput{
					TableName:                           &s.tables.Log,
					Key:                                 metaKey(roomID),
					UpdateExpression:                    x.update(),
					ConditionExpression:                 x.condition(),
					ExpressionAttributeNames:            x.names,
					ExpressionAttributeValues:           x.values,
					ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureAllOld,
					ReturnValues:                        types.ReturnValueAllNew, // META is small, and this costs nothing
				})
				if err == nil {
					// A pass its owner left half done: finished in the background, not while someone waits.
					if m, merr := decodeMeta(out.Attributes); merr == nil && m.inPass {
						s.finishLater(roomID)
					}
				}
				return err
			})
			var ccf *types.ConditionalCheckFailedException
			switch {
			case err == nil:
				return nil, false, nil
			case errors.As(err, &ccf):
				return ccf.Item, true, nil
			default:
				return nil, false, fail(ctx, "fence "+roomID, err)
			}
		},
	})
}

// retryConflicts runs call, a single-item write, again while it fails with
// TransactionConflictException: DynamoDB's answer to a plain write of an item that a transaction is
// changing at that moment — META, while another writer's Append is in flight, which is exactly the
// old owner's Append at a hand-over Fence. The SDK's retryer does not retry that code. The write
// was not applied, so it is retried with the same jittered backoff and attempt cap as a cancelled
// transaction; still conflicting after the last attempt, it is returned as it is, and fail reports
// it as ErrUnavailable. Any other result is returned at once, for the caller to classify.
func (s *Store) retryConflicts(ctx context.Context, call func() error) error {
	for attempt := 1; ; attempt++ {
		err := call()
		var tce *types.TransactionConflictException
		if !errors.As(err, &tce) {
			return err
		}
		if attempt >= s.maxAttempts {
			return fmt.Errorf("still conflicting after %d attempts: %w", attempt, err)
		}
		if serr := sleep(ctx, backoff(attempt)); serr != nil {
			return serr
		}
	}
}

// Append implements logstore.LogStore.
func (s *Store) Append(ctx context.Context, roomID string, expectedSeq, epoch uint64, event *aetherv1.Event) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if event.GetRoomSeq() != expectedSeq {
		return fmt.Errorf("dynamolog: append %q seq %d: event room_seq %d: %w",
			roomID, expectedSeq, event.GetRoomSeq(), logstore.ErrInvalidEvent)
	}
	ev, err := marshal.Marshal(event)
	if err != nil {
		return fmt.Errorf("dynamolog: append %q seq %d: marshal event: %w", roomID, expectedSeq, err)
	}
	if len(ev) > logstore.MaxEventBytes {
		// Refused here, definitely, rather than by DynamoDB's 400 KB item limit: its validation
		// error would be an unknown outcome to the caller, which would retry it for ever.
		return fmt.Errorf("dynamolog: append %q seq %d: event is %d bytes, over MaxEventBytes (%d): %w",
			roomID, expectedSeq, len(ev), logstore.MaxEventBytes, logstore.ErrTooLarge)
	}
	ctx, cancel := s.bounded(ctx)
	defer cancel()
	op := fmt.Sprintf("append %q seq %d epoch %d", roomID, expectedSeq, epoch)

	if expectedSeq == metaSeq {
		// room_seq 0 is the META item and never holds an event: always rejected, with nothing
		// attempted. Which rejection depends on the stored epoch, as for any other bad seq.
		item, err := s.getItem(ctx, metaKey(roomID))
		if err != nil {
			return fail(ctx, op, err)
		}
		m, err := decodeMeta(item)
		if err != nil {
			return fmt.Errorf("dynamolog: %s: %w", op, err)
		}
		if !m.gone(s.nowSec()) && m.epoch > epoch {
			return fmt.Errorf("dynamolog: %s: stored epoch %d: %w", op, m.epoch, logstore.ErrFenced)
		}
		return fmt.Errorf("dynamolog: %s: head %d: %w", op, m.head, logstore.ErrConflict)
	}
	return s.write(ctx, writeReq{
		op: opAppend, room: roomID, seq: expectedSeq, epoch: epoch, name: op,
		try: func(ctx context.Context, p plan, now uint64) (map[string]types.AttributeValue, bool, error) {
			x := s.metaExpr(opAppend, expectedSeq, epoch, p, now)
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
				{Put: &types.Put{
					TableName: &s.tables.Log,
					Item: stamp(map[string]types.AttributeValue{
						attrRoom:  str(roomID),
						attrSeq:   num(expectedSeq),
						attrEvent: &types.AttributeValueMemberB{Value: ev},
						attrEpoch: num(epoch),
					}, p),
					// An item there already may only be one of an expired lifetime.
					ConditionExpression:       aws.String("attribute_not_exists(#r) OR #x < :now"),
					ExpressionAttributeNames:  map[string]string{"#r": attrRoom, "#x": attrExp},
					ExpressionAttributeValues: map[string]types.AttributeValue{":now": num(now)},
				}},
			})
			switch {
			case err != nil:
				return nil, false, err
			case reasons == nil:
				return nil, false, nil
			case reasonCode(reasons, 0) == codeConditionalCheckFailed:
				return reasons[0].Item, true, nil
			default:
				// META passed its condition but a live event item already exists: the log and its
				// head disagree, which only an out-of-band edit can cause. Refuse, as a conflict.
				return nil, false, fmt.Errorf("dynamolog: %s: event item exists past META head: %w", op, logstore.ErrConflict)
			}
		},
	})
}

func reasonCode(reasons []types.CancellationReason, i int) string {
	if i >= len(reasons) {
		return ""
	}
	return aws.ToString(reasons[i].Code)
}

// transient reports whether every failed item in a cancelled transaction failed for a reason a
// retry can clear (a concurrent transaction on the same item, or throttling).
func transient(reasons []types.CancellationReason) bool {
	retry := false
	for _, r := range reasons {
		switch code := aws.ToString(r.Code); {
		case code == "" || code == "None":
		case transientCode(code):
			retry = true
		default:
			return false
		}
	}
	return retry
}

// transientCode reports whether one item's cancellation reason is one a retry can clear.
func transientCode(code string) bool {
	switch code {
	case "TransactionConflict", "ThrottlingError", "ProvisionedThroughputExceeded", "RequestLimitExceeded":
		return true
	}
	return false
}

func backoff(attempt int) time.Duration {
	base := 5 * time.Millisecond << min(attempt-1, 6) // 5ms .. 320ms
	return base/2 + rand.N(base/2+1)                  // jitter so racing writers spread out
}

func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Store) getItem(ctx context.Context, k map[string]types.AttributeValue) (map[string]types.AttributeValue, error) {
	out, err := s.db.GetItem(ctx, &dynamodb.GetItemInput{
		TableName:      &s.tables.Log,
		Key:            k,
		ConsistentRead: aws.Bool(true),
	})
	if err != nil {
		return nil, err
	}
	return out.Item, nil
}

// Head implements logstore.LogStore. A room whose META has expired has head 0.
func (s *Store) Head(ctx context.Context, roomID string) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	ctx, cancel := s.bounded(ctx)
	defer cancel()
	out, err := s.db.GetItem(ctx, &dynamodb.GetItemInput{
		TableName:                &s.tables.Log,
		Key:                      metaKey(roomID),
		ConsistentRead:           aws.Bool(true),
		ProjectionExpression:     aws.String("#h, #x"),
		ExpressionAttributeNames: map[string]string{"#h": attrHead, "#x": attrExp},
	})
	if err != nil {
		return 0, fail(ctx, "head "+roomID, err)
	}
	m, err := decodeMeta(out.Item)
	if err != nil {
		return 0, fmt.Errorf("dynamolog: head %q: %w", roomID, err)
	}
	if m.gone(s.nowSec()) {
		return 0, nil
	}
	return m.head, nil
}

// Read implements logstore.LogStore.
func (s *Store) Read(ctx context.Context, roomID string, fromSeq uint64) ([]*aetherv1.Event, error) {
	stored, err := s.ReadWithEpochs(ctx, roomID, fromSeq)
	if err != nil || len(stored) == 0 {
		return nil, err
	}
	out := make([]*aetherv1.Event, len(stored))
	for i, e := range stored {
		out[i] = e.Event
	}
	return out, nil
}

// ReadWithEpochs is Read plus the fencing epoch each event was appended under. It is a test and
// debug hook (the chaos harness checks epochs never decrease along a log), not part of LogStore.
//
// It never returns a short read: a contiguous range up to the head, or logstore.ErrTooOld. Every stream of
// a room reads on from its own cursor all the time, so that is one request and no more (readOn). Any other
// read goes by META (readBounded).
func (s *Store) ReadWithEpochs(ctx context.Context, roomID string, fromSeq uint64) ([]logstore.EpochEvent, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var out []logstore.EpochEvent
	var ok bool
	var err error
	if fromSeq != metaSeq {
		out, ok, err = s.readOn(ctx, roomID, fromSeq)
	}
	if !ok && err == nil {
		out, err = s.readBounded(ctx, roomID, fromSeq)
	}
	if err != nil {
		return nil, fmt.Errorf("dynamolog: read %q from %d: %w", roomID, fromSeq, err)
	}
	return out, nil
}

// firstPageLimit caps the first Query page of a Read. A Tail read is usually a few events, and
// after a room id is reused the items of its expired lifetime above the new head are still there
// until DynamoDB deletes them: the cap keeps each Tail read from paying for up to 1 MB of them.
const firstPageLimit = 8

// readOn reads on from a cursor whose own event is still there and live: that shows the log to be whole up to
// it, and what follows without a gap is the rest. The event rides in the same Query, so nothing extra is asked
// or, but for that one item, billed. ok is false if it is not there, which says nothing yet.
//
// It does not look at the floor: a cursor below it is served for as long as the events are all there, as
// Read's contract allows.
func (s *Store) readOn(ctx context.Context, roomID string, from uint64) (run []logstore.EpochEvent, ok bool, err error) {
	cut := s.nowSec() + seconds(s.skew)
	started := false
	err = s.eachEvent(ctx, roomID, from, math.MaxUint64, func(item map[string]types.AttributeValue) (more bool, err error) {
		seq, err := uintAttr(item, attrSeq)
		if err != nil {
			return false, err
		}
		isDead, err := dead(item, cut)
		if err != nil {
			return false, err
		}
		if !started {
			started = seq == from && !isDead
			return started, nil
		}
		if isDead {
			return false, nil // the end: what follows a live cursor and is dead is of an expired lifetime
		}
		if want := from + uint64(len(run)) + 1; seq != want {
			return false, fmt.Errorf("room_seq %d is missing (next is %d): %w", want, seq, logstore.ErrTooOld)
		}
		e, err := decodeEvent(item)
		run = append(run, e)
		return true, err
	})
	if err != nil || !started {
		return nil, false, err
	}
	return run, true, nil
}

// readBounded reads META first (one strongly consistent GetItem). A room whose META has expired is gone and
// reads as empty (retention.go); a cursor past the head is ErrCursorAhead; one below the floor, or a room
// whose oldest events may have expired, is ErrTooOld. Then it Queries up to the head just read, so an item
// above the head (one of an expired lifetime that DynamoDB has not deleted yet, or an out-of-band write) is
// neither returned nor billed. Every item must be live (dead: expired by the reader's clock plus the skew
// allowance) and the run contiguous to the head. The event at the cursor itself need not be there: a room
// that is restored from a snapshot at its floor reads on from an event that may have expired.
func (s *Store) readBounded(ctx context.Context, roomID string, from uint64) ([]logstore.EpochEvent, error) {
	now := s.nowSec()
	m, err := s.readMeta(ctx, roomID)
	if err != nil {
		return nil, err
	}
	head := m.head
	if m.gone(now) {
		head = 0 // the room's lifetime is over: nothing of it is stored
	}
	switch {
	case from > head:
		return nil, fmt.Errorf("head %d: %w", head, logstore.ErrCursorAhead)
	case head == 0:
		return nil, nil
	case from < m.floor:
		return nil, fmt.Errorf("floor %d: %w", m.floor, logstore.ErrTooOld)
	case s.broken(m, now):
		return nil, fmt.Errorf("the room's oldest events expired (oldest expiry %d, now %d): %w", m.live, now, logstore.ErrTooOld)
	case from == head:
		return nil, nil
	}
	cut := now + seconds(s.skew)
	var run []logstore.EpochEvent
	err = s.eachEvent(ctx, roomID, from+1, head, func(item map[string]types.AttributeValue) (more bool, err error) {
		isDead, err := dead(item, cut)
		if err != nil {
			return false, err
		}
		e, err := decodeEvent(item)
		if err != nil {
			return false, err
		}
		if isDead {
			return false, fmt.Errorf("event %d expired: %w", e.Event.GetRoomSeq(), logstore.ErrTooOld)
		}
		run = append(run, e)
		return true, nil
	})
	if err != nil {
		return nil, err
	}
	// An event can be missing only if it was deleted between the META read and the Query, by DynamoDB's TTL.
	for i, e := range run {
		if want := from + 1 + uint64(i); e.Event.GetRoomSeq() != want {
			return nil, fmt.Errorf("room_seq %d is missing: %w", want, logstore.ErrTooOld)
		}
	}
	if end := from + uint64(len(run)); end != head {
		return nil, fmt.Errorf("room_seq %d is missing (head %d): %w", end+1, head, logstore.ErrTooOld)
	}
	return run, nil
}

// eachEvent Queries the room's items lo..hi in order, strongly consistent, and hands each to take until it
// says that there is no need for more.
func (s *Store) eachEvent(
	ctx context.Context, roomID string, lo, hi uint64, take func(item map[string]types.AttributeValue) (more bool, err error),
) error {
	in := &dynamodb.QueryInput{
		TableName:                &s.tables.Log,
		KeyConditionExpression:   aws.String("#r = :r AND #s BETWEEN :lo AND :hi"),
		ExpressionAttributeNames: map[string]string{"#r": attrRoom, "#s": attrSeq, "#v": attrEvent, "#e": attrEpoch, "#x": attrExp},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":r": str(roomID), ":lo": num(lo), ":hi": num(hi),
		},
		ProjectionExpression: aws.String("#s, #v, #e, #x"),
		ConsistentRead:       aws.Bool(true),
		Limit:                aws.Int32(firstPageLimit),
	}
	for {
		if s.pageSize > 0 {
			in.Limit = aws.Int32(s.pageSize)
		}
		page, err := s.queryPage(ctx, in)
		if err != nil {
			return err // classified by queryPage
		}
		for _, item := range page.Items {
			if more, err := take(item); err != nil || !more {
				return err
			}
		}
		if len(page.LastEvaluatedKey) == 0 {
			return nil
		}
		in.ExclusiveStartKey, in.Limit = page.LastEvaluatedKey, nil
	}
}

func (s *Store) queryPage(ctx context.Context, in *dynamodb.QueryInput) (*dynamodb.QueryOutput, error) {
	ctx, cancel := s.bounded(ctx)
	defer cancel()
	out, err := s.db.Query(ctx, in)
	if err != nil {
		return nil, fail(ctx, "query", err)
	}
	return out, nil
}

func decodeEvent(item map[string]types.AttributeValue) (logstore.EpochEvent, error) {
	seq, err := uintAttr(item, attrSeq)
	if err != nil {
		return logstore.EpochEvent{}, err
	}
	raw, err := bytesAttr(item, attrEvent)
	if err != nil {
		return logstore.EpochEvent{}, err
	}
	ev := &aetherv1.Event{}
	if err := proto.Unmarshal(raw, ev); err != nil {
		return logstore.EpochEvent{}, fmt.Errorf("room_seq %d: unmarshal event: %w", seq, err)
	}
	epoch, err := uintAttr(item, attrEpoch)
	if err != nil {
		return logstore.EpochEvent{}, err
	}
	return logstore.EpochEvent{Epoch: epoch, Event: ev}, nil
}
