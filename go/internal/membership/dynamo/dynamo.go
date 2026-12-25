// Package dynamo is the durable membership.Registry: one DynamoDB item per node, keyed by node id.
//
// Table (NODE-CONTRACT "aether-members", PAY_PER_REQUEST, TTL enabled on `ttl`):
//
//	node_id   S     partition key — one row per node id, so a View can never hold two rows for one id
//	addr      S     dialable RPC address (host:port)
//	zone      S     informational AZ label, may be empty
//	expiry_ms N     when the registration lapses, Unix ms, from the WRITER's clock, rounded UP
//	epoch     N     registration epoch: if_not_exists(epoch, now ms) + 1 on every Register
//	drained   BOOL  set by Deregister; only Register clears it (an addition to NODE-CONTRACT's list)
//	ttl       N     DynamoDB TTL attribute: expiry + retention, Unix SECONDS, rounded up
//
// Every operation is one conditional write or one consistent Scan; the conditions are what carry
// the membership contract (see membership.Registry):
//
//   - Register is an unconditional UpdateItem: publish addr/zone/expiry, clear drained, bump epoch.
//   - Heartbeat is UpdateItem conditioned on `epoch = :e AND drained = false AND expiry_ms > :now`,
//     so a heartbeat that lands after a Deregister, after a newer Register, or after its own
//     registration lapsed is refused BY THE STORE — however late it arrives, whatever its timestamp.
//     ConditionalCheckFailedException becomes membership.ErrNotRegistered — a *SupersededError,
//     carrying the item's registration, when the item holds another epoch.
//   - Deregister is UpdateItem conditioned on `epoch = :e`, returning the old item when the
//     condition fails: no item is the documented no-op (unknown, or reaped), an item at another
//     epoch is a *membership.SupersededError carrying that registration — the drain did not happen.
//   - View is a paginated, strongly consistent Scan, filtered locally by membership.LiveView.
//   - Sweep (not part of membership.Registry) is the sweeper: an eventually consistent Scan, then a
//     DeleteItem per row past its retention, conditioned on `epoch = :seen AND expiry_ms <= :cutoff`.
//
// Every other failure is returned as an error. Nothing here ever turns a store failure into an
// empty view or into ErrNotRegistered: an empty view reads as "no nodes" and ErrNotRegistered stops
// the caller's heartbeat loop, so mistaking a throttle for either would take a healthy node (or the
// whole fleet) out of placement.
//
// # Time
//
// Liveness is decided against the CALLER's now, never by DynamoDB's TTL deleter, which deletes
// lapsed items when it gets round to it (typically within a few days) and so is garbage collection
// only. expiry_ms is stored rounded up to the millisecond and compared as `expiry_ms > floor(now)`,
// which for an integral expiry is exactly `now < expiry` — the half-open rule Memory uses.
//
// The converse matters as much: no Registry method DELETES anything, and none reads `ttl`.
// Reaping is the sweeper's (see "Reaping" on membership.Registry): Sweep, which every node runs
// about hourly and which judges expiry on DynamoDB's clock (see Sweep), and DynamoDB's TTL deleter,
// also on AWS's clock, as the backstop. A
// row past its retention that neither has reached yet is still a row: View counts it as lapsed,
// Heartbeat refuses it as lapsed, Deregister drains it, Register continues its epoch. Treating it
// as absent instead would let a reader whose clock runs a retention ahead make every live row
// vanish from its view — silently, as (empty, nil) rather than ErrFleetExpired.
//
// # Why a sweeper as well as TTL
//
// DynamoDB's TTL deleter is free but lags: AWS deletes an expired item typically within a few
// days. Until then every View Scan reads it, and node ids are new on every process start, so a
// fleet that restarts often carries a tail of dead rows through every Scan. COST, at the prices in
// "Timings, and what they cost" on membership.Registry: a fleet that restarts 100 pods a day
// carries 200–500 such rows (two to five days of lag), 8–20 more RRU per Scan, which at one Scan
// per gateway every 2s is about $1.30–$3.24 per gateway-month, or $26–$65/month for 20 gateways —
// more than the ~$19/month the whole registry otherwise costs. Sweep removes the tail within about
// an hour for cents: one eventually consistent Scan (half the RRU of View's) per node per hour,
// about 730 Scans per node-month, well under $0.01; plus one 1-WRU DeleteItem per dead row
// (a few thousand a month, under $0.01), and one more per lost race between two sweepers. TTL
// stays enabled as the backstop: if every sweeper stops, dead rows still go, only later.
//
// The `ttl` value is never zero or the epoch: DynamoDB ignores TTL timestamps more than five years
// in the past, so a row stamped 0 would never be reaped. It is always expiry (or the drain instant)
// plus the retention, from a real clock.
package dynamo

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsmiddleware "github.com/aws/aws-sdk-go-v2/aws/middleware"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/SamarthParnami/aether/go/internal/membership"
)

// API is the subset of *dynamodb.Client the registry uses. Tests wrap it to inject faults.
// DeleteItem is used by Sweep only, so the members IAM role needs dynamodb:DeleteItem.
type API interface {
	UpdateItem(ctx context.Context, in *dynamodb.UpdateItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error)
	Scan(ctx context.Context, in *dynamodb.ScanInput, optFns ...func(*dynamodb.Options)) (*dynamodb.ScanOutput, error)
	DeleteItem(ctx context.Context, in *dynamodb.DeleteItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.DeleteItemOutput, error)
}

const (
	// DefaultCallTimeout bounds every method, retries included. A heartbeat that cannot land
	// within it is better reported as failed than left to eat the heartbeat interval (2s by
	// default): the loop tries again at the next tick, and a View the gateway is waiting on should
	// fail fast and freeze rather than stall placement.
	DefaultCallTimeout = time.Second

	// DefaultRetention is how long a lapsed or drained row is kept, via its `ttl` attribute,
	// before DynamoDB may reap it. Same value and reasoning as membership.DefaultRetention: every
	// retained row is read by every View's Scan until it is reaped, so an hour, not a day.
	DefaultRetention = membership.DefaultRetention

	// MaxSweepLead is how far a sweeper's clock may run ahead of DynamoDB's before Sweep refuses
	// to delete anything and reports the skew instead (see Sweep). A minute is far above NTP
	// error and the one-second resolution of the server's Date header, and far below any
	// retention.
	MaxSweepLead = time.Minute
)

// Attribute names. They go through ExpressionAttributeNames because TTL and ZONE are DynamoDB
// reserved words.
const (
	attrNodeID  = "node_id"
	attrAddr    = "addr"
	attrZone    = "zone"
	attrExpiry  = "expiry_ms"
	attrEpoch   = "epoch"
	attrDrained = "drained"
	attrTTL     = "ttl"
)

// Registry is a membership.Registry backed by one DynamoDB table. Safe for concurrent use.
type Registry struct {
	api       API
	table     string
	timeout   time.Duration
	retention time.Duration
	pageSize  int32
}

// Option configures a Registry.
type Option func(*Registry)

// WithCallTimeout bounds each method (retries included); non-positive values are ignored.
func WithCallTimeout(d time.Duration) Option {
	return func(r *Registry) {
		if d > 0 {
			r.timeout = d
		}
	}
}

// WithRetention sets how long lapsed and drained rows are kept before Sweep, or DynamoDB's TTL,
// may delete them; non-positive values are ignored. Keep it far above any plausible clock skew: a
// reaped row is recreated with an epoch seeded from the clock (see membership.EpochSeed), and a
// row's expiry is written from its node's clock but judged on AWS's (by Sweep and by `ttl`), so a
// node running behind AWS by more than about retention + TTL has its LIVE row deleted (16s at a
// 10s retention and a 6s TTL). A sweeper running AHEAD deletes nothing early: see Sweep.
func WithRetention(d time.Duration) Option {
	return func(r *Registry) {
		if d > 0 {
			r.retention = d
		}
	}
}

// WithPageSize sets the Scan page Limit (default: DynamoDB's 1 MB pages). Tests use it to force
// pagination; production has no reason to.
func WithPageSize(n int32) Option {
	return func(r *Registry) {
		if n > 0 {
			r.pageSize = n
		}
	}
}

// New returns a Registry over table.
func New(api API, table string, opts ...Option) *Registry {
	r := &Registry{api: api, table: table, timeout: DefaultCallTimeout, retention: DefaultRetention}
	for _, o := range opts {
		o(r)
	}
	return r
}

var names = map[string]string{
	"#addr": attrAddr, "#zone": attrZone, "#exp": attrExpiry,
	"#epoch": attrEpoch, "#drained": attrDrained, "#ttl": attrTTL,
}

// Register implements membership.Registry.
func (r *Registry) Register(ctx context.Context, n membership.Node, now time.Time, ttl time.Duration) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if n.ID == "" || n.Addr == "" {
		return 0, fmt.Errorf("%w (got id=%q addr=%q)", membership.ErrInvalidNode, n.ID, n.Addr)
	}
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()

	expiry := now.Add(ttl)
	out, err := r.api.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: aws.String(r.table),
		Key:       key(n.ID),
		UpdateExpression: aws.String("SET #addr = :addr, #zone = :zone, #exp = :exp, #ttl = :ttl, " +
			"#drained = :false, #epoch = if_not_exists(#epoch, :seed) + :one"),
		ExpressionAttributeNames: names,
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":addr":  &types.AttributeValueMemberS{Value: n.Addr},
			":zone":  &types.AttributeValueMemberS{Value: n.Zone},
			":exp":   num(ceilMilli(expiry)),
			":ttl":   num(ceilSec(expiry.Add(r.retention))),
			":false": &types.AttributeValueMemberBOOL{Value: false},
			":seed":  numU(membership.EpochSeed(now)),
			":one":   num(1),
		},
		ReturnValues: types.ReturnValueUpdatedNew,
	})
	if err != nil {
		return 0, fmt.Errorf("membership/dynamo: register %q: %w", n.ID, err)
	}
	epoch, ok := getEpoch(out.Attributes)
	if !ok {
		return 0, fmt.Errorf("membership/dynamo: register %q: no epoch in the response", n.ID)
	}
	return epoch, nil
}

// Heartbeat implements membership.Registry.
func (r *Registry) Heartbeat(ctx context.Context, nodeID string, epoch uint64, now time.Time, ttl time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if nodeID == "" {
		return fmt.Errorf("%w: empty node id", membership.ErrNotRegistered)
	}
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()

	expiry := now.Add(ttl)
	_, err := r.api.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName:                aws.String(r.table),
		Key:                      key(nodeID),
		UpdateExpression:         aws.String("SET #exp = :exp, #ttl = :ttl"),
		ConditionExpression:      aws.String("#epoch = :e AND #drained = :false AND #exp > :now"),
		ExpressionAttributeNames: map[string]string{"#exp": attrExpiry, "#ttl": attrTTL, "#epoch": attrEpoch, "#drained": attrDrained},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":exp":   num(ceilMilli(expiry)),
			":ttl":   num(ceilSec(expiry.Add(r.retention))),
			":e":     numU(epoch),
			":false": &types.AttributeValueMemberBOOL{Value: false},
			":now":   num(now.UnixMilli()),
		},
		ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureAllOld,
	})
	if ccf, ok := asConditionFailed(err); ok {
		return refusal(ccf.Item, nodeID, epoch, now, "")
	}
	if err != nil {
		return fmt.Errorf("membership/dynamo: heartbeat %q: %w", nodeID, err)
	}
	return nil
}

// Deregister implements membership.Registry.
func (r *Registry) Deregister(ctx context.Context, nodeID string, epoch uint64, now time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if nodeID == "" {
		return nil // no such node: the documented no-op
	}
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()

	_, err := r.api.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName:                aws.String(r.table),
		Key:                      key(nodeID),
		UpdateExpression:         aws.String("SET #drained = :true, #exp = :exp, #ttl = :ttl"),
		ConditionExpression:      aws.String("#epoch = :e"),
		ExpressionAttributeNames: map[string]string{"#drained": attrDrained, "#exp": attrExpiry, "#ttl": attrTTL, "#epoch": attrEpoch},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":true": &types.AttributeValueMemberBOOL{Value: true},
			":exp":  num(ceilMilli(now)),
			":ttl":  num(ceilSec(now.Add(r.retention))),
			":e":    numU(epoch),
		},
		ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureAllOld,
	})
	if ccf, ok := asConditionFailed(err); ok {
		if len(ccf.Item) == 0 {
			return nil // unknown, or reaped: nothing to drain, and the condition created no item
		}
		return refusal(ccf.Item, nodeID, epoch, now, "; this drain did not happen")
	}
	if err != nil {
		return fmt.Errorf("membership/dynamo: deregister %q: %w", nodeID, err)
	}
	return nil
}

// View implements membership.Registry. The Scan is strongly consistent so that a Deregister that
// has returned is never followed by a View that still shows the node — the window a drain waits
// out (cost: see "Timings, and what they cost" on membership.Registry).
func (r *Registry) View(ctx context.Context, now time.Time) (membership.View, error) {
	if err := ctx.Err(); err != nil {
		return membership.View{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()

	in := &dynamodb.ScanInput{TableName: aws.String(r.table), ConsistentRead: aws.Bool(true)}
	if r.pageSize > 0 {
		in.Limit = aws.Int32(r.pageSize)
	}
	var rows []membership.Registration
	for {
		out, err := r.api.Scan(ctx, in)
		if err != nil {
			return membership.View{}, fmt.Errorf("membership/dynamo: view: %w", err)
		}
		for _, item := range out.Items {
			if row, ok := decode(item); ok {
				rows = append(rows, row)
			}
		}
		if len(out.LastEvaluatedKey) == 0 {
			break
		}
		in.ExclusiveStartKey = out.LastEvaluatedKey
	}
	return membership.LiveView(rows, now)
}

// Sweep deletes every row whose registration lapsed, or was drained, at least the retention
// before now — expiry + retention <= now, the rule membership.Memory.Reap applies — and returns
// how many rows it deleted. It is the registry's sweeper (see "Why a sweeper as well as TTL").
//
// Expiry is judged on DynamoDB's clock, not only on now. Every node runs Sweep
// (membership.RunSweeper does the loop), and a row's expiry is its own node's clock plus the TTL,
// so judging it on the sweeper's clock alone would let ONE node whose clock led the fleet's by
// retention + TTL (an hour and six seconds at the defaults) delete every other live row, every
// sweep, while reporting success. So each Scan page's cutoff is min(now, the response's Date
// header) minus the retention: the clock the TTL backstop uses, which the fleet must already stay
// within retention + TTL of. If now leads the Date header by more than MaxSweepLead, Sweep deletes
// nothing more and returns an error naming the lead, so a fast clock is reported (RunSweeper's
// report) instead of acted on; the other nodes, and TTL, keep sweeping. A response without a Date
// header is refused the same way. The header has one-second resolution and is stamped before the
// deletes, so it can only make Sweep delete less, never more. Pass the process's real clock.
//
// Each delete is conditioned on the row still being past its retention, at the epoch the Scan
// saw: `epoch = :seen AND expiry_ms <= :cutoff`. So a row that was registered again, heartbeated
// or drained between the Scan and the delete is left alone, and so is a row another sweeper (or
// the TTL deleter) removed first. Any number of nodes may sweep at once without an election: a
// dead row is deleted once between them, and a lost race costs one refused conditional write.
// That is also why the Scan may be eventually consistent (half the read units of View's): a stale
// page can only offer a row the condition then refuses, or miss a row the next sweep deletes.
//
// Rows Sweep cannot decode are left to the TTL deleter. Each Scan page and each delete is bounded
// by the call timeout, and the whole sweep by ctx. On the first error Sweep stops and returns what
// it had deleted, with the error; the next sweep starts over, and nothing is lost by stopping.
func (r *Registry) Sweep(ctx context.Context, now time.Time) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	in := &dynamodb.ScanInput{TableName: aws.String(r.table)}
	if r.pageSize > 0 {
		in.Limit = aws.Int32(r.pageSize)
	}
	deleted := 0
	for {
		out, err := r.scanPage(ctx, in)
		if err != nil {
			return deleted, fmt.Errorf("membership/dynamo: sweep: %w", err)
		}
		cutoff, err := sweepCutoff(out, now, r.retention)
		if err != nil {
			return deleted, err
		}
		for _, item := range out.Items {
			row, ok := decode(item)
			if !ok || row.Expiry.UnixMilli() > cutoff {
				continue
			}
			gone, err := r.sweepRow(ctx, row, cutoff)
			if err != nil {
				return deleted, err
			}
			if gone {
				deleted++
			}
		}
		if len(out.LastEvaluatedKey) == 0 {
			return deleted, nil
		}
		in.ExclusiveStartKey = out.LastEvaluatedKey
	}
}

// sweepCutoff is the expiry_ms at or below which a row on this Scan page is past its retention:
// min(now, DynamoDB's clock) - retention (see Sweep). expiry_ms is an integral count of ms, so
// expiry_ms <= floor(at - retention) is exactly expiry + retention <= at.
func sweepCutoff(out *dynamodb.ScanOutput, now time.Time, retention time.Duration) (int64, error) {
	server, ok := awsmiddleware.GetServerTime(out.ResultMetadata)
	if !ok {
		return 0, errors.New("membership/dynamo: sweep: the Scan response has no Date header, " +
			"so expiry cannot be judged on DynamoDB's clock; deleted nothing more")
	}
	if lead := now.Sub(server); lead > MaxSweepLead {
		return 0, fmt.Errorf("membership/dynamo: sweep: this node's clock leads DynamoDB's by %s "+
			"(more than %s); deleted nothing more", lead, MaxSweepLead)
	}
	at := now
	if server.Before(at) {
		at = server
	}
	return at.Add(-retention).UnixMilli(), nil
}

func (r *Registry) scanPage(ctx context.Context, in *dynamodb.ScanInput) (*dynamodb.ScanOutput, error) {
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	return r.api.Scan(ctx, in)
}

// sweepRow deletes row if it is still at the epoch the Scan saw and still past the cutoff. It
// reports whether this call deleted it.
func (r *Registry) sweepRow(ctx context.Context, row membership.Registration, cutoff int64) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	_, err := r.api.DeleteItem(ctx, &dynamodb.DeleteItemInput{
		TableName:                aws.String(r.table),
		Key:                      key(row.Node.ID),
		ConditionExpression:      aws.String("#epoch = :seen AND #exp <= :cutoff"),
		ExpressionAttributeNames: map[string]string{"#epoch": attrEpoch, "#exp": attrExpiry},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":seen":   numU(row.Epoch),
			":cutoff": num(cutoff),
		},
	})
	if _, ok := asConditionFailed(err); ok {
		return false, nil // rewritten since the Scan, or already gone: not this sweep's to delete
	}
	if err != nil {
		return false, fmt.Errorf("membership/dynamo: sweep %q: %w", row.Node.ID, err)
	}
	return true, nil
}

// decode turns one item into a Registration. It reports false for a row it cannot read — one
// malformed item must not take placement down for the whole fleet, and a row it cannot read is a
// row it could not route to anyway. It does not look at `ttl`: a row past it is still a row until
// the sweeper deletes it (see "Time" in the package doc).
func decode(item map[string]types.AttributeValue) (membership.Registration, bool) {
	id, ok1 := getString(item, attrNodeID)
	addr, ok2 := getString(item, attrAddr)
	expiry, ok3 := getInt(item, attrExpiry)
	epoch, ok4 := getEpoch(item)
	if !ok1 || !ok2 || !ok3 || !ok4 {
		return membership.Registration{}, false
	}
	zone, _ := getString(item, attrZone)
	drained := false
	if b, ok := item[attrDrained].(*types.AttributeValueMemberBOOL); ok {
		drained = b.Value
	}
	return membership.Registration{
		Node:    membership.Node{ID: id, Addr: addr, Zone: zone},
		Epoch:   epoch,
		Expiry:  time.UnixMilli(expiry),
		Drained: drained,
	}, true
}

// refusal is the error for a failed condition, from the item as it stood: a *SupersededError
// carrying that registration when the item holds another epoch (so the caller can tell another
// process from its own late Register), a plain ErrNotRegistered naming the reason otherwise.
func refusal(item map[string]types.AttributeValue, nodeID string, epoch uint64, now time.Time, suffix string) error {
	if cur, ok := getEpoch(item); ok && cur != epoch {
		if row, ok := decode(item); ok {
			return &membership.SupersededError{NodeID: nodeID, Epoch: epoch, Current: row}
		}
	}
	return fmt.Errorf("%w: node %q epoch %d: %s%s", membership.ErrNotRegistered, nodeID, epoch,
		whyRefused(item, epoch, now), suffix)
}

// whyRefused names the reason a heartbeat's or a drain's condition failed, from the item as it
// stood.
func whyRefused(item map[string]types.AttributeValue, epoch uint64, now time.Time) string {
	if len(item) == 0 {
		return "not registered"
	}
	cur, ok := getEpoch(item)
	switch {
	case !ok:
		return "the row has no readable epoch"
	case cur != epoch:
		return fmt.Sprintf("superseded by epoch %d", cur)
	}
	if b, ok := item[attrDrained].(*types.AttributeValueMemberBOOL); ok && b.Value {
		return "drained"
	}
	if exp, ok := getInt(item, attrExpiry); ok {
		return fmt.Sprintf("lapsed %s ago; Register again", now.Sub(time.UnixMilli(exp)))
	}
	return "refused"
}

func asConditionFailed(err error) (*types.ConditionalCheckFailedException, bool) {
	var ccf *types.ConditionalCheckFailedException
	if err != nil && errors.As(err, &ccf) {
		return ccf, true
	}
	return nil, false
}

func key(nodeID string) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{attrNodeID: &types.AttributeValueMemberS{Value: nodeID}}
}

func num(n int64) types.AttributeValue {
	return &types.AttributeValueMemberN{Value: strconv.FormatInt(n, 10)}
}

func numU(n uint64) types.AttributeValue {
	return &types.AttributeValueMemberN{Value: strconv.FormatUint(n, 10)}
}

func getString(item map[string]types.AttributeValue, name string) (string, bool) {
	s, ok := item[name].(*types.AttributeValueMemberS)
	if !ok {
		return "", false
	}
	return s.Value, true
}

func getInt(item map[string]types.AttributeValue, name string) (int64, bool) {
	n, ok := item[name].(*types.AttributeValueMemberN)
	if !ok {
		return 0, false
	}
	v, err := strconv.ParseInt(n.Value, 10, 64)
	return v, err == nil
}

// getEpoch reads the epoch attribute, which is the one unsigned number a row holds.
func getEpoch(item map[string]types.AttributeValue) (uint64, bool) {
	n, ok := item[attrEpoch].(*types.AttributeValueMemberN)
	if !ok {
		return 0, false
	}
	v, err := strconv.ParseUint(n.Value, 10, 64)
	return v, err == nil
}

// ceilMilli is t in Unix milliseconds, rounded up, so a stored expiry is never earlier than the
// caller's own.
func ceilMilli(t time.Time) int64 {
	ms := t.UnixMilli() // floors
	if time.UnixMilli(ms).Before(t) {
		ms++
	}
	return ms
}

// ceilSec is t in Unix seconds, rounded up.
func ceilSec(t time.Time) int64 {
	s := t.Unix() // floors
	if time.Unix(s, 0).Before(t) {
		s++
	}
	return s
}

var _ membership.Registry = (*Registry)(nil)
