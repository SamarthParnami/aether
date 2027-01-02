// Package dynamo is the DynamoDB implementation of coord.Coordinator: one item per room in the
// lease table (aether-leases), and every ownership change a single conditional UpdateItem, so the
// store itself arbitrates between racing claimants and there is no read-then-write window.
//
// # Table
//
//	room_id   S  partition key
//	owner     S  holder's node id; REMOVED by Release (absent = unowned)
//	addr      S  holder's dialable RPC address; written in the same UpdateItem as owner, so the
//	             directory never names an owner without the address it published
//	expiry_ms N  lease expiry, unix ms, from the CLAIMANT's clock (never the store's)
//	token     N  fencing token; +1 on every takeover, kept through Release
//
// There is deliberately NO ttl attribute, and the table must not have DynamoDB TTL enabled.
//
// # Every write is conditional
//
// Requirement 4 on coord.Coordinator. The API this adapter uses has no PutItem and no DeleteItem.
// Each write is one UpdateItem whose ConditionExpression the store checks against the item it holds
// when the write lands:
//
//	Claim, re-claim  owner = me AND now < expiry_ms <= new      → SET addr, expiry_ms = new
//	Claim, takeover  no item OR no owner OR expiry_ms <= now    → SET owner, addr, expiry_ms, token+1
//	Renew            owner = me AND now < expiry_ms <= new      → SET expiry_ms = new
//	Release          owner = me                                 → REMOVE owner, addr; expiry_ms = 0
//
// A Renew or re-claim NEVER SHORTENS the holder's lease (requirement 3 on coord.Coordinator). Its
// condition also requires the stored expiry to be no later than the new one. If it is later, the
// request is stale: a call from earlier in this term that the network delayed until a later call
// had landed, or a clock that stepped back. The refusal returns the stored item, and when that item
// is the caller's own live lease reaching at least as far, the call is answered as a grant. It
// returns the caller's now+ttl, while the store keeps the later expiry, addr and token, all with no
// extra request. Without this, the delayed request would move expiry_ms backwards. Another node
// would then take the room over while the holder, told it held the room until the later expiry,
// still served it: an overlap. #101's renewal loop relies on this.
//
// A known limit, from the interface (kept as it is by decision; follow-up: an expected token on all
// three writes, Release(token), Renew(token) and Claim(expectedToken), designed together with
// threading the token into logstore.Append, before the first production deploy): Renew and Release
// name the holder by node id, not by token, because they are not given one. A Release delayed in
// the network from this node's EARLIER term can land after the same node took the room again, and
// then frees the later term; a delayed Renew from that earlier term can only extend it (it never
// shortens, above). The cost is at most one early or one late failover. It is never unsafe, because
// the hard guards are unchanged: the log's epoch fence and conditional Append refuse a term whose
// token has been superseded, whatever the lease says. (Renew has no production caller today.)
//
// # Time
//
// The store has no clock in this design. Every condition compares the stored expiry_ms against the
// caller's now, passed as a value — the same rule coord.Memory follows, and the one the conformance
// suite's skew cases pin. Instants are rounded CONSERVATIVELY at the millisecond boundary: a written
// expiry rounds UP and a compared now rounds DOWN, so the store can only ever think a lease lasts
// slightly longer than its holder does — a later takeover, never an overlap. The Expiry returned by
// Claim and Renew is the exact now.Add(ttl) (requirement 3 on coord.Coordinator); Current returns the
// stored, millisecond-resolution value.
//
// # Rows are never deleted — the token must rise forever
//
// The token is the room's fencing epoch: the log stamps it on every write, so each new term's token
// must exceed every epoch ever written to that room's log. A deleted row would lose it. So nothing
// here deletes a row: Release clears the holder and the expiry and KEEPS the token, the next claim of
// the free room is token+1 under a condition (Release → Claim by the same node included), and the
// table carries no TTL attribute — enabling DynamoDB TTL would reap released rooms and restart their
// fencing. The cost of keeping them is storage: ~100 bytes per room ever used, so 1M rooms ≈ 100 MB
// ≈ $0.03/month at $0.25/GB-month.
//
// Belt and braces, should a row go MISSING anyway (a manual delete): a row's FIRST token is seeded
// from the claimant's clock in milliseconds,
// if_not_exists(token, now_ms) + 1. A seeded token outranks every token the lost row issued as long
// as the claimant's clock is not behind the lost row's FIRST claim by more than the number of
// takeovers that row saw, in milliseconds — e.g. a room re-taken 10,000 times still has 10 s of slack
// against a clock running behind. Tokens are therefore large and opaque: compare them, never
// interpret them. The seed does NOT protect against restoring the table from a backup: a restore
// rewinds rows that still exist, and if_not_exists keeps their old, lower tokens. The lease table
// must never be restored (07-design-placement.md §11.11; it has no PITR).
//
// A claimant's clock before 1970 is refused with an error before any request is made. Its seed
// would be negative, and the row's token could not be read back again: one bad clock would brick
// the room for everyone.
//
// # Bounded calls
//
// Requirement 1 on coord.Coordinator: every method runs under one deadline (WithCallTimeout,
// default 1s) on top of the caller's ctx, covering the SDK's own retries. roomruntime calls Claim
// under the room's lock, so an unbounded retry budget there would turn a DynamoDB brownout into a
// stall of every room that needs its lease.
//
// # Errors
//
// A ConditionalCheckFailedException is the store's answer ("not held", "not yours") and maps to
// (zero lease, false, nil) — or nil for Release. EVERY other failure, a timeout included, is
// returned as an error and never as "unowned" (the core rule of coord.Coordinator): a throttle read
// as "this room is free" would aim a claim storm at a store that is already failing.
//
// # Cost (DynamoDB on-demand, us-east-1 list price after the Nov 2024 cut: $0.625 per million write
// request units, $0.125 per million read request units; items here are well under 1 KB)
//
//   - Claim by the current holder (claim-on-serve, the hot path) and Renew: 1 conditional write.
//     Takeover of a free/lapsed room: 2 writes (the failed re-claim, then the takeover). A refused
//     claim against a live holder: 1 write. Failed conditional writes are billed like successful ones.
//   - Current: 1 strongly consistent read (1 RRU).
//   - Item size: a write costs 1 WRU per KB of item. Rows are ~100 B plus the room id, so an id
//     up to ~900 B stays at 1 WRU; the 2,048-byte maximum costs ~3 WRU per write. The gateway caps
//     room ids at 128 B, which keeps every write at 1 WRU.
//   - Renewal is the term that scales: writes/s = rooms / renew interval. At AETHER_LEASE_TTL=6s
//     renewed every TTL/3 = 2s, 1,000 concurrently live rooms ≈ 500 writes/s; for a class day of
//     8 h × 30 days that is ≈ 432M writes ≈ $270/month (≈ $810/month if those rooms were live 24×7).
//     It buys failover detection within one TTL (≤ 6s). Doubling the TTL halves the bill and
//     doubles the failover window.
//   - Callers must not renew more often than that. Claim-on-serve from every reader's Tail poll
//     multiplies the write rate by subscribers per room (30 students at a 3s poll ≈ 10 writes/s per
//     room ≈ $16k/month at 1,000 rooms 24×7); renewal belongs on a per-room timer, not per caller.
package dynamo

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/SamarthParnami/aether/go/internal/coord"
)

// API is the subset of *dynamodb.Client this adapter uses — an interface so tests can put faults
// between the adapter and a real DynamoDB Local.
type API interface {
	UpdateItem(ctx context.Context, in *dynamodb.UpdateItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error)
	GetItem(ctx context.Context, in *dynamodb.GetItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error)
}

// Attribute names (see the package doc). Every expression goes through placeholders: owner and
// token are DynamoDB reserved words.
const (
	attrRoom   = "room_id"
	attrOwner  = "owner"
	attrAddr   = "addr"
	attrExpiry = "expiry_ms"
	attrToken  = "token"
)

// Expression-attribute-name placeholders. Each update passes exactly the ones its expressions use,
// because DynamoDB rejects a request that defines a placeholder it does not reference.
const (
	pRoom  = "#room"
	pOwner = "#owner"
	pAddr  = "#addr"
	pExp   = "#exp"
	pTok   = "#tok"
)

var placeholder = map[string]string{
	pRoom: attrRoom, pOwner: attrOwner, pAddr: attrAddr, pExp: attrExpiry, pTok: attrToken,
}

const (
	// DefaultCallTimeout bounds each method, SDK retries included. It must stay well under the
	// renewal interval (TTL/3 = 2s at the 6s default TTL) so a stalled call is abandoned with time
	// left to try again before the lease lapses.
	DefaultCallTimeout = time.Second

	// maxClaimRounds bounds Claim's re-claim/takeover loop. A round only repeats when a concurrent
	// claim under the SAME owner id landed between its two writes, so a second round settles it;
	// the third exists only so a pathological interleaving ends in an error rather than a spin.
	maxClaimRounds = 3
)

// Coordinator is a coord.Coordinator over one DynamoDB table. Safe for concurrent use; it holds no
// state of its own beyond configuration.
type Coordinator struct {
	api     API
	table   string
	timeout time.Duration
}

// Option configures a Coordinator.
type Option func(*Coordinator)

// WithCallTimeout bounds every method (all of its DynamoDB round trips, SDK retries included) by
// d on top of the caller's ctx. Non-positive values are ignored.
func WithCallTimeout(d time.Duration) Option {
	return func(c *Coordinator) {
		if d > 0 {
			c.timeout = d
		}
	}
}

// New returns a Coordinator over table. The table must exist with partition key room_id (S) and
// must NOT have DynamoDB TTL enabled (see "Rows are never deleted" in the package doc).
func New(api API, table string, opts ...Option) *Coordinator {
	c := &Coordinator{api: api, table: table, timeout: DefaultCallTimeout}
	for _, o := range opts {
		o(c)
	}
	return c
}

var (
	errEmptyOwner = errors.New("empty owner id")
	errClock      = errors.New("now is before 1970: the caller's clock is broken")
)

var unixEpoch = time.Unix(0, 0)

// Claim implements coord.Coordinator.
//
// It is two conditional writes, tried in the order that makes the hot path one round trip: first a
// RE-CLAIM (succeeds only if owner already holds an unexpired lease: extend, re-affirm addr, keep the
// token), then a TAKEOVER (succeeds only if the room is absent, released, or lapsed: set owner+addr,
// bump the token). A single UpdateItem cannot do both, because DynamoDB update expressions have no
// conditional arithmetic — "token + 1 only when the owner changes" needs the branch to be chosen by
// the condition, and a condition can only accept or reject the one update it guards. When a
// re-claim is refused, the item DynamoDB returns with the refusal tells us whether someone else
// holds the room (answer false at once, one write total) or it is free (try the takeover).
//
// Retries are safe by construction: a takeover the SDK retries after its first attempt landed fails
// its condition (we now hold it), and the loop then re-claims what we own, returning the token the
// first attempt minted.
func (c *Coordinator) Claim(
	ctx context.Context, roomID, owner, addr string, now time.Time, ttl time.Duration,
) (coord.Lease, bool, error) {
	if err := ctx.Err(); err != nil {
		return coord.Lease{}, false, fmt.Errorf("coord/dynamo: claim %q: %w", roomID, err)
	}
	if owner == "" {
		return coord.Lease{}, false, fmt.Errorf("coord/dynamo: claim %q: %w", roomID, errEmptyOwner)
	}
	if now.Before(unixEpoch) {
		return coord.Lease{}, false, fmt.Errorf("coord/dynamo: claim %q: %w", roomID, errClock)
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	expiry := now.Add(ttl)
	vals := map[string]types.AttributeValue{
		":me":   &types.AttributeValueMemberS{Value: owner},
		":addr": &types.AttributeValueMemberS{Value: addr},
		":now":  num(floorMillis(now)),
		":exp":  num(ceilMillis(expiry)),
	}

	for range maxClaimRounds {
		item, old, ok, err := c.update(ctx, roomID,
			"SET #addr = :addr, #exp = :exp",
			"#owner = :me AND #exp > :now AND #exp <= :exp",
			vals, pAddr, pExp, pOwner)
		if err != nil {
			return coord.Lease{}, false, fmt.Errorf("coord/dynamo: claim %q (re-claim): %w", roomID, err)
		}
		if ok {
			return c.granted(item, roomID, expiry)
		}
		if held, err := heldByOther(old, owner, now); err != nil || held {
			return coord.Lease{}, false, wrapIf(err, "coord/dynamo: claim %q", roomID)
		}
		if heldLonger(old, owner, now, expiry) {
			return c.granted(old, roomID, expiry) // a stale re-claim: never shorten (package doc)
		}

		takeover := withVals(vals, map[string]types.AttributeValue{":one": num(1), ":seed": num(floorMillis(now))})
		item, old, ok, err = c.update(ctx, roomID,
			"SET #owner = :me, #addr = :addr, #exp = :exp, #tok = if_not_exists(#tok, :seed) + :one",
			"attribute_not_exists(#room) OR attribute_not_exists(#owner) OR #exp <= :now",
			takeover, pOwner, pAddr, pExp, pTok, pRoom)
		if err != nil {
			return coord.Lease{}, false, fmt.Errorf("coord/dynamo: claim %q (takeover): %w", roomID, err)
		}
		if ok {
			return c.granted(item, roomID, expiry)
		}
		if held, err := heldByOther(old, owner, now); err != nil || held {
			return coord.Lease{}, false, wrapIf(err, "coord/dynamo: claim %q", roomID)
		}
		// Refused, yet nobody else holds it: a concurrent claim under our own id (or a retried
		// attempt of this one) landed between the two writes. Loop and re-claim it.
	}
	return coord.Lease{}, false, fmt.Errorf("coord/dynamo: claim %q did not settle in %d rounds", roomID, maxClaimRounds)
}

// Renew implements coord.Coordinator: extend owner's unexpired lease, keeping addr and token. It
// cannot take a free, released or lapsed room — the condition requires owner to be the live holder.
func (c *Coordinator) Renew(
	ctx context.Context, roomID, owner string, now time.Time, ttl time.Duration,
) (coord.Lease, bool, error) {
	if err := ctx.Err(); err != nil {
		return coord.Lease{}, false, fmt.Errorf("coord/dynamo: renew %q: %w", roomID, err)
	}
	if owner == "" {
		return coord.Lease{}, false, fmt.Errorf("coord/dynamo: renew %q: %w", roomID, errEmptyOwner)
	}
	if now.Before(unixEpoch) {
		return coord.Lease{}, false, fmt.Errorf("coord/dynamo: renew %q: %w", roomID, errClock)
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	expiry := now.Add(ttl)
	item, old, ok, err := c.update(ctx, roomID,
		"SET #exp = :exp",
		"#owner = :me AND #exp > :now AND #exp <= :exp",
		map[string]types.AttributeValue{
			":me":  &types.AttributeValueMemberS{Value: owner},
			":now": num(floorMillis(now)),
			":exp": num(ceilMillis(expiry)),
		}, pExp, pOwner)
	if err != nil {
		return coord.Lease{}, false, fmt.Errorf("coord/dynamo: renew %q: %w", roomID, err)
	}
	if ok {
		return c.granted(item, roomID, expiry)
	}
	if heldLonger(old, owner, now, expiry) {
		return c.granted(old, roomID, expiry) // a stale renew: never shorten (package doc)
	}
	return coord.Lease{}, false, nil
}

// heldLonger reports whether old (the item a refused re-claim or Renew saw) is owner's own lease,
// live at now and already reaching at least as far as expiry. A later call of owner's landed first,
// so the store already holds the room for owner at least as long as this caller will believe: the
// answer is a grant, and nothing needs writing.
func heldLonger(old map[string]types.AttributeValue, owner string, now, expiry time.Time) bool {
	l, live, err := decode(old, now)
	return err == nil && live && l.Owner == owner && l.Expiry.UnixMilli() >= ceilMillis(expiry)
}

// Release implements coord.Coordinator. It removes owner and addr and zeroes the expiry, but keeps
// the row and its token, so the next claim (by anyone, the releasing node included) is token+1.
// It is conditional on owner being the holder of record, live or lapsed, which is the rule
// coord.Memory applies, so a zombie cannot free the room of the node that took it over.
func (c *Coordinator) Release(ctx context.Context, roomID, owner string) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("coord/dynamo: release %q: %w", roomID, err)
	}
	if owner == "" {
		return fmt.Errorf("coord/dynamo: release %q: %w", roomID, errEmptyOwner)
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	_, _, _, err := c.update(ctx, roomID,
		"REMOVE #owner, #addr SET #exp = :zero",
		"#owner = :me",
		map[string]types.AttributeValue{
			":me":   &types.AttributeValueMemberS{Value: owner},
			":zero": num(0),
		}, pOwner, pAddr, pExp)
	if err != nil {
		return fmt.Errorf("coord/dynamo: release %q: %w", roomID, err)
	}
	return nil // a refused condition means "not yours to release": a no-op, as in coord.Memory
}

// Current implements coord.Coordinator: a strongly consistent read plus the expiry check against
// the caller's now. A failed read is an error, never "unowned".
func (c *Coordinator) Current(ctx context.Context, roomID string, now time.Time) (coord.Lease, bool, error) {
	if err := ctx.Err(); err != nil {
		return coord.Lease{}, false, fmt.Errorf("coord/dynamo: current %q: %w", roomID, err)
	}
	if now.Before(unixEpoch) {
		return coord.Lease{}, false, fmt.Errorf("coord/dynamo: current %q: %w", roomID, errClock)
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	out, err := c.api.GetItem(ctx, &dynamodb.GetItemInput{
		TableName:      aws.String(c.table),
		Key:            key(roomID),
		ConsistentRead: aws.Bool(true),
	})
	if err != nil {
		return coord.Lease{}, false, fmt.Errorf("coord/dynamo: current %q: %w", roomID, err)
	}
	l, live, err := decode(out.Item, now)
	if err != nil {
		return coord.Lease{}, false, fmt.Errorf("coord/dynamo: current %q: %w", roomID, err)
	}
	if !live {
		return coord.Lease{}, false, nil
	}
	return l, true, nil
}

// --- plumbing ----------------------------------------------------------------------------------

// update runs one conditional UpdateItem. ok reports whether the condition held; on a refusal, old
// is the item as DynamoDB found it (nil if absent), returned with the refusal itself so deciding
// what the refusal meant costs no extra read.
func (c *Coordinator) update(
	ctx context.Context, roomID, updateExpr, condExpr string,
	vals map[string]types.AttributeValue, names ...string,
) (item, old map[string]types.AttributeValue, ok bool, err error) {
	exprNames := make(map[string]string, len(names))
	for _, n := range names {
		exprNames[n] = placeholder[n]
	}
	out, err := c.api.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName:                           aws.String(c.table),
		Key:                                 key(roomID),
		UpdateExpression:                    aws.String(updateExpr),
		ConditionExpression:                 aws.String(condExpr),
		ExpressionAttributeNames:            exprNames,
		ExpressionAttributeValues:           vals,
		ReturnValues:                        types.ReturnValueAllNew,
		ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureAllOld,
	})
	if err != nil {
		var ccf *types.ConditionalCheckFailedException
		if errors.As(err, &ccf) {
			return nil, ccf.Item, false, nil
		}
		return nil, nil, false, err
	}
	return out.Attributes, nil, true, nil
}

// granted builds the lease a successful Claim/Renew returns: owner, addr and token as stored, and
// the expiry as the CALLER computed it (requirement 3), not the millisecond-rounded stored value.
func (c *Coordinator) granted(item map[string]types.AttributeValue, roomID string, expiry time.Time) (coord.Lease, bool, error) {
	l, err := decodeLease(item)
	if err != nil {
		return coord.Lease{}, false, fmt.Errorf("coord/dynamo: %q: stored item unreadable: %w", roomID, err)
	}
	if l.Owner == "" || l.Token == 0 {
		return coord.Lease{}, false, fmt.Errorf("coord/dynamo: %q: stored item has no owner or token: %v", roomID, item)
	}
	l.Expiry = expiry
	return l, true, nil
}

// heldByOther reports whether old (the item a refused condition saw) is an unexpired lease held by
// someone other than owner, judged at the caller's now.
func heldByOther(old map[string]types.AttributeValue, owner string, now time.Time) (bool, error) {
	l, live, err := decode(old, now)
	if err != nil {
		return false, err
	}
	return live && l.Owner != owner, nil
}

// decode reads a stored lease and whether it is live at now. An absent item, an absent owner
// (released) or a lapsed expiry are all "not live"; a malformed item is an error.
func decode(item map[string]types.AttributeValue, now time.Time) (coord.Lease, bool, error) {
	if item == nil {
		return coord.Lease{}, false, nil
	}
	l, err := decodeLease(item)
	if err != nil {
		return coord.Lease{}, false, err
	}
	if l.Owner == "" || l.Expiry.UnixMilli() <= floorMillis(now) {
		return coord.Lease{}, false, nil
	}
	return l, true, nil
}

func decodeLease(item map[string]types.AttributeValue) (coord.Lease, error) {
	var l coord.Lease
	if v, ok := item[attrOwner].(*types.AttributeValueMemberS); ok {
		l.Owner = v.Value
	}
	if v, ok := item[attrAddr].(*types.AttributeValueMemberS); ok {
		l.Addr = v.Value
	}
	if raw, ok := item[attrExpiry]; ok {
		ms, err := parseInt(raw, attrExpiry)
		if err != nil {
			return coord.Lease{}, err
		}
		l.Expiry = time.UnixMilli(ms).UTC()
	}
	if raw, ok := item[attrToken]; ok {
		tok, err := parseInt(raw, attrToken)
		if err != nil {
			return coord.Lease{}, err
		}
		if tok < 0 {
			return coord.Lease{}, fmt.Errorf("%s is negative: %d", attrToken, tok)
		}
		l.Token = uint64(tok)
	}
	return l, nil
}

func parseInt(v types.AttributeValue, name string) (int64, error) {
	n, ok := v.(*types.AttributeValueMemberN)
	if !ok {
		return 0, fmt.Errorf("%s is %T, want a number", name, v)
	}
	i, err := strconv.ParseInt(n.Value, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", name, err)
	}
	return i, nil
}

func key(roomID string) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{attrRoom: &types.AttributeValueMemberS{Value: roomID}}
}

func num(i int64) types.AttributeValue {
	return &types.AttributeValueMemberN{Value: strconv.FormatInt(i, 10)}
}

func withVals(base, extra map[string]types.AttributeValue) map[string]types.AttributeValue {
	out := make(map[string]types.AttributeValue, len(base)+len(extra))
	for k, v := range base {
		out[k] = v
	}
	for k, v := range extra {
		out[k] = v
	}
	return out
}

func wrapIf(err error, format string, args ...any) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf(format+": %w", append(args, err)...)
}

// floorMillis is now in unix ms rounded DOWN, ceilMillis an expiry rounded UP: the store then
// never considers a lease lapsed before its holder does (see "Time" in the package doc).
func floorMillis(t time.Time) int64 {
	ms := t.UnixMilli()
	if time.UnixMilli(ms).After(t) { // UnixMilli truncates toward zero, i.e. UP for pre-1970 instants
		ms--
	}
	return ms
}

func ceilMillis(t time.Time) int64 {
	ms := t.UnixMilli()
	if time.UnixMilli(ms).Before(t) {
		ms++
	}
	return ms
}

var _ coord.Coordinator = (*Coordinator)(nil)
