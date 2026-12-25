package dynamo_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/coord/coordtest"
	"github.com/SamarthParnami/aether/go/internal/coord/dynamo"
	"github.com/SamarthParnami/aether/go/internal/testinfra"
)

// base is a whole-millisecond instant in a plausible era.
var base = time.Unix(1_767_225_600, 0).UTC()

const ttl = 10 * time.Second

func at(d time.Duration) time.Time { return base.Add(d) }

// semantic is the call budget for tests about WHAT the store answers rather than how fast. It must
// sit far above anything a loaded DynamoDB Local takes, so those tests cannot fail on latency.
// 20 s was not enough: in a -race -count=20 run on 8 cores at load average ~150, one Claim
// (two UpdateItems) took more than 20 s on the 11th iteration. A real hang still fails, at this
// budget or at the package -timeout. The tests about the budget itself set their own short ones
// (TestSlowStoreIsBoundedByTheCallTimeout, TestUnansweredCallsAreErrorsNeverUnowned).
var semantic = dynamo.WithCallTimeout(2 * time.Minute)

// TestConformance runs the shared suite against DynamoDB Local. One table serves every case:
// coordtest.Run puts each case's rooms under a prefix of their own.
//
// Every HTTP attempt is timed: if a call runs out of budget, the log shows whether the store was
// slow to answer one attempt or the SDK retried.
func TestConformance(t *testing.T) {
	ep := testinfra.DynamoDBEndpoint(t)
	api, _ := newClient(t, ep, timed(t, &timing{}))
	table := newTable(t, api)
	c := dynamo.New(api, table, semantic)
	coordtest.Run(t, func(*testing.T) coord.Coordinator { return c })
}

// race runs one claim per node at the same instant and returns each racer's answer.
func race(nodes []*dynamo.Coordinator, roomID string, now time.Time) ([]coord.Lease, []bool, []error) {
	var (
		wg    sync.WaitGroup
		start = make(chan struct{})
		got   = make([]coord.Lease, len(nodes))
		ok    = make([]bool, len(nodes))
		errs  = make([]error, len(nodes))
	)
	for i, n := range nodes {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			id := nodeID(i)
			got[i], ok[i], errs[i] = n.Claim(context.Background(), roomID, id, id+":9090", now, ttl)
		}()
	}
	close(start)
	wg.Wait()
	return got, ok, errs
}

func nodeID(i int) string { return fmt.Sprintf("node-%02d", i) }

// TestRacingClaimersOnSeparateClients is W14 with nothing shared but the table: every racer is its
// own Coordinator over its own HTTP connection pool, as separate nodes are. Exactly one wins each
// round, the token strictly rises, and a non-holder's release in between is a no-op.
func TestRacingClaimersOnSeparateClients(t *testing.T) {
	ep := testinfra.DynamoDBEndpoint(t)
	admin, _ := newClient(t, ep)
	table := newTable(t, admin)

	const racers, rounds = 12, 30
	nodes := make([]*dynamo.Coordinator, racers)
	for i := range nodes {
		c, _ := newClient(t, ep)
		nodes[i] = dynamo.New(c, table, semantic)
	}

	var last uint64
	now := at(0)
	for r := range rounds {
		got, ok, errs := race(nodes, "room", now)
		winner := -1
		for i := range nodes {
			if errs[i] != nil {
				t.Fatalf("round %d racer %d: %v", r, i, errs[i])
			}
			if ok[i] {
				if winner >= 0 {
					t.Fatalf("round %d: racers %d and %d both won", r, winner, i)
				}
				winner = i
			}
		}
		if winner < 0 {
			t.Fatalf("round %d: nobody won a free room", r)
		}
		win := got[winner]
		if win.Token <= last {
			t.Fatalf("round %d: token %d did not rise past %d", r, win.Token, last)
		}
		last = win.Token
		mustCurrent(t, nodes[0], "room", now, win)

		if r%2 == 0 {
			now = now.Add(ttl) // the lease lapses exactly at the next round's instant
			continue
		}
		other := (winner + 1) % racers
		if err := nodes[other].Release(context.Background(), "room", nodeID(other)); err != nil {
			t.Fatal(err)
		}
		mustCurrent(t, nodes[0], "room", now, win) // a non-holder's release changed nothing
		if err := nodes[winner].Release(context.Background(), "room", win.Owner); err != nil {
			t.Fatal(err)
		}
		now = now.Add(time.Millisecond)
	}
}

func mustCurrent(t *testing.T, c coord.Coordinator, roomID string, now time.Time, want coord.Lease) {
	t.Helper()
	cur, held, err := c.Current(context.Background(), roomID, now)
	if err != nil || !held || cur.Owner != want.Owner || cur.Token != want.Token || cur.Addr != want.Addr {
		t.Fatalf("Current(%q) = %+v %v %v, want %+v", roomID, cur, held, err, want)
	}
}

// TestSameNodeClaimingConcurrentlyGetsOneLease — two goroutines of ONE node (a Join and a Commit
// arriving together, say) claim a free room at once. Both are the owner, so both must be granted
// the same lease; neither may be told another node holds it, and the token must bump once. This is
// the case Claim's loop exists for: the loser's takeover is refused by its own sibling's write.
func TestSameNodeClaimingConcurrentlyGetsOneLease(t *testing.T) {
	_, table, ep := local(t)
	const callers = 8
	nodes := make([]*dynamo.Coordinator, callers)
	for i := range nodes {
		c, _ := newClient(t, ep)
		nodes[i] = dynamo.New(c, table, semantic)
	}
	for round := range 20 {
		room := fmt.Sprintf("room-%d", round)
		var wg sync.WaitGroup
		start := make(chan struct{})
		got := make([]coord.Lease, callers)
		ok := make([]bool, callers)
		errs := make([]error, callers)
		for i := range nodes {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				got[i], ok[i], errs[i] = nodes[i].Claim(context.Background(), room, "node-a", "addr-a", at(0), ttl)
			}()
		}
		close(start)
		wg.Wait()
		for i := range nodes {
			if errs[i] != nil || !ok[i] {
				t.Fatalf("round %d caller %d: %+v %v %v — the owner was refused its own room", round, i, got[i], ok[i], errs[i])
			}
			if got[i].Token != got[0].Token {
				t.Fatalf("round %d: callers got tokens %d and %d — one claim bumped twice", round, got[0].Token, got[i].Token)
			}
		}
	}
}

// TestStoredItemShape pins the table contract other lanes (infra, ops, the log's epoch fencing)
// read: attribute names, the millisecond expiry rounded UP, NO ttl attribute (lease rows must never
// be reaped), and Release keeping the row and its token while removing owner and addr.
func TestStoredItemShape(t *testing.T) {
	api, table, _ := local(t)
	c := dynamo.New(api, table, semantic)
	ctx := context.Background()

	now := at(1500 * time.Microsecond) // not a whole millisecond: the rounding is part of the contract
	l, ok, err := c.Claim(ctx, "room", "node-a", "10.0.0.1:9090", now, ttl)
	if err != nil || !ok {
		t.Fatalf("Claim: %v %v", ok, err)
	}
	if !l.Expiry.Equal(now.Add(ttl)) {
		t.Fatalf("Claim Expiry = %v, want the exact caller now+ttl %v", l.Expiry, now.Add(ttl))
	}
	item := rawItem(t, api, table, "room")
	assertN(t, item, "expiry_ms", now.Add(ttl).Truncate(time.Millisecond).Add(time.Millisecond).UnixMilli())
	assertS(t, item, "owner", "node-a")
	assertS(t, item, "addr", "10.0.0.1:9090")
	assertN(t, item, "token", int64(l.Token))
	assertNoTTL(t, item)

	// Renew rewrites expiry only.
	later := at(5 * time.Second)
	if _, ok, err := c.Renew(ctx, "room", "node-a", later, ttl); err != nil || !ok {
		t.Fatalf("Renew: %v %v", ok, err)
	}
	item = rawItem(t, api, table, "room")
	assertN(t, item, "expiry_ms", later.Add(ttl).UnixMilli())
	assertN(t, item, "token", int64(l.Token))
	assertNoTTL(t, item)

	// Release: the row stays, with its token; owner and addr go, expiry is zeroed.
	if err := c.Release(ctx, "room", "node-a"); err != nil {
		t.Fatal(err)
	}
	item = rawItem(t, api, table, "room")
	if item == nil {
		t.Fatal("Release deleted the lease row — the token (the room's fencing epoch) went with it")
	}
	if _, ok := item["owner"]; ok {
		t.Fatalf("Release left owner: %v", item)
	}
	if _, ok := item["addr"]; ok {
		t.Fatalf("Release left addr: %v", item)
	}
	assertN(t, item, "expiry_ms", 0)
	assertN(t, item, "token", int64(l.Token))
	assertNoTTL(t, item)

	// And the same node's next claim is a new term: token+1, not a reuse.
	again, ok, err := c.Claim(ctx, "room", "node-a", "10.0.0.1:9090", later, ttl)
	if err != nil || !ok || again.Token != l.Token+1 {
		t.Fatalf("Release → Claim by the same node = %+v %v %v, want token %d", again, ok, err, l.Token+1)
	}
}

// TestSubMillisecondRoundingIsConservative — the store keeps whole milliseconds and the callers do
// not. Rounding the stored expiry UP and the compared now DOWN means the store never thinks a lease
// lapsed before its holder does: A's lease ends at +10.0015 s by A's clock, so B at +10.0012 s (the
// same millisecond, before A's own expiry) is refused; and a Renew at a sub-millisecond instant
// stores its expiry rounded up.
func TestSubMillisecondRoundingIsConservative(t *testing.T) {
	api, table, _ := local(t)
	c := dynamo.New(api, table, semantic)
	ctx := context.Background()
	a, ok, err := c.Claim(ctx, "room", "node-a", "addr-a", at(1500*time.Microsecond), ttl)
	if err != nil || !ok {
		t.Fatalf("Claim: %v %v", ok, err)
	}
	bNow := at(ttl + 1200*time.Microsecond)
	if l, ok, err := c.Claim(ctx, "room", "node-b", "addr-b", bNow, ttl); err != nil || ok {
		t.Fatalf("B's claim at %s, before A's own expiry %s = %+v %v %v, want refused",
			bNow.Sub(base), a.Expiry.Sub(base), l, ok, err)
	}
	renewAt := at(5*time.Second + 1500*time.Microsecond)
	if _, ok, err := c.Renew(ctx, "room", "node-a", renewAt, ttl); err != nil || !ok {
		t.Fatalf("Renew: %v %v", ok, err)
	}
	assertN(t, rawItem(t, api, table, "room"), "expiry_ms",
		renewAt.Add(ttl).Truncate(time.Millisecond).Add(time.Millisecond).UnixMilli())
}

// TestTokenOutranksALostRow — rows are never deleted by the adapter, and the table carries no TTL,
// but a row can still go missing (a manual delete). The next claim must
// still outrank every token the lost row issued: the first token of a row is seeded from the
// claimant's clock, so a later claim starts above anything an earlier row could have reached.
func TestTokenOutranksALostRow(t *testing.T) {
	api, table, _ := local(t)
	c := dynamo.New(api, table, semantic)
	ctx := context.Background()

	var last uint64
	now := at(0)
	for i := range 50 { // many terms, so the lost row's token is well past its seed
		l, ok, err := c.Claim(ctx, "room", fmt.Sprintf("node-%d", i), "addr", now, ttl)
		if err != nil || !ok {
			t.Fatalf("Claim %d: %v %v", i, ok, err)
		}
		last = l.Token
		now = now.Add(ttl)
		if i%2 == 1 {
			if err := c.Release(ctx, "room", l.Owner); err != nil {
				t.Fatal(err)
			}
		}
	}
	if _, err := api.DeleteItem(ctx, &dynamodb.DeleteItemInput{
		TableName: aws.String(table),
		Key:       map[string]types.AttributeValue{"room_id": &types.AttributeValueMemberS{Value: "room"}},
	}); err != nil {
		t.Fatal(err)
	}

	// Even a claimant whose clock reads only just past the lost row's FIRST claim outranks it, as
	// long as it is ahead by more than the 50 takeovers' worth of milliseconds.
	l, ok, err := c.Claim(ctx, "room", "node-z", "addr", at(time.Second), ttl)
	if err != nil || !ok {
		t.Fatalf("Claim after the row was lost: %v %v", ok, err)
	}
	if l.Token <= last {
		t.Fatalf("token after the row was lost = %d, not above the lost row's last token %d", l.Token, last)
	}
}

// TestRoomIDsFromTheWire: room ids come straight off the client's Join (W26/W27). NUL and non-ASCII
// ids are legal protobuf strings and must round-trip without aliasing; an id over DynamoDB's
// 2048-byte key limit must come back as an ERROR from every method — never as "unowned", which would
// invite placement.
func TestRoomIDsFromTheWire(t *testing.T) {
	api, table, _ := local(t)
	c := dynamo.New(api, table, semantic)
	ctx := context.Background()

	for _, id := range []string{"a\x00b", "\x00", "क्लास-७२१", "room with spaces", strings.Repeat("r", 2048)} {
		l, ok, err := c.Claim(ctx, id, "node-a", "addr", at(0), ttl)
		if err != nil || !ok {
			t.Fatalf("Claim(%q): %v %v", trunc(id), ok, err)
		}
		mustCurrent(t, c, id, at(time.Second), l)
	}
	if _, ok, err := c.Claim(ctx, "a\x00c", "node-b", "addr", at(0), ttl); err != nil || !ok {
		t.Fatalf(`Claim("a\x00c") aliased "a\x00b": %v %v`, ok, err)
	}

	tooLong := strings.Repeat("r", 2049)
	if _, ok, err := c.Claim(ctx, tooLong, "node-a", "addr", at(0), ttl); err == nil {
		t.Fatalf("Claim of a 2049-byte id: ok=%v, want an error", ok)
	}
	if _, ok, err := c.Current(ctx, tooLong, at(0)); err == nil {
		t.Fatalf("Current of a 2049-byte id: held=%v, want an error, never \"unowned\"", ok)
	}
	if _, _, err := c.Renew(ctx, tooLong, "node-a", at(0), ttl); err == nil {
		t.Fatal("Renew of a 2049-byte id: want an error")
	}
	if err := c.Release(ctx, tooLong, "node-a"); err == nil {
		t.Fatal("Release of a 2049-byte id: want an error")
	}
	if _, _, err := c.Claim(ctx, "", "node-a", "addr", at(0), ttl); err == nil {
		t.Fatal("Claim of an empty room id: want an error")
	}
}

// TestEmptyOwnerIsRefusedAsAnError — an empty owner would be stored as "no owner", so the claimant
// would "win" a room nobody could see it holding. That is a misconfigured node (no AETHER_NODE_ID),
// and the answer is an error with nothing written.
func TestEmptyOwnerIsRefusedAsAnError(t *testing.T) {
	api, table, _ := local(t)
	c := dynamo.New(api, table, semantic)
	ctx := context.Background()
	if _, _, err := c.Claim(ctx, "room", "", "addr", at(0), ttl); err == nil {
		t.Fatal("Claim with an empty owner succeeded")
	}
	if _, _, err := c.Renew(ctx, "room", "", at(0), ttl); err == nil {
		t.Fatal("Renew with an empty owner succeeded")
	}
	if err := c.Release(ctx, "room", ""); err == nil {
		t.Fatal("Release with an empty owner succeeded")
	}
	if item := rawItem(t, api, table, "room"); item != nil {
		t.Fatalf("a refused empty-owner call wrote %v", item)
	}
}

func trunc(s string) string {
	if len(s) > 24 {
		return fmt.Sprintf("%s…(%d bytes)", s[:24], len(s))
	}
	return s
}

func assertN(t *testing.T, item map[string]types.AttributeValue, name string, want int64) {
	t.Helper()
	v, ok := item[name].(*types.AttributeValueMemberN)
	if !ok {
		t.Fatalf("%s = %#v, want number %d (item %v)", name, item[name], want, item)
	}
	if v.Value != strconv.FormatInt(want, 10) {
		t.Fatalf("%s = %s, want %d", name, v.Value, want)
	}
}

func assertS(t *testing.T, item map[string]types.AttributeValue, name, want string) {
	t.Helper()
	v, ok := item[name].(*types.AttributeValueMemberS)
	if !ok || v.Value != want {
		t.Fatalf("%s = %#v, want %q", name, item[name], want)
	}
}

func assertNoTTL(t *testing.T, item map[string]types.AttributeValue) {
	t.Helper()
	if v, ok := item["ttl"]; ok {
		t.Fatalf("lease row carries a ttl attribute %v — DynamoDB TTL would reap it and restart its fencing", v)
	}
}

// --- faults between the SDK and the store (W5, W11–W13, W16, C1) ----------------------------------

// proxied returns a coordinator whose every request passes through a fault proxy, and a clean
// coordinator straight to DynamoDB Local to observe the truth with.
func proxied(t *testing.T, opts []dynamo.Option, copts ...clientOpt) (c, truth *dynamo.Coordinator, p *faultProxy) {
	t.Helper()
	api, table, ep := local(t)
	p = newFaultProxy(t, ep)
	viaProxy, _ := newClient(t, p.URL(), copts...)
	return dynamo.New(viaProxy, table, opts...), dynamo.New(api, table, semantic), p
}

// mustErr asserts err is non-nil — the store did not answer, so the caller must not read the bool.
func mustErr(t *testing.T, what string, err error) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: nil error under an injected fault — the bool would be read as the store's answer", what)
	}
}

// TestUnansweredCallsAreErrorsNeverUnowned is the core rule of coord.Coordinator held against the
// real SDK: throttling (W12), a 500 (W13), a store that never answers (W5/W11) and a garbled
// response (W26 from the store's side) are ERRORS from every method — never the zero lease with a nil
// error that a careless adapter would hand back as "this room is free" — and none of them changes
// the stored lease.
func TestUnansweredCallsAreErrorsNeverUnowned(t *testing.T) {
	for _, f := range []fault{throttle, serverError, hang, garbage} {
		t.Run(f.String(), func(t *testing.T) {
			c, truth, p := proxied(t, []dynamo.Option{dynamo.WithCallTimeout(300 * time.Millisecond)})
			ctx := context.Background()
			held, ok, err := truth.Claim(ctx, "room", "node-a", "addr-a", at(0), ttl)
			if err != nil || !ok {
				t.Fatalf("setup claim: %v %v", ok, err)
			}

			p.always(f)
			start := time.Now()
			_, _, err = c.Claim(ctx, "room", "node-b", "addr-b", at(time.Second), ttl)
			mustErr(t, "Claim by a contender", err)
			_, _, err = c.Claim(ctx, "free-room", "node-b", "addr-b", at(time.Second), ttl)
			mustErr(t, "Claim of a free room", err)
			_, _, err = c.Renew(ctx, "room", "node-a", at(time.Second), ttl)
			mustErr(t, "Renew by the holder", err)
			mustErr(t, "Release by the holder", c.Release(ctx, "room", "node-a"))
			_, _, err = c.Current(ctx, "room", at(time.Second))
			mustErr(t, "Current", err)
			// Five calls, each bounded by the 300ms budget — SDK retries included.
			if el := time.Since(start); el > 5*time.Second {
				t.Fatalf("five calls under %s took %s: the call timeout is not bounding the SDK's retries", f, el)
			}

			mustCurrent(t, truth, "room", at(time.Second), held)
			if _, ok, _ := truth.Current(ctx, "free-room", at(time.Second)); ok {
				t.Fatalf("a %s-failed claim of free-room took effect", f)
			}
		})
	}
}

// TestThrottlingWithinTheBudgetIsRetriedNotSurfaced — the other half of W12: a throttle burst
// shorter than the call budget is absorbed by the SDK's retryer, and the claim lands exactly once.
func TestThrottlingWithinTheBudgetIsRetriedNotSurfaced(t *testing.T) {
	c, truth, p := proxied(t, []dynamo.Option{semantic})
	var (
		mu sync.Mutex
		n  int
	)
	p.set(func(string, string) fault {
		mu.Lock()
		defer mu.Unlock()
		n++
		if n <= 2 {
			return throttle
		}
		return pass
	})
	l, ok, err := c.Claim(context.Background(), "room", "node-a", "addr", at(0), ttl)
	if err != nil || !ok {
		t.Fatalf("Claim through a 2-request throttle burst: %v %v", ok, err)
	}
	if got := p.count(throttle); got != 2 {
		t.Fatalf("proxy throttled %d requests, want 2", got)
	}
	mustCurrent(t, truth, "room", at(0), l)
}

// TestSlowStoreIsBoundedByTheCallTimeout is W11 and requirement 1: a store slower than the budget
// costs the caller the budget, not the SDK's full retry schedule; and the caller's own cancellation
// wins over a longer budget.
func TestSlowStoreIsBoundedByTheCallTimeout(t *testing.T) {
	const budget = 200 * time.Millisecond
	c, _, p := proxied(t, []dynamo.Option{dynamo.WithCallTimeout(budget)})
	p.always(hang)

	start := time.Now()
	_, _, err := c.Claim(context.Background(), "room", "node-a", "addr", at(0), ttl)
	el := time.Since(start)
	mustErr(t, "Claim against a hung store", err)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Claim error = %v, want it to wrap context.DeadlineExceeded", err)
	}
	if el < budget || el > budget+2*time.Second {
		t.Fatalf("Claim against a hung store returned after %s, want ≈ the %s budget", el, budget)
	}

	viaProxy, _ := newClient(t, p.URL())
	long := dynamo.New(viaProxy, "unused", dynamo.WithCallTimeout(time.Minute))
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(50*time.Millisecond, cancel)
	start = time.Now()
	_, _, err = long.Current(ctx, "room", at(0))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Current with a cancelled caller ctx = %v, want context.Canceled", err)
	}
	if el := time.Since(start); el > time.Second {
		t.Fatalf("caller cancellation took %s to take effect", el)
	}
}

// TestSlowButAnsweringStoreBoundsTheWholeClaim — requirement 1 bounds the whole METHOD, not each
// request. A store that answers every request, but slowly, must not let Claim's two round trips
// (the refused re-claim, then the takeover) add up past the budget: a budget applied per request
// would let a Claim of a free room take twice the budget, and a Claim looping on its own racing
// sibling up to six times. Each request is delayed 300 ms at the proxy, the budget is 400 ms, so a
// Claim of a free room (600 ms of delay at the least) must fail with the deadline, whatever the
// machine's speed.
func TestSlowButAnsweringStoreBoundsTheWholeClaim(t *testing.T) {
	const budget = 400 * time.Millisecond
	c, truth, p := proxied(t, []dynamo.Option{dynamo.WithCallTimeout(budget)}, noRetries)
	p.set(func(string, string) fault { time.Sleep(300 * time.Millisecond); return pass })
	start := time.Now()
	l, ok, err := c.Claim(context.Background(), "free", "node-a", "addr", at(0), ttl)
	if err == nil {
		t.Fatalf("Claim of a free room (2 round trips × 300 ms) = %+v %v after %s, under a %s budget for the whole call",
			l, ok, time.Since(start), budget)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Claim error = %v, want it to wrap context.DeadlineExceeded", err)
	}
	p.set(nil)
	// The re-claim may have been answered; the takeover, sent with what was left of the budget,
	// may or may not have landed. Either way the room holds at most node-a's lease, and a claim
	// with a budget that suffices settles it.
	if _, ok, err := truth.Claim(context.Background(), "free", "node-a", "addr", at(time.Second), ttl); err != nil || !ok {
		t.Fatalf("node-a's claim after the slow store recovered = %v %v", ok, err)
	}
}

// TestWriteThatLandedButWasNotAcknowledged — the response to a takeover is lost after the store
// applied it. Whatever the adapter answers (the SDK may retry and meet its own lease, or give up),
// the room must end up owned by the claimant exactly once: one token bump, not two; no other node
// let in; and the claimant's next claim returns the lease the lost write created. Run with and
// without SDK retries, since each takes a different path through Claim.
func TestWriteThatLandedButWasNotAcknowledged(t *testing.T) {
	for _, retries := range []bool{true, false} {
		t.Run(fmt.Sprintf("sdkRetries=%v", retries), func(t *testing.T) {
			var copts []clientOpt
			if !retries {
				copts = append(copts, noRetries)
			}
			c, truth, p := proxied(t, []dynamo.Option{semantic}, copts...)
			ctx := context.Background()

			prev, ok, err := truth.Claim(ctx, "room", "node-a", "addr-a", at(0), ttl)
			if err != nil || !ok {
				t.Fatalf("setup: %v %v", ok, err)
			}
			var (
				mu      sync.Mutex
				dropped bool
			)
			p.set(func(op, body string) fault {
				mu.Lock()
				defer mu.Unlock()
				if !dropped && op == "UpdateItem" && strings.Contains(body, "if_not_exists") {
					dropped = true
					return applyAndDrop // the takeover lands; its answer never arrives
				}
				return pass
			})

			now := at(ttl + time.Second) // A's lease has lapsed
			l, ok, err := c.Claim(ctx, "room", "node-b", "addr-b", now, ttl)
			if got := p.count(applyAndDrop); got != 1 {
				t.Fatalf("the takeover's response was not dropped (count %d)", got)
			}
			if retries {
				// The SDK retries the cut connection; the retried takeover meets B's own lease and the
				// adapter's loop re-claims it. A clean success, not an error, is the expected answer.
				if err != nil {
					t.Fatalf("Claim with SDK retries after a lost takeover response: %v", err)
				}
			} else {
				mustErr(t, "Claim whose only takeover attempt lost its response", err)
			}
			want := coord.Lease{Owner: "node-b", Addr: "addr-b", Token: prev.Token + 1}
			if err == nil && (!ok || l.Owner != want.Owner || l.Token != want.Token) {
				t.Fatalf("Claim after a lost response = %+v %v, want B's lease at token %d (one bump)", l, ok, want.Token)
			}
			mustCurrent(t, truth, "room", now, want) // the lost write landed exactly once
			if _, ok, err := truth.Claim(ctx, "room", "node-c", "addr-c", now, ttl); err != nil || ok {
				t.Fatalf("node-c claim = %v %v, want refused", ok, err)
			}
			again, ok, err := c.Claim(ctx, "room", "node-b", "addr-b", now.Add(time.Second), ttl)
			if err != nil || !ok || again.Token != want.Token {
				t.Fatalf("B's next claim = %+v %v %v, want token %d", again, ok, err, want.Token)
			}
		})
	}
}

// TestStaleRequestLandingLateChangesNothing is W16 at the wire: a frozen (or partitioned) holder's
// request is delayed in the network past the point where its sender gave up and another node took
// the room over — and then it arrives. Each request carries its sender's stale now and stale
// identity, and the conditions must turn every one of them into a no-op.
func TestStaleRequestLandingLateChangesNothing(t *testing.T) {
	for _, op := range []string{"renew", "reclaim", "release"} {
		t.Run(op, func(t *testing.T) {
			zombie, truth, p := proxied(t, []dynamo.Option{semantic}, noRetries)
			ctx := context.Background()
			a, ok, err := truth.Claim(ctx, "room", "node-a", "addr-a", at(0), ttl)
			if err != nil || !ok {
				t.Fatalf("setup: %v %v", ok, err)
			}

			// A sends its request at its own now (inside its lease) — and it is held in flight.
			p.hold(func(op, _ string) bool { return op == "UpdateItem" })
			aNow := at(5 * time.Second)
			giveUp := inFlight(func(ctx context.Context) error {
				var err error
				switch op {
				case "renew":
					_, _, err = zombie.Renew(ctx, "room", "node-a", aNow, ttl)
				case "reclaim":
					_, _, err = zombie.Claim(ctx, "room", "node-a", "addr-a-moved", aNow, ttl)
				case "release":
					err = zombie.Release(ctx, "room", "node-a")
				}
				return err
			})
			p.waitHeld(1)
			mustErr(t, "the held "+op, giveUp()) // A gives up waiting: outcome unknown
			if got := p.heldCount(); got != 1 {
				t.Fatalf("held %d requests, want 1", got)
			}

			// Meanwhile A's lease lapses and B takes the room over.
			b, ok, err := truth.Claim(ctx, "room", "node-b", "addr-b", at(ttl+time.Second), ttl)
			if err != nil || !ok || b.Token <= a.Token {
				t.Fatalf("B's takeover: %+v %v %v", b, ok, err)
			}

			// A's stale request finally lands.
			if n := p.releaseHeld(); n != 1 {
				t.Fatalf("delivered %d held requests, want 1", n)
			}
			cur, held, err := truth.Current(ctx, "room", at(ttl+2*time.Second))
			if err != nil || !held || cur.Owner != b.Owner || cur.Addr != b.Addr || cur.Token != b.Token || !cur.Expiry.Equal(b.Expiry) {
				t.Fatalf("after A's late %s landed: Current = %+v %v %v, want B's lease %+v untouched", op, cur, held, err, b)
			}
		})
	}
}

// TestDelayedOwnRequestNeverShortensTheLease is the holder's OWN calls landing out of order on the
// wire, inside one term: A's renew (or re-claim) stamped +2s is delayed in the network until after
// A's next call, stamped +5s, was granted until +15s. If the late request pulled expiry_ms back to
// +12s, B would take the room at +12s while A, told it holds until +15s, still serves it: two
// owners, which the lease exists to prevent. coordtest's DelayedRenewOrReclaimNeverShortensTheLease
// states the same rule through the interface; here the late call is a real HTTP request that
// reaches DynamoDB after its sender gave up, as a renewal loop with two renewals in flight (#101)
// can produce.
func TestDelayedOwnRequestNeverShortensTheLease(t *testing.T) {
	for _, op := range []string{"renew", "reclaim"} {
		t.Run(op, func(t *testing.T) {
			a, truth, p := proxied(t, []dynamo.Option{semantic}, noRetries)
			ctx := context.Background()
			first, ok, err := truth.Claim(ctx, "room", "node-a", "addr-a", at(0), ttl)
			if err != nil || !ok {
				t.Fatalf("setup: %v %v", ok, err)
			}
			call := func(ctx context.Context, now time.Time, addr string) (coord.Lease, bool, error) {
				if op == "renew" {
					return a.Renew(ctx, "room", "node-a", now, ttl)
				}
				return a.Claim(ctx, "room", "node-a", addr, now, ttl)
			}

			// A's call stamped +2s is held in the network, and A gives up on it: outcome unknown.
			p.hold(func(op, _ string) bool { return op == "UpdateItem" })
			giveUp := inFlight(func(ctx context.Context) error {
				_, _, err := call(ctx, at(2*time.Second), "addr-a-late")
				return err
			})
			p.waitHeld(1)
			p.hold(nil) // park only that one; the parked request stays parked
			mustErr(t, "the held "+op, giveUp())

			// A's next call, stamped +5s, goes straight through: A holds the room until +15s.
			fresh, ok, err := call(ctx, at(5*time.Second), "addr-a")
			if err != nil || !ok || !fresh.Expiry.Equal(at(5*time.Second+ttl)) || fresh.Token != first.Token {
				t.Fatalf("A's %s at +5s = %+v %v %v, want granted until +15s at token %d", op, fresh, ok, err, first.Token)
			}

			// The +2s request lands now.
			if n := p.releaseHeld(); n != 1 {
				t.Fatalf("delivered %d held requests, want 1", n)
			}

			// The store still holds A's +5s lease: until +15s, at A's addr and token. B is refused
			// at +12s (where the late request's lease would have ended) and just before +15s.
			cur, held, err := truth.Current(ctx, "room", at(12*time.Second))
			if err != nil || !held || cur.Owner != "node-a" || cur.Addr != "addr-a" || cur.Token != first.Token ||
				!cur.Expiry.Equal(at(5*time.Second+ttl)) {
				t.Fatalf("after A's late %s landed: Current at +12s = %+v %v %v, want A's lease until +15s untouched",
					op, cur, held, err)
			}
			for _, d := range []time.Duration{12 * time.Second, 15*time.Second - time.Millisecond} {
				if l, ok, err := truth.Claim(ctx, "room", "node-b", "addr-b", at(d), ttl); err != nil || ok {
					t.Fatalf("B's claim at +%s = %+v %v %v, want refused: A was granted until +15s", d, l, ok, err)
				}
			}
			b, ok, err := truth.Claim(ctx, "room", "node-b", "addr-b", at(5*time.Second+ttl), ttl)
			if err != nil || !ok || b.Token <= first.Token {
				t.Fatalf("B's takeover at +15s = %+v %v %v, want granted above token %d", b, ok, err, first.Token)
			}
		})
	}
}

// TestChaoticRacers is the combination row (C1 at this layer): racing claimers while every request
// independently may pass, be throttled, fail with a 500, or LAND AND LOSE ITS RESPONSE. A racer that
// got an error may in fact have won (its write landed), so the invariant is stated on the grants and
// on what the store says: never two grants in one round, a grant always matches the store, and the
// store's token strictly rises from each round to the next. Seeded: AETHER_TEST_SEED replays the
// fault dice (concurrency still reorders requests).
func TestChaoticRacers(t *testing.T) {
	ep := testinfra.DynamoDBEndpoint(t)
	admin, _ := newClient(t, ep)
	table := newTable(t, admin)
	truth := dynamo.New(admin, table, semantic)
	p := newFaultProxy(t, ep)
	dice := seeded(t)
	p.set(func(string, string) fault {
		switch r := dice(100); {
		case r < 55:
			return pass
		case r < 70:
			return throttle
		case r < 80:
			return serverError
		default:
			return applyAndDrop
		}
	})

	const racers, rounds = 8, 40
	nodes := make([]*dynamo.Coordinator, racers)
	for i := range nodes {
		c, _ := newClient(t, p.URL())
		// The semantic budget, not a short one: this test is about what the grants and the store
		// say under faults, and a budget a loaded machine can miss would only add errors (which
		// the checks below tolerate) and starve the test of grants.
		nodes[i] = dynamo.New(c, table, semantic)
	}

	var last uint64
	grants, racerErrs := 0, 0
	now := at(0)
	for r := range rounds {
		got, ok, errs := race(nodes, "room", now)
		var granted []coord.Lease
		for i := range nodes {
			switch {
			case errs[i] != nil:
				racerErrs++
			case ok[i]:
				granted = append(granted, got[i])
			}
		}
		if len(granted) > 1 {
			t.Fatalf("round %d: %d racers were granted the same room: %+v", r, len(granted), granted)
		}
		cur, held, err := truth.Current(context.Background(), "room", now)
		if err != nil {
			t.Fatalf("round %d: truth Current: %v", r, err)
		}
		if len(granted) == 1 {
			grants++
			if g := granted[0]; !held || cur.Owner != g.Owner || cur.Token != g.Token || cur.Addr != g.Addr {
				t.Fatalf("round %d: granted %+v but the store holds %+v (held=%v)", r, g, cur, held)
			}
		}
		if held {
			if cur.Token <= last {
				t.Fatalf("round %d: store token %d did not rise past %d although the round began with a free room", r, cur.Token, last)
			}
			last = cur.Token
		}
		now = now.Add(ttl) // every round begins with the previous lease exactly lapsed
	}
	t.Logf("%d rounds: %d granted, %d racer errors; proxy: pass=%d throttle=%d 500=%d applyAndDrop=%d",
		rounds, grants, racerErrs, p.count(pass), p.count(throttle), p.count(serverError), p.count(applyAndDrop))
	// The floor is a signal check, not a safety one. A round with no grant passes every check above
	// vacuously, so a fault mix (or an adapter change) that turned every claim into an error would
	// leave this test green and proving nothing. With 8 racers and 55% clean passes nearly every
	// round has a winner; a quarter of the rounds is far below that and far above zero.
	if grants < rounds/4 {
		t.Fatalf("only %d of %d rounds produced a grant — the fault mix starved the test of signal", grants, rounds)
	}
}

// TestAbandonedCallsLeakNoGoroutines — every call the budget cuts off must leave nothing behind.
// Hundreds of timed-out calls against a hung store, then the goroutine count must return to its
// baseline.
func TestAbandonedCallsLeakNoGoroutines(t *testing.T) {
	_, table, ep := local(t)
	p := newFaultProxy(t, ep)
	client, tr := newClient(t, p.URL(), noRetries)
	c := dynamo.New(client, table, dynamo.WithCallTimeout(20*time.Millisecond))

	// Warm the pools through the same client, with a budget a loaded machine cannot miss.
	if _, _, err := dynamo.New(client, table, semantic).Current(context.Background(), "room", at(0)); err != nil {
		t.Fatal(err)
	}
	tr.CloseIdleConnections()
	p.srv.CloseClientConnections()
	settle()
	baseline := runtime.NumGoroutine()

	p.always(hang)
	for i := range 300 {
		if _, _, err := c.Claim(context.Background(), "room", "node-a", "addr", at(time.Duration(i)*time.Millisecond), ttl); err == nil {
			t.Fatalf("call %d against a hung store succeeded", i)
		}
	}
	tr.CloseIdleConnections()
	p.srv.CloseClientConnections()

	deadline := time.Now().Add(10 * time.Second)
	for {
		settle()
		n := runtime.NumGoroutine()
		if n <= baseline+2 {
			return
		}
		if time.Now().After(deadline) {
			buf := make([]byte, 1<<20)
			t.Fatalf("goroutines: %d after 300 abandoned calls, baseline %d\n%s", n, baseline, buf[:runtime.Stack(buf, true)])
		}
	}
}

func settle() {
	runtime.GC()
	time.Sleep(100 * time.Millisecond)
}
