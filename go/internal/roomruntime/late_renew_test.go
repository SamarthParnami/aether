package roomruntime_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"regexp"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/coord/dynamo"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
	"github.com/SamarthParnami/aether/go/internal/testinfra"
)

// A slow Renew must never leave a node believing it holds a room for longer than the store says
// (#101 review, B1).
//
// A renewal pass sends Renew(now=passNow) outside the node lock. If that call stalls, a request on
// the same room can Claim meanwhile — or, if the lease lapsed, re-take it under a new token — and
// the node then believes the later Claim's expiry. When the stale Renew finally lands, a store that
// lets the last write win moves the stored expiry back to passNow+ttl. From then on the node's fast
// path (serve from memory while more than TTL/2 is left) serves a room whose lease, by the store,
// has run out — and that another node may legally take.
//
// Two guards close it: the store's rule that a Renew or re-claim never shortens the lease
// (requirement 3 on coord.Coordinator, #100: coord.Memory and coord/dynamo), and the node's own cap
// on what it believes (RenewOwned). The tests run against all three kinds of store, so each guard is
// proven on its own: on the two that keep the rule nobody can take the room, and on lwwCoord, which
// breaks it, only the cap keeps the node honest.

// lwwCoord is a store that lets the LAST write win: a Renew or a re-claim writes its own now+ttl even
// when that is earlier than the expiry it finds. It is what coord.Memory did before #100, and what a
// naive durable adapter does with an unconditional SET. Otherwise it follows coord.Memory.
type lwwCoord struct {
	mu     sync.Mutex
	leases map[string]coord.Lease
}

func newLWW() *lwwCoord { return &lwwCoord{leases: map[string]coord.Lease{}} }

func (m *lwwCoord) Claim(
	ctx context.Context, roomID, owner, addr string, now time.Time, ttl time.Duration,
) (coord.Lease, bool, error) {
	if err := ctx.Err(); err != nil {
		return coord.Lease{}, false, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	cur, exists := m.leases[roomID]
	switch held := exists && now.Before(cur.Expiry); {
	case !held:
		l := coord.Lease{Owner: owner, Addr: addr, Expiry: now.Add(ttl), Token: cur.Token + 1}
		m.leases[roomID] = l
		return l, true, nil
	case cur.Owner == owner:
		l := coord.Lease{Owner: owner, Addr: addr, Expiry: now.Add(ttl), Token: cur.Token}
		m.leases[roomID] = l // last write wins, even if it is shorter
		return l, true, nil
	default:
		return coord.Lease{}, false, nil
	}
}

func (m *lwwCoord) Renew(
	ctx context.Context, roomID, owner string, now time.Time, ttl time.Duration,
) (coord.Lease, bool, error) {
	if err := ctx.Err(); err != nil {
		return coord.Lease{}, false, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	cur, exists := m.leases[roomID]
	if !exists || cur.Owner != owner || !now.Before(cur.Expiry) {
		return coord.Lease{}, false, nil
	}
	l := coord.Lease{Owner: owner, Addr: cur.Addr, Expiry: now.Add(ttl), Token: cur.Token}
	m.leases[roomID] = l // last write wins, even if it is shorter
	return l, true, nil
}

func (m *lwwCoord) Release(ctx context.Context, roomID, owner string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if cur, ok := m.leases[roomID]; ok && cur.Owner == owner {
		cur.Expiry = time.Time{}
		m.leases[roomID] = cur
	}
	return nil
}

func (m *lwwCoord) Current(ctx context.Context, roomID string, now time.Time) (coord.Lease, bool, error) {
	if err := ctx.Err(); err != nil {
		return coord.Lease{}, false, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	cur, exists := m.leases[roomID]
	if !exists || !now.Before(cur.Expiry) {
		return coord.Lease{}, false, nil
	}
	return cur, true, nil
}

var _ coord.Coordinator = (*lwwCoord)(nil)

// leaseStore is one kind of coordinator the late-Renew tests run against.
type leaseStore struct {
	name     string
	shortens bool // a late write can move the stored expiry back (lwwCoord)
	make     func(t *testing.T) coord.Coordinator
}

func leaseStores() []leaseStore {
	return []leaseStore{
		{name: "memory", make: func(*testing.T) coord.Coordinator { return coord.NewMemory() }},
		{name: "dynamodb", make: dynamoCoord},
		{name: "last-write-wins", shortens: true, make: func(*testing.T) coord.Coordinator { return newLWW() }},
	}
}

var (
	ddbTableSeq atomic.Int64
	notTableish = regexp.MustCompile(`[^a-zA-Z0-9_.-]+`)
)

// dynamoCoord is the DynamoDB lease adapter over a fresh table on the DynamoDB Local the environment
// names. Like every integration test it skips locally without one and fails in CI (testinfra).
func dynamoCoord(t *testing.T) coord.Coordinator {
	t.Helper()
	ep := testinfra.DynamoDBEndpoint(t)
	tr := &http.Transport{MaxIdleConnsPerHost: 16}
	t.Cleanup(tr.CloseIdleConnections)
	api := dynamodb.New(dynamodb.Options{
		Region:       "us-east-1",
		BaseEndpoint: aws.String(ep),
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: "test", SecretAccessKey: "test", Source: "test"}, nil
		}),
		HTTPClient: &http.Client{Transport: tr},
	})
	name := notTableish.ReplaceAllString(t.Name(), "_")
	if len(name) > 150 {
		name = name[len(name)-150:]
	}
	name = fmt.Sprintf("rt-%d-%d-%s", os.Getpid(), ddbTableSeq.Add(1), name)
	ctx := context.Background()
	if _, err := api.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName:   aws.String(name),
		BillingMode: types.BillingModePayPerRequest,
		AttributeDefinitions: []types.AttributeDefinition{
			{AttributeName: aws.String("room_id"), AttributeType: types.ScalarAttributeTypeS},
		},
		KeySchema: []types.KeySchemaElement{{AttributeName: aws.String("room_id"), KeyType: types.KeyTypeHash}},
	}); err != nil {
		t.Fatalf("CreateTable %s: %v", name, err)
	}
	if err := dynamodb.NewTableExistsWaiter(api).Wait(ctx,
		&dynamodb.DescribeTableInput{TableName: aws.String(name)}, time.Hour); err != nil {
		t.Fatalf("waiting for table %s: %v", name, err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, _ = api.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String(name)})
	})
	return dynamo.New(api, name)
}

// stalledRenew holds every Renew until the test lets it go, then passes it to the store with the
// pass's original now. With lostAnswer set, the write lands and the caller is told it failed — the
// timeout-after-write a durable adapter produces.
type stalledRenew struct {
	coord.Coordinator
	entered    chan struct{}
	release    chan struct{}
	lostAnswer bool
}

func newStalledRenew(co coord.Coordinator, lostAnswer bool) *stalledRenew {
	return &stalledRenew{
		Coordinator: co, entered: make(chan struct{}, 1), release: make(chan struct{}), lostAnswer: lostAnswer,
	}
}

func (s *stalledRenew) Renew(
	ctx context.Context, roomID, owner string, now time.Time, ttl time.Duration,
) (coord.Lease, bool, error) {
	s.entered <- struct{}{}
	<-s.release
	l, ok, err := s.Coordinator.Renew(ctx, roomID, owner, now, ttl)
	if s.lostAnswer && err == nil {
		return coord.Lease{}, false, errors.New("renew timed out after the write landed")
	}
	return l, ok, err
}

// checkBelief fails the test unless at most one node believes it owns roomID, and a node that does
// is the owner the store names — belief never outruns the store.
func checkBelief(t *testing.T, c *cluster, roomID, step string, nodes map[string]*roomruntime.Runtime) {
	t.Helper()
	if problem := beliefProblem(c, roomID, nodes); problem != "" {
		t.Fatalf("%s: %s", step, problem)
	}
}

// beliefProblem is checkBelief's test, returning what is wrong ("" if nothing). Beliefs are read
// before the store: with calls still in flight (the concurrent test) the store can only move on in
// a node's favour between the two reads — a grant lands — so reading it second never reports a
// belief the store had not yet confirmed.
func beliefProblem(c *cluster, roomID string, nodes map[string]*roomruntime.Runtime) string {
	now := c.clk.now()
	var believers []string
	for id, rt := range nodes {
		if rt.HoldsLease(roomID) {
			believers = append(believers, id)
		}
	}
	l, held, err := c.co.Current(context.Background(), roomID, now)
	if err != nil {
		return fmt.Sprintf("coord.Current: %v", err)
	}
	if len(believers) > 1 {
		return fmt.Sprintf("%v all believe they own %s", believers, roomID)
	}
	if len(believers) == 1 && (!held || l.Owner != believers[0]) {
		return fmt.Sprintf("%s believes it owns %s, but the store names %q (held=%v, expiry %v, now %v)",
			believers[0], roomID, l.Owner, held, l.Expiry, now)
	}
	return ""
}

// lateRenewAfterClaim drives the B1 reproduction (TTL 10s): commit at t=1000, a pass's Renew stalls
// at 1001, the room is Claimed again at 1009 (1s left, below TTL/2), the stale Renew(now=1001) lands,
// and at 1011 B asks for the room.
func lateRenewAfterClaim(t *testing.T, store leaseStore, lostAnswer bool) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	g := newStalledRenew(store.make(t), lostAnswer)
	c := newCluster(g)
	a := c.node("A", roomruntime.WithLeaseParallelism(1))
	b := c.node("B")
	nodes := map[string]*roomruntime.Runtime{"A": a, "B": b}

	mustCommit(t, a, "room", "x", 1) // t=1000: held until 1010
	startReader(ctx, t, a, "room")   // a live stream, so the pass renews it

	c.clk.advance(time.Second) // t=1001: a pass starts and its Renew stalls
	passDone := make(chan struct{})
	go func() { a.RenewOwned(ctx); close(passDone) }()
	<-g.entered

	c.clk.advance(8 * time.Second)   // t=1009: 1s left, so the next request Claims
	mustCommit(t, a, "room", "x", 2) // the store and A now say 1019
	checkBelief(t, c, "room", "after the Claim at 1009", nodes)

	close(g.release) // the stale Renew(now=1001) lands
	<-passDone
	checkBelief(t, c, "room", "after the stale Renew landed", nodes)

	c.clk.advance(2 * time.Second) // t=1011: past the stale Renew's 1011
	checkBelief(t, c, "room", "at 1011", nodes)
	_, joinErr := b.Join(ctx, "room")
	checkBelief(t, c, "room", "after B asked for the room at 1011", nodes)
	_, appliedA, errA := a.Commit(ctx, "room", "x", 3, kvBody("k", "a"))
	checkBelief(t, c, "room", "after A's commit at 1011", nodes)

	if !store.shortens {
		// The store kept 1019: nobody can take the room, and A goes on serving it.
		if !errors.Is(joinErr, roomruntime.ErrNotOwner) {
			t.Fatalf("B Join at 1011 = %v, want ErrNotOwner: the store still holds the room for A until 1019", joinErr)
		}
		if errA != nil || !appliedA {
			t.Fatalf("A's commit at 1011: applied=%v err=%v, want applied", appliedA, errA)
		}
		return
	}
	// The stale Renew moved the store back to 1011, so the room was free and B took it. A must have
	// asked the store (its belief was capped at 1011) and been refused — not served from memory.
	if joinErr != nil {
		t.Fatalf("B Join at 1011 = %v: the store's lease ran out at 1011, B should own the room", joinErr)
	}
	if !errors.Is(errA, roomruntime.ErrNotOwner) || appliedA {
		t.Fatalf("A's commit at 1011, after B took the room: applied=%v err=%v, want ErrNotOwner", appliedA, errA)
	}
	if _, appliedB, errB := b.Commit(ctx, "room", "y", 1, kvBody("k", "b")); errB != nil || !appliedB {
		t.Fatalf("B, the store's owner, could not commit: applied=%v err=%v", appliedB, errB)
	}
}

// A Renew that lands after a later Claim of the same room.
func TestALateRenewNeverLeavesTheNodeBelievingPastTheStore(t *testing.T) {
	for _, store := range leaseStores() {
		t.Run(store.name, func(t *testing.T) { lateRenewAfterClaim(t, store, false) })
	}
}

// The same, when the late Renew's answer is lost after its write landed: an unanswered Renew may
// have written, so it caps the belief exactly like an answered one.
func TestALostAnswerRenewNeverLeavesTheNodeBelievingPastTheStore(t *testing.T) {
	for _, store := range leaseStores() {
		t.Run(store.name, func(t *testing.T) { lateRenewAfterClaim(t, store, true) })
	}
}

// The token-mismatch branch: the lease lapses while a pass's Renew is in flight, a request re-takes
// the room under a NEW token, and the stale Renew then lands on that new grant (same owner, and its
// stale now is before the new expiry, so the store accepts it). The answer is about the old token and
// is otherwise ignored, but it still caps the belief.
func TestALateRenewOnARetakenRoomNeverLeavesTheNodeBelievingPastTheStore(t *testing.T) {
	for _, store := range leaseStores() {
		t.Run(store.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			g := newStalledRenew(store.make(t), false)
			c := newCluster(g)
			a := c.node("A", roomruntime.WithLeaseParallelism(1))
			b := c.node("B")
			nodes := map[string]*roomruntime.Runtime{"A": a, "B": b}

			mustCommit(t, a, "room", "x", 1) // t=1000: token 1, held until 1010
			startReader(ctx, t, a, "room")
			c.clk.advance(time.Second) // t=1001: the pass's Renew stalls
			passDone := make(chan struct{})
			go func() { a.RenewOwned(ctx); close(passDone) }()
			<-g.entered

			c.clk.advance(10 * time.Second) // t=1011: the lease lapsed
			if a.HoldsLease("room") {
				t.Fatal("A still believes it holds a lease that ran out at 1010")
			}
			mustCommit(t, a, "room", "x", 2) // re-take: a new term, held until 1021
			l, held, err := c.co.Current(ctx, "room", c.clk.now())
			if err != nil || !held || l.Owner != "A" {
				t.Fatalf("after the re-take: %+v held=%v err=%v", l, held, err)
			}
			retakeToken := l.Token

			close(g.release) // Renew(now=1001) lands on the new grant
			<-passDone
			checkBelief(t, c, "room", "after the stale Renew landed on the new grant", nodes)

			_, joinErr := b.Join(ctx, "room")
			checkBelief(t, c, "room", "after B asked for the room at 1011", nodes)
			_, appliedA, errA := a.Commit(ctx, "room", "x", 3, kvBody("k", "a"))
			checkBelief(t, c, "room", "after A's commit at 1011", nodes)

			if !store.shortens {
				if !errors.Is(joinErr, roomruntime.ErrNotOwner) {
					t.Fatalf("B Join = %v, want ErrNotOwner: the store holds the new term until 1021", joinErr)
				}
				if errA != nil || !appliedA {
					t.Fatalf("A's commit: applied=%v err=%v, want applied", appliedA, errA)
				}
				if l, _, _ := c.co.Current(ctx, "room", c.clk.now()); l.Token != retakeToken {
					t.Fatalf("token moved from %d to %d without a new term", retakeToken, l.Token)
				}
				return
			}
			if joinErr != nil {
				t.Fatalf("B Join = %v: the stale Renew cut the new term to 1011, B should own the room", joinErr)
			}
			if !errors.Is(errA, roomruntime.ErrNotOwner) || appliedA {
				t.Fatalf("A's commit after B took the room: applied=%v err=%v, want ErrNotOwner", appliedA, errA)
			}
		})
	}
}

// A Renew that may have landed on a record the node dropped while it was in flight (here: pruned by
// a capped admission, after the lease ran out by the node's clock) leaves the room possibly ours at
// the store, so it is recorded again for Shutdown to release (#101 review, N1).
func TestARenewThatLandedOnADroppedRecordIsReleasedAtShutdown(t *testing.T) {
	for _, lost := range []bool{false, true} {
		t.Run(fmt.Sprintf("lostAnswer=%v", lost), func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			g := newStalledRenew(coord.NewMemory(), lost)
			c := newCluster(g)
			a := c.node("A", roomruntime.WithLeaseParallelism(1), roomruntime.WithMaxRooms(2))

			mustCommit(t, a, "room", "x", 1) // t=1000, held until 1010
			startReader(ctx, t, a, "room")
			c.clk.advance(9 * time.Second) // t=1009: the pass's Renew(now=1009) stalls
			passDone := make(chan struct{})
			go func() { a.RenewOwned(ctx); close(passDone) }()
			<-g.entered

			c.clk.advance(2 * time.Second) // t=1011: the record is past its maybe…
			mustCommit(t, a, "other", "y", 1)
			if got := a.LeaseRecords(); len(got) != 1 || got[0] != "other" {
				t.Fatalf("records after the capped admission pruned = %v, want [other]", got)
			}

			close(g.release) // …but Renew(now=1009) lands: the store holds "room" for A until 1019
			<-passDone
			if l, held, _ := c.co.Current(ctx, "room", c.clk.now()); !held || l.Owner != "A" {
				t.Fatalf("store after the late Renew: %+v held=%v, want A", l, held)
			}
			if a.HoldsLease("room") {
				t.Fatal("A believes it holds a room whose record it had dropped")
			}
			if err := a.Shutdown(ctx); err != nil {
				t.Fatalf("Shutdown: %v", err)
			}
			if l, held, _ := c.co.Current(ctx, "room", c.clk.now()); held {
				t.Fatalf("Shutdown left the late Renew's lease at the store: %+v — a survivor waits it out", l)
			}
		})
	}
}
