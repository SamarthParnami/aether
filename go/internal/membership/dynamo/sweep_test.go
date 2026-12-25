package dynamo_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/SamarthParnami/aether/go/internal/membership"
	"github.com/SamarthParnami/aether/go/internal/membership/dynamo"
)

// afterScan runs hook once, after the first Scan page has been read and before anything is done
// with it: the window in which another node can rewrite a row the sweeper has already judged dead.
type afterScan struct {
	dynamo.API
	once sync.Once
	hook func()
}

func (a *afterScan) Scan(ctx context.Context, in *dynamodb.ScanInput, o ...func(*dynamodb.Options)) (*dynamodb.ScanOutput, error) {
	out, err := a.API.Scan(ctx, in, o...)
	if err == nil {
		a.once.Do(a.hook)
	}
	return out, err
}

const sweepRetention = 10 * time.Second

func mustSweep(t *testing.T, r *dynamo.Registry, now time.Time, want int, why string) {
	t.Helper()
	got, err := r.Sweep(t.Context(), now)
	if err != nil || got != want {
		t.Fatalf("Sweep(%s) = (%d, %v), want (%d, nil): %s", now.Sub(t0), got, err, want, why)
	}
}

func mustRegister(t *testing.T, r *dynamo.Registry, n membership.Node, now time.Time) uint64 {
	t.Helper()
	epoch, err := r.Register(t.Context(), n, now, ttl)
	if err != nil {
		t.Fatalf("Register(%s at %s): %v", n.ID, now.Sub(t0), err)
	}
	return epoch
}

// Sweep deletes exactly the rows whose expiry (or drain) is at least a retention old — the
// half-open rule Memory.Reap applies, to the millisecond — across every Scan page, and leaves
// live rows, rows inside their retention and rows it cannot decode alone.
func TestSweepDeletesExactlyTheRowsPastTheirRetention(t *testing.T) {
	e := newEnv(t)
	r, table := e.registry(t, dynamo.WithRetention(sweepRetention), dynamo.WithPageSize(1))
	ctx := t.Context()

	lapsed := mustRegister(t, r, nodeA, t0) // lapses at t0+6s, sweepable from t0+16s
	drained := mustRegister(t, r, nodeB, t0)
	if err := r.Deregister(ctx, nodeB.ID, drained, t0.Add(time.Second)); err != nil { // sweepable from t0+11s
		t.Fatalf("Deregister: %v", err)
	}
	nodeC := membership.Node{ID: "node-c", Addr: "10.0.0.3:7001"}
	live := mustRegister(t, r, nodeC, t0)
	for i := range 20 { // node-c heartbeats on to t0+20s
		if err := r.Heartbeat(ctx, nodeC.ID, live, t0.Add(time.Duration(i)*time.Second), ttl); err != nil {
			t.Fatalf("Heartbeat: %v", err)
		}
	}
	malformed := map[string]types.AttributeValue{ // no addr: View skips it, so Sweep leaves it to TTL
		"node_id":   &types.AttributeValueMemberS{Value: "bad-no-addr"},
		"expiry_ms": &types.AttributeValueMemberN{Value: fmt.Sprint(t0.UnixMilli())},
		"epoch":     &types.AttributeValueMemberN{Value: "1"},
	}
	if _, err := e.client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(table), Item: malformed}); err != nil {
		t.Fatalf("PutItem: %v", err)
	}

	mustSweep(t, r, t0.Add(11*time.Second-time.Millisecond), 0, "the drained row has 1ms of retention left")
	mustSweep(t, r, t0.Add(11*time.Second), 1, "the drained row's retention ends exactly now")
	if item := e.rawItem(t, table, nodeB.ID); len(item) != 0 {
		t.Fatalf("drained row still present after its sweep: %s", render(item))
	}
	mustSweep(t, r, t0.Add(16*time.Second-time.Millisecond), 0, "the lapsed row has 1ms of retention left")
	mustSweep(t, r, t0.Add(16*time.Second), 1, "the lapsed row's retention ends exactly now")
	mustSweep(t, r, t0.Add(16*time.Second), 0, "a second sweep finds nothing more")
	for _, id := range []string{nodeC.ID, "bad-no-addr"} {
		if item := e.rawItem(t, table, id); len(item) == 0 {
			t.Fatalf("Sweep deleted %s, which was live or undecodable", id)
		}
	}
	if v, err := r.View(ctx, t0.Add(16*time.Second)); err != nil || v.Len() != 1 {
		t.Fatalf("View after the sweeps = (%v, %v), want node-c alone", v.Nodes(), err)
	}
	// A swept node comes back with a fresh, seeded epoch.
	rejoin := t0.Add(16 * time.Second)
	if again := mustRegister(t, r, nodeA, rejoin); again != membership.EpochSeed(rejoin)+1 || again <= lapsed {
		t.Fatalf("Register after the sweep = %d, want %d (> the swept epoch %d)", again, membership.EpochSeed(rejoin)+1, lapsed)
	}
}

// Between the Scan that judged a row dead and the delete, another node can rewrite it. The
// delete's condition must then refuse: Sweep returns no error, counts nothing, and the row is
// exactly as the rewrite left it.
func TestSweepNeverDeletesARowRewrittenSinceItsScan(t *testing.T) {
	sweepAt := t0.Add(time.Hour) // nodeA's t0 registration is long past its retention
	cases := []struct {
		name    string
		rewrite func(t *testing.T, r *dynamo.Registry, epoch uint64)
	}{
		{"registered again", func(t *testing.T, r *dynamo.Registry, _ uint64) {
			mustRegister(t, r, nodeA, sweepAt)
		}},
		// The new registration's clock lags the sweeper's so far that its expiry is itself past the
		// cutoff. Only the epoch in the condition protects it: this sweep must leave it, and only
		// a later one, seeing the new epoch, may judge it.
		{"registered again from a far-behind clock", func(t *testing.T, r *dynamo.Registry, _ uint64) {
			mustRegister(t, r, nodeA, t0.Add(time.Second))
		}},
		// A late drain moves the expiry to the drain instant, at the same epoch. Only the expiry in
		// the condition protects it: its retention now counts from the drain.
		{"drained after it lapsed", func(t *testing.T, r *dynamo.Registry, epoch uint64) {
			if err := r.Deregister(t.Context(), nodeA.ID, epoch, sweepAt); err != nil {
				t.Fatalf("Deregister: %v", err)
			}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			plain, table := e.registry(t, dynamo.WithRetention(sweepRetention))
			epoch := mustRegister(t, plain, nodeA, t0)
			var before map[string]types.AttributeValue
			hooked := &afterScan{API: e.client, hook: func() { tc.rewrite(t, plain, epoch); before = e.rawItem(t, table, nodeA.ID) }}
			sweeper := dynamo.New(hooked, table, dynamo.WithCallTimeout(functionalTimeout), dynamo.WithRetention(sweepRetention))
			mustSweep(t, sweeper, sweepAt, 0, "the row was rewritten after the Scan")
			after := e.rawItem(t, table, nodeA.ID)
			if len(after) == 0 || render(after) != render(before) {
				t.Fatalf("the sweep touched a rewritten row:\n rewritten %s\n now       %s", render(before), render(after))
			}
		})
	}
	t.Run("deleted by another sweeper first", func(t *testing.T) {
		e := newEnv(t)
		plain, table := e.registry(t, dynamo.WithRetention(sweepRetention))
		mustRegister(t, plain, nodeA, t0)
		hooked := &afterScan{API: e.client, hook: func() { mustSweep(t, plain, sweepAt, 1, "the other sweeper") }}
		sweeper := dynamo.New(hooked, table, dynamo.WithCallTimeout(functionalTimeout), dynamo.WithRetention(sweepRetention))
		mustSweep(t, sweeper, sweepAt, 0, "the row was already gone: a lost race is not an error")
		if item := e.rawItem(t, table, nodeA.ID); len(item) != 0 {
			t.Fatalf("the delete's condition created an item: %s", render(item))
		}
	})
}

// Every node sweeps, with no election. Sweeps running at once delete each dead row exactly once
// between them, report no errors for the races they lose, and never touch a live row.
func TestConcurrentSweepersDeleteEachDeadRowOnce(t *testing.T) {
	e := newEnv(t)
	r, table := e.registry(t, dynamo.WithRetention(sweepRetention), dynamo.WithPageSize(7))
	const dead, live, sweepers = 30, 5, 4
	for i := range dead {
		mustRegister(t, r, membership.Node{ID: fmt.Sprintf("dead-%02d", i), Addr: fmt.Sprintf("10.1.0.%d:7001", i)}, t0)
	}
	sweepAt := t0.Add(time.Minute)
	for i := range live {
		mustRegister(t, r, membership.Node{ID: fmt.Sprintf("live-%02d", i), Addr: fmt.Sprintf("10.2.0.%d:7001", i)}, sweepAt)
	}

	var total atomic.Int64
	var wg sync.WaitGroup
	errs := make(chan error, sweepers)
	for range sweepers {
		wg.Go(func() {
			n, err := e.on(table, dynamo.WithRetention(sweepRetention), dynamo.WithPageSize(7)).Sweep(t.Context(), sweepAt)
			total.Add(int64(n))
			if err != nil {
				errs <- err
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Errorf("a concurrent sweep failed: %v", err)
	}
	if got := total.Load(); got != dead {
		t.Fatalf("concurrent sweepers deleted %d rows between them, want each of the %d dead rows once", got, dead)
	}
	if v, err := r.View(t.Context(), sweepAt); err != nil || v.Len() != live {
		t.Fatalf("View after the sweeps = (%d nodes, %v), want the %d live rows", v.Len(), err, live)
	}
	out, err := e.client.Scan(t.Context(), &dynamodb.ScanInput{TableName: aws.String(table), ConsistentRead: aws.Bool(true)})
	if err != nil || len(out.Items) != live {
		t.Fatalf("table holds %d items (%v), want %d", len(out.Items), err, live)
	}
}

// A store fault mid-sweep is an error, never a silent partial success, and never deletes
// anything it should not; every call is bounded.
func TestSweepStoreFaultsAreErrors(t *testing.T) {
	sweepAt := t0.Add(time.Minute)
	for _, f := range []struct{ mode, target string }{
		{"throttle", "Scan"}, {"5xx", "Scan"}, {"throttle", "DeleteItem"}, {"5xx", "DeleteItem"}, {"delay", "DeleteItem"},
	} {
		t.Run(f.mode+"_"+f.target, func(t *testing.T) {
			e := newEnv(t)
			setup, table := e.registry(t, dynamo.WithRetention(sweepRetention))
			mustRegister(t, setup, nodeA, t0)
			mustRegister(t, setup, nodeB, sweepAt) // live
			const bound = 300 * time.Millisecond
			r := e.on(table, dynamo.WithRetention(sweepRetention), dynamo.WithCallTimeout(bound))

			e.faults.set(f.mode, f.target, 30*time.Second)
			start := time.Now()
			n, err := r.Sweep(t.Context(), sweepAt)
			took, hits := time.Since(start), e.faults.faulted()
			e.faults.set("", "", 0)
			if err == nil || n != 0 {
				t.Fatalf("Sweep under %s on %s = (%d, %v), want (0, an error)", f.mode, f.target, n, err)
			}
			if took > bound*2+5*time.Second {
				t.Fatalf("Sweep under %s took %s, want it bounded by the call timeout (%s per call)", f.mode, took, bound)
			}
			if hits == 0 {
				t.Fatalf("the %s fault on %s was never hit", f.mode, f.target)
			}
			for _, id := range []string{nodeA.ID, nodeB.ID} {
				if len(e.rawItem(t, table, id)) == 0 {
					t.Fatalf("a failed sweep deleted %s", id)
				}
			}
			// Once the store recovers, the next sweep finishes the job.
			mustSweep(t, setup, sweepAt, 1, "the store recovered")
		})
	}
}

// Sweep refuses a done context before touching the store.
func TestSweepWithADoneContextDoesNothing(t *testing.T) {
	e := newEnv(t)
	r, table := e.registry(t, dynamo.WithRetention(sweepRetention))
	mustRegister(t, r, nodeA, t0)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if n, err := r.Sweep(ctx, t0.Add(time.Hour)); !errors.Is(err, context.Canceled) || n != 0 {
		t.Fatalf("Sweep with a cancelled ctx = (%d, %v), want (0, context.Canceled)", n, err)
	}
	if len(e.rawItem(t, table, nodeA.ID)) == 0 {
		t.Fatal("Sweep with a cancelled ctx deleted a row")
	}
}

// noServerTime strips the response metadata from every Scan, as a response without a Date header
// (or a wrapper that dropped it) would arrive.
type noServerTime struct{ dynamo.API }

func (n noServerTime) Scan(ctx context.Context, in *dynamodb.ScanInput, o ...func(*dynamodb.Options)) (*dynamodb.ScanOutput, error) {
	out, err := n.API.Scan(ctx, in, o...)
	if out != nil {
		var zero dynamodb.ScanOutput
		out.ResultMetadata = zero.ResultMetadata
	}
	return out, err
}

// liveFleet registers n nodes at the production defaults on the honest clock vnow, half of them
// mid-cycle (their last heartbeat 2s ago, as a 2s heartbeat leaves them), and returns their ids.
func liveFleet(t *testing.T, r *dynamo.Registry, vnow time.Time, n int) []string {
	t.Helper()
	ids := make([]string, 0, n)
	for i := range n {
		node := membership.Node{ID: fmt.Sprintf("live-%d", i), Addr: fmt.Sprintf("10.9.0.%d:7001", i)}
		at := vnow
		if i%2 == 1 {
			at = vnow.Add(-2 * time.Second)
		}
		mustRegister(t, r, node, at)
		ids = append(ids, node.ID)
	}
	return ids
}

// W15: every node sweeps, and a row's expiry is its own node's clock plus the TTL. Judged on the
// sweeper's clock alone, ONE node whose clock led the fleet's by retention + TTL (1h6s at the
// defaults) deleted every other live row, every sweep, and reported success — the honest View was
// then (empty, nil), not ErrFleetExpired, so nothing paged. Sweep now judges on DynamoDB's clock
// and refuses a lead of more than MaxSweepLead, so no lead deletes a live row. This runs on the
// real clock on purpose: DynamoDB Local stamps its responses with this machine's clock.
func TestSweepFromAFastClockNeverDeletesALiveRow(t *testing.T) {
	for _, lead := range []time.Duration{
		0,
		30 * time.Second, // within MaxSweepLead: sweeps, on DynamoDB's clock
		2 * time.Minute,
		59 * time.Minute,
		time.Hour + 6*time.Second,    // retention + TTL: every live row went before the fix
		2 * time.Hour,                // the "wrong by hours" reader of the package doc
		5*time.Hour + 30*time.Minute, // a hardware clock kept in IST and read as UTC
	} {
		t.Run(lead.String(), func(t *testing.T) {
			e := newEnv(t)
			r, table := e.registry(t) // production defaults: DefaultRetention, MaxSweepLead
			vnow := time.Now()
			ids := liveFleet(t, r, vnow, 5)

			n, err := e.on(table).Sweep(t.Context(), vnow.Add(lead))
			switch {
			case lead <= dynamo.MaxSweepLead && (err != nil || n != 0):
				t.Fatalf("Sweep %s ahead = (%d, %v), want (0, nil): nothing is past its retention", lead, n, err)
			case lead > dynamo.MaxSweepLead && (err == nil || n != 0 || !strings.Contains(err.Error(), "leads DynamoDB's")):
				t.Fatalf("Sweep %s ahead = (%d, %v), want (0, an error naming the lead)", lead, n, err)
			}
			for _, id := range ids {
				if len(e.rawItem(t, table, id)) == 0 {
					t.Errorf("a sweeper %s ahead deleted the LIVE row %s", lead, id)
				}
			}
			if v, err := r.View(t.Context(), vnow); err != nil || v.Len() != len(ids) {
				t.Fatalf("honest View after a sweep %s ahead = (%d nodes, %v), want %d", lead, v.Len(), err, len(ids))
			}
		})
	}
}

// Within MaxSweepLead the cutoff is DynamoDB's clock, not the sweeper's: a row whose retention has
// 20s left on DynamoDB's clock is kept by a sweeper 45s ahead, and a row past it on DynamoDB's
// clock is still deleted, so a slightly fast node keeps sweeping.
func TestSweepCutoffIsNeverLaterThanDynamoDBsClock(t *testing.T) {
	e := newEnv(t)
	r, table := e.registry(t)
	vnow := time.Now()
	// expiry = vnow - retention + 20s: inside its retention for 20 more seconds of real time.
	inside := membership.Node{ID: "inside-retention", Addr: "10.9.1.1:7001"}
	mustRegister(t, r, inside, vnow.Add(-dynamo.DefaultRetention+20*time.Second-ttl))
	// expiry = vnow - retention - 20s: past its retention on every clock.
	past := membership.Node{ID: "past-retention", Addr: "10.9.1.2:7001"}
	mustRegister(t, r, past, vnow.Add(-dynamo.DefaultRetention-20*time.Second-ttl))

	if n, err := e.on(table).Sweep(t.Context(), vnow.Add(45*time.Second)); err != nil || n != 1 {
		t.Fatalf("Sweep 45s ahead = (%d, %v), want (1, nil): only the row past its retention on DynamoDB's clock", n, err)
	}
	if len(e.rawItem(t, table, inside.ID)) == 0 {
		t.Fatal("a sweeper 45s ahead deleted a row with 20s of retention left on DynamoDB's clock")
	}
	if len(e.rawItem(t, table, past.ID)) != 0 {
		t.Fatal("the row past its retention on DynamoDB's clock is still there")
	}
}

// Without DynamoDB's clock there is nothing to bound the sweeper's by, so Sweep deletes nothing
// and says so, rather than falling back to its own clock.
func TestSweepWithoutServerTimeDeletesNothing(t *testing.T) {
	e := newEnv(t)
	plain, table := e.registry(t, dynamo.WithRetention(sweepRetention))
	mustRegister(t, plain, nodeA, t0) // long past its retention on every clock
	r := dynamo.New(noServerTime{e.client}, table, dynamo.WithCallTimeout(functionalTimeout), dynamo.WithRetention(sweepRetention))
	if n, err := r.Sweep(t.Context(), t0.Add(time.Hour)); err == nil || n != 0 || !strings.Contains(err.Error(), "no Date header") {
		t.Fatalf("Sweep without a Date header = (%d, %v), want (0, an error saying so)", n, err)
	}
	if len(e.rawItem(t, table, nodeA.ID)) == 0 {
		t.Fatal("Sweep without a Date header deleted a row")
	}
}
