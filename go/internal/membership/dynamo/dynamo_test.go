package dynamo_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"runtime"
	"slices"
	"strconv"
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
	"github.com/SamarthParnami/aether/go/internal/membership/membershiptest"
	"github.com/SamarthParnami/aether/go/internal/testinfra"
)

// --- harness ----------------------------------------------------------------------------------

// faultTransport sits between the real SDK client and DynamoDB Local, so injected faults go
// through the SDK's own error parsing and retry policy exactly as a real throttle or 5xx would.
type faultTransport struct {
	base *http.Transport

	mu     sync.Mutex
	mode   string        // "", "throttle", "5xx", "delay"
	target string        // "" = every operation, else e.g. "UpdateItem"
	delay  time.Duration // for "delay"
	hits   int
}

func (f *faultTransport) set(mode, target string, delay time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.mode, f.target, f.delay, f.hits = mode, target, delay, 0
}

func (f *faultTransport) faulted() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.hits
}

func (f *faultTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	op := strings.TrimPrefix(req.Header.Get("X-Amz-Target"), "DynamoDB_20120810.")
	f.mu.Lock()
	mode, delay := f.mode, f.delay
	if mode != "" && (f.target == "" || f.target == op) {
		f.hits++
	} else {
		mode = ""
	}
	f.mu.Unlock()

	switch mode {
	case "delay":
		select {
		case <-time.After(delay):
		case <-req.Context().Done():
			return nil, req.Context().Err()
		}
	case "throttle":
		return awsError(req, http.StatusBadRequest, "ProvisionedThroughputExceededException",
			"The level of configured provisioned throughput for the table was exceeded."), nil
	case "5xx":
		return awsError(req, http.StatusInternalServerError, "InternalServerError", "Internal server error"), nil
	}
	return f.base.RoundTrip(req)
}

func awsError(req *http.Request, status int, code, msg string) *http.Response {
	if req.Body != nil {
		_, _ = io.Copy(io.Discard, req.Body)
		_ = req.Body.Close()
	}
	body := fmt.Sprintf(`{"__type":"com.amazonaws.dynamodb.v20120810#%s","message":%q}`, code, msg)
	return &http.Response{
		StatusCode: status, Status: http.StatusText(status), Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1,
		Header:        http.Header{"Content-Type": {"application/x-amz-json-1.0"}, "X-Amzn-Requestid": {"fault"}},
		Body:          io.NopCloser(strings.NewReader(body)),
		ContentLength: int64(len(body)),
		Request:       req,
	}
}

type env struct {
	client *dynamodb.Client
	faults *faultTransport
}

func newEnv(t *testing.T) env {
	t.Helper()
	endpoint := testinfra.DynamoDBEndpoint(t)
	ft := &faultTransport{base: http.DefaultTransport.(*http.Transport).Clone()}
	t.Cleanup(ft.base.CloseIdleConnections)
	client := dynamodb.New(dynamodb.Options{
		Region:       "us-east-1",
		BaseEndpoint: aws.String(endpoint),
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: "local", SecretAccessKey: "local", Source: "test"}, nil
		}),
		HTTPClient: &http.Client{Transport: ft},
	})
	return env{client: client, faults: ft}
}

var tableSeq atomic.Int64

// newTable creates an empty aether-members-shaped table unique to this test and drops it after.
func (e env) newTable(t *testing.T) string {
	t.Helper()
	name := fmt.Sprintf("members-%d-%d", os.Getpid(), tableSeq.Add(1))
	ctx := context.Background()
	_, err := e.client.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName:            aws.String(name),
		AttributeDefinitions: []types.AttributeDefinition{{AttributeName: aws.String("node_id"), AttributeType: types.ScalarAttributeTypeS}},
		KeySchema:            []types.KeySchemaElement{{AttributeName: aws.String("node_id"), KeyType: types.KeyTypeHash}},
		BillingMode:          types.BillingModePayPerRequest,
	})
	if err != nil {
		t.Fatalf("CreateTable %s: %v", name, err)
	}
	if err := dynamodb.NewTableExistsWaiter(e.client).Wait(ctx, &dynamodb.DescribeTableInput{TableName: aws.String(name)}, 30*time.Second); err != nil {
		t.Fatalf("waiting for table %s: %v", name, err)
	}
	t.Cleanup(func() {
		_, _ = e.client.DeleteTable(context.Background(), &dynamodb.DeleteTableInput{TableName: aws.String(name)})
	})
	return name
}

// functionalTimeout replaces the 1s production default in tests that are about BEHAVIOUR, not
// timing: DynamoDB Local on a loaded box can take far longer than a real table ever does, and a
// contract test must not fail on that. It is generous on purpose — on a dev box at load ~170
// DynamoDB Local was seen taking 9s to answer a bare ListTables, and a Scan under the earlier 20s
// bound timed out once in 30 runs. It only bounds how long a broken test hangs; a healthy run never
// comes near it. Tests about timing set their own, short bound.
const functionalTimeout = time.Minute

func (e env) registry(t *testing.T, opts ...dynamo.Option) (*dynamo.Registry, string) {
	t.Helper()
	table := e.newTable(t)
	return e.on(table, opts...), table
}

// on returns a registry over an existing table, with the functional timeout unless opts override it.
func (e env) on(table string, opts ...dynamo.Option) *dynamo.Registry {
	return dynamo.New(e.client, table, append([]dynamo.Option{dynamo.WithCallTimeout(functionalTimeout)}, opts...)...)
}

func (e env) rawItem(t *testing.T, table, nodeID string) map[string]types.AttributeValue {
	t.Helper()
	out, err := e.client.GetItem(context.Background(), &dynamodb.GetItemInput{
		TableName:      aws.String(table),
		Key:            map[string]types.AttributeValue{"node_id": &types.AttributeValueMemberS{Value: nodeID}},
		ConsistentRead: aws.Bool(true),
	})
	if err != nil {
		t.Fatalf("GetItem(%q): %v", nodeID, err)
	}
	return out.Item
}

func numAttr(t *testing.T, item map[string]types.AttributeValue, name string) int64 {
	t.Helper()
	n, ok := item[name].(*types.AttributeValueMemberN)
	if !ok {
		t.Fatalf("attribute %q is %T, want N: %v", name, item[name], item)
	}
	v, err := strconv.ParseInt(n.Value, 10, 64)
	if err != nil {
		t.Fatalf("attribute %q = %q: %v", name, n.Value, err)
	}
	return v
}

var (
	t0    = membershiptest.T0
	nodeA = membership.Node{ID: "node-a", Addr: "10.0.0.1:7001", Zone: "az-1"}
	nodeB = membership.Node{ID: "node-b", Addr: "10.0.0.2:7001", Zone: "az-2"}
)

const ttl = 6 * time.Second

// --- the contract -----------------------------------------------------------------------------

// TestConformance holds the DynamoDB registry to the same suite as Memory, against DynamoDB
// Local, with a fresh table per case (and per property check). The suite's sweeper is the real
// one, Sweep; TestRowPastItsTTLIsStillARowUntilTheSweeperDeletesIt covers the TTL backstop.
func TestConformance(t *testing.T) {
	e := newEnv(t)
	membershiptest.Run(t, func(t *testing.T, retention time.Duration) membershiptest.Subject {
		r, _ := e.registry(t, dynamo.WithRetention(retention))
		return membershiptest.Subject{Registry: r, Reap: func(now time.Time) int {
			n, err := r.Sweep(context.Background(), now)
			if err != nil {
				t.Fatalf("Sweep(%s): %v", now.Sub(t0), err)
			}
			return n
		}}
	})
}

// sweep plays DynamoDB's TTL deleter (the backstop behind Sweep), which DynamoDB Local does not run (and which on AWS lags by
// up to two days, so no test could wait for it anyway): it deletes every item whose `ttl` — Unix
// seconds — is at or before now, and returns how many it deleted. Each delete is conditioned on
// the `ttl` it saw, so a row rewritten since the Scan is left alone, as the real deleter does.
func (e env) sweep(t *testing.T, table string, now time.Time) int {
	t.Helper()
	ctx := context.Background()
	in := &dynamodb.ScanInput{TableName: aws.String(table), ConsistentRead: aws.Bool(true)}
	deleted := 0
	for {
		out, err := e.client.Scan(ctx, in)
		if err != nil {
			t.Fatalf("sweep Scan: %v", err)
		}
		for _, item := range out.Items {
			ttlAttr, ok := item["ttl"].(*types.AttributeValueMemberN)
			if !ok {
				continue // no TTL attribute: DynamoDB never reaps it
			}
			sec, err := strconv.ParseInt(ttlAttr.Value, 10, 64)
			if err != nil || time.Unix(sec, 0).After(now) {
				continue
			}
			_, err = e.client.DeleteItem(ctx, &dynamodb.DeleteItemInput{
				TableName:                 aws.String(table),
				Key:                       map[string]types.AttributeValue{"node_id": item["node_id"]},
				ConditionExpression:       aws.String("#ttl = :seen"),
				ExpressionAttributeNames:  map[string]string{"#ttl": "ttl"},
				ExpressionAttributeValues: map[string]types.AttributeValue{":seen": ttlAttr},
			})
			var ccf *types.ConditionalCheckFailedException
			switch {
			case errors.As(err, &ccf):
			case err != nil:
				t.Fatalf("sweep DeleteItem: %v", err)
			default:
				deleted++
			}
		}
		if len(out.LastEvaluatedKey) == 0 {
			return deleted
		}
		in.ExclusiveStartKey = out.LastEvaluatedKey
	}
}

// --- DynamoDB-specific ------------------------------------------------------------------------

// scanCounter counts Scan pages so the pagination test can prove pages were actually walked.
type scanCounter struct {
	dynamo.API
	scans atomic.Int64
}

func (s *scanCounter) Scan(ctx context.Context, in *dynamodb.ScanInput, o ...func(*dynamodb.Options)) (*dynamodb.ScanOutput, error) {
	s.scans.Add(1)
	return s.API.Scan(ctx, in, o...)
}

// A Scan returns at most one page per call and guarantees no order across pages. A View that read
// one page would silently drop most of the fleet; one that depended on page order would make two
// gateways disagree. Every page size must give the same, complete, sorted view.
func TestViewWalksEveryPage(t *testing.T) {
	e := newEnv(t)
	table := e.newTable(t)
	writer := e.on(table)
	const fleet = 50
	for i := range fleet {
		if _, err := writer.Register(t.Context(), membership.Node{ID: fmt.Sprintf("node-%02d", i), Addr: fmt.Sprintf("10.3.0.%d:7001", i)}, t0, ttl); err != nil {
			t.Fatalf("Register: %v", err)
		}
	}
	var want string
	for _, size := range []int32{1, 2, 3, 7, 1000} {
		spy := &scanCounter{API: e.client}
		v, err := dynamo.New(spy, table, dynamo.WithPageSize(size), dynamo.WithCallTimeout(functionalTimeout)).View(t.Context(), t0)
		if err != nil {
			t.Fatalf("page size %d: View: %v", size, err)
		}
		if v.Len() != fleet {
			t.Fatalf("page size %d: view holds %d nodes, want %d", size, v.Len(), fleet)
		}
		if pages := int64((fleet + int(size) - 1) / int(size)); spy.scans.Load() < pages {
			t.Fatalf("page size %d: %d Scan calls, want at least %d", size, spy.scans.Load(), pages)
		}
		got := fmt.Sprint(v.Nodes())
		if want == "" {
			want = got
		} else if got != want {
			t.Fatalf("page size %d gives a different view:\n got  %s\n want %s", size, got, want)
		}
	}
}

// gate holds the next UpdateItem that matches until it is released — a heartbeat whose write is
// still on its way to the store.
type gate struct {
	dynamo.API
	match   func(*dynamodb.UpdateItemInput) bool
	arrived chan struct{}
	release chan struct{}
	once    sync.Once
}

func (g *gate) UpdateItem(ctx context.Context, in *dynamodb.UpdateItemInput, o ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error) {
	if g.match(in) {
		held := false
		g.once.Do(func() { held = true })
		if held {
			close(g.arrived)
			<-g.release
		}
	}
	return g.API.UpdateItem(ctx, in, o...)
}

// W21 at the store: the drain stops the heartbeat loop and deregisters, but one heartbeat had
// already left. Here it is held in flight for real, the Deregister lands through a separate
// registry (another call path, as in the binary), and only then does the heartbeat reach
// DynamoDB. The store's own condition must refuse it.
func TestInFlightHeartbeatLandingAfterDeregisterIsRefusedByTheStore(t *testing.T) {
	e := newEnv(t)
	table := e.newTable(t)
	drainer := e.on(table)
	epoch, err := drainer.Register(t.Context(), nodeA, t0, ttl)
	if err != nil {
		t.Fatalf("Register: %v", err)
	}

	g := &gate{
		API: e.client,
		match: func(in *dynamodb.UpdateItemInput) bool {
			return strings.Contains(aws.ToString(in.ConditionExpression), "#drained = :false")
		},
		arrived: make(chan struct{}),
		release: make(chan struct{}),
	}
	beater := dynamo.New(g, table, dynamo.WithCallTimeout(functionalTimeout))
	result := make(chan error, 1)
	go func() { result <- beater.Heartbeat(context.Background(), nodeA.ID, epoch, t0.Add(time.Second), ttl) }()

	<-g.arrived // the heartbeat is in flight
	if err := drainer.Deregister(t.Context(), nodeA.ID, epoch, t0.Add(2*time.Second)); err != nil {
		t.Fatalf("Deregister: %v", err)
	}
	close(g.release) // …and lands after the drain

	if err := <-result; !errors.Is(err, membership.ErrNotRegistered) || !strings.Contains(err.Error(), "drained") {
		t.Fatalf("late heartbeat = %v, want ErrNotRegistered naming the drain", err)
	}
	for _, at := range []time.Time{t0.Add(2 * time.Second), t0.Add(5 * time.Second)} {
		v, err := drainer.View(t.Context(), at)
		if err != nil || v.Len() != 0 {
			t.Fatalf("view(%s) after the late heartbeat = (%v, %v), want empty and no error — the drain was undone", at.Sub(t0), v.Nodes(), err)
		}
	}
	if item := e.rawItem(t, table, nodeA.ID); item["drained"].(*types.AttributeValueMemberBOOL).Value != true {
		t.Fatalf("row lost its drained mark: %v", item)
	}
}

// W16 at the store, with two real processes' worth of clients: the old incarnation froze, the new
// one registered on a new address, and the old one wakes. Its heartbeat and its drain are both
// refused naming the superseding epoch, and a third reader sees only the successor.
func TestWokenOldIncarnationIsFencedOutAcrossClients(t *testing.T) {
	e := newEnv(t)
	table := e.newTable(t)
	oldProc, newProc, reader := e.on(table), e.on(table), e.on(table)

	oldEpoch, err := oldProc.Register(t.Context(), nodeA, t0, ttl)
	if err != nil {
		t.Fatalf("old Register: %v", err)
	}
	successor := membership.Node{ID: nodeA.ID, Addr: "10.0.9.9:7001", Zone: "az-3"}
	newEpoch, err := newProc.Register(t.Context(), successor, t0.Add(time.Second), ttl)
	if err != nil {
		t.Fatalf("new Register: %v", err)
	}

	err = oldProc.Heartbeat(t.Context(), nodeA.ID, oldEpoch, t0.Add(2*time.Second), time.Hour)
	if !errors.Is(err, membership.ErrNotRegistered) || !strings.Contains(err.Error(), "superseded by epoch "+strconv.FormatUint(newEpoch, 10)) {
		t.Fatalf("woken old heartbeat = %v, want ErrNotRegistered naming epoch %d", err, newEpoch)
	}
	err = oldProc.Deregister(t.Context(), nodeA.ID, oldEpoch, t0.Add(2*time.Second))
	if !errors.Is(err, membership.ErrNotRegistered) || !strings.Contains(err.Error(), "superseded by epoch "+strconv.FormatUint(newEpoch, 10)) {
		t.Fatalf("woken old Deregister = %v, want ErrNotRegistered naming epoch %d", err, newEpoch)
	}
	v, err := reader.View(t.Context(), t0.Add(2*time.Second))
	if err != nil || v.Len() != 1 || v.Nodes()[0] != successor {
		t.Fatalf("reader view = (%v, %v), want only the successor %+v", v.Nodes(), err, successor)
	}
	// And after the freeze lapses the successor's own registration, the old process cannot
	// revive the row either — it must Register, like anyone else.
	err = oldProc.Heartbeat(t.Context(), nodeA.ID, newEpoch, t0.Add(time.Minute), ttl)
	if !errors.Is(err, membership.ErrNotRegistered) || !strings.Contains(err.Error(), "lapsed") {
		t.Fatalf("heartbeat of a lapsed registration = %v, want ErrNotRegistered (lapsed)", err)
	}
}

// W11–W13: DynamoDB slow, throttled, or refusing writes. Every failure must come back as an error
// — never an empty view (that reads as "no nodes" and invites placement), never ErrNotRegistered
// (that stops a healthy node's heartbeat loop for good) — and every call must return within its
// bound. The faults go through the real SDK, so its retry policy is part of what is tested.
//
// The "slow" store holds each request for 30s, and a call must give up within its 300ms bound
// plus 5s of scheduling slack: decisive either way, even on a box so loaded that returning from
// a fired deadline takes seconds.
func TestStoreFaultsAreErrorsNeverAnEmptyViewOrAnEviction(t *testing.T) {
	e := newEnv(t)
	const (
		bound = 300 * time.Millisecond
		slack = 5 * time.Second
	)
	setup, table := e.registry(t)
	r := dynamo.New(e.client, table, dynamo.WithCallTimeout(bound))
	epoch, err := setup.Register(t.Context(), nodeA, t0, ttl)
	if err != nil {
		t.Fatalf("Register: %v", err)
	}

	for _, fault := range []struct{ name, mode, target string }{
		{"W11_slow", "delay", ""},
		{"W12_throttled", "throttle", ""},
		{"W13_refusing_writes", "5xx", "UpdateItem"},
		{"W13_refusing_everything", "5xx", ""},
	} {
		t.Run(fault.name, func(t *testing.T) {
			e.faults.set(fault.mode, fault.target, 30*time.Second)
			defer e.faults.set("", "", 0)
			ctx := t.Context()

			calls := map[string]func() error{
				"Register":   func() error { _, err := r.Register(ctx, nodeB, t0, ttl); return err },
				"Heartbeat":  func() error { return r.Heartbeat(ctx, nodeA.ID, epoch, t0.Add(time.Second), ttl) },
				"Deregister": func() error { return r.Deregister(ctx, nodeA.ID, epoch, t0.Add(time.Second)) },
			}
			for name, call := range calls {
				start := time.Now()
				err := call()
				elapsed := time.Since(start)
				if err == nil {
					t.Errorf("%s succeeded through a %s store", name, fault.name)
				}
				if errors.Is(err, membership.ErrNotRegistered) {
					t.Errorf("%s = %v: a store fault reported as ErrNotRegistered would stop a healthy node's heartbeat loop", name, err)
				}
				if elapsed > bound+slack {
					t.Errorf("%s took %s, want ≤ ~%s (the call timeout)", name, elapsed, bound)
				}
			}

			if fault.target != "" {
				// Reads still work while writes are refused. This View is expected to SUCCEED, so it
				// runs with the functional timeout rather than the 300ms bound: on a loaded box a
				// real Scan can outlast 300ms (it did in 10 of 30 runs at load ~170), and that
				// timeout would be the test's failure, not the registry's.
				if v, err := setup.View(ctx, t0.Add(time.Second)); err != nil || v.Len() != 1 {
					t.Errorf("reads still work while writes are refused: View = (%v, %v), want node-a", v.Nodes(), err)
				}
			} else {
				start := time.Now()
				v, err := r.View(ctx, t0.Add(time.Second))
				elapsed := time.Since(start)
				switch {
				case err == nil:
					t.Errorf("View succeeded through a %s store: (%v, nil) — an empty view here invites placement", fault.name, v.Nodes())
				case errors.Is(err, membership.ErrFleetExpired):
					t.Errorf("View = %v: a store fault must not be reported as a lapsed fleet", err)
				}
				if elapsed > bound+slack {
					t.Errorf("View took %s, want ≤ ~%s", elapsed, bound)
				}
				if fault.mode == "delay" && !errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("slow View error = %v, want it to wrap context.DeadlineExceeded", err)
				}
			}
			if e.faults.faulted() == 0 {
				t.Fatalf("the fault was never exercised")
			}
		})
	}

	// None of the failed calls changed anything: node-a is still registered at its original
	// expiry, node-b never landed, and the drain never happened.
	v, err := setup.View(t.Context(), t0.Add(ttl-time.Millisecond))
	if err != nil || v.Len() != 1 || v.Nodes()[0] != nodeA {
		t.Fatalf("after the faults cleared: View = (%v, %v), want only node-a, untouched", v.Nodes(), err)
	}
	if err := setup.Heartbeat(t.Context(), nodeA.ID, epoch, t0.Add(ttl-time.Millisecond), ttl); err != nil {
		t.Fatalf("heartbeat after the faults cleared: %v", err)
	}
}

// W13 + W15 together: a store that keeps refusing heartbeat writes lets every registration lapse.
// The reader must then get ErrFleetExpired — the alertable "rows, all lapsed" — so it freezes
// placement, rather than an empty view that looks like a fresh cluster.
func TestRefusedHeartbeatsLeadToAnAlertableLapsedFleet(t *testing.T) {
	e := newEnv(t)
	r, _ := e.registry(t)
	epoch, err := r.Register(t.Context(), nodeA, t0, ttl)
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	e.faults.set("5xx", "UpdateItem", 0)
	defer e.faults.set("", "", 0)
	for beat := time.Duration(0); beat < ttl; beat += 2 * time.Second {
		if err := r.Heartbeat(t.Context(), nodeA.ID, epoch, t0.Add(beat), ttl); err == nil || errors.Is(err, membership.ErrNotRegistered) {
			t.Fatalf("heartbeat into a refusing store = %v, want a store error", err)
		}
	}
	if _, err := r.View(t.Context(), t0.Add(ttl)); !errors.Is(err, membership.ErrFleetExpired) {
		t.Fatalf("View once every heartbeat was refused = %v, want ErrFleetExpired", err)
	}
}

// The `ttl` attribute is what DynamoDB reaps by. It must be a real, recent epoch-seconds value —
// expiry (or the drain instant) plus the retention — and never 0 or the epoch, which DynamoDB
// ignores as more than five years old and would therefore never reap.
func TestTTLAttributeIsExpiryPlusRetentionAndNeverZero(t *testing.T) {
	e := newEnv(t)
	const retention = 30 * time.Minute
	r, table := e.registry(t, dynamo.WithRetention(retention))
	ctx := t.Context()

	at := t0.Add(1500 * time.Microsecond) // not ms-aligned: checks the rounding direction too
	epoch, err := r.Register(ctx, nodeA, at, ttl)
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	check := func(label string, wantExpiryMs, wantTTL int64, wantDrained bool) {
		t.Helper()
		item := e.rawItem(t, table, nodeA.ID)
		if got := numAttr(t, item, "expiry_ms"); got != wantExpiryMs {
			t.Errorf("%s: expiry_ms = %d, want %d", label, got, wantExpiryMs)
		}
		got := numAttr(t, item, "ttl")
		if got != wantTTL {
			t.Errorf("%s: ttl = %d, want %d (expiry + retention, epoch seconds, rounded up)", label, got, wantTTL)
		}
		if fiveYearsBeforeT0 := t0.AddDate(-5, 0, 0).Unix(); got <= fiveYearsBeforeT0 {
			t.Errorf("%s: ttl = %d is more than five years old — DynamoDB would never reap it", label, got)
		}
		if b, ok := item["drained"].(*types.AttributeValueMemberBOOL); !ok || b.Value != wantDrained {
			t.Errorf("%s: drained = %v, want %v", label, item["drained"], wantDrained)
		}
		if numAttr(t, item, "epoch") != int64(epoch) {
			t.Errorf("%s: epoch = %v, want %d", label, item["epoch"], epoch)
		}
	}
	// expiry = t0+6.0015s → rounded UP to t0+6002ms; ttl = ceil((t0+6.0015s+30m) in seconds).
	check("after Register", t0.UnixMilli()+6002, t0.Add(30*time.Minute+7*time.Second).Unix(), false)

	if err := r.Heartbeat(ctx, nodeA.ID, epoch, t0.Add(3*time.Second), ttl); err != nil {
		t.Fatalf("Heartbeat: %v", err)
	}
	check("after Heartbeat", t0.UnixMilli()+9000, t0.Add(30*time.Minute+9*time.Second).Unix(), false)

	if err := r.Deregister(ctx, nodeA.ID, epoch, t0.Add(4*time.Second)); err != nil {
		t.Fatalf("Deregister: %v", err)
	}
	check("after Deregister", t0.UnixMilli()+4000, t0.Add(30*time.Minute+4*time.Second).Unix(), true)
}

// DynamoDB's TTL sweeper deletes expired items when it gets round to it — on AWS's clock, and up
// to two days late — so a row past its `ttl` can still be read. It is still a ROW until then: View
// counts it as lapsed, Heartbeat refuses it as lapsed, Register continues its epoch.
//
// This replaces TestRowPastItsTTLIsTreatedAsReaped, which pinned the opposite (past-ttl rows read
// as absent, against the caller's clock). Under that rule a reader running a retention ahead got
// (empty, nil) for a live fleet — silence instead of ErrFleetExpired. Reading is now read-only in
// fact as well: the item is byte-for-byte unchanged by every read and refused write below.
func TestRowPastItsTTLIsStillARowUntilTheSweeperDeletesIt(t *testing.T) {
	e := newEnv(t)
	const retention = time.Minute
	r, table := e.registry(t, dynamo.WithRetention(retention))
	ctx := t.Context()
	epoch, err := r.Register(ctx, nodeA, t0, ttl)
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	before := e.rawItem(t, table, nodeA.ID)

	for _, at := range []time.Time{t0.Add(ttl + retention - time.Second), t0.Add(ttl + retention), t0.Add(2 * time.Hour)} {
		if v, err := r.View(ctx, at); !errors.Is(err, membership.ErrFleetExpired) || v.Len() != 0 {
			t.Fatalf("View(%s) = (%v, %v), want (empty, ErrFleetExpired): the unswept row still counts as lapsed", at.Sub(t0), v.Nodes(), err)
		}
	}
	past := t0.Add(ttl + retention)
	if err := r.Heartbeat(ctx, nodeA.ID, epoch, past, ttl); !errors.Is(err, membership.ErrNotRegistered) || !strings.Contains(err.Error(), "lapsed") {
		t.Fatalf("Heartbeat of a row past its ttl = %v, want ErrNotRegistered (lapsed)", err)
	}
	if after := e.rawItem(t, table, nodeA.ID); render(after) != render(before) {
		t.Fatalf("a read or a refused write changed the row:\n before %s\n after  %s", render(before), render(after))
	}
	// The honest node, on its own clock, is unaffected by any of the skewed calls above.
	if err := r.Heartbeat(ctx, nodeA.ID, epoch, t0.Add(time.Second), ttl); err != nil {
		t.Fatalf("honest heartbeat after a reader 2h ahead: %v", err)
	}
	again, err := r.Register(ctx, nodeA, t0.Add(2*time.Hour), ttl)
	if err != nil || again != epoch+1 {
		t.Fatalf("Register over an unswept row = (%d, %v), want %d (the row's next epoch, not a reseed)", again, err, epoch+1)
	}
	// Once the sweeper does delete it, a Register is seeded afresh.
	if err := r.Deregister(ctx, nodeA.ID, again, t0.Add(2*time.Hour)); err != nil {
		t.Fatalf("Deregister: %v", err)
	}
	if got := e.sweep(t, table, t0.Add(2*time.Hour+retention)); got != 1 {
		t.Fatalf("sweep deleted %d rows, want 1", got)
	}
	if item := e.rawItem(t, table, nodeA.ID); len(item) != 0 {
		t.Fatalf("swept row still present: %s", render(item))
	}
	rejoin := t0.Add(2*time.Hour + retention)
	fresh, err := r.Register(ctx, nodeA, rejoin, ttl)
	if err != nil || fresh != membership.EpochSeed(rejoin)+1 || fresh <= again {
		t.Fatalf("Register after the sweep = (%d, %v), want %d (seeded, and > %d)", fresh, err, membership.EpochSeed(rejoin)+1, again)
	}
}

// A write the store refuses must leave the table exactly as it was. In particular a conditional
// UpdateItem on a missing key does not create the item, so neither a heartbeat nor a drain of an
// unknown node can leave a row behind, and neither a wrong-epoch heartbeat nor a wrong-epoch drain
// touches the row it was aimed at.
func TestRefusedWritesLeaveTheTableUntouched(t *testing.T) {
	e := newEnv(t)
	r, table := e.registry(t)
	ctx := t.Context()

	if err := r.Heartbeat(ctx, "ghost", 1, t0, ttl); !errors.Is(err, membership.ErrNotRegistered) {
		t.Fatalf("Heartbeat of an unknown node = %v, want ErrNotRegistered", err)
	}
	if err := r.Deregister(ctx, "ghost", 1, t0); err != nil {
		t.Fatalf("Deregister of an unknown node = %v, want nil", err)
	}
	if item := e.rawItem(t, table, "ghost"); len(item) != 0 {
		t.Fatalf("a refused write created a row: %s", render(item))
	}

	epoch, err := r.Register(ctx, nodeA, t0, ttl)
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	before := e.rawItem(t, table, nodeA.ID)
	if err := r.Heartbeat(ctx, nodeA.ID, epoch+1, t0.Add(time.Second), time.Hour); !errors.Is(err, membership.ErrNotRegistered) {
		t.Fatalf("Heartbeat of another epoch = %v, want ErrNotRegistered", err)
	}
	err = r.Deregister(ctx, nodeA.ID, epoch+1, t0.Add(time.Second))
	var se *membership.SupersededError
	if !errors.As(err, &se) || se.Current.Epoch != epoch || se.Current.Node != nodeA {
		t.Fatalf("Deregister of another epoch = %v, want a *SupersededError carrying %+v at epoch %d", err, nodeA, epoch)
	}
	if after := e.rawItem(t, table, nodeA.ID); render(after) != render(before) {
		t.Fatalf("a refused write changed the row:\n before %s\n after  %s", render(before), render(after))
	}
}

// lostResponse performs the matching UpdateItem for real and then reports a timeout, as a client
// whose request reached DynamoDB but whose response never came back would see it.
type lostResponse struct {
	dynamo.API
	match func(*dynamodb.UpdateItemInput) bool
}

func (l *lostResponse) UpdateItem(ctx context.Context, in *dynamodb.UpdateItemInput, o ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error) {
	if !l.match(in) {
		return l.API.UpdateItem(ctx, in, o...)
	}
	if _, err := l.API.UpdateItem(context.Background(), in, o...); err != nil {
		return nil, err
	}
	return nil, fmt.Errorf("lost response: %w", context.DeadlineExceeded)
}

// W21, the drain racing a Register. A node lost its registration (it lapsed during a freeze) and
// its lifecycle re-registered — but that Register's response was lost, so the lifecycle still
// holds the old epoch while the store holds a new, LIVE one. The drain then deregisters the old
// epoch. That must fail loudly (ErrNotRegistered: the drain did not happen), not return nil while
// the node stays placeable as it exits. The refusal carries the registration at this process's
// own address, so the documented recovery — Deregister the epoch it names, no Register — drains it.
func TestDrainLosingARaceWithALandedRegisterFailsLoudly(t *testing.T) {
	e := newEnv(t)
	table := e.newTable(t)
	healthy := e.on(table)
	old, err := healthy.Register(t.Context(), nodeA, t0, ttl)
	if err != nil {
		t.Fatalf("Register: %v", err)
	}

	flaky := dynamo.New(&lostResponse{API: e.client, match: func(in *dynamodb.UpdateItemInput) bool {
		return strings.Contains(aws.ToString(in.UpdateExpression), "if_not_exists")
	}}, table, dynamo.WithCallTimeout(functionalTimeout))
	lapsed := t0.Add(ttl + time.Second)
	if _, err := flaky.Register(t.Context(), nodeA, lapsed, ttl); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Register with a lost response = %v, want a timeout", err)
	}
	if v, err := healthy.View(t.Context(), lapsed); err != nil || v.Len() != 1 {
		t.Fatalf("the lost Register did land: View = (%v, %v), want node-a live", v.Nodes(), err)
	}

	err = healthy.Deregister(t.Context(), nodeA.ID, old, lapsed.Add(time.Second))
	var se *membership.SupersededError
	if !errors.As(err, &se) || se.Current.Node.Addr != nodeA.Addr || se.Current.Epoch <= old || !se.MayReclaim(nodeA.Addr, lapsed) {
		t.Fatalf("Deregister of the epoch the lifecycle still holds = %v, want a *SupersededError naming this process's own landed epoch", err)
	}
	if v, err := healthy.View(t.Context(), lapsed.Add(time.Second)); err != nil || v.Len() != 1 {
		t.Fatalf("after the refused drain: View = (%v, %v), want node-a still live (so the drain must not count as done)", v.Nodes(), err)
	}

	if err := healthy.Deregister(t.Context(), nodeA.ID, se.Current.Epoch, lapsed.Add(time.Second)); err != nil {
		t.Fatalf("recovery Deregister: %v", err)
	}
	if v, err := healthy.View(t.Context(), lapsed.Add(time.Second)); err != nil || v.Len() != 0 {
		t.Fatalf("after the recovery drain: View = (%v, %v), want empty and no error", v.Nodes(), err)
	}
}

// W26/W27: node ids are configuration, not client input, but they go into a key. Odd-but-legal ids
// must round-trip exactly; an id over DynamoDB's 2048-byte partition-key limit must fail loudly
// (an error, not ErrInvalidNode's silent drop and not ErrNotRegistered); and malformed rows that
// somehow reach the table must be skipped, not take the whole view down.
func TestOddNodeIDsAndMalformedRows(t *testing.T) {
	e := newEnv(t)
	r, table := e.registry(t)
	ctx := t.Context()

	odd := []string{"node\x00with-nul", "nöde-🚀-ユニコード", "  spaced  ", strings.Repeat("x", 2048)}
	for i, id := range odd {
		n := membership.Node{ID: id, Addr: fmt.Sprintf("10.4.0.%d:7001", i)}
		epoch, err := r.Register(ctx, n, t0, ttl)
		if err != nil {
			t.Fatalf("Register(%q…): %v", id[:min(len(id), 16)], err)
		}
		if err := r.Heartbeat(ctx, id, epoch, t0, ttl); err != nil {
			t.Fatalf("Heartbeat(%q…): %v", id[:min(len(id), 16)], err)
		}
	}
	v, err := r.View(ctx, t0)
	if err != nil || v.Len() != len(odd) {
		t.Fatalf("View = (%d nodes, %v), want all %d odd ids", v.Len(), err, len(odd))
	}
	seen := map[string]bool{}
	for _, n := range v.Nodes() {
		seen[n.ID] = true
	}
	for _, id := range odd {
		if !seen[id] {
			t.Errorf("id %q did not round-trip", id[:min(len(id), 16)])
		}
	}

	tooLong := strings.Repeat("y", 2049)
	if _, err := r.Register(ctx, membership.Node{ID: tooLong, Addr: "10.4.1.1:7001"}, t0, ttl); err == nil ||
		errors.Is(err, membership.ErrInvalidNode) {
		t.Errorf("Register of a 2049-byte id = %v, want a store error", err)
	}
	if err := r.Heartbeat(ctx, tooLong, 1, t0, ttl); err == nil || errors.Is(err, membership.ErrNotRegistered) {
		t.Errorf("Heartbeat of a 2049-byte id = %v, want a store error, not ErrNotRegistered", err)
	}
	if err := r.Deregister(ctx, tooLong, 1, t0); err == nil {
		t.Errorf("Deregister of a 2049-byte id = nil, want a store error")
	}

	// Rows no registry wrote: missing fields, wrong types, an unparseable epoch.
	for i, item := range []map[string]types.AttributeValue{
		{"node_id": s("bad-no-addr"), "expiry_ms": n(t0.UnixMilli() + 60_000), "epoch": n(1)},
		{"node_id": s("bad-addr-type"), "addr": n(7), "expiry_ms": n(t0.UnixMilli() + 60_000), "epoch": n(1)},
		{"node_id": s("bad-no-expiry"), "addr": s("10.4.2.1:7001"), "epoch": n(1)},
		{"node_id": s("bad-neg-epoch"), "addr": s("10.4.2.2:7001"), "expiry_ms": n(t0.UnixMilli() + 60_000), "epoch": n(-1)},
		{"node_id": s("bad-empty-addr"), "addr": s(""), "expiry_ms": n(t0.UnixMilli() + 60_000), "epoch": n(1)},
	} {
		if _, err := e.client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(table), Item: item}); err != nil {
			t.Fatalf("PutItem malformed row %d: %v", i, err)
		}
	}
	v, err = r.View(ctx, t0)
	if err != nil || v.Len() != len(odd) {
		t.Fatalf("View with malformed rows present = (%d nodes, %v), want the %d good ones and no error", v.Len(), err, len(odd))
	}
}

// render prints an item's scalar attributes in key order, for comparing two reads of one row.
func render(item map[string]types.AttributeValue) string {
	keys := make([]string, 0, len(item))
	for k := range item {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	var b strings.Builder
	for _, k := range keys {
		switch v := item[k].(type) {
		case *types.AttributeValueMemberS:
			fmt.Fprintf(&b, "%s=S:%q ", k, v.Value)
		case *types.AttributeValueMemberN:
			fmt.Fprintf(&b, "%s=N:%s ", k, v.Value)
		case *types.AttributeValueMemberBOOL:
			fmt.Fprintf(&b, "%s=BOOL:%t ", k, v.Value)
		default:
			fmt.Fprintf(&b, "%s=%T ", k, v)
		}
	}
	return b.String()
}

func s(v string) types.AttributeValue { return &types.AttributeValueMemberS{Value: v} }
func n(v int64) types.AttributeValue {
	return &types.AttributeValueMemberN{Value: strconv.FormatInt(v, 10)}
}

// deadlineSpy records whether every call it forwards carries a deadline within the bound, and
// whether Scans ask for strong consistency.
type deadlineSpy struct {
	dynamo.API
	bound time.Duration

	mu           sync.Mutex
	violations   []string
	inconsistent bool
}

func (d *deadlineSpy) check(ctx context.Context, op string) {
	dl, ok := ctx.Deadline()
	d.mu.Lock()
	defer d.mu.Unlock()
	if !ok || time.Until(dl) > d.bound {
		d.violations = append(d.violations, op)
	}
}

func (d *deadlineSpy) UpdateItem(ctx context.Context, in *dynamodb.UpdateItemInput, o ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error) {
	d.check(ctx, "UpdateItem")
	return d.API.UpdateItem(ctx, in, o...)
}

func (d *deadlineSpy) Scan(ctx context.Context, in *dynamodb.ScanInput, o ...func(*dynamodb.Options)) (*dynamodb.ScanOutput, error) {
	d.check(ctx, "Scan")
	if !aws.ToBool(in.ConsistentRead) {
		d.mu.Lock()
		d.inconsistent = true
		d.mu.Unlock()
	}
	return d.API.Scan(ctx, in, o...)
}

// Requirement shared with coord: every call is bounded, even when the caller's ctx has no
// deadline at all. And the View's Scan is strongly consistent — DynamoDB Local is always
// consistent, so only the request itself can show this.
func TestEveryCallIsBoundedAndViewIsConsistent(t *testing.T) {
	e := newEnv(t)
	table := e.newTable(t)
	spy := &deadlineSpy{API: e.client, bound: functionalTimeout}
	r := dynamo.New(spy, table, dynamo.WithCallTimeout(functionalTimeout), dynamo.WithPageSize(1))
	ctx := context.Background() // no deadline of its own

	epoch, err := r.Register(ctx, nodeA, t0, ttl)
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	_, _ = r.Register(ctx, nodeB, t0, ttl)
	if err := r.Heartbeat(ctx, nodeA.ID, epoch, t0, ttl); err != nil {
		t.Fatalf("Heartbeat: %v", err)
	}
	if _, err := r.View(ctx, t0); err != nil {
		t.Fatalf("View: %v", err)
	}
	if err := r.Deregister(ctx, nodeA.ID, epoch, t0); err != nil {
		t.Fatalf("Deregister: %v", err)
	}
	if len(spy.violations) > 0 {
		t.Errorf("calls without a deadline within the call timeout: %v", spy.violations)
	}
	if spy.inconsistent {
		t.Errorf("View issued an eventually consistent Scan")
	}
}

// Calls abandoned at their timeout must not leave goroutines behind: a long class runs a heartbeat
// every couple of seconds for hours, and a brownout makes every one of them time out.
func TestTimedOutCallsDoNotLeakGoroutines(t *testing.T) {
	e := newEnv(t)
	setup, table := e.registry(t)
	r := dynamo.New(e.client, table, dynamo.WithCallTimeout(20*time.Millisecond))
	epoch, err := setup.Register(t.Context(), nodeA, t0, ttl)
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	e.faults.base.CloseIdleConnections()
	runtime.GC()
	before := runtime.NumGoroutine()

	e.faults.set("delay", "", time.Minute)
	for i := range 100 {
		_ = r.Heartbeat(t.Context(), nodeA.ID, epoch, t0.Add(time.Duration(i)*time.Millisecond), ttl)
		_, _ = r.View(t.Context(), t0)
	}
	e.faults.set("", "", 0)

	deadline := time.Now().Add(5 * time.Second)
	for {
		e.faults.base.CloseIdleConnections()
		after := runtime.NumGoroutine()
		if after <= before+2 {
			return
		}
		if time.Now().After(deadline) {
			buf := make([]byte, 1<<16)
			t.Fatalf("goroutines: %d before, %d after 200 timed-out calls\n%s", before, after, buf[:runtime.Stack(buf, true)])
		}
		time.Sleep(50 * time.Millisecond)
	}
}
