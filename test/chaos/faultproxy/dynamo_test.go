package faultproxy

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"

	"github.com/SamarthParnami/aether/test/chaos/testenv"
)

// fakeDynamo answers every request 200 with the operation name and counts what reached it.
type fakeDynamo struct {
	srv  *httptest.Server
	mu   sync.Mutex
	hits map[string]int
	host string // Host header of the last request
	enc  string // Accept-Encoding header of the last request
}

func newFakeDynamo(t *testing.T) *fakeDynamo {
	t.Helper()
	f := &fakeDynamo{hits: map[string]int{}}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		op := operation(r)
		f.mu.Lock()
		f.hits[op]++
		f.host = r.Host
		f.enc = r.Header.Get("Accept-Encoding")
		f.mu.Unlock()
		w.Header().Set("Content-Type", "application/x-amz-json-1.0")
		_, _ = fmt.Fprintf(w, `{"op":%q}`, op)
	}))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeDynamo) count(op string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.hits[op]
}

func newDynamo(t *testing.T, target string, seed uint64) *DynamoProxy {
	t.Helper()
	p, err := NewDynamo(t.Name(), "127.0.0.1:0", target, NewRand(seed))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	return p
}

// rawCall sends one DynamoDB-JSON request for op and returns status and body (err on transport
// failure).
func rawCall(ctx context.Context, url, op string) (int, string, error) {
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, url, strings.NewReader(`{}`))
	req.Header.Set("X-Amz-Target", "DynamoDB_20120810."+op)
	req.Header.Set("Content-Type", "application/x-amz-json-1.0")
	resp, err := (&http.Client{Transport: &http.Transport{DisableKeepAlives: true}}).Do(req)
	if err != nil {
		return 0, "", err
	}
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b), err
}

func TestDynamoPassThrough(t *testing.T) {
	noLeak(t)
	f := newFakeDynamo(t)
	p := newDynamo(t, f.srv.URL, 1)
	code, body, err := rawCall(context.Background(), p.URL(), "Query")
	if err != nil || code != 200 || body != `{"op":"Query"}` {
		t.Fatalf("pass-through: %d %q %v", code, body, err)
	}
	f.mu.Lock()
	host := f.host
	f.mu.Unlock()
	if want := strings.TrimPrefix(p.URL(), "http://"); host != want {
		t.Fatalf("upstream saw Host %q, want the signed %q", host, want)
	}
}

// The proxy relays the client's request as it came: its transport must not add the Accept-Encoding
// (and transparent gunzip) Go's http.Transport adds by default.
func TestDynamoAddsNoAcceptEncoding(t *testing.T) {
	noLeak(t)
	f := newFakeDynamo(t)
	p := newDynamo(t, f.srv.URL, 1)
	req, _ := http.NewRequest(http.MethodPost, p.URL(), strings.NewReader(`{}`))
	req.Header.Set("X-Amz-Target", "DynamoDB_20120810.GetItem")
	tr := &http.Transport{DisableCompression: true} // the client itself asks for no encoding
	defer tr.CloseIdleConnections()
	resp, err := (&http.Client{Transport: tr}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	f.mu.Lock()
	enc := f.enc
	f.mu.Unlock()
	if enc != "" {
		t.Fatalf("upstream saw Accept-Encoding %q; the client sent none", enc)
	}
}

func TestDynamoFaultShapes(t *testing.T) {
	noLeak(t)
	f := newFakeDynamo(t)
	cases := []struct {
		fault  Fault
		status int
		typ    string
	}{
		{Throttle, 400, "ProvisionedThroughputExceededException"},
		{InternalError, 500, "InternalServerError"},
		{Unavailable, 503, "ServiceUnavailable"},
	}
	for _, tc := range cases {
		t.Run(tc.fault.String(), func(t *testing.T) {
			p := newDynamo(t, f.srv.URL, 1)
			p.AddRule(Rule{Prob: 1, Fault: tc.fault})
			code, body, err := rawCall(context.Background(), p.URL(), "GetItem")
			if err != nil {
				t.Fatal(err)
			}
			want := fmt.Sprintf(`"__type":"com.amazonaws.dynamodb.v20120810#%s"`, tc.typ)
			if code != tc.status || !strings.Contains(body, want) {
				t.Fatalf("got %d %s, want %d with %s", code, body, tc.status, want)
			}
		})
	}
	if n := f.count("GetItem"); n != 0 {
		t.Fatalf("%d faulted requests reached DynamoDB, want 0 (faults are injected before forwarding)", n)
	}
}

func TestDynamoResetAndHang(t *testing.T) {
	noLeak(t)
	f := newFakeDynamo(t)
	p := newDynamo(t, f.srv.URL, 1)
	p.AddRule(Rule{Ops: []string{"PutItem"}, Prob: 1, Fault: Reset})
	p.AddRule(Rule{Ops: []string{"GetItem"}, Prob: 1, Fault: Hang})

	if _, _, err := rawCall(context.Background(), p.URL(), "PutItem"); err == nil {
		t.Fatal("Reset: request succeeded")
	}
	start := time.Now() // before the deadline starts, so the lower bound below cannot undercount
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	if _, _, err := rawCall(ctx, p.URL(), "GetItem"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Hang: err = %v, want the client's deadline", err)
	}
	if d := time.Since(start); d < 140*time.Millisecond {
		t.Fatalf("Hang returned after %s, before the client gave up", d)
	}
	// The hang ends with the client's request, not only at Close: a proxy that held every
	// abandoned request until Close would pile up goroutines through a long scenario.
	eventually(t, soon, "the hung handler to return once its client gave up", func() bool {
		return goroutinesIn("faultproxy.(*DynamoProxy).inject") == 0
	})
	st := p.Stats()
	if st["PutItem"].Faults[Reset] != 1 || st["GetItem"].Faults[Hang] != 1 {
		t.Fatalf("stats = %+v", st)
	}
}

func TestDynamoRefuseWritesOnlyTouchesWrites(t *testing.T) {
	noLeak(t)
	f := newFakeDynamo(t)
	p := newDynamo(t, f.srv.URL, 1)
	p.RefuseWrites(InternalError)
	for _, op := range WriteOps {
		if code, _, err := rawCall(context.Background(), p.URL(), op); err != nil || code != 500 {
			t.Fatalf("%s: %d %v, want refused with 500", op, code, err)
		}
	}
	for _, op := range []string{"GetItem", "Query", "Scan", "DescribeTable"} {
		if code, _, err := rawCall(context.Background(), p.URL(), op); err != nil || code != 200 {
			t.Fatalf("read %s: %d %v, want it forwarded", op, code, err)
		}
	}
	for _, op := range WriteOps {
		if n := f.count(op); n != 0 {
			t.Fatalf("refused %s reached DynamoDB %d times", op, n)
		}
	}
}

// After=true is the ambiguous write: DynamoDB applied it, the caller sees a failure.
func TestDynamoAfterForwardsThenFails(t *testing.T) {
	noLeak(t)
	f := newFakeDynamo(t)
	p := newDynamo(t, f.srv.URL, 1)
	p.AddRule(Rule{Ops: []string{"PutItem"}, Prob: 1, Fault: InternalError, After: true})
	if code, _, err := rawCall(context.Background(), p.URL(), "PutItem"); err != nil || code != 500 {
		t.Fatalf("got %d %v, want 500", code, err)
	}
	if f.count("PutItem") != 1 {
		t.Fatal("After fault did not forward the write first")
	}
	if st := p.Stats()["PutItem"]; st.Ambiguous != 1 || st.Forwarded != 1 {
		t.Fatalf("stats = %+v", st)
	}
}

func TestDynamoLatencyAndBlackhole(t *testing.T) {
	noLeak(t)
	f := newFakeDynamo(t)
	p := newDynamo(t, f.srv.URL, 1)
	p.SetLatency(100*time.Millisecond, 0)
	start := time.Now()
	if _, _, err := rawCall(context.Background(), p.URL(), "GetItem"); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(start); d < 100*time.Millisecond {
		t.Fatalf("call took %s with 100ms latency", d)
	}

	p.Clear()
	p.Blackhole()
	res := make(chan error, 1)
	go func() {
		_, _, err := rawCall(context.Background(), p.URL(), "PutItem")
		res <- err
	}()
	time.Sleep(150 * time.Millisecond)
	if n := f.count("PutItem"); n != 0 {
		t.Fatal("request crossed a blackhole")
	}
	select {
	case err := <-res:
		t.Fatalf("request returned during a blackhole: %v", err)
	default:
	}
	p.Heal()
	if err := <-res; err != nil {
		t.Fatalf("held request after Heal: %v", err)
	}
	if f.count("PutItem") != 1 {
		t.Fatal("held request was not forwarded on Heal")
	}
}

// Same seed, same request order ⇒ the same requests are faulted: a scenario replays from its seed.
func TestDynamoDecisionsReplayFromSeed(t *testing.T) {
	noLeak(t)
	f := newFakeDynamo(t)
	run := func(seed uint64) string {
		p, err := NewDynamo("replay", "127.0.0.1:0", f.srv.URL, NewRand(seed))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = p.Close() }()
		p.AddRule(Rule{Ops: WriteOps, Prob: 0.3, Fault: Throttle})
		p.AddRule(Rule{Prob: 0.2, Fault: InternalError})
		var b strings.Builder
		for i := range 100 {
			op := []string{"PutItem", "Query"}[i%2]
			code, _, err := rawCall(context.Background(), p.URL(), op)
			if err != nil {
				t.Fatal(err)
			}
			fmt.Fprintf(&b, "%d,", code)
		}
		return b.String()
	}
	a, b, c := run(7), run(7), run(8)
	if a != b {
		t.Fatal("same seed produced different fault decisions")
	}
	if a == c {
		t.Fatal("different seeds produced identical fault decisions")
	}
	if !strings.Contains(a, "400") || !strings.Contains(a, "500") || !strings.Contains(a, "200") {
		t.Fatalf("decisions did not mix outcomes: %s", a)
	}
}

func TestDynamoCloseEndsHungRequests(t *testing.T) {
	noLeak(t)
	f := newFakeDynamo(t)
	p, err := NewDynamo("close", "127.0.0.1:0", f.srv.URL, NewRand(1))
	if err != nil {
		t.Fatal(err)
	}
	p.AddRule(Rule{Prob: 1, Fault: Hang})
	var returned atomic.Bool
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _, _ = rawCall(context.Background(), p.URL(), "GetItem")
		returned.Store(true)
	}()
	time.Sleep(50 * time.Millisecond)
	closed := make(chan struct{})
	go func() { _ = p.Close(); close(closed) }()
	select {
	case <-closed:
	case <-time.After(soon):
		t.Fatal("Close blocked on a hung request")
	}
	<-done
	if !returned.Load() {
		t.Fatal("hung request never returned")
	}
}

// Against real DynamoDB Local with the real AWS SDK: the SDK must classify each injected fault the
// way it would classify DynamoDB's own, or an adapter under test would see a different failure
// from the one the scenario meant to inject.
func TestDynamoAgainstDynamoDBLocalWithSDK(t *testing.T) {
	endpoint := testenv.DynamoDB(t)
	noLeak(t)
	p := newDynamo(t, endpoint, 1)
	ctx := context.Background()
	tr := &http.Transport{}
	t.Cleanup(tr.CloseIdleConnections)
	client := func(base string) *dynamodb.Client {
		return dynamodb.New(dynamodb.Options{
			Region:           "ap-south-1",
			BaseEndpoint:     aws.String(base),
			Credentials:      credentials.NewStaticCredentialsProvider("chaos", "chaos", ""),
			RetryMaxAttempts: 1, // observe each fault, not the SDK's retries of it
			HTTPClient:       &http.Client{Transport: tr},
		})
	}
	db := client(p.URL())
	// direct reads DynamoDB Local itself, so what a fault did to the table is checked without
	// trusting the proxy that injected it. Same key and region: CI's DynamoDB Local has no -sharedDb.
	direct := client(endpoint)
	table := fmt.Sprintf("faultproxy-%d", time.Now().UnixNano())
	_, err := db.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName:            aws.String(table),
		BillingMode:          types.BillingModePayPerRequest,
		AttributeDefinitions: []types.AttributeDefinition{{AttributeName: aws.String("k"), AttributeType: types.ScalarAttributeTypeS}},
		KeySchema:            []types.KeySchemaElement{{AttributeName: aws.String("k"), KeyType: types.KeyTypeHash}},
	})
	if err != nil {
		t.Fatalf("CreateTable through the proxy: %v", err)
	}
	put := func(k string) error {
		_, err := db.PutItem(ctx, &dynamodb.PutItemInput{
			TableName:           aws.String(table),
			Item:                map[string]types.AttributeValue{"k": &types.AttributeValueMemberS{Value: k}},
			ConditionExpression: aws.String("attribute_not_exists(k)"),
		})
		return err
	}
	existsVia := func(db *dynamodb.Client, k string) bool {
		out, err := db.GetItem(ctx, &dynamodb.GetItemInput{
			TableName:      aws.String(table),
			Key:            map[string]types.AttributeValue{"k": &types.AttributeValueMemberS{Value: k}},
			ConsistentRead: aws.Bool(true),
		})
		if err != nil {
			t.Fatalf("GetItem: %v", err)
		}
		return out.Item != nil
	}
	exists := func(k string) bool { return existsVia(direct, k) }

	if err := put("a"); err != nil {
		t.Fatalf("clean PutItem: %v", err)
	}

	p.Set(DynamoConfig{Rules: []Rule{{Ops: WriteOps, Prob: 1, Fault: Throttle}}})
	var thr *types.ProvisionedThroughputExceededException
	if err := put("b"); !errors.As(err, &thr) {
		t.Fatalf("throttled PutItem: %v, want ProvisionedThroughputExceededException", err)
	}
	if exists("b") {
		t.Fatal("throttled write was applied")
	}
	if existsVia(db, "b") || !existsVia(db, "a") { // reads still pass the proxy while writes are refused
		t.Fatal("a read through the write-throttling proxy saw the wrong table")
	}

	p.Set(DynamoConfig{Rules: []Rule{{Ops: []string{"PutItem"}, Prob: 1, Fault: InternalError, After: true}}})
	var ise *types.InternalServerError
	if err := put("c"); !errors.As(err, &ise) {
		t.Fatalf("ambiguous PutItem: %v, want InternalServerError", err)
	}
	if !exists("c") {
		t.Fatal("ambiguous write was not applied before the injected failure")
	}
	p.Clear()
	var ccf *types.ConditionalCheckFailedException
	if err := put("c"); !errors.As(err, &ccf) { // the retry of an ambiguous write finds its own write
		t.Fatalf("retry of the ambiguous write: %v, want ConditionalCheckFailedException", err)
	}

	p.Set(DynamoConfig{Rules: []Rule{{Prob: 1, Fault: Unavailable}}})
	var api smithy.APIError
	if err := put("d"); !errors.As(err, &api) || api.ErrorCode() != "ServiceUnavailable" {
		t.Fatalf("unavailable: %v", err)
	}

	p.Set(DynamoConfig{Rules: []Rule{{Prob: 1, Fault: Reset}}})
	if err := put("e"); err == nil {
		t.Fatal("reset PutItem succeeded")
	}

	p.Clear()
	p.Blackhole()
	tctx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	_, err = db.GetItem(tctx, &dynamodb.GetItemInput{
		TableName: aws.String(table),
		Key:       map[string]types.AttributeValue{"k": &types.AttributeValueMemberS{Value: "a"}},
	})
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("GetItem across a blackhole: %v, want a timeout", err)
	}
	p.Heal()
	if !existsVia(db, "a") {
		t.Fatal("after Heal: item a missing through the proxy")
	}
}

func TestStreamKeyNamesTheAddressedPartition(t *testing.T) {
	for _, tc := range []struct{ op, body, want string }{
		{"PutItem", `{"TableName":"aether-log","Item":{"room_id":{"S":"r1"},"room_seq":{"N":"7"}}}`, "PutItem/aether-log/room_id=r1"},
		{"UpdateItem", `{"TableName":"aether-leases","Key":{"room_id":{"S":"r2"}}}`, "UpdateItem/aether-leases/room_id=r2"},
		{"PutItem", `{"TableName":"aether-members","Item":{"node_id":{"S":"n1"}}}`, "PutItem/aether-members/node_id=n1"},
		{"TransactWriteItems", `{"TransactItems":[{"Put":{"TableName":"aether-log","Item":{"room_id":{"S":"r3"}}}}]}`, "TransactWriteItems/aether-log/room_id=r3"},
		{"Query", `{"TableName":"aether-log","ExpressionAttributeValues":{":s":{"N":"4"},":r":{"S":"r4"}}}`, "Query/aether-log/:r=r4"},
		{"Scan", `{"TableName":"aether-members"}`, "Scan/aether-members/"},
		{"PutItem", `not json`, "PutItem//"},
	} {
		if got := StreamKey(tc.op, []byte(tc.body)); got != tc.want {
			t.Errorf("StreamKey(%s, %s) = %q, want %q", tc.op, tc.body, got, tc.want)
		}
	}
}

// Each room's requests meet the same faults for a seed however rooms interleave, so one room's
// append sequence replays even when other rooms' traffic arrives in a different order.
func TestDynamoKeyedStreamsReplayWhateverTheInterleaving(t *testing.T) {
	noLeak(t)
	f := newFakeDynamo(t)
	put := func(ctx context.Context, url, room string) int {
		body := `{"TableName":"aether-log","Item":{"room_id":{"S":"` + room + `"}}}`
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, url, strings.NewReader(body))
		req.Header.Set("X-Amz-Target", "DynamoDB_20120810.PutItem")
		req.Header.Set("Content-Type", "application/x-amz-json-1.0")
		resp, err := (&http.Client{Transport: &http.Transport{DisableKeepAlives: true}}).Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		return resp.StatusCode
	}
	run := func(order []string) map[string][]int {
		p, err := NewDynamo("keyed", "127.0.0.1:0", f.srv.URL, NewRand(3))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = p.Close() }()
		p.AddRule(Rule{Ops: WriteOps, Prob: 0.4, Fault: Throttle})
		out := map[string][]int{}
		for _, room := range order {
			out[room] = append(out[room], put(context.Background(), p.URL(), room))
		}
		return out
	}
	var grouped, interleaved []string
	for i := range 30 {
		grouped = append(grouped, "a")
		interleaved = append(interleaved, []string{"a", "b"}[i%2], []string{"b", "a"}[i%2])
	}
	for range 30 {
		grouped = append(grouped, "b")
	}
	g, il := run(grouped), run(interleaved)
	for _, room := range []string{"a", "b"} {
		if !slices.Equal(g[room], il[room]) {
			t.Fatalf("room %s's faults changed with the interleaving:\n%v\n%v", room, g[room], il[room])
		}
		if !slices.Contains(g[room], 400) || !slices.Contains(g[room], 200) {
			t.Fatalf("room %s: outcomes did not mix: %v", room, g[room])
		}
	}
	if slices.Equal(g["a"], g["b"]) {
		t.Fatal("two rooms drew the same faults")
	}
}
