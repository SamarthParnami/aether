package dynamo_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/SamarthParnami/aether/go/internal/testinfra"
)

// --- clients and tables against DynamoDB Local ---------------------------------------------------

type clientOpt func(*dynamodb.Options)

// newClient returns a DynamoDB client for endpoint with its own HTTP transport (so tests can model
// separate nodes and close idle connections when counting goroutines). Credentials are static
// placeholders: DynamoDB Local accepts any.
func newClient(t *testing.T, endpoint string, opts ...clientOpt) (*dynamodb.Client, *http.Transport) {
	t.Helper()
	tr := &http.Transport{
		DialContext:         (&net.Dialer{Timeout: 2 * time.Second}).DialContext,
		MaxIdleConnsPerHost: 64,
		IdleConnTimeout:     30 * time.Second,
	}
	t.Cleanup(tr.CloseIdleConnections)
	o := dynamodb.Options{
		Region:       "us-east-1",
		BaseEndpoint: aws.String(endpoint),
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: "test", SecretAccessKey: "test", Source: "test"}, nil
		}),
		HTTPClient: &http.Client{Transport: tr},
	}
	for _, f := range opts {
		f(&o)
	}
	return dynamodb.New(o), tr
}

func noRetries(o *dynamodb.Options) { o.RetryMaxAttempts = 1 }

var (
	tableSeq   atomic.Int64
	notNameish = regexp.MustCompile(`[^a-zA-Z0-9_.-]+`)
)

// newTable creates a fresh lease table (partition key room_id) and deletes it when the test ends.
// Names carry the pid and a sequence number, so packages sharing one DynamoDB Local in CI cannot
// collide.
func newTable(t *testing.T, api *dynamodb.Client) string {
	t.Helper()
	name := notNameish.ReplaceAllString(t.Name(), "_")
	if len(name) > 150 {
		name = name[len(name)-150:]
	}
	name = fmt.Sprintf("coord-%d-%d-%s", os.Getpid(), tableSeq.Add(1), name)

	// No deadline of its own: how fast a loaded DynamoDB Local creates a table is not what any test
	// here is about, and a fixed budget only turns a slow machine into a failure. A store that never
	// answers still fails the run, at the package -timeout.
	ctx := context.Background()
	_, err := api.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName:            aws.String(name),
		BillingMode:          types.BillingModePayPerRequest,
		AttributeDefinitions: []types.AttributeDefinition{{AttributeName: aws.String("room_id"), AttributeType: types.ScalarAttributeTypeS}},
		KeySchema:            []types.KeySchemaElement{{AttributeName: aws.String("room_id"), KeyType: types.KeyTypeHash}},
	})
	if err != nil {
		t.Fatalf("CreateTable %s: %v", name, err)
	}
	if err := dynamodb.NewTableExistsWaiter(api).Wait(ctx, &dynamodb.DescribeTableInput{TableName: aws.String(name)}, time.Hour); err != nil {
		t.Fatalf("waiting for table %s: %v", name, err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, _ = api.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String(name)})
	})
	return name
}

// local returns a client and a fresh table on the DynamoDB Local the environment names, or skips
// (locally) / fails (CI) per testinfra.
func local(t *testing.T) (*dynamodb.Client, string, string) {
	t.Helper()
	ep := testinfra.DynamoDBEndpoint(t)
	c, _ := newClient(t, ep)
	return c, newTable(t, c), ep
}

// rawItem reads an item with a strongly consistent GetItem, bypassing the adapter.
func rawItem(t *testing.T, api *dynamodb.Client, table, roomID string) map[string]types.AttributeValue {
	t.Helper()
	out, err := api.GetItem(context.Background(), &dynamodb.GetItemInput{
		TableName:      aws.String(table),
		Key:            map[string]types.AttributeValue{"room_id": &types.AttributeValueMemberS{Value: roomID}},
		ConsistentRead: aws.Bool(true),
	})
	if err != nil {
		t.Fatalf("raw GetItem %q: %v", roomID, err)
	}
	return out.Item
}

// --- an HTTP fault proxy in front of DynamoDB Local ----------------------------------------------

// fault is what the proxy does to one request.
type fault int

const (
	pass         fault = iota // forward unchanged
	throttle                  // answer 400 ThrottlingException; the request never reaches the store
	serverError               // answer 500 InternalServerError; never reaches the store
	hang                      // no answer until the client gives up (or 10s, then a 500): a partition
	applyAndDrop              // forward, let the store APPLY it, then cut the connection: response lost
	garbage                   // answer 200 with an unparseable body
)

func (f fault) String() string {
	return [...]string{"pass", "throttle", "serverError", "hang", "applyAndDrop", "garbage"}[f]
}

// faultProxy sits between the SDK and DynamoDB Local and applies faults at the HTTP layer, so the
// real SDK — its retryer, its deserializers, its deadline handling — is what the adapter sees.
type faultProxy struct {
	t      *testing.T
	srv    *httptest.Server
	target *url.URL
	fwd    *http.Client

	mu          sync.Mutex
	choose      func(op, body string) fault // decides per request; nil = pass
	held        []heldRequest
	holdIf      func(op, body string) bool // requests matching this are parked until releaseHeld
	heldChanged chan struct{}              // closed (and replaced) each time a request is parked

	counts sync.Map // fault -> *atomic.Int64
}

type heldRequest struct {
	header http.Header
	body   []byte
}

func newFaultProxy(t *testing.T, endpoint string) *faultProxy {
	t.Helper()
	u, err := url.Parse(endpoint)
	if err != nil {
		t.Fatalf("parse %q: %v", endpoint, err)
	}
	tr := &http.Transport{MaxIdleConnsPerHost: 64}
	t.Cleanup(tr.CloseIdleConnections)
	// No client Timeout: a forwarded request lives exactly as long as the inbound request it serves
	// (forward is given r.Context()), so the SENDER's budget is what bounds it, as on a real network.
	p := &faultProxy{t: t, target: u, fwd: &http.Client{Transport: tr}, heldChanged: make(chan struct{})}
	p.srv = httptest.NewServer(http.HandlerFunc(p.serve))
	t.Cleanup(p.srv.Close)
	return p
}

func (p *faultProxy) URL() string { return p.srv.URL }

func (p *faultProxy) set(choose func(op, body string) fault) {
	p.mu.Lock()
	p.choose = choose
	p.mu.Unlock()
}

func (p *faultProxy) always(f fault) { p.set(func(string, string) fault { return f }) }

func (p *faultProxy) count(f fault) int64 {
	v, _ := p.counts.LoadOrStore(f, new(atomic.Int64))
	return v.(*atomic.Int64).Load()
}

func (p *faultProxy) serve(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	op := strings.TrimPrefix(r.Header.Get("X-Amz-Target"), "DynamoDB_20120810.")

	p.mu.Lock()
	if p.holdIf != nil && p.holdIf(op, string(body)) {
		h := heldRequest{header: r.Header.Clone(), body: body}
		p.held = append(p.held, h)
		close(p.heldChanged)
		p.heldChanged = make(chan struct{})
		p.mu.Unlock()
		// The sender is left hanging: from its side the request is in flight, as a delayed packet is.
		<-r.Context().Done()
		return
	}
	f := pass
	if p.choose != nil {
		f = p.choose(op, string(body))
	}
	p.mu.Unlock()
	v, _ := p.counts.LoadOrStore(f, new(atomic.Int64))
	v.(*atomic.Int64).Add(1)

	switch f {
	case throttle:
		awsError(w, http.StatusBadRequest, "ThrottlingException", "Rate of requests exceeds the allowed throughput.")
	case serverError:
		awsError(w, http.StatusInternalServerError, "InternalServerError", "Internal server error")
	case hang:
		// Bounded, so an adapter that forgot its call timeout fails the test instead of hanging it.
		select {
		case <-r.Context().Done():
		case <-time.After(10 * time.Second):
			awsError(w, http.StatusInternalServerError, "InternalServerError", "hung request released")
		}
	case garbage:
		w.Header().Set("Content-Type", "application/x-amz-json-1.0")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"Attributes": {"owner": {"S": `))
	case applyAndDrop:
		resp, err := p.forward(r.Context(), r.Header, body)
		if err == nil {
			_ = resp.Body.Close()
		}
		hj, ok := w.(http.Hijacker)
		if !ok {
			p.t.Errorf("fault proxy: response writer cannot hijack")
			return
		}
		conn, _, err := hj.Hijack()
		if err == nil {
			_ = conn.Close() // the store applied it; the client never hears back
		}
	default:
		resp, err := p.forward(r.Context(), r.Header, body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		for k, vs := range resp.Header {
			for _, v := range vs {
				w.Header().Add(k, v)
			}
		}
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, resp.Body)
	}
}

func (p *faultProxy) forward(ctx context.Context, h http.Header, body []byte) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.target.String(), bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header = h.Clone()
	req.Host = p.target.Host
	return p.fwd.Do(req)
}

// releaseHeld delivers every parked request to the store NOW — after its sender has given up — and
// waits for the store's answers, which nobody reads. That is a delayed packet landing late.
func (p *faultProxy) releaseHeld() int {
	p.mu.Lock()
	held := p.held
	p.held, p.holdIf = nil, nil
	p.mu.Unlock()
	for _, h := range held {
		resp, err := p.forward(context.Background(), h.header, h.body)
		if err != nil {
			p.t.Fatalf("delivering a held request late: %v", err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}
	return len(held)
}

func (p *faultProxy) hold(match func(op, body string) bool) {
	p.mu.Lock()
	p.holdIf = match
	p.mu.Unlock()
}

func (p *faultProxy) heldCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.held)
}

// waitHeld blocks until at least n requests are parked. It waits on the proxy's own signal, not on
// a clock: a test that holds a request and then cancels its sender knows the request did reach the
// proxy, however slowly the machine got it there. (A request that never arrives hangs the test
// until the package -timeout, which reports where.)
func (p *faultProxy) waitHeld(n int) {
	for {
		p.mu.Lock()
		got, changed := len(p.held), p.heldChanged
		p.mu.Unlock()
		if got >= n {
			return
		}
		<-changed
	}
}

// inFlight starts call on its own goroutine with a context the test cancels, so a test can leave a
// request parked at the proxy (its sender still waiting, as for a delayed packet) and then make the
// sender give up at a moment of the test's choosing rather than when a timer fires.
func inFlight(call func(ctx context.Context) error) (cancel func() error) {
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- call(ctx) }()
	return func() error {
		stop()
		return <-done
	}
}

func awsError(w http.ResponseWriter, status int, code, msg string) {
	w.Header().Set("Content-Type", "application/x-amz-json-1.0")
	w.Header().Set("X-Amzn-ErrorType", code)
	w.WriteHeader(status)
	_, _ = fmt.Fprintf(w, `{"__type":"com.amazonaws.dynamodb.v20120810#%s","message":%q}`, code, msg)
}

// seeded returns a goroutine-safe random source. The seed comes from AETHER_TEST_SEED when set, so a
// failure the log reports can be re-run with the same fault sequence (concurrency still reorders
// requests, so the replay is of the dice, not of the schedule).
func seeded(t *testing.T) func(n int) int {
	t.Helper()
	seed := uint64(time.Now().UnixNano())
	if s := os.Getenv("AETHER_TEST_SEED"); s != "" {
		if _, err := fmt.Sscan(s, &seed); err != nil {
			t.Fatalf("AETHER_TEST_SEED=%q: %v", s, err)
		}
	}
	t.Logf("fault seed: AETHER_TEST_SEED=%d", seed)
	var mu sync.Mutex
	r := rand.New(rand.NewPCG(seed, 0x5eed))
	return func(n int) int {
		mu.Lock()
		defer mu.Unlock()
		return r.IntN(n)
	}
}

// --- per-attempt timing ----------------------------------------------------------------------------

// timing records every HTTP attempt a client makes, so a run that times out can show WHERE the time
// went: one attempt the store was slow to answer (DynamoDB Local busy, or the machine stalling it)
// or several attempts (SDK retries).
type timing struct {
	mu       sync.Mutex
	attempts int
	slowest  time.Duration
	slow     []attempt // attempts that took longer than slowAttempt
}

type attempt struct {
	at      time.Time
	target  string // X-Amz-Target, e.g. DynamoDB_20120810.UpdateItem
	room    string
	took    time.Duration
	outcome string
}

const slowAttempt = time.Second

var roomInBody = regexp.MustCompile(`"room_id":\{"S":"([^"]*)"\}`)

type timedTransport struct {
	next http.RoundTripper
	rec  *timing
}

func (tt timedTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	var room string
	if r.Body != nil {
		body, err := io.ReadAll(r.Body)
		_ = r.Body.Close()
		if err != nil {
			return nil, err
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		if m := roomInBody.FindSubmatch(body); m != nil {
			room = string(m[1])
		}
	}
	start := time.Now()
	resp, err := tt.next.RoundTrip(r)
	took := time.Since(start)
	outcome := "no response"
	switch {
	case err != nil:
		outcome = err.Error()
	case resp != nil:
		outcome = resp.Status
	}
	tt.rec.mu.Lock()
	tt.rec.attempts++
	tt.rec.slowest = max(tt.rec.slowest, took)
	if took > slowAttempt {
		tt.rec.slow = append(tt.rec.slow, attempt{start, r.Header.Get("X-Amz-Target"), room, took, outcome})
	}
	tt.rec.mu.Unlock()
	return resp, err
}

// timed makes a client record its attempts in rec, and report them when the test ends: a summary
// always, and every slow attempt (up to 50) when the test failed.
func timed(t *testing.T, rec *timing) clientOpt {
	t.Cleanup(func() {
		rec.mu.Lock()
		defer rec.mu.Unlock()
		t.Logf("store attempts: %d, slowest %s, %d over %s", rec.attempts, rec.slowest, len(rec.slow), slowAttempt)
		if !t.Failed() {
			return
		}
		for i, a := range rec.slow {
			if i == 50 {
				t.Logf("… %d more", len(rec.slow)-50)
				break
			}
			t.Logf("slow attempt at %s: %s room=%q took %s → %s",
				a.at.Format("15:04:05.000"), a.target, a.room, a.took, a.outcome)
		}
	})
	return func(o *dynamodb.Options) {
		hc, ok := o.HTTPClient.(*http.Client)
		if !ok {
			t.Fatalf("timed: HTTPClient is %T, want *http.Client", o.HTTPClient)
		}
		o.HTTPClient = &http.Client{Transport: timedTransport{hc.Transport, rec}}
	}
}
