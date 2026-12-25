package faultproxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"
)

// Fault is what a DynamoDB proxy rule does to a request it selects.
type Fault int

const (
	// Throttle answers HTTP 400 ProvisionedThroughputExceededException — what DynamoDB returns
	// when a partition is hot. SDKs retry it with backoff.
	Throttle Fault = iota + 1
	// InternalError answers HTTP 500 InternalServerError.
	InternalError
	// Unavailable answers HTTP 503 ServiceUnavailable.
	Unavailable
	// Reset aborts the HTTP connection with a TCP reset, no response at all.
	Reset
	// Hang never answers; the request ends only when the client gives up (its timeout).
	Hang
)

func (f Fault) String() string {
	switch f {
	case Throttle:
		return "throttle"
	case InternalError:
		return "internal-error"
	case Unavailable:
		return "unavailable"
	case Reset:
		return "reset"
	case Hang:
		return "hang"
	default:
		return fmt.Sprintf("fault(%d)", int(f))
	}
}

// WriteOps are the DynamoDB operations that change data. A rule with Ops: WriteOps "refuses
// writes" while reads keep working.
var WriteOps = []string{"PutItem", "UpdateItem", "DeleteItem", "TransactWriteItems", "BatchWriteItem"}

// Rule selects requests and injects a fault into them.
type Rule struct {
	// Ops are the operations (the X-Amz-Target suffix, e.g. "PutItem") the rule applies to.
	// Empty applies it to every operation.
	Ops []string
	// Prob is the chance a matching request is faulted.
	Prob float64
	// Fault is what happens to it.
	Fault Fault
	// After forwards the request to DynamoDB first and injects the fault into the RESPONSE: the
	// write may have been applied, but the caller cannot know. This is the ambiguous-write case
	// a conditional append has to survive (retry → ConditionalCheckFailed on its own write).
	After bool
}

// DynamoConfig is the full fault configuration of a DynamoProxy.
type DynamoConfig struct {
	// Latency + a uniform [0, Jitter] is added before each request is handled.
	Latency, Jitter time.Duration
	// Rules are tried in order; the first that matches the operation and wins its Prob draw is
	// applied. A request no rule selects is forwarded untouched.
	Rules []Rule
}

// DynamoProxy is an HTTP reverse proxy for DynamoDB (Local) that injects DynamoDB-shaped
// failures: slowness, throttling, server errors, resets, hangs, refused writes and ambiguous
// writes, plus a Blackhole partition. Point a node's AETHER_DYNAMODB_ENDPOINT at [DynamoProxy.URL].
//
// Requests are forwarded with their original Host header, so SigV4 signatures computed for the
// proxy's address are passed through unchanged (DynamoDB Local does not verify them).
//
// Replay: a request draws its decisions from a stream named after its operation, table and
// partition key (the room_id or node_id it addresses; see [StreamKey]) and how many such requests
// came before it. One room's appends therefore meet the same faults for a seed however they
// interleave with other rooms' traffic. Requests with no recognizable key share one stream per
// operation and table, which replays only if they arrive in the same order.
type DynamoProxy struct {
	name   string
	target *url.URL
	ln     net.Listener
	srv    *http.Server
	client *http.Client
	rng    *Rand
	hole   *gate
	done   chan struct{} // closed by Close: ends hung requests

	mu      sync.Mutex
	cfg     DynamoConfig
	stats   map[string]*OpStats
	keyUses map[string]int // StreamKey → requests seen with it
	closed  bool
}

// OpStats counts what happened to one operation's requests.
type OpStats struct {
	Requests  int           // requests received
	Forwarded int           // requests that reached DynamoDB (including After-faulted ones)
	Faults    map[Fault]int // requests faulted, by fault
	Ambiguous int           // of those, forwarded first (After): possibly applied
}

// NewDynamo starts a proxy on listen (e.g. "127.0.0.1:0") in front of the DynamoDB endpoint
// target (e.g. "http://127.0.0.1:8000"). name labels its fault decisions.
func NewDynamo(name, listen, target string, rng *Rand) (*DynamoProxy, error) {
	u, err := url.Parse(target)
	if err != nil || u.Host == "" {
		return nil, fmt.Errorf("faultproxy %s: target %q is not a URL with a host", name, target)
	}
	ln, err := net.Listen("tcp", listen)
	if err != nil {
		return nil, fmt.Errorf("faultproxy %s: listen: %w", name, err)
	}
	p := &DynamoProxy{
		name:   name,
		target: u,
		ln:     ln,
		// DisableCompression: the proxy relays bytes; it must not add an Accept-Encoding the
		// client never sent, or gunzip a body the client asked to receive compressed.
		client:  &http.Client{Transport: &http.Transport{Proxy: nil, MaxIdleConnsPerHost: 64, DisableCompression: true}},
		rng:     rng.Derive("dynamo/" + name),
		hole:    newGate(),
		done:    make(chan struct{}),
		stats:   map[string]*OpStats{},
		keyUses: map[string]int{},
	}
	p.srv = &http.Server{Handler: p, ReadHeaderTimeout: 10 * time.Second}
	go func() { _ = p.srv.Serve(ln) }()
	return p, nil
}

// URL is the endpoint to configure instead of DynamoDB's.
func (p *DynamoProxy) URL() string { return "http://" + p.ln.Addr().String() }

// Set replaces the whole fault configuration.
func (p *DynamoProxy) Set(cfg DynamoConfig) {
	cfg.Rules = slices.Clone(cfg.Rules)
	p.mu.Lock()
	defer p.mu.Unlock()
	p.cfg = cfg
}

// Config returns the current fault configuration.
func (p *DynamoProxy) Config() DynamoConfig {
	p.mu.Lock()
	defer p.mu.Unlock()
	c := p.cfg
	c.Rules = slices.Clone(c.Rules)
	return c
}

// SetLatency sets the added latency, keeping the rules.
func (p *DynamoProxy) SetLatency(base, jitter time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.cfg.Latency, p.cfg.Jitter = base, jitter
}

// AddRule appends a rule after the existing ones.
func (p *DynamoProxy) AddRule(r Rule) {
	r.Ops = slices.Clone(r.Ops)
	p.mu.Lock()
	defer p.mu.Unlock()
	p.cfg.Rules = append(p.cfg.Rules, r)
}

// RefuseWrites fails every write operation with f (reads keep working).
func (p *DynamoProxy) RefuseWrites(f Fault) { p.AddRule(Rule{Ops: WriteOps, Prob: 1, Fault: f}) }

// Blackhole holds every request (none reaches DynamoDB) until Heal or until its client gives up.
func (p *DynamoProxy) Blackhole() { p.hole.Close() }

// Heal ends a Blackhole; held requests are then forwarded. Rules and latency stay.
func (p *DynamoProxy) Heal() { p.hole.Open() }

// Clear returns the proxy to plain pass-through.
func (p *DynamoProxy) Clear() {
	p.Set(DynamoConfig{})
	p.Heal()
}

// Stats returns per-operation counters, keyed by operation name.
func (p *DynamoProxy) Stats() map[string]OpStats {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make(map[string]OpStats, len(p.stats))
	for op, s := range p.stats {
		c := *s
		c.Faults = make(map[Fault]int, len(s.Faults))
		for f, n := range s.Faults {
			c.Faults[f] = n
		}
		out[op] = c
	}
	return out
}

// Close stops the proxy, ending any held or hung request.
func (p *DynamoProxy) Close() error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	p.mu.Unlock()
	close(p.done)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := p.srv.Shutdown(ctx)
	if errors.Is(err, context.DeadlineExceeded) {
		err = p.srv.Close()
	}
	p.client.CloseIdleConnections()
	return err
}

// ServeHTTP implements http.Handler.
func (p *DynamoProxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	op := operation(r)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return // the client went away mid-request
	}

	// One locked section draws everything this request needs, so the decision stream depends
	// only on the order requests arrive in, not on how their handlers interleave afterwards.
	key := StreamKey(op, body)
	p.mu.Lock()
	st := p.statsFor(op)
	st.Requests++
	rng := p.rng.Derive(fmt.Sprintf("%s#%d", key, p.keyUses[key]))
	p.keyUses[key]++
	delay := p.cfg.Latency
	if p.cfg.Jitter > 0 {
		delay += rng.Between(0, p.cfg.Jitter)
	}
	var rule *Rule
	for i := range p.cfg.Rules {
		ru := &p.cfg.Rules[i]
		if (len(ru.Ops) == 0 || slices.Contains(ru.Ops, op)) && rng.Chance(ru.Prob) {
			c := *ru
			rule = &c
			break
		}
	}
	p.mu.Unlock()

	ctx, stop := mergeDone(r.Context(), p.done)
	defer stop()
	if !sleepCtx(ctx, delay) || !p.hole.Wait(ctx.Done()) {
		return
	}

	if rule == nil || rule.After {
		resp, err := p.forward(ctx, r, body)
		if err != nil {
			resetHTTP(w)
			return
		}
		p.count(op, func(s *OpStats) { s.Forwarded++ })
		if rule == nil {
			copyResponse(w, resp)
			return
		}
		p.count(op, func(s *OpStats) { s.Ambiguous++ })
	}
	p.count(op, func(s *OpStats) { s.Faults[rule.Fault]++ })
	p.inject(ctx, w, rule.Fault)
}

func (p *DynamoProxy) statsFor(op string) *OpStats {
	s := p.stats[op]
	if s == nil {
		s = &OpStats{Faults: map[Fault]int{}}
		p.stats[op] = s
	}
	return s
}

func (p *DynamoProxy) count(op string, f func(*OpStats)) {
	p.mu.Lock()
	defer p.mu.Unlock()
	f(p.statsFor(op))
}

type upstreamResponse struct {
	status int
	header http.Header
	body   []byte
}

func (p *DynamoProxy) forward(ctx context.Context, in *http.Request, body []byte) (*upstreamResponse, error) {
	u := *p.target
	u.Path = in.URL.Path
	u.RawQuery = in.URL.RawQuery
	out, err := http.NewRequestWithContext(ctx, in.Method, u.String(), bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	out.Header = in.Header.Clone()
	out.Host = in.Host // keep the signed Host
	resp, err := p.client.Do(out)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	return &upstreamResponse{status: resp.StatusCode, header: resp.Header, body: b}, nil
}

func copyResponse(w http.ResponseWriter, r *upstreamResponse) {
	for k, vs := range r.header {
		if strings.EqualFold(k, "Content-Length") || strings.EqualFold(k, "Connection") {
			continue
		}
		for _, v := range vs {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(r.status)
	_, _ = w.Write(r.body)
}

// DynamoDB's JSON error dialect (protocol awsJson1_0).
const dynamoErrPrefix = "com.amazonaws.dynamodb.v20120810#"

func (p *DynamoProxy) inject(ctx context.Context, w http.ResponseWriter, f Fault) {
	switch f {
	case Throttle:
		writeDynamoError(w, http.StatusBadRequest, "ProvisionedThroughputExceededException",
			"The level of configured provisioned throughput for the table was exceeded. "+
				"Consider increasing your provisioning level with the UpdateTable API.")
	case InternalError:
		writeDynamoError(w, http.StatusInternalServerError, "InternalServerError", "Internal server error")
	case Unavailable:
		writeDynamoError(w, http.StatusServiceUnavailable, "ServiceUnavailable", "Service unavailable")
	case Reset:
		resetHTTP(w)
	case Hang:
		<-ctx.Done() // includes Close (mergeDone)
	default:
		writeDynamoError(w, http.StatusInternalServerError, "InternalServerError", "unknown fault "+f.String())
	}
}

func writeDynamoError(w http.ResponseWriter, status int, typ, msg string) {
	w.Header().Set("Content-Type", "application/x-amz-json-1.0")
	w.Header().Set("X-Amzn-Errortype", typ)
	w.Header().Set("X-Amzn-Requestid", "chaos-"+typ)
	w.WriteHeader(status)
	_, _ = fmt.Fprintf(w, `{"__type":%q,"message":%q}`, dynamoErrPrefix+typ, msg)
}

// resetHTTP aborts the client connection with a TCP reset.
func resetHTTP(w http.ResponseWriter) {
	hj, ok := w.(http.Hijacker)
	if !ok {
		panic(http.ErrAbortHandler)
	}
	nc, _, err := hj.Hijack()
	if err != nil {
		panic(http.ErrAbortHandler)
	}
	resetConn(nc)
}

// operation extracts "PutItem" from "X-Amz-Target: DynamoDB_20120810.PutItem".
func operation(r *http.Request) string {
	t := r.Header.Get("X-Amz-Target")
	if i := strings.LastIndexByte(t, '.'); i >= 0 {
		return t[i+1:]
	}
	if t == "" {
		return "(none)"
	}
	return t
}

// mergeDone returns a context that also ends when done closes; call stop to release it.
func mergeDone(parent context.Context, done <-chan struct{}) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(parent)
	go func() {
		select {
		case <-done:
			cancel()
		case <-ctx.Done():
		}
	}()
	return ctx, cancel
}

// streamKeyAttrs are the partition-key attributes of the harness's tables, in preference order.
var streamKeyAttrs = []string{"room_id", "node_id"}

// StreamKey names the decision stream of a DynamoDB request: "<op>/<table>/<partition key>". The
// partition key is the request's room_id or node_id attribute (in Item, Key, the first item of a
// TransactWriteItems, or the lowest-named string in ExpressionAttributeValues for a Query), or ""
// when there is none.
func StreamKey(op string, body []byte) string {
	type attrs map[string]map[string]json.RawMessage
	var req struct {
		TableName                 string
		Item, Key                 attrs
		ExpressionAttributeValues attrs
		TransactItems             []map[string]struct {
			TableName string
			Item, Key attrs
		}
	}
	_ = json.Unmarshal(body, &req) // an unparseable body keys as op/""/""
	table, a := req.TableName, req.Item
	if a == nil {
		a = req.Key
	}
	if len(req.TransactItems) > 0 {
		for _, ti := range req.TransactItems[0] { // one action per item: Put, Update, Delete, ConditionCheck
			table, a = ti.TableName, ti.Item
			if a == nil {
				a = ti.Key
			}
		}
	}
	str := func(v map[string]json.RawMessage) (string, bool) {
		var s string
		if raw, ok := v["S"]; ok && json.Unmarshal(raw, &s) == nil {
			return s, true
		}
		return "", false
	}
	pk := ""
	for _, name := range streamKeyAttrs {
		if v, ok := str(a[name]); ok {
			pk = name + "=" + v
			break
		}
	}
	if pk == "" && a == nil {
		for _, name := range slices.Sorted(maps.Keys(req.ExpressionAttributeValues)) {
			if v, ok := str(req.ExpressionAttributeValues[name]); ok {
				pk = name + "=" + v
				break
			}
		}
	}
	return op + "/" + table + "/" + pk
}
