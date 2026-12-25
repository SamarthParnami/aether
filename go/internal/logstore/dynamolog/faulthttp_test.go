package dynamolog_test

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

// faultHTTP is the fault-injection seam: an aws.HTTPClient between the real SDK and DynamoDB
// Local. Every request still goes through the SDK's real serialization, retryer and error
// decoding; plan decides, per request, whether DynamoDB is slow, throttling, refusing, or answers
// but the answer is lost.
type faultHTTP struct {
	base *http.Client

	mu     sync.Mutex
	plan   func(op string, n int, body []byte) fault // n counts requests for op, from 1
	counts map[string]int
	bodies map[string][][]byte // request bodies by op, when record is set
	record bool
}

// fault is what happens to one request. The zero value forwards it untouched.
type fault struct {
	delay   time.Duration // before forwarding (DynamoDB slow to accept) — honours the request ctx
	respond *synthetic    // answer with this instead of forwarding (DynamoDB refuses/throttles)
	// lost: forward the request (so the write lands), then lose the answer: wait lostDelay (or until
	// the request ctx ends), then fail with lostErr — the ambiguous outcome.
	lost      bool
	lostDelay time.Duration
	lostErr   error
}

// synthetic is a DynamoDB (awsJson 1.0) error response.
type synthetic struct {
	status int
	typ    string // "__type", e.g. com.amazonaws.dynamodb.v20120810#ProvisionedThroughputExceededException
	extra  string // extra JSON members, starting with a comma
}

var errConnReset = errors.New("faulthttp: connection reset by peer (injected)")

func newFaultHTTP(plan func(op string, n int, body []byte) fault) *faultHTTP {
	return &faultHTTP{base: &http.Client{}, plan: plan, counts: map[string]int{}, bodies: map[string][][]byte{}}
}

func (f *faultHTTP) setPlan(plan func(op string, n int, body []byte) fault) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.plan, f.counts = plan, map[string]int{}
}

func (f *faultHTTP) count(op string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.counts[op]
}

func (f *faultHTTP) recorded(op string) [][]byte {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([][]byte(nil), f.bodies[op]...)
}

func (f *faultHTTP) Do(req *http.Request) (*http.Response, error) {
	op := strings.TrimPrefix(req.Header.Get("X-Amz-Target"), "DynamoDB_20120810.")
	var body []byte
	if req.Body != nil {
		b, err := io.ReadAll(req.Body)
		if err != nil {
			return nil, err
		}
		_ = req.Body.Close()
		body = b
		req.Body = io.NopCloser(bytes.NewReader(b))
	}
	f.mu.Lock()
	f.counts[op]++
	n := f.counts[op]
	if f.record {
		f.bodies[op] = append(f.bodies[op], body)
	}
	plan := f.plan
	f.mu.Unlock()

	var flt fault
	if plan != nil {
		flt = plan(op, n, body)
	}
	ctx := req.Context()
	if flt.delay > 0 {
		t := time.NewTimer(flt.delay)
		select {
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
			return nil, ctx.Err()
		}
	}
	if r := flt.respond; r != nil {
		msg := fmt.Sprintf(`{"__type":%q,"message":"injected by faulthttp"%s}`, r.typ, r.extra)
		return &http.Response{
			StatusCode: r.status,
			Status:     fmt.Sprintf("%d %s", r.status, http.StatusText(r.status)),
			Header:     http.Header{"Content-Type": {"application/x-amz-json-1.0"}, "X-Amzn-Requestid": {"faulthttp"}},
			Body:       io.NopCloser(strings.NewReader(msg)),
			Request:    req,
		}, nil
	}
	resp, err := f.base.Do(req)
	if err != nil || !flt.lost {
		return resp, err
	}
	// The write reached DynamoDB; its answer never reaches the caller.
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if flt.lostDelay > 0 {
		t := time.NewTimer(flt.lostDelay)
		select {
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
			return nil, ctx.Err()
		}
	}
	if flt.lostErr != nil {
		return nil, flt.lostErr
	}
	return nil, errConnReset
}

// Canned DynamoDB errors.
var (
	throughputExceeded = &synthetic{status: 400, typ: "com.amazonaws.dynamodb.v20120810#ProvisionedThroughputExceededException"}
	throttling         = &synthetic{status: 400, typ: "com.amazon.coral.availability#ThrottlingException"}
	internalError      = &synthetic{status: 500, typ: "com.amazonaws.dynamodb.v20120810#InternalServerError"}
	unavailable        = &synthetic{status: 503, typ: "com.amazonaws.dynamodb.v20120810#ServiceUnavailable"}
	accessDenied       = &synthetic{status: 400, typ: "com.amazonaws.dynamodb.v20120810#AccessDeniedException"}
	requestLimit       = &synthetic{status: 400, typ: "com.amazonaws.dynamodb.v20120810#RequestLimitExceeded"}
	// txConflict is DynamoDB's answer to a plain write of an item a transaction is changing.
	txConflict = &synthetic{status: 400, typ: "com.amazonaws.dynamodb.v20120810#TransactionConflictException"}
)

// cancelled is a TransactionCanceledException whose items failed with the given codes.
func cancelled(codes ...string) *synthetic {
	parts := make([]string, len(codes))
	for i, c := range codes {
		parts[i] = fmt.Sprintf(`{"Code":%q,"Message":"injected"}`, c)
	}
	return &synthetic{
		status: 400,
		typ:    "com.amazonaws.dynamodb.v20120810#TransactionCanceledException",
		extra:  `,"CancellationReasons":[` + strings.Join(parts, ",") + `]`,
	}
}
