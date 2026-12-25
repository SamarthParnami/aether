package dynamolog_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/logstore/dynamolog"
	"github.com/SamarthParnami/aether/go/internal/logstore/logstoretest"
)

// faultRig is a store whose every request passes through a faultHTTP, plus a clean store over the
// same tables for checking what actually landed.
type faultRig struct {
	fh     *faultHTTP
	store  *dynamolog.Store
	clean  *dynamolog.Store
	tables dynamolog.Tables
	raw    *dynamodb.Client // clean client, for out-of-band writes
}

func newFaultRig(t *testing.T, clientOpts []func(*dynamodb.Options), opts ...dynamolog.Option) *faultRig {
	t.Helper()
	raw := newClient(t, nil)
	tables := newTables(t, raw)
	fh := newFaultHTTP(nil)
	db := newClient(t, fh, clientOpts...)
	return &faultRig{
		fh:     fh,
		store:  dynamolog.New(db, tables, opts...),
		clean:  dynamolog.New(raw, tables, dynamolog.WithCallTimeout(suiteTimeout)),
		tables: tables,
		raw:    raw,
	}
}

func bg(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	return ctx
}

// assertHead checks, through the clean store, that room holds exactly room_seq 1..want, one event
// per seq: nothing doubled, nothing lost, no gap.
func (r *faultRig) assertHead(t *testing.T, room string, want uint64) {
	t.Helper()
	h, err := r.clean.Head(bg(t), room)
	if err != nil {
		t.Fatalf("clean Head(%q): %v", room, err)
	}
	evs, err := r.clean.Read(bg(t), room, 0)
	if err != nil {
		t.Fatalf("clean Read(%q): %v", room, err)
	}
	if h != want || uint64(len(evs)) != want {
		t.Fatalf("room %q: head %d with %d events, want %d", room, h, len(evs), want)
	}
	for i, e := range evs {
		if e.GetRoomSeq() != uint64(i)+1 {
			t.Fatalf("room %q: event %d has room_seq %d", room, i, e.GetRoomSeq())
		}
	}
}

// assertLog checks, through the clean store, that room holds exactly want, in order.
func (r *faultRig) assertLog(t *testing.T, room string, want ...*aetherv1.Event) {
	t.Helper()
	r.assertHead(t, room, uint64(len(want)))
	got, err := r.clean.Read(bg(t), room, 0)
	if err != nil {
		t.Fatalf("clean Read(%q): %v", room, err)
	}
	for i := range want {
		if !proto.Equal(got[i], want[i]) {
			t.Fatalf("room %q: event %d = %v, want %v", room, i+1, got[i], want[i])
		}
	}
}

// wantUnavailable: the store itself failed (its own timeout, throttling, a 5xx, no answer). That
// is ErrUnavailable, never a lost-ownership sentinel, and never a context error: the caller's
// context was live, so "your deadline passed" would be a lie a gateway acts on.
func wantUnavailable(t *testing.T, err error, what string) {
	t.Helper()
	notSentinel(t, err, what)
	if !errors.Is(err, logstore.ErrUnavailable) {
		t.Fatalf("%s: err = %v, want errors.Is(err, logstore.ErrUnavailable)", what, err)
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		t.Fatalf("%s: err = %v matches a context error, but the caller's context was live", what, err)
	}
}

// wantNotUnavailable: a failure a retry will not clear (a bad request, access denied, a corrupt
// item) must not be reported as the store being briefly unavailable.
func wantNotUnavailable(t *testing.T, err error, what string) {
	t.Helper()
	notSentinel(t, err, what)
	if errors.Is(err, logstore.ErrUnavailable) {
		t.Fatalf("%s: err = %v, want a plain error, not ErrUnavailable", what, err)
	}
}

func mustOK(t *testing.T, err error, what string) {
	t.Helper()
	if err != nil {
		t.Fatalf("%s: %v", what, err)
	}
}

func notSentinel(t *testing.T, err error, what string) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: got nil error, want a failure", what)
	}
	if errors.Is(err, logstore.ErrConflict) || errors.Is(err, logstore.ErrFenced) {
		t.Fatalf("%s: %v — an infrastructure failure must not read as ErrConflict/ErrFenced (lost ownership)", what, err)
	}
}

// ---- W11: DynamoDB slow ----------------------------------------------------------------------

// everyCall is one call of each LogStore method against the rig's faulty store.
func everyCall(rig *faultRig) map[string]func(context.Context) error {
	return map[string]func(context.Context) error{
		"Fence": func(ctx context.Context) error { return rig.store.Fence(ctx, "r", 1) },
		"Append": func(ctx context.Context) error {
			return rig.store.Append(ctx, "r", 1, 1, logstoretest.Event("r", 1, "w"))
		},
		"Read": func(ctx context.Context) error { _, err := rig.store.Read(ctx, "r", 0); return err },
		"Head": func(ctx context.Context) error { _, err := rig.store.Head(ctx, "r"); return err },
		"WriteSnapshot": func(ctx context.Context) error {
			return rig.store.WriteSnapshot(ctx, "r", 1, 1, []byte("s"))
		},
		"ReadSnapshot": func(ctx context.Context) error { _, _, _, err := rig.store.ReadSnapshot(ctx, "r"); return err },
	}
}

// A DynamoDB that stops answering cannot hold an owner hostage: every call returns within the
// call timeout with a deadline error — never a sentinel — and nothing is written.
func TestSlowStoreIsBoundedByCallTimeout(t *testing.T) {
	t.Parallel()
	const budget = 300 * time.Millisecond
	rig := newFaultRig(t, nil, dynamolog.WithCallTimeout(budget))
	rig.fh.setPlan(func(string, int, []byte) fault { return fault{delay: time.Hour} })

	for name, call := range everyCall(rig) {
		// The caller's own deadline is far beyond the budget, so a call that ignored the store's
		// timeout would run to it and fail the elapsed-time check below, instead of hanging.
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		start := time.Now()
		err := call(ctx)
		took := time.Since(start)
		cancel()
		wantUnavailable(t, err, name+" past the store's own call timeout")
		if took > budget+time.Second {
			t.Fatalf("%s took %v under a %v call timeout", name, took, budget)
		}
	}
	rig.assertHead(t, "r", 0)
	if _, _, ok, err := rig.clean.ReadSnapshot(bg(t), "r"); ok || err != nil {
		t.Fatalf("a timed-out WriteSnapshot left a snapshot (ok=%v err=%v)", ok, err)
	}
}

// The caller's own deadline is honoured too when it is shorter than the call timeout.
func TestSlowStoreHonoursCallerDeadline(t *testing.T) {
	t.Parallel()
	rig := newFaultRig(t, nil) // default 2s call timeout
	rig.fh.setPlan(func(string, int, []byte) fault { return fault{delay: time.Hour} })
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := rig.store.Append(ctx, "r", 1, 0, logstoretest.Event("r", 1, "w"))
	notSentinel(t, err, "Append")
	if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > time.Second {
		t.Fatalf("Append = %v after %v, want a deadline error within ~100ms", err, time.Since(start))
	}
}

// The other side of the line: when it is the CALLER's deadline that passes mid-call (the store's
// own timeout is far off), every method reports context.DeadlineExceeded — the caller gave up —
// and never ErrUnavailable, which would freeze a room over a client's impatience.
func TestCallerDeadlineIsNotUnavailable(t *testing.T) {
	t.Parallel()
	rig := newFaultRig(t, nil, dynamolog.WithCallTimeout(20*time.Second))
	rig.fh.setPlan(func(string, int, []byte) fault { return fault{delay: time.Hour} })
	for name, call := range everyCall(rig) {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		err := call(ctx)
		cancel()
		notSentinel(t, err, name)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("%s past the caller's deadline: err = %v, want errors.Is(err, context.DeadlineExceeded)", name, err)
		}
		if errors.Is(err, logstore.ErrUnavailable) {
			t.Fatalf("%s past the caller's deadline: err = %v must not be ErrUnavailable", name, err)
		}
	}
	// And a caller that cancels mid-call gets context.Canceled, not ErrUnavailable.
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(100*time.Millisecond, cancel)
	err := rig.store.Append(ctx, "r", 1, 1, logstoretest.Event("r", 1, "w"))
	if !errors.Is(err, context.Canceled) || errors.Is(err, logstore.ErrUnavailable) {
		t.Fatalf("Append cancelled by the caller mid-call = %v, want context.Canceled and not ErrUnavailable", err)
	}
	rig.assertHead(t, "r", 0)
}

// A slow but answering DynamoDB (every request 5–25ms late, so concurrent requests also reorder)
// still meets the whole contract.
func TestConformanceUnderLatency(t *testing.T) {
	t.Parallel()
	raw := newClient(t, nil)
	logstoretest.Run(t, func(t *testing.T) logstore.LogStore {
		fh := newFaultHTTP(func(string, int, []byte) fault {
			return fault{delay: 5*time.Millisecond + rand.N(20*time.Millisecond)}
		})
		return dynamolog.New(newClient(t, fh), newTables(t, raw), dynamolog.WithPageSize(7), dynamolog.WithCallTimeout(suiteTimeout))
	})
}

// ---- W12: DynamoDB throttled -----------------------------------------------------------------

// Request-level throttling (ProvisionedThroughputExceeded / ThrottlingException) is retried by the
// SDK; the append lands exactly once.
func TestThrottledRequestsAreRetried(t *testing.T) {
	t.Parallel()
	rig := newFaultRig(t, nil, dynamolog.WithCallTimeout(15*time.Second))
	for _, op := range []string{"TransactWriteItems", "Query", "GetItem", "UpdateItem"} {
		rig.fh.setPlan(func(o string, n int, _ []byte) fault {
			if o == op && n <= 2 {
				return fault{respond: []*synthetic{throughputExceeded, throttling}[n-1]}
			}
			return fault{}
		})
		ctx := bg(t)
		switch op {
		case "TransactWriteItems":
			if err := rig.store.Append(ctx, "r", 1, 0, logstoretest.Event("r", 1, "w")); err != nil {
				t.Fatalf("Append under 2 throttles: %v", err)
			}
		case "Query":
			if evs, err := rig.store.Read(ctx, "r", 0); err != nil || len(evs) != 1 {
				t.Fatalf("Read under 2 throttles = %d events, %v", len(evs), err)
			}
		case "GetItem":
			if h, err := rig.store.Head(ctx, "r"); err != nil || h != 1 {
				t.Fatalf("Head under 2 throttles = %d, %v", h, err)
			}
		case "UpdateItem":
			if err := rig.store.Fence(ctx, "r", 1); err != nil {
				t.Fatalf("Fence under 2 throttles: %v", err)
			}
		}
		if got := rig.fh.count(op); got != 3 {
			t.Fatalf("%s: %d requests, want 3 (two throttled, one through)", op, got)
		}
	}
	rig.assertHead(t, "r", 1)
}

// Item-level throttling and contention surface as a cancelled transaction (TransactionConflict,
// ThrottlingError); the SDK does not retry those, the store does, and the append lands once.
func TestCancelledTransactionsAreRetried(t *testing.T) {
	t.Parallel()
	rig := newFaultRig(t, nil, dynamolog.WithCallTimeout(15*time.Second))
	reasons := [][]string{
		{"TransactionConflict", "None"},
		{"None", "ThrottlingError"},
		{"ProvisionedThroughputExceeded", "None"},
	}
	rig.fh.setPlan(func(op string, n int, _ []byte) fault {
		if op == "TransactWriteItems" && n <= len(reasons) {
			return fault{respond: cancelled(reasons[n-1]...)}
		}
		return fault{}
	})
	if err := rig.store.Append(bg(t), "r", 1, 0, logstoretest.Event("r", 1, "w")); err != nil {
		t.Fatalf("Append after 3 transient cancellations: %v", err)
	}
	if got := rig.fh.count("TransactWriteItems"); got != 4 {
		t.Fatalf("%d transaction attempts, want 4", got)
	}
	rig.assertHead(t, "r", 1)

	// The same for a snapshot.
	rig.fh.setPlan(func(op string, n int, _ []byte) fault {
		if op == "TransactWriteItems" && n == 1 {
			return fault{respond: cancelled("TransactionConflict", "None")}
		}
		return fault{}
	})
	if err := rig.store.WriteSnapshot(bg(t), "r", 1, 0, []byte("s")); err != nil {
		t.Fatalf("WriteSnapshot after a TransactionConflict: %v", err)
	}
}

// Throttling that never clears fails the call within its budget, with a non-sentinel error, and
// writes nothing; once it clears, the same append succeeds.
func TestPersistentThrottlingFailsBounded(t *testing.T) {
	t.Parallel()
	const budget = 2 * time.Second // the production default
	rig := newFaultRig(t, nil, dynamolog.WithCallTimeout(budget))
	for _, flt := range []*synthetic{throughputExceeded, cancelled("TransactionConflict", "None"), cancelled("None", "ThrottlingError")} {
		rig.fh.setPlan(func(op string, _ int, _ []byte) fault {
			if op == "TransactWriteItems" {
				return fault{respond: flt}
			}
			return fault{}
		})
		start := time.Now()
		err := rig.store.Append(context.Background(), "r", 1, 0, logstoretest.Event("r", 1, "w"))
		wantUnavailable(t, err, "Append under persistent "+flt.typ)
		if took := time.Since(start); took > budget+time.Second {
			t.Fatalf("Append under persistent %s took %v (budget %v)", flt.typ, took, budget)
		}
		rig.assertHead(t, "r", 0)
	}
	rig.fh.setPlan(nil)
	if err := rig.store.Append(bg(t), "r", 1, 0, logstoretest.Event("r", 1, "w")); err != nil {
		t.Fatalf("Append after throttling cleared: %v", err)
	}
	rig.assertHead(t, "r", 1)
}

// WithMaxAttempts caps the store's own retries of cancelled transactions.
func TestMaxAttemptsCapsTransactionRetries(t *testing.T) {
	t.Parallel()
	rig := newFaultRig(t, nil, dynamolog.WithCallTimeout(15*time.Second), dynamolog.WithMaxAttempts(3))
	rig.fh.setPlan(func(op string, _ int, _ []byte) fault {
		if op == "TransactWriteItems" {
			return fault{respond: cancelled("TransactionConflict", "None")}
		}
		return fault{}
	})
	wantUnavailable(t, rig.store.Append(bg(t), "r", 1, 0, logstoretest.Event("r", 1, "w")), "Append still contended after every attempt")
	if got := rig.fh.count("TransactWriteItems"); got != 3 {
		t.Fatalf("%d attempts, want 3", got)
	}
}

// A throttling answer that reaches the store (the SDK's own retries spent, here none) is
// ErrUnavailable for every kind of request — not a plain error, which the owner RPC would report
// as INTERNAL — and not a sentinel. (TestPersistentThrottlingFailsBounded mostly ends on the call
// timeout while the SDK is still backing off, so it does not pin this classification.)
func TestThrottleAnswerIsUnavailable(t *testing.T) {
	t.Parallel()
	noSDKRetry := []func(*dynamodb.Options){func(o *dynamodb.Options) { o.RetryMaxAttempts = 1 }}
	rig := newFaultRig(t, noSDKRetry, dynamolog.WithCallTimeout(15*time.Second))
	for _, flt := range []*synthetic{throughputExceeded, throttling, requestLimit} {
		rig.fh.setPlan(func(string, int, []byte) fault { return fault{respond: flt} })
		for name, call := range everyCall(rig) {
			wantUnavailable(t, call(bg(t)), name+" answered "+flt.typ)
		}
	}
	rig.fh.setPlan(nil)
	rig.assertHead(t, "r", 0)
}

// A plain Fence that meets an Append's transaction on META is answered
// TransactionConflictException, which the SDK's retryer does not retry. The store retries it within
// the call budget and the fence lands. Still conflicting after every attempt, it is ErrUnavailable
// and nothing landed: an unknown outcome to retry, never a lost-ownership error, and never a plain
// error (which the owner RPC would report as INTERNAL).
func TestFenceRetriesTransactionConflict(t *testing.T) {
	t.Parallel()
	rig := newFaultRig(t, nil, dynamolog.WithCallTimeout(15*time.Second), dynamolog.WithMaxAttempts(4))
	conflicting := func(times int) func(string, int, []byte) fault {
		return func(op string, n int, _ []byte) fault {
			if op == "UpdateItem" && n <= times {
				return fault{respond: txConflict}
			}
			return fault{}
		}
	}
	rig.fh.setPlan(conflicting(3))
	mustOK(t, rig.store.Fence(bg(t), "r", 5), "Fence after 3 transaction conflicts")
	if got := rig.fh.count("UpdateItem"); got != 4 {
		t.Fatalf("%d UpdateItem requests, want 4 (three conflicts, then the fence)", got)
	}
	if err := rig.clean.Append(bg(t), "r", 1, 4, logstoretest.Event("r", 1, "w")); !errors.Is(err, logstore.ErrFenced) {
		t.Fatalf("Append at epoch 4 after the retried Fence(5) = %v, want ErrFenced (the fence landed)", err)
	}

	rig.fh.setPlan(conflicting(1 << 30))
	wantUnavailable(t, rig.store.Fence(bg(t), "r", 9), "Fence conflicting on every attempt")
	if got := rig.fh.count("UpdateItem"); got != 4 {
		t.Fatalf("%d UpdateItem requests, want 4 (WithMaxAttempts)", got)
	}
	mustOK(t, rig.clean.Append(bg(t), "r", 1, 5, logstoretest.Event("r", 1, "w")),
		"Append at epoch 5 after the failed Fence(9) (nothing landed)")

	// Bounded by the call timeout too, whatever the attempt cap.
	const budget = 300 * time.Millisecond
	slow := newFaultRig(t, nil, dynamolog.WithCallTimeout(budget), dynamolog.WithMaxAttempts(1<<20))
	slow.fh.setPlan(conflicting(1 << 30))
	start := time.Now()
	wantUnavailable(t, slow.store.Fence(context.Background(), "r", 1), "Fence conflicting for longer than the call timeout")
	if took := time.Since(start); took > budget+time.Second {
		t.Fatalf("Fence under persistent conflicts took %v (budget %v)", took, budget)
	}
}

// A cancellation in which META was contended or throttled says nothing yet about fencing or the
// head, even when the event's Put failed its condition next to it, so the store retries and only
// META's own verdict classifies. A deposed writer whose seq is also taken gets ErrFenced, not
// ErrConflict; a writer at the room's epoch gets ErrConflict; a free seq lands on the retry.
func TestContendedMetaIsRetriedWhateverTheOtherItemSays(t *testing.T) {
	t.Parallel()
	rig := newFaultRig(t, nil, dynamolog.WithCallTimeout(15*time.Second))
	a, b, c := logstoretest.Event("r", 1, "a"), logstoretest.Event("r", 1, "b"), logstoretest.Event("r", 2, "c")
	mustOK(t, rig.clean.Append(bg(t), "r", 1, 3, a), "seed seq 1")
	mustOK(t, rig.clean.Fence(bg(t), "r", 5), "Fence(5)")
	firstAttempt := func(reasons ...string) {
		rig.fh.setPlan(func(op string, n int, _ []byte) fault {
			if op == "TransactWriteItems" && n == 1 {
				return fault{respond: cancelled(reasons...)}
			}
			return fault{}
		})
	}
	attempts := func(want int, what string) {
		t.Helper()
		if got := rig.fh.count("TransactWriteItems"); got != want {
			t.Fatalf("%s: %d transaction attempts, want %d", what, got, want)
		}
	}
	for _, meta := range []string{"TransactionConflict", "ThrottlingError", "ProvisionedThroughputExceeded", "RequestLimitExceeded"} {
		firstAttempt(meta, "ConditionalCheckFailed")
		err := rig.store.Append(bg(t), "r", 1, 3, b)
		if !errors.Is(err, logstore.ErrFenced) || errors.Is(err, logstore.ErrConflict) {
			t.Fatalf("deposed Append after [%s, ConditionalCheckFailed] = %v, want ErrFenced only", meta, err)
		}
		attempts(2, "deposed Append after ["+meta+", ConditionalCheckFailed]")
	}

	firstAttempt("TransactionConflict", "ConditionalCheckFailed")
	if err := rig.store.Append(bg(t), "r", 1, 5, b); !errors.Is(err, logstore.ErrConflict) || errors.Is(err, logstore.ErrFenced) {
		t.Fatalf("Append of a taken seq at the room's epoch = %v, want ErrConflict only", err)
	}
	attempts(2, "taken seq at the room's epoch")

	firstAttempt("TransactionConflict", "ConditionalCheckFailed")
	mustOK(t, rig.store.Append(bg(t), "r", 2, 5, c), "Append of a free seq after [TransactionConflict, ConditionalCheckFailed]")
	attempts(2, "free seq")
	rig.assertLog(t, "r", a, c)
}

// ---- W13: DynamoDB refusing writes ----------------------------------------------------------

// Writes refused outright (5xx after the SDK's retries, access denied, a cancellation for a reason
// that is not transient) fail with a non-sentinel error and write nothing; reads keep working;
// when DynamoDB accepts writes again the log continues at the right seq.
func TestRefusedWritesWriteNothing(t *testing.T) {
	t.Parallel()
	rig := newFaultRig(t, nil, dynamolog.WithCallTimeout(15*time.Second))
	ctx := bg(t)
	if err := rig.store.Append(ctx, "r", 1, 0, logstoretest.Event("r", 1, "w")); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		flt       *synthetic
		transient bool // a server error clears with time (ErrUnavailable); a bad request does not
	}{
		{internalError, true},
		{unavailable, true},
		{accessDenied, false},
		{cancelled("ValidationError", "None"), false},
		// META failed validation: nothing is known about the head, whatever the event item says.
		{cancelled("ValidationError", "ConditionalCheckFailed"), false},
	} {
		flt := tc.flt
		check := wantNotUnavailable
		if tc.transient {
			check = wantUnavailable
		}
		rig.fh.setPlan(func(op string, _ int, _ []byte) fault {
			if op == "TransactWriteItems" || op == "UpdateItem" {
				return fault{respond: flt}
			}
			return fault{}
		})
		check(t, rig.store.Append(ctx, "r", 2, 0, logstoretest.Event("r", 2, "w")), "Append refused by "+flt.typ)
		check(t, rig.store.Fence(ctx, "r", 1), "Fence refused by "+flt.typ)
		check(t, rig.store.WriteSnapshot(ctx, "r", 1, 0, []byte("s")), "WriteSnapshot refused by "+flt.typ)
		if h, err := rig.store.Head(ctx, "r"); err != nil || h != 1 {
			t.Fatalf("Head while writes are refused = %d, %v; reads must keep working", h, err)
		}
		rig.assertHead(t, "r", 1)
	}
	rig.fh.setPlan(nil)
	if err := rig.store.Append(ctx, "r", 2, 0, logstoretest.Event("r", 2, "w")); err != nil {
		t.Fatalf("Append after writes are accepted again: %v", err)
	}
	rig.assertHead(t, "r", 2)
}

// ---- Ambiguous outcome: the write landed, the answer was lost ---------------------------------

// With the SDK's retries off, a lost answer surfaces as an error that is neither ErrConflict nor
// ErrFenced (outcome unknown). The log is the answer: the event is there exactly once. A separate
// resend of the very same event is refused like any write to a taken seq — ErrConflict, or
// ErrFenced once a new owner has fenced the room — and so is a different event; the next seq
// succeeds (or is fenced, once deposed). No double write, no gap.
func TestLostAnswerIsAnUnknownOutcome(t *testing.T) {
	t.Parallel()
	noRetry := []func(*dynamodb.Options){func(o *dynamodb.Options) { o.Retryer = aws.NopRetryer{} }}
	for name, tc := range map[string]struct {
		flt     fault
		fenceTo uint64 // a new owner fences the room before the resend; 0: nobody does
	}{
		"connection reset after the write":          {flt: fault{lost: true}},
		"answer later than the timeout":             {flt: fault{lost: true, lostDelay: time.Hour}},
		"connection reset, then a new owner fences": {flt: fault{lost: true}, fenceTo: 5},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			rig := newFaultRig(t, noRetry, dynamolog.WithCallTimeout(2*time.Second))
			rig.fh.setPlan(func(op string, n int, _ []byte) fault {
				if op == "TransactWriteItems" && n == 1 {
					return tc.flt
				}
				return fault{}
			})
			ctx := bg(t)
			first := logstoretest.Event("r", 1, "w")
			wantUnavailable(t, rig.store.Append(ctx, "r", 1, 0, first), "Append with a lost answer")
			rig.assertHead(t, "r", 1) // it landed
			if tc.fenceTo > 0 {
				if err := rig.clean.Fence(ctx, "r", tc.fenceTo); err != nil {
					t.Fatalf("new owner's Fence: %v", err)
				}
			}
			want := logstore.ErrConflict
			if tc.fenceTo > 0 {
				want = logstore.ErrFenced
			}
			for what, ev := range map[string]*aetherv1.Event{
				"a resend of the landed event":      proto.Clone(first).(*aetherv1.Event),
				"a different event at the same seq": logstoretest.Event("r", 1, "someone-else"),
			} {
				if err := rig.store.Append(ctx, "r", 1, 0, ev); !errors.Is(err, want) {
					t.Fatalf("%s = %v, want %v", what, err, want)
				}
			}
			next := rig.store.Append(ctx, "r", 2, 0, logstoretest.Event("r", 2, "w"))
			if tc.fenceTo > 0 {
				if !errors.Is(next, logstore.ErrFenced) {
					t.Fatalf("Append of the next seq after the fence = %v, want ErrFenced", next)
				}
				rig.assertLog(t, "r", first)
				return
			}
			if next != nil {
				t.Fatalf("Append of the next seq: %v", next)
			}
			rig.assertLog(t, "r", first, logstoretest.Event("r", 2, "w"))
		})
	}
}

// With the SDK's default retries, a lost answer is resent with the same idempotency token, and
// DynamoDB (Local too) answers a repeated token with the first attempt's success: the caller is
// told the truth and the event is stored once. This pins that the token is honoured — it is what
// makes a lost answer within one Append a success, since a separate resend is refused.
func TestLostAnswerRetriedBySDK(t *testing.T) {
	t.Parallel()
	rig := newFaultRig(t, nil, dynamolog.WithCallTimeout(15*time.Second))
	rig.fh.setPlan(func(op string, n int, _ []byte) fault {
		if op == "TransactWriteItems" && n == 1 {
			return fault{lost: true}
		}
		return fault{}
	})
	ev := logstoretest.Event("r", 1, "w")
	if err := rig.store.Append(bg(t), "r", 1, 0, ev); err != nil {
		t.Fatalf("Append with a lost answer, SDK retrying = %v, want nil", err)
	}
	if got := rig.fh.count("TransactWriteItems"); got < 2 {
		t.Fatalf("%d transaction requests, want the SDK to have resent", got)
	}
	rig.assertLog(t, "r", ev)
}

// replayAPI makes a write land and then runs it again as a brand-new transaction (no idempotency
// token), returning the second answer: what a retry from above the SDK, or an emulator that
// ignores tokens, would do. Before the replay it can let a new owner fence the room.
type replayAPI struct {
	dynamolog.API
	before   func()
	replayed atomic.Bool
}

func (r *replayAPI) TransactWriteItems(
	ctx context.Context, in *dynamodb.TransactWriteItemsInput, opts ...func(*dynamodb.Options),
) (*dynamodb.TransactWriteItemsOutput, error) {
	out, err := r.API.TransactWriteItems(ctx, in, opts...)
	if err != nil || !r.replayed.CompareAndSwap(false, true) {
		return out, err
	}
	if r.before != nil {
		r.before()
	}
	in.ClientRequestToken = nil // a new token: DynamoDB runs it as a second transaction
	return r.API.TransactWriteItems(ctx, in, opts...)
}

// A landed write that is run again as a new transaction fails the seq condition on its own event
// and is refused — ErrConflict, or ErrFenced if a new owner fenced the room in between — never
// written twice. (The caller's next step is the log, re-read: the event is there once.)
func TestLandedWriteRunAgainIsRefused(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		fenceTo uint64
		want    error
	}{
		"no fence":          {0, logstore.ErrConflict},
		"fenced in between": {7, logstore.ErrFenced},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			rig := newFaultRig(t, nil, dynamolog.WithCallTimeout(suiteTimeout))
			ctx := bg(t)
			mustOK(t, rig.clean.Append(ctx, "r", 1, 2, logstoretest.Event("r", 1, "w")), "Append(1)")
			api := &replayAPI{API: rig.raw}
			if tc.fenceTo > 0 {
				api.before = func() { mustOK(t, rig.clean.Fence(ctx, "r", tc.fenceTo), "new owner's Fence") }
			}
			store := dynamolog.New(api, rig.tables, dynamolog.WithCallTimeout(suiteTimeout))
			ev := logstoretest.Event("r", 2, "w")
			if err := store.Append(ctx, "r", 2, 2, ev); !errors.Is(err, tc.want) {
				t.Fatalf("Append whose landed write was run again = %v, want %v", err, tc.want)
			}
			if !api.replayed.Load() {
				t.Fatal("the write was not run again")
			}
			rig.assertLog(t, "r", logstoretest.Event("r", 1, "w"), ev)
		})
	}
}

// With default paging (no Limit), DynamoDB pages a Query at 1 MB. A log of 14 × 100 KiB events
// must take more than one page, and Read must follow LastEvaluatedKey to the end: this pins that
// the 1 MiB conformance case really crosses a page boundary rather than passing on one page.
func TestDefaultPagingCrossesTheOneMBPage(t *testing.T) {
	t.Parallel()
	rig := newFaultRig(t, nil, dynamolog.WithCallTimeout(suiteTimeout))
	ctx := bg(t)
	var want []*aetherv1.Event
	for seq := uint64(1); seq <= 14; seq++ {
		ev := logstoretest.Event("r", seq, "w")
		ev.GetBody().GetKvSet().Value = bytes.Repeat([]byte{byte(seq)}, 100<<10)
		mustOK(t, rig.clean.Append(ctx, "r", seq, 0, ev), "Append")
		want = append(want, ev)
	}
	got, err := rig.store.Read(ctx, "r", 0)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if pages := rig.fh.count("Query"); pages < 2 {
		t.Fatalf("Read took %d Query page(s), want >= 2 (the log is over 1 MB)", pages)
	}
	if len(got) != len(want) {
		t.Fatalf("Read returned %d events, want %d", len(got), len(want))
	}
	for i := range want {
		if !proto.Equal(got[i], want[i]) {
			t.Fatalf("event %d differs after paging", i+1)
		}
	}
}

// ---- Defence in depth and request audit ----------------------------------------------------

// If an event item exists past META's head (an out-of-band write), Append refuses rather than
// overwriting it, and Read does not return it: it is not part of the log.
func TestEventItemPastHeadIsNotOverwritten(t *testing.T) {
	t.Parallel()
	rig := newFaultRig(t, nil, dynamolog.WithCallTimeout(suiteTimeout))
	ctx := bg(t)
	if err := rig.store.Append(ctx, "r", 1, 0, logstoretest.Event("r", 1, "w")); err != nil {
		t.Fatal(err)
	}
	_, err := rig.raw.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: &rig.tables.Log,
		Item: map[string]types.AttributeValue{
			"room_id": &types.AttributeValueMemberS{Value: "r"}, "room_seq": &types.AttributeValueMemberN{Value: "2"},
			"ev": &types.AttributeValueMemberB{Value: []byte("out-of-band")}, "epoch": &types.AttributeValueMemberN{Value: "0"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := rig.store.Append(ctx, "r", 2, 0, logstoretest.Event("r", 2, "w")); !errors.Is(err, logstore.ErrConflict) {
		t.Fatalf("Append over an existing event item = %v, want ErrConflict", err)
	}
	out, err := rig.raw.GetItem(ctx, &dynamodb.GetItemInput{TableName: &rig.tables.Log, Key: map[string]types.AttributeValue{
		"room_id": &types.AttributeValueMemberS{Value: "r"}, "room_seq": &types.AttributeValueMemberN{Value: "2"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if b := out.Item["ev"].(*types.AttributeValueMemberB).Value; string(b) != "out-of-band" {
		t.Fatalf("the existing item was overwritten: %q", b)
	}
	got, err := rig.store.Read(ctx, "r", 0)
	if err != nil || len(got) != 1 || got[0].GetRoomSeq() != 1 {
		t.Fatalf("Read(r, 0) = %d events, %v; want event 1 only (head 1)", len(got), err)
	}
	if got, err := rig.store.Read(ctx, "r", 1); err != nil || len(got) != 0 {
		t.Fatalf("Read(r, 1) = %d events, %v; want none (from the head)", len(got), err)
	}
}

// A corrupt event item is an error, never silently skipped (skipping would be a lost event).
func TestCorruptItemIsAnError(t *testing.T) {
	t.Parallel()
	rig := newFaultRig(t, nil, dynamolog.WithCallTimeout(suiteTimeout))
	ctx := bg(t)
	for name, item := range map[string]map[string]types.AttributeValue{
		"garbage proto": {"ev": &types.AttributeValueMemberB{Value: []byte{0xff, 0xff, 0xff}}},
		"ev not binary": {"ev": &types.AttributeValueMemberS{Value: "x"}},
		"epoch not num": {"ev": &types.AttributeValueMemberB{Value: []byte{}}, "epoch": &types.AttributeValueMemberS{Value: "x"}},
		"epoch overflow": {
			"ev": &types.AttributeValueMemberB{Value: []byte{}}, "epoch": &types.AttributeValueMemberN{Value: "18446744073709551616"},
		},
	} {
		room := "corrupt-" + strings.ReplaceAll(name, " ", "-")
		item["room_id"] = &types.AttributeValueMemberS{Value: room}
		item["room_seq"] = &types.AttributeValueMemberN{Value: "1"}
		meta := map[string]types.AttributeValue{ // head 1: the corrupt item is part of the log
			"room_id": item["room_id"], "room_seq": &types.AttributeValueMemberN{Value: "0"},
			"head": &types.AttributeValueMemberN{Value: "1"}, "epoch": &types.AttributeValueMemberN{Value: "0"},
		}
		for _, it := range []map[string]types.AttributeValue{meta, item} {
			if _, err := rig.raw.PutItem(ctx, &dynamodb.PutItemInput{TableName: &rig.tables.Log, Item: it}); err != nil {
				t.Fatal(err)
			}
		}
		_, err := rig.store.Read(ctx, room, 0)
		wantNotUnavailable(t, err, name+": Read")
	}
	// A corrupt META item is an error for Head and for classifying a rejected write.
	if _, err := rig.raw.PutItem(ctx, &dynamodb.PutItemInput{TableName: &rig.tables.Log, Item: map[string]types.AttributeValue{
		"room_id": &types.AttributeValueMemberS{Value: "badmeta"}, "room_seq": &types.AttributeValueMemberN{Value: "0"},
		"head": &types.AttributeValueMemberS{Value: "x"}, "epoch": &types.AttributeValueMemberS{Value: "x"},
	}}); err != nil {
		t.Fatal(err)
	}
	if _, err := rig.store.Head(ctx, "badmeta"); err == nil {
		t.Fatal("Head over a corrupt META returned no error")
	}
	if err := rig.store.Append(ctx, "badmeta", 0, 0, logstoretest.Event("badmeta", 0, "w")); err == nil ||
		errors.Is(err, logstore.ErrConflict) || errors.Is(err, logstore.ErrFenced) {
		t.Fatalf("Append(seq 0) over a corrupt META = %v, want a non-sentinel error", err)
	}
	// A corrupt snapshot item likewise.
	if _, err := rig.raw.PutItem(ctx, &dynamodb.PutItemInput{TableName: &rig.tables.Snapshots, Item: map[string]types.AttributeValue{
		"room_id": &types.AttributeValueMemberS{Value: "badsnap"}, "snap_seq": &types.AttributeValueMemberN{Value: "1"},
		"data": &types.AttributeValueMemberS{Value: "x"},
	}}); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := rig.store.ReadSnapshot(ctx, "badsnap"); err == nil {
		t.Fatal("ReadSnapshot over a corrupt item returned no error")
	}
}

// Every read the store issues is strongly consistent. DynamoDB Local is always consistent, so the
// only way to test this is to audit the requests: an eventually consistent Head or Read could
// miss the latest append and let a new owner rebuild from a stale prefix.
func TestReadsAreStronglyConsistent(t *testing.T) {
	t.Parallel()
	rig := newFaultRig(t, nil, dynamolog.WithCallTimeout(suiteTimeout), dynamolog.WithPageSize(2))
	rig.fh.record = true
	ctx := bg(t)
	for seq := uint64(1); seq <= 5; seq++ {
		if err := rig.store.Append(ctx, "r", seq, 0, logstoretest.Event("r", seq, "w")); err != nil {
			t.Fatal(err)
		}
	}
	_ = rig.store.Append(ctx, "r", 9, 0, logstoretest.Event("r", 9, "w")) // rejected → classified via META
	_ = rig.store.Append(ctx, "r", 0, 0, logstoretest.Event("r", 0, "w")) // seq 0 → GetItem on META
	if _, err := rig.store.Read(ctx, "r", 0); err != nil {
		t.Fatal(err)
	}
	if _, err := rig.store.Head(ctx, "r"); err != nil {
		t.Fatal(err)
	}
	if err := rig.store.WriteSnapshot(ctx, "r", 5, 0, []byte("s")); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := rig.store.ReadSnapshot(ctx, "r"); err != nil {
		t.Fatal(err)
	}
	// The compaction paths: a snapshot in parts (META checked before the parts), its parts read
	// back, a walk to an older one, a prune with its sweep, the floor, and a Read past it.
	if err := rig.store.WriteSnapshot(ctx, "r", 4, 0, bytes.Repeat([]byte{1}, logstore.MaxEventBytes+1)); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := rig.store.ReadSnapshotBefore(ctx, "r", 5); err != nil {
		t.Fatal(err)
	}
	if _, err := rig.store.PruneSnapshots(ctx, "r", 1, 0); err != nil {
		t.Fatal(err)
	}
	if err := rig.store.Compact(ctx, "r", 5, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := rig.store.Floor(ctx, "r"); err != nil {
		t.Fatal(err)
	}
	if _, err := rig.store.Read(ctx, "r", 5); err != nil {
		t.Fatal(err)
	}
	reads := 0
	for _, op := range []string{"Query", "GetItem"} {
		for _, body := range rig.fh.recorded(op) {
			var req struct{ ConsistentRead *bool }
			if err := json.Unmarshal(body, &req); err != nil {
				t.Fatalf("%s body: %v", op, err)
			}
			if req.ConsistentRead == nil || !*req.ConsistentRead {
				t.Fatalf("%s without ConsistentRead: %s", op, body)
			}
			reads++
		}
	}
	if reads < 10 {
		t.Fatalf("audited only %d reads", reads)
	}
	// And every transaction carries an idempotency token, so the SDK's resends are safe.
	for _, body := range rig.fh.recorded("TransactWriteItems") {
		if !bytes.Contains(body, []byte(`"ClientRequestToken"`)) {
			t.Fatalf("TransactWriteItems without ClientRequestToken: %s", body)
		}
	}
}
