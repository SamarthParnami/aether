package dynamolog_test

// Retry safety: what the store answers, and which idempotency token it sends, when an answer is
// lost or a transaction is cancelled. A wrong answer here is a false "nothing written" for a write
// that landed, or a duplicate write. These came from the day-2 review of #108.

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/logstore/dynamolog"
	"github.com/SamarthParnami/aether/go/internal/logstore/logstoretest"
)

var txInProgress = &synthetic{status: 400, typ: "com.amazonaws.dynamodb.v20120810#TransactionInProgressException"}

func requestToken(t *testing.T, body []byte) string {
	t.Helper()
	var in struct{ ClientRequestToken string }
	if err := json.Unmarshal(body, &in); err != nil {
		t.Fatalf("decode TransactWriteItems body: %v", err)
	}
	return in.ClientRequestToken
}

// startRecording makes the rig keep every request body from now on. It takes the lock: earlier
// requests' handlers read the flag under it.
func startRecording(rig *faultRig) {
	rig.fh.mu.Lock()
	rig.fh.record = true
	rig.fh.mu.Unlock()
}

// A landed Append whose answer is lost, and the room's state moves (a new owner fences, another
// writer appends) before the SDK resends it with the same token. The resend must answer success:
// an ErrConflict/ErrFenced here would be a definite "nothing written" for a write that landed.
func TestLostAnswerThenStateMovesIsStillSuccess(t *testing.T) {
	t.Parallel()
	other := logstoretest.Event("r", 3, "other")
	cases := map[string]struct {
		between func(ctx context.Context, rig *faultRig) error
		extra   []*aetherv1.Event
	}{
		"new owner fences": {between: func(ctx context.Context, rig *faultRig) error {
			return rig.clean.Fence(ctx, "r", 9)
		}},
		"another writer appends the next seq": {between: func(ctx context.Context, rig *faultRig) error {
			return rig.clean.Append(ctx, "r", 3, 3, other)
		}, extra: []*aetherv1.Event{other}},
		"new owner fences and appends": {between: func(ctx context.Context, rig *faultRig) error {
			if err := rig.clean.Fence(ctx, "r", 9); err != nil {
				return err
			}
			return rig.clean.Append(ctx, "r", 3, 9, other)
		}, extra: []*aetherv1.Event{other}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			rig := newFaultRig(t, nil, dynamolog.WithCallTimeout(15*time.Second))
			ctx := bg(t)
			seed := logstoretest.Event("r", 1, "seed")
			mustOK(t, rig.clean.Append(ctx, "r", 1, 3, seed), "seed")
			startRecording(rig)
			var betweenErr error
			rig.fh.setPlan(func(op string, n int, _ []byte) fault {
				if op != "TransactWriteItems" {
					return fault{}
				}
				switch n {
				case 1:
					return fault{lost: true}
				case 2:
					betweenErr = tc.between(ctx, rig)
				}
				return fault{}
			})
			ours := logstoretest.Event("r", 2, "ours")
			err := rig.store.Append(ctx, "r", 2, 3, ours)
			if betweenErr != nil {
				t.Fatalf("between step: %v", betweenErr)
			}
			if got := rig.fh.count("TransactWriteItems"); got != 2 {
				t.Fatalf("%d TransactWriteItems requests, want 2 (lost, SDK resend)", got)
			}
			b := rig.fh.recorded("TransactWriteItems")
			if t0, t1 := requestToken(t, b[0]), requestToken(t, b[1]); t0 == "" || t0 != t1 {
				t.Fatalf("SDK resend token %q, first %q: want the same non-empty token", t1, t0)
			}
			if err != nil {
				t.Fatalf("own landed write answered %v: a false answer for a persisted event", err)
			}
			rig.assertLog(t, "r", append([]*aetherv1.Event{seed, ours}, tc.extra...)...)
		})
	}
}

// The same for WriteSnapshot: landed, answer lost, a new owner fences, the SDK resends.
func TestLostSnapshotAnswerThenFenceIsStillSuccess(t *testing.T) {
	t.Parallel()
	rig := newFaultRig(t, nil, dynamolog.WithCallTimeout(15*time.Second))
	ctx := bg(t)
	mustOK(t, rig.clean.Append(ctx, "r", 1, 3, logstoretest.Event("r", 1, "seed")), "seed")
	var betweenErr error
	rig.fh.setPlan(func(op string, n int, _ []byte) fault {
		if op == "TransactWriteItems" && n == 1 {
			return fault{lost: true}
		}
		if op == "TransactWriteItems" && n == 2 {
			betweenErr = rig.clean.Fence(ctx, "r", 9)
		}
		return fault{}
	})
	err := rig.store.WriteSnapshot(ctx, "r", 1, 3, []byte("snap"))
	if betweenErr != nil {
		t.Fatal(betweenErr)
	}
	if err != nil {
		t.Fatalf("own landed snapshot answered %v", err)
	}
	data, seq, ok, err := rig.clean.ReadSnapshot(ctx, "r")
	if err != nil || !ok || seq != 1 || string(data) != "snap" {
		t.Fatalf("ReadSnapshot = %q, %d, %v, %v", data, seq, ok, err)
	}
}

// The idempotency token is the same across the SDK's resends and fresh only across the store's
// own retries, which follow a definite cancellation (nothing written). Sequences mix both layers.
// Reusing one token across the store's retries is caught only here.
func TestIdempotencyTokenScope(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		faults []fault // per TransactWriteItems request; past the end: forward
		same   [][2]int
		differ [][2]int
	}{
		"throttle(SDK), cancel(store), lost(SDK), through": {
			faults: []fault{{respond: throttling}, {respond: cancelled("TransactionConflict", "None")}, {lost: true}},
			same:   [][2]int{{0, 1}, {2, 3}}, differ: [][2]int{{1, 2}},
		},
		"lost, in progress, through": {
			faults: []fault{{lost: true}, {respond: txInProgress}},
			same:   [][2]int{{0, 1}, {1, 2}},
		},
		"lost, 500, through": {
			faults: []fault{{lost: true}, {respond: internalError}},
			same:   [][2]int{{0, 1}, {1, 2}},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			rig := newFaultRig(t, nil, dynamolog.WithCallTimeout(15*time.Second))
			startRecording(rig)
			rig.fh.setPlan(func(op string, n int, _ []byte) fault {
				if op == "TransactWriteItems" && n <= len(tc.faults) {
					return tc.faults[n-1]
				}
				return fault{}
			})
			ev := logstoretest.Event("r", 1, "w")
			if err := rig.store.Append(bg(t), "r", 1, 0, ev); err != nil {
				t.Fatalf("Append = %v, want nil", err)
			}
			b := rig.fh.recorded("TransactWriteItems")
			if len(b) != len(tc.faults)+1 {
				t.Fatalf("%d requests, want %d", len(b), len(tc.faults)+1)
			}
			for _, p := range tc.same {
				if x, y := requestToken(t, b[p[0]]), requestToken(t, b[p[1]]); x == "" || x != y {
					t.Fatalf("requests %d and %d: tokens %q, %q, want equal", p[0]+1, p[1]+1, x, y)
				}
			}
			for _, p := range tc.differ {
				if x, y := requestToken(t, b[p[0]]), requestToken(t, b[p[1]]); x == y {
					t.Fatalf("requests %d and %d share token %q after a definite cancellation", p[0]+1, p[1]+1, x)
				}
			}
			rig.assertLog(t, "r", ev)
		})
	}
}

// With the SDK's retries off, an unknown outcome (lost, late, 5xx, throttled) is never resent by
// the store with a fresh token: exactly one request, ErrUnavailable.
func TestStoreNeverResendsAnUnknownOutcome(t *testing.T) {
	t.Parallel()
	noRetry := []func(*dynamodb.Options){func(o *dynamodb.Options) { o.Retryer = aws.NopRetryer{} }}
	for name, flt := range map[string]fault{
		"lost":      {lost: true},
		"lost late": {lost: true, lostDelay: time.Hour},
		"500":       {respond: internalError},
		"503":       {respond: unavailable},
		"throttled": {respond: throttling},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			rig := newFaultRig(t, noRetry, dynamolog.WithCallTimeout(time.Second))
			rig.fh.setPlan(func(op string, n int, _ []byte) fault {
				if op == "TransactWriteItems" && n == 1 {
					return flt
				}
				return fault{}
			})
			wantUnavailable(t, rig.store.Append(bg(t), "r", 1, 0, logstoretest.Event("r", 1, "w")), name)
			if got := rig.fh.count("TransactWriteItems"); got != 1 {
				t.Fatalf("%d requests after an unknown outcome, want 1", got)
			}
		})
	}
}

// A Fence that meets a transaction and then a higher stored epoch is ErrFenced; a caller
// deadline during the conflict retries is the caller's error, not ErrUnavailable.
func TestFenceConflictThenFenced(t *testing.T) {
	t.Parallel()
	rig := newFaultRig(t, nil, dynamolog.WithCallTimeout(15*time.Second))
	mustOK(t, rig.clean.Fence(bg(t), "r", 9), "Fence(9)")
	rig.fh.setPlan(func(op string, n int, _ []byte) fault {
		if op == "UpdateItem" && n <= 2 {
			return fault{respond: txConflict}
		}
		return fault{}
	})
	err := rig.store.Fence(bg(t), "r", 5)
	if !errors.Is(err, logstore.ErrFenced) || errors.Is(err, logstore.ErrUnavailable) {
		t.Fatalf("Fence(5) after 2 conflicts, stored 9 = %v, want ErrFenced only", err)
	}
	if got := rig.fh.count("UpdateItem"); got != 3 {
		t.Fatalf("%d UpdateItem requests, want 3", got)
	}
}

func TestFenceConflictPastCallerDeadline(t *testing.T) {
	t.Parallel()
	rig := newFaultRig(t, nil, dynamolog.WithCallTimeout(15*time.Second), dynamolog.WithMaxAttempts(1<<20))
	rig.fh.setPlan(func(op string, _ int, _ []byte) fault {
		if op == "UpdateItem" {
			return fault{respond: txConflict}
		}
		return fault{}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := rig.store.Fence(ctx, "r", 1)
	notSentinel(t, err, "Fence under conflicts past the caller's deadline")
	if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, logstore.ErrUnavailable) {
		t.Fatalf("Fence past the caller's deadline = %v, want the caller's DeadlineExceeded, not ErrUnavailable", err)
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Fatalf("took %v", took)
	}
}

// META contended on every attempt while the event item fails its condition: never a definite
// answer, ErrUnavailable once the attempts run out.
func TestPersistentContendedMetaIsUnavailable(t *testing.T) {
	t.Parallel()
	rig := newFaultRig(t, nil, dynamolog.WithCallTimeout(15*time.Second), dynamolog.WithMaxAttempts(3))
	mustOK(t, rig.clean.Append(bg(t), "r", 1, 3, logstoretest.Event("r", 1, "a")), "seed")
	mustOK(t, rig.clean.Fence(bg(t), "r", 5), "Fence(5)")
	rig.fh.setPlan(func(op string, _ int, _ []byte) fault {
		if op == "TransactWriteItems" {
			return fault{respond: cancelled("TransactionConflict", "ConditionalCheckFailed")}
		}
		return fault{}
	})
	for _, epoch := range []uint64{3, 5} {
		before := rig.fh.count("TransactWriteItems")
		wantUnavailable(t, rig.store.Append(bg(t), "r", 1, epoch, logstoretest.Event("r", 1, "b")), "contended META on every attempt")
		if got := rig.fh.count("TransactWriteItems") - before; got != 3 {
			t.Fatalf("epoch %d: %d attempts, want 3", epoch, got)
		}
	}
}

// A transaction cancelled for a reason on META that no retry clears (here a validation error) is a
// plain error, whatever the event item says: never ErrConflict or ErrFenced, which would tell the
// writer that someone else wrote, and never ErrUnavailable, since a retry cannot help. One request.
func TestNonTransientMetaReasonIsAPlainError(t *testing.T) {
	t.Parallel()
	rig := newFaultRig(t, nil, dynamolog.WithCallTimeout(15*time.Second))
	rig.fh.setPlan(func(op string, _ int, _ []byte) fault {
		if op == "TransactWriteItems" {
			return fault{respond: cancelled("ValidationError", "ConditionalCheckFailed")}
		}
		return fault{}
	})
	err := rig.store.Append(bg(t), "r", 1, 0, logstoretest.Event("r", 1, "w"))
	notSentinel(t, err, "Append cancelled for [ValidationError, ConditionalCheckFailed]")
	if errors.Is(err, logstore.ErrUnavailable) {
		t.Fatalf("Append cancelled for a validation reason = %v, want a plain error, not ErrUnavailable", err)
	}
	if got := rig.fh.count("TransactWriteItems"); got != 1 {
		t.Fatalf("%d requests for a non-transient cancellation, want 1", got)
	}
	rig.assertLog(t, "r")
}
