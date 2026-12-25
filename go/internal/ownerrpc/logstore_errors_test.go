package ownerrpc_test

import (
	"bytes"
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/fanout"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/ownerrpc"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

// failingLog is a log store whose Append fails with err and, unless appendOnly, whose reads do too.
type failingLog struct {
	logstore.LogStore
	err        error
	appendOnly bool
	appends    atomic.Int32
}

func (f *failingLog) Append(context.Context, string, uint64, uint64, *aetherv1.Event) error {
	f.appends.Add(1)
	return f.err
}

func (f *failingLog) Read(ctx context.Context, roomID string, fromSeq uint64) ([]*aetherv1.Event, error) {
	if f.appendOnly {
		return f.LogStore.Read(ctx, roomID, fromSeq)
	}
	return nil, f.err
}

func (f *failingLog) Head(ctx context.Context, roomID string) (uint64, error) {
	if f.appendOnly {
		return f.LogStore.Head(ctx, roomID)
	}
	return 0, f.err
}

func (f *failingLog) ReadSnapshot(ctx context.Context, roomID string) ([]byte, uint64, bool, error) {
	if f.appendOnly {
		return f.LogStore.ReadSnapshot(ctx, roomID)
	}
	return nil, 0, false, f.err
}

// What a DynamoDB log returns when its own call timeout fires under a live caller: unavailability,
// with no deadline error in the chain.
var errLogBrownout = fmt.Errorf("dynamolog: read %q: %w: no answer within the call timeout", "room", logstore.ErrUnavailable)

// A log that does not answer is UNAVAILABLE on every RPC that reads it, never INTERNAL: the gateway
// freezes the room and the SDK resubmits, instead of a "bug" being reported for a brownout.
func TestLogUnavailableIsUnavailable(t *testing.T) {
	ctx := context.Background()
	client := newClient(t, roomruntime.New(&failingLog{LogStore: logstore.NewMemory(), err: errLogBrownout}, fanout.NewMemory()))

	_, err := client.Commit(ctx, commitReq("room", "x", 1, "k", "v"))
	wantCode(t, "Commit", err, connect.CodeUnavailable)
	_, err = client.GetSnapshot(ctx, connect.NewRequest(&aetherv1.GetSnapshotRequest{RoomId: "room"}))
	wantCode(t, "GetSnapshot", err, connect.CodeUnavailable)
	sub, err := client.Subscribe(ctx, connect.NewRequest(&aetherv1.SubscribeRequest{RoomId: "room"}))
	if err == nil {
		sub.Receive()
		err = sub.Err()
	}
	wantCode(t, "Subscribe", err, connect.CodeUnavailable)
}

// An append whose outcome is unknown because the log did not answer is UNAVAILABLE too. Resubmitting
// it is safe: the commit is deduplicated by (client_id, client_seq) if it did land.
func TestCommitAppendUnavailableIsUnavailable(t *testing.T) {
	log := &failingLog{LogStore: logstore.NewMemory(), err: errLogBrownout, appendOnly: true}
	client := newClient(t, roomruntime.New(log, fanout.NewMemory()))
	_, err := client.Commit(context.Background(), commitReq("room", "x", 1, "k", "v"))
	wantCode(t, "Commit", err, connect.CodeUnavailable)
}

// Unavailability outranks a deadline error in the same chain, as it does for the coordinator.
func TestLogUnavailabilityOutranksTheDeadline(t *testing.T) {
	for name, err := range map[string]error{
		"own timeout":             errLogBrownout,
		"with a deadline in it":   fmt.Errorf("%w: %w", logstore.ErrUnavailable, context.DeadlineExceeded),
		"throttled, then wrapped": fmt.Errorf("commit: %w", fmt.Errorf("%w: ThrottlingException", logstore.ErrUnavailable)),
	} {
		wantCode(t, name, ownerrpc.RoutingError(err), connect.CodeUnavailable)
	}
}

// An event the log refuses as it is gets a Nack INVALID for that commit: a definite answer the SDK
// treats as final. It is asked of the log once, never retried.
func TestCommitInvalidEventIsNackInvalid(t *testing.T) {
	log := &failingLog{
		LogStore: logstore.NewMemory(), appendOnly: true,
		err: fmt.Errorf("dynamolog: append: %w", logstore.ErrInvalidEvent),
	}
	client := newClient(t, roomruntime.New(log, fanout.NewMemory()))
	resp, err := client.Commit(context.Background(), commitReq("room", "x", 7, "k", "v"))
	wantNackInvalid(t, resp, err, "room", 7)
	if n := log.appends.Load(); n != 1 {
		t.Fatalf("Append called %d times, want 1 (a definite refusal is not retried)", n)
	}
}

// An event over logstore.MaxEventBytes, refused by the real in-memory store, is a Nack INVALID; it
// consumes no room_seq, and the room carries on with the next commit.
func TestCommitTooLargeIsNackInvalid(t *testing.T) {
	ctx := context.Background()
	log := logstore.NewMemory()
	client := newClient(t, roomruntime.New(log, fanout.NewMemory()))

	big := connect.NewRequest(&aetherv1.CommitRequest{
		RoomId: "room", ClientId: "x", ClientSeq: 1,
		Body: &aetherv1.EventBody{Kind: &aetherv1.EventBody_KvSet{KvSet: &aetherv1.KeyValueSet{
			Key: "k", Value: bytes.Repeat([]byte("x"), logstore.MaxEventBytes+1),
		}}},
	})
	resp, err := client.Commit(ctx, big)
	wantNackInvalid(t, resp, err, "room", 1)

	next, err := client.Commit(ctx, commitReq("room", "x", 2, "k", "v"))
	if err != nil {
		t.Fatalf("commit after the refused one: %v", err)
	}
	if ev := next.Msg.GetCommitted(); ev.GetRoomSeq() != 1 {
		t.Fatalf("next commit = %v, want committed at room_seq 1 (the refused event took no seq)", next.Msg)
	}
	if h, err := log.Head(ctx, "room"); err != nil || h != 1 {
		t.Fatalf("log head = %d, %v; want 1", h, err)
	}
}

func wantCode(t *testing.T, what string, err error, want connect.Code) {
	t.Helper()
	if got := connect.CodeOf(err); got != want {
		t.Fatalf("%s: code = %v (err=%v), want %v", what, got, err, want)
	}
}

func wantNackInvalid(t *testing.T, resp *connect.Response[aetherv1.CommitResponse], err error, room string, seq uint64) {
	t.Helper()
	if err != nil {
		t.Fatalf("commit = error %v (code %v), want a Nack INVALID response", err, connect.CodeOf(err))
	}
	n := resp.Msg.GetNack()
	if n.GetReason() != aetherv1.NackReason_NACK_REASON_INVALID || n.GetRoomId() != room || n.GetClientSeq() != seq {
		t.Fatalf("commit outcome = %v, want Nack{room %q, client_seq %d, INVALID}", resp.Msg, room, seq)
	}
}
