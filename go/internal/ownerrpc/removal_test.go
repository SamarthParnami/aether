package ownerrpc_test

import (
	"testing"

	"connectrpc.com/connect"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/fanout"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

// Whoever was removed gets PERMISSION_DENIED from every call that says who they are, whatever cursor they
// claim. An older gateway does not say, and is served as before.
func TestARemovedParticipantIsPermissionDenied(t *testing.T) {
	ctx := t.Context()
	client := newClient(t, roomruntime.New(logstore.NewMemory(), fanout.NewMemory()))
	set := func(seq uint64, removed bool) {
		t.Helper()
		if _, err := client.Commit(ctx, connect.NewRequest(&aetherv1.CommitRequest{
			RoomId: "room", ClientId: "T", ClientSeq: seq, ParticipantId: "teacher",
			Body: &aetherv1.EventBody{Kind: &aetherv1.EventBody_RemovalSet{
				RemovalSet: &aetherv1.RemovalSet{ParticipantId: "sam", Removed: removed},
			}},
		})); err != nil {
			t.Fatal(err)
		}
	}
	join := func(who string, from uint64) error {
		_, err := client.GetSnapshot(ctx, connect.NewRequest(&aetherv1.GetSnapshotRequest{RoomId: "room", FromSeq: from, ParticipantId: who}))
		return err
	}
	// subscribe returns what the stream starts with, or how it is refused.
	subscribe := func(who string, from uint64, wantReady bool) (*aetherv1.SubscribeResponse, error) {
		stream, err := client.Subscribe(ctx, connect.NewRequest(&aetherv1.SubscribeRequest{
			RoomId: "room", FromSeq: from, WantReady: wantReady, ParticipantId: who,
		}))
		if err != nil {
			return nil, err
		}
		defer func() { _ = stream.Close() }()
		stream.Receive()
		return stream.Msg(), stream.Err()
	}

	set(1, true)
	wantCode(t, "a fresh join", join("sam", 0), connect.CodePermissionDenied)
	wantCode(t, "a resume", join("sam", 1), connect.CodePermissionDenied)
	for _, from := range []uint64{0, 1} {
		for _, ready := range []bool{true, false} {
			if from == 1 && !ready { // nothing would tell a refusal from a quiet room, but for the refusal
				continue
			}
			_, err := subscribe("sam", from, ready)
			wantCode(t, "a stream", err, connect.CodePermissionDenied)
		}
	}
	resp, err := client.Commit(ctx, connect.NewRequest(&aetherv1.CommitRequest{
		RoomId: "room", ClientId: "S", ClientSeq: 7, Body: kvBody("k", "v"), ParticipantId: "sam",
	}))
	if nack := resp.Msg.GetNack(); err != nil || nack.GetReason() != aetherv1.NackReason_NACK_REASON_PERMISSION_DENIED ||
		nack.GetClientSeq() != 7 || nack.GetRoomId() != "room" {
		t.Errorf("a commit: %v %v, want Nack PERMISSION_DENIED for client_seq 7", resp, err)
	}

	for _, who := range []string{"asha", ""} {
		if err := join(who, 0); err != nil {
			t.Errorf("join of %q: %v", who, err)
		}
		if err := join(who, 1); err != nil {
			t.Errorf("resume of %q: %v", who, err)
		}
		if m, err := subscribe(who, 0, true); err != nil || !m.GetReady() {
			t.Errorf("stream of %q starts with %v, %v, want ready", who, m, err)
		}
		if m, err := subscribe(who, 0, false); err != nil || m.GetEvent().GetRoomSeq() != 1 {
			t.Errorf("stream of %q without want_ready starts with %v, %v, want event 1", who, m, err)
		}
	}
	set(2, false)
	if err := join("sam", 1); err != nil {
		t.Errorf("let back in: %v", err)
	}
	if m, err := subscribe("sam", 0, true); err != nil || !m.GetReady() {
		t.Errorf("let back in, the stream starts with %v, %v", m, err)
	}
}
