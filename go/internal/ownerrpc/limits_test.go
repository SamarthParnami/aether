package ownerrpc

import (
	"context"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/gen/aether/v1/aetherv1connect"
	"github.com/SamarthParnami/aether/go/internal/fanout"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/protocol"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

// Worst cases W26/W27 at the owner, called DIRECTLY over Connect (no gateway in front): the owner
// must hold its own line, for any caller that bypasses the gateway's checks.

// limitedOwner serves rt through NewHandler — the production mount, request limit included — and
// returns a Connect client for it.
func limitedOwner(t *testing.T, rt *roomruntime.Runtime) aetherv1connect.RoomServiceClient {
	t.Helper()
	mux := http.NewServeMux()
	mux.Handle(NewHandler(rt))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return aetherv1connect.NewRoomServiceClient(srv.Client(), srv.URL)
}

func kv(key string, value []byte) *aetherv1.EventBody {
	return &aetherv1.EventBody{Kind: &aetherv1.EventBody_KvSet{KvSet: &aetherv1.KeyValueSet{Key: key, Value: value}}}
}

// sized returns build(value) for the value length whose message encodes to exactly n bytes.
func sized[M proto.Message](t *testing.T, n int, build func(value []byte) M) M {
	t.Helper()
	buf := make([]byte, n)
	for l := n; l >= 0; l-- {
		m := build(buf[:l])
		if s := proto.Size(m); s == n {
			return m
		} else if s < n {
			break
		}
	}
	t.Fatalf("no message of exactly %d bytes", n)
	return *new(M)
}

func bodyOfSize(t *testing.T, n int) *aetherv1.EventBody {
	return sized(t, n, func(v []byte) *aetherv1.EventBody { return kv("k", v) })
}

func commit(room, client string, seq uint64, body *aetherv1.EventBody) *connect.Request[aetherv1.CommitRequest] {
	return connect.NewRequest(&aetherv1.CommitRequest{RoomId: room, ClientId: client, ClientSeq: seq, Body: body})
}

func logOf(t *testing.T, log logstore.LogStore, room string) []*aetherv1.Event {
	t.Helper()
	events, err := log.Read(context.Background(), room, 0)
	if err != nil {
		t.Fatal(err)
	}
	return events
}

// A body of exactly protocol.MaxEventBodyBytes commits; one byte more is answered Nack{INVALID} for
// that exact (room, client_seq) — a response, not an RPC error, so neither the gateway nor the SDK
// retries it — and nothing reaches the log. The refusal consumes nothing: the same client_seq then
// commits a normal body at the very next room_seq, so the dedup mark and room_seq never moved.
func TestOwnerRefusesAnOversizedCommitWithNackInvalid(t *testing.T) {
	ctx := context.Background()
	log := logstore.NewMemory()
	client := limitedOwner(t, roomruntime.New(log, fanout.NewMemory()))

	atCap := bodyOfSize(t, protocol.MaxEventBodyBytes)
	resp, err := client.Commit(ctx, commit("room", "A", 1, atCap))
	if err != nil {
		t.Fatalf("commit at the cap: %v", err)
	}
	if ev := resp.Msg.GetCommitted(); ev == nil || ev.GetRoomSeq() != 1 {
		t.Fatalf("commit of exactly %d bytes: outcome %v, want committed at room_seq 1", protocol.MaxEventBodyBytes, resp.Msg)
	}

	resp, err = client.Commit(ctx, commit("room", "A", 2, bodyOfSize(t, protocol.MaxEventBodyBytes+1)))
	if err != nil {
		t.Fatalf("oversized commit: RPC error %v (code %v), want a Nack response — an error reads as retryable",
			err, connect.CodeOf(err))
	}
	nack := resp.Msg.GetNack()
	if nack == nil || nack.GetRoomId() != "room" || nack.GetClientSeq() != 2 ||
		nack.GetReason() != aetherv1.NackReason_NACK_REASON_INVALID {
		t.Fatalf("oversized commit: outcome %v, want Nack{room, client_seq 2, INVALID}", resp.Msg)
	}
	if events := logOf(t, log, "room"); len(events) != 1 {
		t.Fatalf("log has %d events after the refusal, want 1 (the at-cap commit only)", len(events))
	}

	resp, err = client.Commit(ctx, commit("room", "A", 2, kv("k", []byte("small"))))
	if err != nil {
		t.Fatal(err)
	}
	if ev := resp.Msg.GetCommitted(); ev == nil || ev.GetRoomSeq() != 2 || ev.GetOriginClientSeq() != 2 {
		t.Fatalf("next commit outcome = %v, want committed at room_seq 2 with client_seq 2 "+
			"(the refusal must not advance the dedup mark or room_seq)", resp.Msg)
	}
	events := logOf(t, log, "room")
	if len(events) != 2 || string(events[1].GetBody().GetKvSet().GetValue()) != "small" {
		t.Fatalf("log = %v, want [at-cap, small]", events)
	}
	for _, ev := range events {
		if n := proto.Size(ev.GetBody()); n > protocol.MaxEventBodyBytes {
			t.Fatalf("log holds a %d-byte body, over the %d cap", n, protocol.MaxEventBodyBytes)
		}
	}
}

// A request over the owner's read limit is refused by Connect before the handler runs
// (RESOURCE_EXHAUSTED), and the log is unchanged; a request of exactly the limit is read (and, its
// body being over the event cap, Nacked). Without the limit both would be read and Nacked, so the
// error code is what proves the limit is in force.
func TestOwnerRefusesARequestOverItsReadLimit(t *testing.T) {
	ctx := context.Background()
	log := logstore.NewMemory()
	client := limitedOwner(t, roomruntime.New(log, fanout.NewMemory()))

	request := func(n int) *connect.Request[aetherv1.CommitRequest] {
		return connect.NewRequest(sized(t, n, func(v []byte) *aetherv1.CommitRequest {
			return &aetherv1.CommitRequest{RoomId: "room", ClientId: "A", ClientSeq: 1, Body: kv("k", v)}
		}))
	}

	resp, err := client.Commit(ctx, request(maxRequestBytes))
	if err != nil {
		t.Fatalf("request of exactly %d bytes: %v, want it read and Nacked", maxRequestBytes, err)
	}
	if resp.Msg.GetNack().GetReason() != aetherv1.NackReason_NACK_REASON_INVALID {
		t.Fatalf("request of exactly %d bytes: outcome %v, want Nack INVALID (body over the event cap)", maxRequestBytes, resp.Msg)
	}

	_, err = client.Commit(ctx, request(maxRequestBytes+1))
	if code := connect.CodeOf(err); code != connect.CodeResourceExhausted {
		t.Fatalf("request of %d bytes: err %v (code %v), want RESOURCE_EXHAUSTED from the read limit", maxRequestBytes+1, err, code)
	}
	if events := logOf(t, log, "room"); len(events) != 0 {
		t.Fatalf("log has %d events, want none", len(events))
	}
}

// The gateway relays one accepted client frame per request, so the largest frame it can accept, in
// the request it becomes, must be read by the owner and answered — here Nack{INVALID}, its body
// being over the event cap — never refused by the read limit: RESOURCE_EXHAUSTED would reach the
// client as the gateway's Nack{UNAVAILABLE}, which the SDK resubmits forever. This also measures
// the relayOverheadBytes the compile-time check in limits.go assumes, with the longest ids: a
// 128-byte room_id (the gateway's cap) and twice the 64-byte client_id the gateway derives.
func TestARelayedFullFrameFitsTheReadLimit(t *testing.T) {
	ctx := context.Background()
	log := logstore.NewMemory()
	client := limitedOwner(t, roomruntime.New(log, fanout.NewMemory()))

	room, clientID := strings.Repeat("r", 128), strings.Repeat("c", 128)
	frame := sized(t, protocol.MaxClientFrameBytes, func(v []byte) *aetherv1.ClientMessage {
		return &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Commit{Commit: &aetherv1.Commit{
			RoomId: room, ClientSeq: math.MaxUint64, Body: kv("k", v),
		}}}
	}).GetCommit()
	// What the gateway sends for it (gateway/server.go, the Commit relay).
	req := &aetherv1.CommitRequest{
		RoomId: frame.GetRoomId(), ClientId: clientID, ClientSeq: frame.GetClientSeq(), Body: frame.GetBody(),
	}
	if overhead := proto.Size(req) - protocol.MaxClientFrameBytes; overhead > relayOverheadBytes {
		t.Fatalf("a full frame relays as %d bytes, %d over the frame; limits.go assumes at most %d",
			proto.Size(req), overhead, relayOverheadBytes)
	}

	resp, err := client.Commit(ctx, connect.NewRequest(req))
	if err != nil {
		t.Fatalf("relayed %d-byte frame: err %v (code %v), want it read and Nacked — an RPC error reaches the "+
			"client as a retryable Nack{UNAVAILABLE}", protocol.MaxClientFrameBytes, err, connect.CodeOf(err))
	}
	if nack := resp.Msg.GetNack(); nack.GetReason() != aetherv1.NackReason_NACK_REASON_INVALID ||
		nack.GetClientSeq() != math.MaxUint64 {
		t.Fatalf("relayed %d-byte frame: outcome %v, want Nack{client_seq max, INVALID}", protocol.MaxClientFrameBytes, resp.Msg)
	}
	if events := logOf(t, log, room); len(events) != 0 {
		t.Fatalf("log has %d events, want none", len(events))
	}
}

// Malformed sequencing at the owner (W26), pinned to what roomcore's dedup does: it keeps one
// HIGH-WATER mark per client, and any client_seq at or below it is a duplicate — an exactly-once
// no-op answered DuplicateAck, never applied, never in the log. Each case also shows the client and
// the room carry on: its next seq commits at the next room_seq, and another client is unaffected.
func TestOwnerPinsMalformedSequencing(t *testing.T) {
	ctx := context.Background()
	value := func(ev *aetherv1.Event) string { return string(ev.GetBody().GetKvSet().GetValue()) }

	type step struct {
		client string
		seq    uint64
		val    string
		want   string // "committed" or "duplicate"
	}
	for _, tc := range []struct {
		name  string
		steps []step
		log   []string // the values in the log, in room_seq order
	}{
		{
			// The mark starts at 0, so client_seq 0 is a duplicate of nothing and can never land.
			name: "client_seq 0 is never applied",
			steps: []step{
				{"A", 0, "zero", "duplicate"},
				{"A", 1, "one", "committed"},
				{"A", 0, "zero-again", "duplicate"},
			},
			log: []string{"one"},
		},
		{
			// 3 was never sent, but the mark is 5: below it means "already durable" — the same
			// promise Joined.last_client_seq makes the SDK. A client that rewinds loses that commit.
			name: "client_seq going backwards is a no-op",
			steps: []step{
				{"A", 5, "five", "committed"},
				{"A", 3, "three", "duplicate"},
				{"B", 3, "b-three", "committed"}, // another client's seq space is its own
				{"A", 6, "six", "committed"},
			},
			log: []string{"five", "b-three", "six"},
		},
		{
			name: "same client_seq with a different body: the first body wins",
			steps: []step{
				{"A", 1, "first", "committed"},
				{"A", 1, "second", "duplicate"},
				{"B", 1, "b-first", "committed"},
				{"A", 2, "next", "committed"},
			},
			log: []string{"first", "b-first", "next"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			log := logstore.NewMemory()
			client := limitedOwner(t, roomruntime.New(log, fanout.NewMemory()))
			for _, s := range tc.steps {
				resp, err := client.Commit(ctx, commit("room", s.client, s.seq, kv("k", []byte(s.val))))
				if err != nil {
					t.Fatalf("commit (%s, %d): %v", s.client, s.seq, err)
				}
				got := "duplicate"
				if resp.Msg.GetCommitted() != nil {
					got = "committed"
				} else if resp.Msg.GetDuplicate() == nil {
					got = resp.Msg.String()
				}
				if got != s.want {
					t.Fatalf("commit (%s, %d, %q): %s, want %s", s.client, s.seq, s.val, got, s.want)
				}
			}

			events := logOf(t, log, "room")
			var vals []string
			for i, ev := range events {
				if ev.GetRoomSeq() != uint64(i+1) {
					t.Fatalf("log event %d has room_seq %d: the log has a gap", i, ev.GetRoomSeq())
				}
				vals = append(vals, value(ev))
			}
			if len(vals) != len(tc.log) {
				t.Fatalf("log = %q, want %q", vals, tc.log)
			}
			for i := range vals {
				if vals[i] != tc.log[i] {
					t.Fatalf("log = %q, want %q", vals, tc.log)
				}
			}

			// The materialized state agrees with the log: the key holds the last APPLIED value.
			snap, err := client.GetSnapshot(ctx, connect.NewRequest(&aetherv1.GetSnapshotRequest{RoomId: "room"}))
			if err != nil {
				t.Fatal(err)
			}
			if got := string(snap.Msg.GetState().GetEntries()["k"]); got != tc.log[len(tc.log)-1] {
				t.Fatalf("snapshot k = %q, want %q", got, tc.log[len(tc.log)-1])
			}
			if snap.Msg.GetRoomSeq() != uint64(len(tc.log)) {
				t.Fatalf("snapshot room_seq = %d, want %d", snap.Msg.GetRoomSeq(), len(tc.log))
			}
		})
	}
}
