package gateway_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
)

// Contract sizes (limits.go). Pinned here so a silent change to a limit fails a test.
const (
	wantFrameCap     = 128 << 10
	wantCommitCap    = 64 << 10
	wantBroadcastCap = 16 << 10
	wantRoomIDCap    = 128
)

func rawFrame(ctx context.Context, t *testing.T, ws *websocket.Conn, typ websocket.MessageType, data []byte) {
	t.Helper()
	if err := ws.Write(ctx, typ, data); err != nil {
		t.Fatal(err)
	}
}

func marshal(t *testing.T, m *aetherv1.ClientMessage) []byte {
	t.Helper()
	b, err := proto.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func pingMsg(id string) *aetherv1.ClientMessage {
	return &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Ping{Ping: &aetherv1.Ping{Id: id}}}
}

// kvOfSize returns a KvSet body whose encoded size is exactly n bytes.
func kvOfSize(t *testing.T, n int) *aetherv1.EventBody {
	t.Helper()
	for v := n; v > 0; v-- {
		b := kvBody("k", strings.Repeat("x", v))
		if proto.Size(b) == n {
			return b
		}
	}
	t.Fatalf("no KvSet body encodes to %d bytes", n)
	return nil
}

func ephOfSize(t *testing.T, n int) *aetherv1.EphemeralBody {
	t.Helper()
	for v := n; v > 0; v-- {
		b := ephBody("k", strings.Repeat("x", v))
		if proto.Size(b) == n {
			return b
		}
	}
	t.Fatalf("no ephemeral body encodes to %d bytes", n)
	return nil
}

func wantNack(ctx context.Context, t *testing.T, ws *websocket.Conn, room string, seq uint64, reason aetherv1.NackReason) {
	t.Helper()
	n := readUntil(ctx, t, ws, func(m *aetherv1.ServerMessage) bool { return m.GetNack() != nil || m.GetError() != nil }).GetNack()
	if n.GetReason() != reason || n.GetRoomId() != room || n.GetClientSeq() != seq {
		t.Fatalf("got nack %v, want {%s seq %d %v}", n, room, seq, reason)
	}
}

// W26 — broken messages through the real gateway WebSocket, with a real token: every malformed
// frame is answered (Error INVALID, or Nack INVALID correlated to the commit) and never forwarded;
// the socket stays usable; afterwards a well-formed commit is applied exactly once and a second
// client's fresh view holds only the valid writes (nothing lost, nothing junk, nothing doubled).
func TestMalformedFramesRejectedEndToEnd(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	f := newAuthzFixture(ctx, t, 0)
	headA := f.head("class-a")
	ws := f.dial(f.token("student-1", "student", []string{"class-a"}, time.Hour))
	writeFrame(ctx, t, ws, joinMsg("class-a", "n"))
	if readFrame(ctx, t, ws).GetJoined() == nil {
		t.Fatal("expected Joined")
	}

	valid := marshal(t, commitMsg("class-a", 1, "v"))
	invalidUTF8Room := protowire.AppendTag(nil, 2, protowire.BytesType) // ClientMessage.commit
	invalidUTF8Room = protowire.AppendBytes(invalidUTF8Room, protowire.AppendString(protowire.AppendTag(nil, 1, protowire.BytesType), "\xff\xfe"))
	unknownField := protowire.AppendVarint(protowire.AppendTag(nil, 99, protowire.VarintType), 1)

	errorCases := map[string]struct {
		typ  websocket.MessageType
		data []byte
	}{
		"text frame":          {websocket.MessageText, []byte(`{"join":{"room_id":"class-a"}}`)},
		"garbage bytes":       {websocket.MessageBinary, []byte{0xff, 0xff, 0xff, 0xff}},
		"truncated commit":    {websocket.MessageBinary, valid[:len(valid)-3]},
		"empty frame":         {websocket.MessageBinary, nil},
		"invalid UTF-8 room":  {websocket.MessageBinary, invalidUTF8Room},
		"unknown frame field": {websocket.MessageBinary, unknownField},
		"length overflow":     {websocket.MessageBinary, []byte{0x12, 0xff, 0xff, 0xff, 0xff, 0x0f}},
		"join empty room":     {websocket.MessageBinary, marshal(t, joinMsg("", "n"))},
		"join wildcard room":  {websocket.MessageBinary, marshal(t, joinMsg("*", "n"))},
		"join control char":   {websocket.MessageBinary, marshal(t, joinMsg("class-\x01a", "n"))},
		"join long room":      {websocket.MessageBinary, marshal(t, joinMsg(strings.Repeat("r", wantRoomIDCap+1), "n"))},
		"join long nonce":     {websocket.MessageBinary, marshal(t, joinMsg("class-a", strings.Repeat("n", 129)))},
	}
	for name, tc := range errorCases {
		rawFrame(ctx, t, ws, tc.typ, tc.data)
		m := readUntil(ctx, t, ws, func(m *aetherv1.ServerMessage) bool {
			return m.GetError() != nil || m.GetNack() != nil || m.GetJoined() != nil
		})
		if m.GetError().GetCode() != "INVALID" {
			t.Fatalf("%s: got %v, want Error{INVALID}", name, m)
		}
	}

	nackCases := []struct {
		name string
		m    *aetherv1.ClientMessage
		room string
		seq  uint64
	}{
		{"commit without body", &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Commit{Commit: &aetherv1.Commit{RoomId: "class-a", ClientSeq: 2}}}, "class-a", 2},
		{"commit empty body", &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Commit{Commit: &aetherv1.Commit{RoomId: "class-a", ClientSeq: 3, Body: &aetherv1.EventBody{}}}}, "class-a", 3},
		{"commit empty room", commitMsg("", 4, "x"), "", 4},
		{"commit wildcard room", commitMsg("*", 5, "x"), "*", 5},
		{"commit long room", commitMsg(strings.Repeat("r", 4096), 6, "x"), "", 6}, // never echoed back
		{"broadcast empty body", &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Broadcast{Broadcast: &aetherv1.Broadcast{RoomId: "class-a"}}}, "class-a", 0},
	}
	for _, tc := range nackCases {
		writeFrame(ctx, t, ws, tc.m)
		n := readUntil(ctx, t, ws, func(m *aetherv1.ServerMessage) bool { return m.GetNack() != nil || m.GetError() != nil }).GetNack()
		if n.GetReason() != aetherv1.NackReason_NACK_REASON_INVALID || n.GetRoomId() != tc.room || n.GetClientSeq() != tc.seq {
			t.Fatalf("%s: nack = %v, want INVALID {%q seq %d}", tc.name, n, tc.room, tc.seq)
		}
	}
	if got := f.head("class-a"); got != headA {
		t.Fatalf("class-a head moved %d → %d: a malformed frame reached the log", headA, got)
	}

	// The socket is still served: Ping answers, and a valid commit is applied exactly once — even
	// when the client re-sends it (dedup), the head moves by one.
	writeFrame(ctx, t, ws, pingMsg("alive"))
	if readUntil(ctx, t, ws, func(m *aetherv1.ServerMessage) bool { return m.GetPong() != nil }).GetPong().GetId() != "alive" {
		t.Fatal("no pong after malformed frames")
	}
	rawFrame(ctx, t, ws, websocket.MessageBinary, valid)
	ev := readUntil(ctx, t, ws, func(m *aetherv1.ServerMessage) bool { return m.GetEvent() != nil }).GetEvent()
	if ev.GetOriginClientSeq() != 1 || ev.GetRoomSeq() != headA+1 {
		t.Fatalf("valid commit: %v, want seq 1 at %d", ev, headA+1)
	}
	rawFrame(ctx, t, ws, websocket.MessageBinary, valid) // replay
	writeFrame(ctx, t, ws, pingMsg("after-replay"))
	readUntil(ctx, t, ws, func(m *aetherv1.ServerMessage) bool { return m.GetPong().GetId() == "after-replay" })
	if got := f.head("class-a"); got != headA+1 {
		t.Fatalf("class-a head = %d after a replayed commit, want %d (applied once)", got, headA+1)
	}

	// A second client's fresh view: exactly the seed + the one valid write.
	tutor := f.dial(f.token("tutor-1", "tutor", []string{"class-a"}, time.Hour))
	writeFrame(ctx, t, tutor, joinMsg("class-a", "t"))
	j := readFrame(ctx, t, tutor).GetJoined()
	if j.GetCurrentSeq() != headA+1 || string(j.GetSnapshot().GetState().GetEntries()["slide"]) != "v" {
		t.Fatalf("second client joined at %d with slide %q, want %d / v", j.GetCurrentSeq(), j.GetSnapshot().GetState().GetEntries()["slide"], headA+1)
	}
}

// W27 — oversized messages: a commit body over 64 KiB, or a broadcast body over 16 KiB, is Nacked
// INVALID and never forwarded (exactly at the cap is accepted); a frame over 128 KiB closes that
// socket 1009 without disturbing anyone else, and the client reconnects with the same token and
// resumes from its cursor with nothing lost.
func TestOversizedFramesEndToEnd(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f := newAuthzFixture(ctx, t, 0)
	headA := f.head("class-a")
	tok := f.token("student-1", "student", []string{"class-a"}, time.Hour)
	ws := f.dial(tok)
	writeFrame(ctx, t, ws, joinMsg("class-a", "n"))
	if readFrame(ctx, t, ws).GetJoined() == nil {
		t.Fatal("expected Joined")
	}
	tutor := f.dial(f.token("tutor-1", "tutor", []string{"class-a"}, time.Hour))
	writeFrame(ctx, t, tutor, joinMsg("class-a", "t"))
	if readFrame(ctx, t, tutor).GetJoined() == nil {
		t.Fatal("expected Joined")
	}

	commitSized := func(seq uint64, size int) *aetherv1.ClientMessage {
		return &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Commit{Commit: &aetherv1.Commit{
			RoomId: "class-a", ClientSeq: seq, Body: kvOfSize(t, size),
		}}}
	}
	writeFrame(ctx, t, ws, commitSized(1, wantCommitCap+1))
	wantNack(ctx, t, ws, "class-a", 1, aetherv1.NackReason_NACK_REASON_INVALID)
	if got := f.head("class-a"); got != headA {
		t.Fatalf("an oversized commit reached the log (head %d → %d)", headA, got)
	}
	writeFrame(ctx, t, ws, commitSized(2, wantCommitCap)) // exactly at the cap: accepted
	if ev := readUntil(ctx, t, ws, func(m *aetherv1.ServerMessage) bool { return m.GetEvent() != nil || m.GetNack() != nil }).GetEvent(); ev.GetOriginClientSeq() != 2 {
		t.Fatalf("a commit exactly at the cap was not applied: %v", ev)
	}

	writeFrame(ctx, t, ws, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Broadcast{Broadcast: &aetherv1.Broadcast{
		RoomId: "class-a", Body: ephOfSize(t, wantBroadcastCap+1),
	}}})
	wantNack(ctx, t, ws, "class-a", 0, aetherv1.NackReason_NACK_REASON_INVALID)

	// A frame exactly at the frame cap is read (a Ping whose id fills it is answered) …
	atCap := pingMsg("")
	for n := wantFrameCap; proto.Size(atCap) != wantFrameCap; n-- {
		if n == 0 {
			t.Fatal("no Ping encodes to exactly the frame cap")
		}
		atCap.GetPing().Id = strings.Repeat("p", n)
	}
	writeFrame(ctx, t, ws, atCap)
	if p := readUntil(ctx, t, ws, func(m *aetherv1.ServerMessage) bool { return m.GetPong() != nil }).GetPong(); len(p.GetId()) != len(atCap.GetPing().GetId()) {
		t.Fatal("frame at the cap not answered")
	}

	// … one byte more closes the socket with 1009 (message too big).
	over := make([]byte, wantFrameCap+1)
	rawFrame(ctx, t, ws, websocket.MessageBinary, over)
	var err error
	for err == nil {
		_, _, err = ws.Read(ctx)
	}
	if websocket.CloseStatus(err) != websocket.StatusMessageTooBig {
		var ce websocket.CloseError
		_ = errors.As(err, &ce)
		t.Fatalf("oversized frame: close %v (%v), want 1009", websocket.CloseStatus(err), err)
	}

	// Nobody else noticed: the tutor still commits and sees its event right after the student's.
	writeFrame(ctx, t, tutor, commitMsg("class-a", 1, "after"))
	tev := readUntil(ctx, t, tutor, func(m *aetherv1.ServerMessage) bool {
		return m.GetEvent() != nil && m.GetEvent().GetOriginClientSeq() == 1 && string(m.GetEvent().GetBody().GetKvSet().GetValue()) == "after"
	}).GetEvent()
	if tev.GetRoomSeq() != headA+2 {
		t.Fatalf("tutor's commit at %d, want %d", tev.GetRoomSeq(), headA+2)
	}

	// The student reconnects with the same (still valid) token and resumes from its cursor: no
	// snapshot, and the next event is exactly the tutor's write (nothing lost, nothing doubled).
	again := f.dial(tok)
	writeFrame(ctx, t, again, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Join{Join: &aetherv1.Join{
		RoomId: "class-a", FromSeq: headA + 1, SessionNonce: "n",
	}}})
	if j := readFrame(ctx, t, again).GetJoined(); j == nil || j.GetSnapshot() != nil {
		t.Fatalf("resume: %v, want Joined without a snapshot", j)
	}
	rev := readUntil(ctx, t, again, func(m *aetherv1.ServerMessage) bool { return m.GetEvent() != nil }).GetEvent()
	if rev.GetRoomSeq() != headA+2 || string(rev.GetBody().GetKvSet().GetValue()) != "after" {
		t.Fatalf("resumed stream starts with %v, want the tutor's write at %d", rev, headA+2)
	}
}
