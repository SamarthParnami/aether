package gateway

import (
	"context"
	"encoding/binary"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/fanout"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/protocol"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

// maxFuzzFrames bounds one input's frames below opsQueue, so the run never trips the (correct)
// over-producer disconnect and every input must end with the connection alive.
const maxFuzzFrames = 32

// bigFuzzFrame is the 2-byte length that announces a 3-byte length after it, so a seed can carry a
// frame over 64 KiB (a commit body past the 256 KiB cap). Inputs written before it stay valid.
const bigFuzzFrame = 0xffff

// splitFuzzFrames decodes a fuzz input as a sequence of frames, each a 2-byte big-endian length then
// that many bytes (a short tail is the last frame). A length of bigFuzzFrame is followed by the real
// length in 3 bytes.
func splitFuzzFrames(data []byte) [][]byte {
	var frames [][]byte
	for len(data) > 0 && len(frames) < maxFuzzFrames {
		if len(data) < 2 {
			frames = append(frames, data)
			break
		}
		n := int(binary.BigEndian.Uint16(data))
		data = data[2:]
		if n == bigFuzzFrame && len(data) >= 3 {
			n = int(data[0])<<16 | int(data[1])<<8 | int(data[2])
			data = data[3:]
		}
		n = min(n, len(data))
		frames = append(frames, data[:n])
		data = data[n:]
	}
	return frames
}

// joinFuzzFrames is splitFuzzFrames' inverse, for building seeds.
func joinFuzzFrames(frames ...[]byte) []byte {
	var out []byte
	for _, f := range frames {
		if len(f) >= bigFuzzFrame {
			out = binary.BigEndian.AppendUint16(out, bigFuzzFrame)
			out = append(out, byte(len(f)>>16), byte(len(f)>>8), byte(len(f)))
		} else {
			out = binary.BigEndian.AppendUint16(out, uint16(len(f)))
		}
		out = append(out, f...)
	}
	return out
}

// fuzzKVOfSize is a KvSet body whose encoded size is exactly n bytes.
func fuzzKVOfSize(key string, n int) *aetherv1.EventBody {
	for v := n; v > 0; v-- {
		if b := eventBody(key, strings.Repeat("x", v)); proto.Size(b) == n {
			return b
		}
	}
	panic("no KvSet body of that size")
}

func fuzzSeedFrames() [][]byte {
	m := func(msg *aetherv1.ClientMessage) []byte {
		b, err := proto.Marshal(msg)
		if err != nil {
			panic(err)
		}
		return b
	}
	join := m(&aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Join{Join: &aetherv1.Join{RoomId: "room", SessionNonce: "n"}}})
	commit := m(&aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Commit{Commit: &aetherv1.Commit{RoomId: "room", ClientSeq: 1, Body: eventBody("k", "v")}}})
	commit2 := m(&aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Commit{Commit: &aetherv1.Commit{RoomId: "room", ClientSeq: 2, Body: eventBody("k", "w")}}})
	bcast := m(&aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Broadcast{Broadcast: &aetherv1.Broadcast{RoomId: "room", Body: &aetherv1.EphemeralBody{
		Kind: &aetherv1.EphemeralBody_KvSet{KvSet: &aetherv1.KeyValueSet{Key: "c", Value: []byte("1")}},
	}}}})
	leave := m(&aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Leave{Leave: &aetherv1.Leave{RoomId: "room"}}})
	other := m(&aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Join{Join: &aetherv1.Join{RoomId: "other", SessionNonce: "n"}}})
	resume := m(&aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Join{Join: &aetherv1.Join{RoomId: "room", FromSeq: 1, SessionNonce: "n"}}})
	noNonce := m(&aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Join{Join: &aetherv1.Join{RoomId: "room"}}})
	emptyCommit := m(&aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Commit{Commit: &aetherv1.Commit{RoomId: "room", ClientSeq: 3}}})
	hand := func(seq uint64, id string) []byte {
		return m(&aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Commit{Commit: &aetherv1.Commit{RoomId: "room", ClientSeq: seq, Body: &aetherv1.EventBody{
			Kind: &aetherv1.EventBody_HandRaise{HandRaise: &aetherv1.HandRaise{ParticipantId: id, Raised: true}},
		}}}})
	}
	joinTo := func(room, nonce string) []byte {
		return m(&aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Join{Join: &aetherv1.Join{RoomId: room, SessionNonce: nonce}}})
	}
	commitTo := func(room string, seq uint64, b *aetherv1.EventBody) []byte {
		return m(&aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Commit{Commit: &aetherv1.Commit{RoomId: room, ClientSeq: seq, Body: b}}})
	}
	bcastTo := func(room string, b *aetherv1.EphemeralBody) []byte {
		return m(&aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Broadcast{Broadcast: &aetherv1.Broadcast{RoomId: room, Body: b}}})
	}
	ev := func(kind any) *aetherv1.EventBody {
		b := &aetherv1.EventBody{}
		switch k := kind.(type) {
		case *aetherv1.MuteSet:
			b.Kind = &aetherv1.EventBody_MuteSet{MuteSet: k}
		case *aetherv1.SlideSet:
			b.Kind = &aetherv1.EventBody_SlideSet{SlideSet: k}
		case *aetherv1.AdminOverride:
			b.Kind = &aetherv1.EventBody_AdminOverride{AdminOverride: k}
		}
		return b
	}
	eph := func(kind any) *aetherv1.EphemeralBody {
		b := &aetherv1.EphemeralBody{}
		switch k := kind.(type) {
		case *aetherv1.Cursor:
			b.Kind = &aetherv1.EphemeralBody_Cursor{Cursor: k}
		case *aetherv1.Presence:
			b.Kind = &aetherv1.EphemeralBody_Presence{Presence: k}
		case *aetherv1.KeyValueSet:
			b.Kind = &aetherv1.EphemeralBody_KvSet{KvSet: k}
		}
		return b
	}
	ephOfSize := func(n int) *aetherv1.EphemeralBody {
		for v := n; v > 0; v-- {
			if b := eph(&aetherv1.KeyValueSet{Key: "c", Value: []byte(strings.Repeat("x", v))}); proto.Size(b) == n {
				return b
			}
		}
		panic("no ephemeral body of that size")
	}
	long := func(n int) string { return strings.Repeat("p", n) }
	return [][]byte{
		joinFuzzFrames(join, commit, commit, commit2, bcast, leave),
		joinFuzzFrames(commit, join, commit),
		joinFuzzFrames(join, other, resume, commit2, commit),
		joinFuzzFrames(noNonce, emptyCommit, join, emptyCommit),
		joinFuzzFrames(join, commit[:len(commit)-2], []byte{0xff, 0xff}, nil, commit),
		joinFuzzFrames(join, leave, leave, join, commit),
		// Body rules: a reserved id and an over-long id are refused; their near neighbours apply.
		joinFuzzFrames(join, hand(4, "__proto__"), hand(5, "_proto__"), hand(6, long(129)), hand(7, long(128))),
		// Regression (found by the fuzzer): an input that itself sends the harness's closing Ping id
		// made the drain goroutine close its channel twice, crashing the fuzz worker.
		joinFuzzFrames(m(&aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Ping{Ping: &aetherv1.Ping{Id: "fuzz-end"}}})),
		{0x00},
		{},
		// One seed per rejection reason (TestConnFramesHarnessWrites checks what each applies).
		// [10] Join: empty, wildcard, 129-byte, spaced, control-character room; 129-byte nonce; no
		// nonce; then a good join, a second join with another nonce, and an out-of-scope room.
		joinFuzzFrames(joinTo("", "n"), joinTo("*", "n"), joinTo(long(129), "n"), joinTo("ro om", "n"), joinTo("ro\x01om", "n"),
			joinTo("room", long(129)), noNonce, join, joinTo("room", "other-nonce"), other),
		// [11] Commit room: empty, wildcard, 129-byte, spaced, out of scope; no body; empty body.
		joinFuzzFrames(join, commitTo("", 1, eventBody("k", "v")), commitTo("*", 2, eventBody("k", "v")),
			commitTo(long(129), 3, eventBody("k", "v")), commitTo("ro om", 4, eventBody("k", "v")),
			commitTo("other", 5, eventBody("k", "v")), commitTo("room", 6, nil), commitTo("room", 7, &aetherv1.EventBody{})),
		// [12] Commit body rules, each refused, then two valid neighbours.
		joinFuzzFrames(join,
			commitTo("room", 1, eventBody("__proto__", "v")), commitTo("room", 2, eventBody("constructor", "v")),
			commitTo("room", 3, eventBody(strings.Repeat("k", 257), "v")), hand(4, "prototype"), hand(5, long(129)),
			commitTo("room", 6, ev(&aetherv1.MuteSet{ParticipantId: "__proto__", Muted: true})),
			commitTo("room", 7, ev(&aetherv1.SlideSet{DeckId: long(129)})),
			commitTo("room", 8, ev(&aetherv1.AdminOverride{Reason: strings.Repeat("r", 1025)})),
			commitTo("room", 9, ev(&aetherv1.AdminOverride{Action: &aetherv1.AdminOverride_Mute{Mute: &aetherv1.MuteSet{ParticipantId: "__proto__"}}})),
			commitTo("room", 10, ev(&aetherv1.AdminOverride{Action: &aetherv1.AdminOverride_Release{Release: &aetherv1.OverrideRelease{
				Target: &aetherv1.OverrideRelease_MuteParticipantId{MuteParticipantId: "constructor"},
			}}})),
			commitTo("room", 11, eventBody("_proto_", "v")), commitTo("room", 12, ev(&aetherv1.SlideSet{DeckId: long(128)}))),
		// [13] Broadcast: no body, empty body, bad rooms, out of scope, body rules, 16 KiB + 1, at the
		// 16 KiB cap, and before any join.
		joinFuzzFrames(bcastTo("room", nil), join, bcastTo("room", nil), bcastTo("room", &aetherv1.EphemeralBody{}),
			bcastTo("", eph(&aetherv1.Cursor{ParticipantId: "p"})), bcastTo("ro om", eph(&aetherv1.Cursor{ParticipantId: "p"})),
			bcastTo("other", eph(&aetherv1.Cursor{ParticipantId: "p"})), bcastTo("room", eph(&aetherv1.Cursor{ParticipantId: "__proto__"})),
			bcastTo("room", eph(&aetherv1.Presence{ParticipantId: "p", DisplayName: strings.Repeat("n", 257)})),
			bcastTo("room", eph(&aetherv1.Presence{ParticipantId: long(129)})),
			bcastTo("room", ephOfSize(protocol.MaxEphemeralBodyBytes+1)), bcastTo("room", ephOfSize(protocol.MaxEphemeralBodyBytes))),
		// [14] Commit body size: 256 KiB + 1 refused, exactly 256 KiB applied.
		joinFuzzFrames(join, commitTo("room", 1, fuzzKVOfSize("big", protocol.MaxEventBodyBytes+1)), commitTo("room", 2, fuzzKVOfSize("big", protocol.MaxEventBodyBytes))),
	}
}

// FuzzConnFrames drives a REAL gateway connection — read loop, ops worker, writer, relays — with
// arbitrary inbound frames, against a real owner (Connect over in-memory pipes) inside a synctest
// bubble. Properties, for any input:
//   - no panic, no deadlock or leaked goroutine (synctest fails the run on a stuck bubble);
//   - the connection stays alive: a final Ping is answered;
//   - the room's durable log stays well-formed: gap-free room_seq, every event's body passes
//     protocol.ValidateEventBody (non-empty, within the size cap, well-formed ids, keys and names),
//     and no (client_id, client_seq) is applied twice;
//   - a room outside the principal's scope ("other") is never written.
//
// Seed corpus: fuzzSeedFrames (f.Add) plus testdata/fuzz/FuzzConnFrames. Run it with
// `go test -run '^$' -fuzz FuzzConnFrames ./internal/gateway/`.
func FuzzConnFrames(f *testing.F) {
	for _, s := range fuzzSeedFrames() {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, data []byte) { runConnFrames(t, splitFuzzFrames(data)) })
}

// runConnFrames is the FuzzConnFrames harness: it serves frames over one connection and checks the
// properties. It returns the scoped room's log head (the seed commit is seq 1).
func runConnFrames(t *testing.T, frames [][]byte) uint64 {
	var head uint64
	synctest.Test(t, func(t *testing.T) {
		bg := context.Background()
		co := coord.NewMemory()
		log := logstore.NewMemory()
		rt := roomruntime.New(log, fanout.NewMemory(),
			roomruntime.WithNodeID("owner"), roomruntime.WithAddr("owner"), roomruntime.WithCoordinator(co))
		httpClient, stop := serveInMemOwner(rt)
		defer stop()
		for _, room := range []string{"room", "other"} {
			if _, applied, err := rt.Commit(bg, room, "seed", 1, eventBody("k", "0")); err != nil || !applied {
				t.Fatalf("seed %s: applied=%v err=%v", room, applied, err)
			}
		}
		srv := NewServer(DevAuthenticator{Header: "X"}, NewOwnerLocator(co, WithLocatorHTTPClient(httpClient)))
		client, server := newFramePipe()
		ctx, cancel := context.WithCancel(bg)
		done := make(chan struct{})
		go func() {
			defer close(done)
			newConn(srv, Principal{ID: "fuzz", Rooms: []string{"room"}}, server).run(ctx)
		}()

		pong := make(chan struct{})
		var pongOnce sync.Once // the input may itself Ping "fuzz-end" (the fuzzer learns the literal)
		go func() {            // drain everything the server sends; note the final Pong
			for {
				data, err := client.ReadFrame(ctx)
				if err != nil {
					return
				}
				var m aetherv1.ServerMessage
				if proto.Unmarshal(data, &m) == nil && m.GetPong().GetId() == "fuzz-end" {
					pongOnce.Do(func() { close(pong) })
				}
			}
		}()
		for _, fr := range frames {
			if err := client.WriteFrame(ctx, fr); err != nil {
				t.Fatalf("connection dropped mid-input: %v", err)
			}
		}
		synctest.Wait() // every frame served before the closing Ping
		end, _ := proto.Marshal(&aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Ping{Ping: &aetherv1.Ping{Id: "fuzz-end"}}})
		if err := client.WriteFrame(ctx, end); err != nil {
			t.Fatalf("connection dropped: %v", err)
		}
		<-pong

		head = checkFuzzLog(t, log, "room")
		if h, _ := log.Head(bg, "other"); h != 1 {
			t.Fatalf("out-of-scope room written: head %d", h)
		}
		cancel()
		<-done
	})
	return head
}

// The harness really exercises the write path and every rejection seed: seed 0 (join, commit ×2
// with a replay, commit2, broadcast, leave) applies exactly two commits; seed 3 (empty-body commits)
// applies none; seeds 6 and 12 (body rules) apply only their valid neighbours; seeds 10, 11 and 13
// (join, commit-room and broadcast rejections) apply nothing; seed 14 applies only the commit at the
// 256 KiB cap.
func TestConnFramesHarnessWrites(t *testing.T) {
	seeds := fuzzSeedFrames()
	if head := runConnFrames(t, splitFuzzFrames(seeds[0])); head != 3 {
		t.Fatalf("seed 0: head = %d, want 3 (seed + 2 commits, the replay deduped)", head)
	}
	if head := runConnFrames(t, splitFuzzFrames(seeds[3])); head != 1 {
		t.Fatalf("seed 3: head = %d, want 1 (empty-body commits refused)", head)
	}
	for i, want := range map[int]uint64{6: 3, 10: 1, 11: 1, 12: 3, 13: 1, 14: 2} {
		if head := runConnFrames(t, splitFuzzFrames(seeds[i])); head != want {
			t.Fatalf("seed %d: head = %d, want %d", i, head, want)
		}
	}
	// The big-frame escape round-trips, and inputs in the plain 2-byte form decode as before.
	big := make([]byte, 300<<10)
	if got := splitFuzzFrames(joinFuzzFrames([]byte("a"), big, []byte("b"))); len(got) != 3 || len(got[1]) != len(big) || string(got[2]) != "b" {
		t.Fatalf("big frame escape: %d frames", len(got))
	}
}

func checkFuzzLog(t *testing.T, log *logstore.Memory, room string) uint64 {
	t.Helper()
	events, err := log.Read(context.Background(), room, 0)
	if err != nil {
		t.Fatal(err)
	}
	type key struct {
		id  string
		seq uint64
	}
	seen := map[key]bool{}
	for i, ev := range events {
		if ev.GetRoomSeq() != uint64(i+1) {
			t.Fatalf("log gap: event %d has room_seq %d", i, ev.GetRoomSeq())
		}
		if err := protocol.ValidateEventBody(ev.GetBody()); err != nil {
			t.Fatalf("event %d in the log breaks a body rule: %v", ev.GetRoomSeq(), err)
		}
		k := key{ev.GetOriginClientId(), ev.GetOriginClientSeq()}
		if seen[k] {
			t.Fatalf("(client_id, client_seq) %v applied twice", k)
		}
		seen[k] = true
	}
	return uint64(len(events))
}
