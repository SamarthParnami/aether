package gateway

import (
	"context"
	"encoding/binary"
	"sync"
	"testing"
	"testing/synctest"

	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/fanout"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

// maxFuzzFrames bounds one input's frames below opsQueue, so the run never trips the (correct)
// over-producer disconnect and every input must end with the connection alive.
const maxFuzzFrames = 32

// splitFuzzFrames decodes a fuzz input as a sequence of frames, each a 2-byte big-endian length then
// that many bytes (a short tail is the last frame).
func splitFuzzFrames(data []byte) [][]byte {
	var frames [][]byte
	for len(data) > 0 && len(frames) < maxFuzzFrames {
		if len(data) < 2 {
			frames = append(frames, data)
			break
		}
		n := int(binary.BigEndian.Uint16(data))
		data = data[2:]
		if n > len(data) {
			n = len(data)
		}
		frames = append(frames, data[:n])
		data = data[n:]
	}
	return frames
}

// joinFuzzFrames is splitFuzzFrames' inverse, for building seeds.
func joinFuzzFrames(frames ...[]byte) []byte {
	var out []byte
	for _, f := range frames {
		out = binary.BigEndian.AppendUint16(out, uint16(len(f)))
		out = append(out, f...)
	}
	return out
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
	return [][]byte{
		joinFuzzFrames(join, commit, commit, commit2, bcast, leave),
		joinFuzzFrames(commit, join, commit),
		joinFuzzFrames(join, other, resume, commit2, commit),
		joinFuzzFrames(noNonce, emptyCommit, join, emptyCommit),
		joinFuzzFrames(join, commit[:len(commit)-2], []byte{0xff, 0xff}, nil, commit),
		joinFuzzFrames(join, leave, leave, join, commit),
		// Regression (found by the fuzzer): an input that itself sends the harness's closing Ping id
		// made the drain goroutine close its channel twice, crashing the fuzz worker.
		joinFuzzFrames(m(&aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Ping{Ping: &aetherv1.Ping{Id: "fuzz-end"}}})),
		{0x00},
		{},
	}
}

// FuzzConnFrames drives a REAL gateway connection — read loop, ops worker, writer, relays — with
// arbitrary inbound frames, against a real owner (Connect over in-memory pipes) inside a synctest
// bubble. Properties, for any input:
//   - no panic, no deadlock or leaked goroutine (synctest fails the run on a stuck bubble);
//   - the connection stays alive: a final Ping is answered;
//   - the room's durable log stays well-formed: gap-free room_seq, every event has a non-empty body
//     within the commit cap, and no (client_id, client_seq) is applied twice;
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

// The harness really exercises the write path: seed 0 (join, commit ×2 with a replay, commit2,
// broadcast, leave) applies exactly two commits; seed 3 (empty-body commits) applies none.
func TestConnFramesHarnessWrites(t *testing.T) {
	seeds := fuzzSeedFrames()
	if head := runConnFrames(t, splitFuzzFrames(seeds[0])); head != 3 {
		t.Fatalf("seed 0: head = %d, want 3 (seed + 2 commits, the replay deduped)", head)
	}
	if head := runConnFrames(t, splitFuzzFrames(seeds[3])); head != 1 {
		t.Fatalf("seed 3: head = %d, want 1 (empty-body commits refused)", head)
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
		if n := proto.Size(ev.GetBody()); n == 0 || n > maxCommitBodyBytes {
			t.Fatalf("event %d body is %d bytes", ev.GetRoomSeq(), n)
		}
		k := key{ev.GetOriginClientId(), ev.GetOriginClientSeq()}
		if seen[k] {
			t.Fatalf("(client_id, client_seq) %v applied twice", k)
		}
		seen[k] = true
	}
	return uint64(len(events))
}
