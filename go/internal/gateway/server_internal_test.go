package gateway

import (
	"fmt"
	"testing"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
)

// send must disconnect (cancel) a client that isn't draining its outbound queue, rather than block
// the read loop forever — the design §9 "too slow to drain ⇒ disconnect" behavior. White-box so it
// drives a full queue deterministically, without depending on OS socket buffering.
func TestSendDisconnectsOnFullQueue(t *testing.T) {
	cancelled := false
	c := &conn{
		out:    make(chan *aetherv1.ServerMessage, 1),
		cancel: func() { cancelled = true },
	}

	c.send(&aetherv1.ServerMessage{}) // fits (cap 1)
	if cancelled {
		t.Fatal("send disconnected while the queue still had room")
	}

	c.send(&aetherv1.ServerMessage{}) // queue full ⇒ must disconnect
	if !cancelled {
		t.Fatal("send on a full queue must disconnect the conn, not block")
	}
}

// The SlowClient hook fires once per dropped connection, not once per frame that found the queue
// full — otherwise a single wedged client would read as a flood of slow clients on the dashboard.
func TestSendReportsSlowClientOnce(t *testing.T) {
	reports := 0
	c := &conn{
		srv:    &Server{obs: Observer{SlowClient: func() { reports++ }}},
		out:    make(chan *aetherv1.ServerMessage, 1),
		cancel: func() {},
	}

	c.send(&aetherv1.ServerMessage{}) // fits
	if reports != 0 {
		t.Fatalf("reported a slow client while the queue had room (%d)", reports)
	}
	for range 3 {
		c.send(&aetherv1.ServerMessage{}) // queue full every time
	}
	if reports != 1 {
		t.Fatalf("SlowClient reported %d times, want exactly 1", reports)
	}
}

// enqueue's two tiers, white-box with nobody serving the line: a Broadcast is dropped once
// ephemeralOpsLimit frames wait and never disconnects, however many arrive; a durable frame that
// finds the line full disconnects the client (it resumes from its cursor) rather than blocking
// the read loop or being dropped, which would lose a write the client believes is in flight.
func TestEnqueueDropsBroadcastsButDisconnectsOnAFullLine(t *testing.T) {
	cancelled := false
	room := &line{serving: true}
	c := &conn{lines: map[string]*line{"room": room}, token: &reign{}, cancel: func() { cancelled = true }}
	enqueue := func(m *aetherv1.ClientMessage) { c.enqueue(t.Context(), t.Context(), m, 1) }
	commit := &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Commit{Commit: &aetherv1.Commit{RoomId: "room"}}}
	broadcast := &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Broadcast{Broadcast: &aetherv1.Broadcast{RoomId: "room"}}}

	for range 10 * opsQueue {
		enqueue(broadcast)
	}
	if cancelled || len(room.frames) != ephemeralOpsLimit {
		t.Fatalf("after a broadcast flood: disconnected %v, %d queued; want connected with %d queued",
			cancelled, len(room.frames), ephemeralOpsLimit)
	}
	for len(room.frames) < opsQueue {
		enqueue(commit)
	}
	if cancelled {
		t.Fatal("disconnected while the line still had room for the commit")
	}
	enqueue(broadcast) // a full line: the broadcast is dropped, still no disconnect
	if cancelled {
		t.Fatal("a broadcast on a full line disconnected the client")
	}
	enqueue(commit) // a full line: the durable frame must disconnect
	if !cancelled {
		t.Fatal("a commit that found its line full was dropped without disconnecting the client")
	}
}

// What all lines of a connection hold together has a bound too, in frames and in bytes: somebody could
// otherwise spread any amount over rooms that they make up.
func TestEnqueueBoundsWhatWaitsInAllLines(t *testing.T) {
	for _, tc := range []struct {
		name string
		size int
		fit  int
	}{{"many", 1, maxQueued}, {"large", maxFrameBytes, maxQueuedBytes / maxFrameBytes}} {
		t.Run(tc.name, func(t *testing.T) {
			cancelled := false
			c := &conn{lines: map[string]*line{}, cancel: func() { cancelled = true }}
			frame := func(n int, m *aetherv1.ClientMessage) {
				room := fmt.Sprint("room-", n)
				switch b := m.GetBody().(type) {
				case *aetherv1.ClientMessage_Commit:
					b.Commit.RoomId = room
				case *aetherv1.ClientMessage_Broadcast:
					b.Broadcast.RoomId = room
				}
				c.lines[room] = &line{serving: true}
				c.enqueue(t.Context(), t.Context(), m, tc.size)
			}
			commit := func() *aetherv1.ClientMessage {
				return &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Commit{Commit: &aetherv1.Commit{}}}
			}
			for n := range tc.fit {
				frame(n, commit())
			}
			frame(tc.fit, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Broadcast{Broadcast: &aetherv1.Broadcast{}}})
			if cancelled || c.queued != tc.fit {
				t.Fatalf("disconnected %v, with %d of %d queued", cancelled, c.queued, tc.fit)
			}
			frame(tc.fit+1, commit())
			if !cancelled {
				t.Fatalf("%d frames of %d bytes are queued", c.queued, tc.size)
			}
		})
	}
}
