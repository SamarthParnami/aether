package gateway

import (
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

// enqueue's two tiers, white-box with no worker draining the queue: a Broadcast is dropped once
// ephemeralOpsLimit frames wait and never disconnects, however many arrive; a durable frame that
// finds the queue full disconnects the client (it resumes from its cursor) rather than blocking
// the read loop or being dropped, which would lose a write the client believes is in flight.
func TestEnqueueDropsBroadcastsButDisconnectsOnAFullDurableQueue(t *testing.T) {
	cancelled := false
	c := &conn{
		ops:    make(chan *aetherv1.ClientMessage, opsQueue),
		cancel: func() { cancelled = true },
	}
	commit := &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Commit{Commit: &aetherv1.Commit{RoomId: "room"}}}
	broadcast := &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Broadcast{Broadcast: &aetherv1.Broadcast{RoomId: "room"}}}

	for range 10 * opsQueue {
		c.enqueue(broadcast)
	}
	if cancelled || len(c.ops) != ephemeralOpsLimit {
		t.Fatalf("after a broadcast flood: disconnected %v, %d queued; want connected with %d queued",
			cancelled, len(c.ops), ephemeralOpsLimit)
	}
	for len(c.ops) < opsQueue {
		c.enqueue(commit)
	}
	if cancelled {
		t.Fatal("disconnected while the queue still had room for the commit")
	}
	c.enqueue(broadcast) // a full queue: the broadcast is dropped, still no disconnect
	if cancelled {
		t.Fatal("a broadcast on a full queue disconnected the client")
	}
	c.enqueue(commit) // a full queue: the durable frame must disconnect
	if !cancelled {
		t.Fatal("a commit that found the ops queue full was dropped without disconnecting the client")
	}
}
