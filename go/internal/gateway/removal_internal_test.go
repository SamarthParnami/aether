package gateway

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/coder/websocket"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
)

// slowClose is a client that does not answer the closing handshake until told to.
type slowClose struct {
	*framePipe
	began, answer chan struct{}
}

func (p *slowClose) closeWithStatus(websocket.StatusCode, string) error {
	close(p.began)
	<-p.answer
	return p.Close()
}

// Somebody who was removed can hold the closing handshake up for seconds. Nothing that they send
// meanwhile is served, for no room.
func TestNothingIsServedWhileARemovedParticipantIsClosed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, gws := newDSTCluster(1, 1, 1)
		defer c.stopAll()
		for _, room := range []string{"room", "other"} {
			if _, err := c.owners[0].Join(t.Context(), room); err != nil {
				t.Fatal(err)
			}
		}
		ctx, cancel := context.WithCancel(t.Context())
		client, server := newFramePipe()
		pipe := &slowClose{framePipe: server, began: make(chan struct{}), answer: make(chan struct{})}
		done := make(chan struct{})
		go func() {
			defer close(done)
			newConn(gws[0], Principal{ID: "sam", Rooms: []string{AllRooms}}, pipe).run(ctx)
		}()
		defer func() { cancel(); <-done }()
		joinRoom(ctx, t, client, "room", "n")
		readPipe(ctx, t, client) // Joined
		if _, _, err := c.owners[0].Commit(ctx, "room", "admin", 1, &aetherv1.EventBody{Kind: &aetherv1.EventBody_RemovalSet{
			RemovalSet: &aetherv1.RemovalSet{ParticipantId: "sam", Removed: true},
		}}); err != nil {
			t.Fatal(err)
		}
		<-pipe.began
		joinRoom(ctx, t, client, "other", "n")
		rctx, rcancel := context.WithTimeout(ctx, 500*time.Millisecond)
		defer rcancel()
		if data, err := client.ReadFrame(rctx); err == nil {
			t.Errorf("a Join was answered with %d bytes", len(data))
		}
		close(pipe.answer)
	})
}

// A client of their own making can hang up right after it has sent its frames. What it sent is served all the
// same, without an answer to wait for. Nothing of somebody who was removed may reach the class that way.
func TestARemovedParticipantIsNotHeardByHangingUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, gws := newDSTCluster(1, 1, 1)
		defer c.stopAll()
		owner := c.owners[0]
		if _, _, err := owner.Commit(t.Context(), "room", "admin", 1, &aetherv1.EventBody{Kind: &aetherv1.EventBody_RemovalSet{
			RemovalSet: &aetherv1.RemovalSet{ParticipantId: "sam", Removed: true},
		}}); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		heard := make(chan string, 100)
		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = owner.TailEphemeral(ctx, "room", func(e *aetherv1.Ephemeral) error {
				heard <- e.GetBody().GetPresence().GetParticipantId()
				return nil
			})
		}()
		defer func() { cancel(); <-done }()
		for _, who := range []string{"sam", "asha"} {
			for range 20 {
				client, server := newFramePipe()
				gone := make(chan struct{})
				go func() {
					defer close(gone)
					newConn(gws[0], Principal{ID: who, Rooms: []string{AllRooms}}, server).run(ctx)
				}()
				for range 3 {
					joinRoom(ctx, t, client, "room", "n")
				}
				writePipe(ctx, t, client, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Broadcast{Broadcast: &aetherv1.Broadcast{
					RoomId: "room", Body: &aetherv1.EphemeralBody{Kind: &aetherv1.EphemeralBody_Presence{
						Presence: &aetherv1.Presence{ParticipantId: who, DisplayName: "any text I like"},
					}},
				}}})
				_ = client.Close()
				<-gone
			}
		}
		synctest.Wait()
		counts := map[string]int{}
		for len(heard) > 0 {
			counts[<-heard]++
		}
		if counts["sam"] != 0 || counts["asha"] == 0 { // asha shows that the frames are served
			t.Errorf("the class heard %v, want nothing of sam", counts)
		}
	})
}
