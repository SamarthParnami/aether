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
