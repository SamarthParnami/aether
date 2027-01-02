package gateway

import (
	"connectrpc.com/connect"
	"github.com/coder/websocket"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
)

// CloseRemoved is the WebSocket close code for somebody who was removed from a room that the connection
// has joined (aetherv1.RemovalSet); 4403 mirrors HTTP 403. The client must not come back to that room: its
// Join is refused from then on. Other rooms on the connection are not affected, and may be joined again on
// a new one.
const (
	CloseRemoved       websocket.StatusCode = 4403
	CloseRemovedReason                      = "removed from the room"
)

// isRemoved reports whether the room's owner refuses this participant because they were removed.
func isRemoved(err error) bool {
	return connect.IsWireError(err) && connect.CodeOf(err) == connect.CodePermissionDenied
}

// removes reports whether the event removes this connection's own participant.
func (c *conn) removes(ev *aetherv1.Event) bool {
	rm := ev.GetBody().GetRemovalSet()
	return rm.GetRemoved() && rm.GetParticipantId() == c.who().ID
}

// admission asks the owner whether a removal counts: the answer is an error for which isRemoved holds, or
// none. The event alone does not say, because a client that was away may be sent an old one, and have been
// let back in since.
func (c *conn) admission(roomID string, ev *aetherv1.Event) *connect.Request[aetherv1.GetSnapshotRequest] {
	return connect.NewRequest(&aetherv1.GetSnapshotRequest{
		RoomId: roomID, FromSeq: ev.GetRoomSeq(), ParticipantId: c.who().ID,
	})
}

// sendAway closes the connection of somebody who was removed from a room on it. The closing handshake can
// take seconds, so first of all nothing more that they send is served. (Close first, then cancel: see
// expire.)
func (c *conn) sendAway() {
	c.away.Store(true)
	if sc, ok := c.ft.(statusCloser); ok {
		_ = sc.closeWithStatus(CloseRemoved, CloseRemovedReason)
	}
	c.cancel()
}

// removedFrame tells somebody that they were removed: the answer to their Join, or the end of a shared seat.
func removedFrame(roomID string) *aetherv1.ServerMessage {
	m := roomErrorFrame(roomID, codePermissionDenied, "removed from this room")
	m.GetError().Reason = aetherv1.ErrorReason_ERROR_REASON_REMOVED
	return m
}
