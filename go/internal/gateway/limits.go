package gateway

import (
	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/protocol"
)

// Inbound shape and size limits for room frames (malformed / oversized messages). They are checked
// in dispatch, before authorization and before anything reaches an owner, so a broken frame can
// neither land junk in a room's log nor cost a store write. Body rules and limits live in
// internal/protocol (ValidateEventBody / ValidateEphemeralBody), where an owner can apply the same
// ones.
//
// Frame sizing (and memory). maxFrameBytes (server.go) is 320 KiB: a Commit carrying a body at
// protocol.MaxEventBodyBytes (256 KiB) plus its envelope fits with room to spare, so an oversized
// BODY in a well-formed frame gets a permanent Nack, and only a frame far beyond any valid message is
// cut with close 1009. The read limit is a cap, not a buffer: a socket holds at most one frame of
// it, and only while a client is actually sending one.
const (
	maxRoomIDBytes       = maxRoomClaimBytes
	maxSessionNonceBytes = 128
)

// admit checks a decoded room frame's shape and size. A rejected frame is answered here — Join:
// Error{INVALID}; Commit: Nack{INVALID, client_seq}; Broadcast: Nack{INVALID, client_seq 0} — and
// admit returns false; nothing is forwarded. INVALID is permanent: the SDK fails the write instead
// of resending it. Bodies must pass protocol.ValidateEventBody / ValidateEphemeralBody (size, ids,
// keys, names, reserved names, finite cursors). A body with only unknown fields (a newer client's
// event type) has a non-zero size and is admitted, so forward compatibility is kept; an absent or
// empty body is meaningless and is refused.
func (c *conn) admit(m *aetherv1.ClientMessage) bool {
	switch b := m.GetBody().(type) {
	case *aetherv1.ClientMessage_Join:
		if !validRoomID(b.Join.GetRoomId()) || len(b.Join.GetSessionNonce()) > maxSessionNonceBytes {
			c.send(errorFrame("INVALID", "invalid room_id or session_nonce"))
			return false
		}
	case *aetherv1.ClientMessage_Commit:
		cm := b.Commit
		if !validRoomID(cm.GetRoomId()) || protocol.ValidateEventBody(cm.GetBody()) != nil {
			c.send(nackFrame(echoRoomID(cm.GetRoomId()), cm.GetClientSeq(), aetherv1.NackReason_NACK_REASON_INVALID))
			return false
		}
	case *aetherv1.ClientMessage_Broadcast:
		bc := b.Broadcast
		if !validRoomID(bc.GetRoomId()) || protocol.ValidateEphemeralBody(bc.GetBody()) != nil {
			c.send(nackFrame(echoRoomID(bc.GetRoomId()), 0, aetherv1.NackReason_NACK_REASON_INVALID))
			return false
		}
	}
	return true
}

// validRoomID: not empty, not the AllRooms wildcard, and shaped like a room id by the same rule as a
// token's rooms claim (validRoomClaim: ≤ 128 bytes, no whitespace, control characters or U+FFFD).
// Room ids become store keys and Redis channel names.
func validRoomID(id string) bool {
	return id != "" && id != AllRooms && validRoomClaim(id)
}

// echoRoomID is the room_id a rejection Nack carries: the client's own id when it is plausibly one,
// else "" (never reflect an arbitrarily large junk string back).
func echoRoomID(id string) string {
	if len(id) > maxRoomIDBytes {
		return ""
	}
	return id
}
