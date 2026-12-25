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
// The frame cap (maxFrameBytes, server.go) and the body caps (protocol.MaxEventBodyBytes,
// MaxEphemeralBodyBytes) belong to the size-limits change. This file applies them, together with the
// shape rules: room ids by ValidRoomID (the same rule as a token's rooms claim), the session nonce,
// and protocol's field rules.
const maxSessionNonceBytes = 128

// admit checks a decoded room frame's shape and size. A rejected frame is answered here — Join:
// Error{INVALID}; Commit: Nack{INVALID, client_seq}; Broadcast: Nack{INVALID, client_seq 0}, both
// with room_id set (echoRoomID) — and admit returns false; nothing is forwarded. A broadcast is
// answered with a Nack, never an Error: an Error carries no room, and the SDK reads an Error that
// arrives during an unanswered Join as that Join's refusal. INVALID is permanent: the SDK fails the write instead
// of resending it. Bodies must pass protocol.ValidateEventBody / ValidateEphemeralBody (size, ids,
// keys, names, reserved names, finite cursors). A body with only unknown fields (a newer client's
// event type) has a non-zero size and is admitted, so forward compatibility is kept; an absent or
// empty body is meaningless and is refused.
func (c *conn) admit(m *aetherv1.ClientMessage) bool {
	switch b := m.GetBody().(type) {
	case *aetherv1.ClientMessage_Join:
		if !ValidRoomID(b.Join.GetRoomId()) || len(b.Join.GetSessionNonce()) > maxSessionNonceBytes {
			c.send(errorFrame("INVALID", "invalid room_id or session_nonce"))
			return false
		}
	case *aetherv1.ClientMessage_Commit:
		cm := b.Commit
		if !ValidRoomID(cm.GetRoomId()) || protocol.ValidateEventBody(cm.GetBody()) != nil {
			c.send(nackFrame(echoRoomID(cm.GetRoomId()), cm.GetClientSeq(), aetherv1.NackReason_NACK_REASON_INVALID))
			return false
		}
	case *aetherv1.ClientMessage_Broadcast:
		bc := b.Broadcast
		if !ValidRoomID(bc.GetRoomId()) || protocol.ValidateEphemeralBody(bc.GetBody()) != nil {
			c.send(nackFrame(echoRoomID(bc.GetRoomId()), 0, aetherv1.NackReason_NACK_REASON_INVALID))
			return false
		}
	}
	return true
}

// echoRoomID is the room_id a rejection Nack carries: the client's own id when it is plausibly one,
// else "" (never reflect an arbitrarily large junk string back).
func echoRoomID(id string) string {
	if len(id) > maxRoomIDBytes {
		return ""
	}
	return id
}
