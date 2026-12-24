package gateway

import (
	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
)

// Inbound shape and size limits for room frames (malformed / oversized messages). They are checked
// in dispatch, before authorization and before anything reaches an owner, so a broken frame can
// neither land junk in a room's log nor cost a store write.
//
// Sizing (and cost): a durable event is one log item. DynamoDB caps an item at 400 KB and bills
// 1 write unit per KB, so a 64 KiB body bounds one commit at ~64 WRU (≈ $0.00008 on-demand) and can
// never become a poison commit that the store refuses forever (which the client would retry as a
// transient failure). Classroom state (slide index, hands, mute) is bytes, not kilobytes; 64 KiB is
// generous. Ephemerals are fanned to every subscriber (Redis + cross-AZ bytes multiply by audience
// size), so they get a tighter 16 KiB. The frame cap (maxFrameBytes) bounds per-connection read
// memory: 128 KiB × 10k sockets ≈ 1.25 GiB worst case, versus ≈ 10 GiB at a 1 MiB cap.
const (
	maxRoomIDBytes        = 128
	maxSessionNonceBytes  = 128
	maxCommitBodyBytes    = 64 << 10
	maxBroadcastBodyBytes = 16 << 10
)

// admit checks a decoded room frame's shape and size. A rejected frame is answered here — Join:
// Error{INVALID}; Commit: Nack{INVALID, client_seq}; Broadcast: Nack{INVALID, client_seq 0} — and
// admit returns false; nothing is forwarded. A body with only unknown fields (a newer client's event
// type) has a non-zero size and is admitted, so forward compatibility is kept; an absent or empty
// body is meaningless as a durable event and is refused.
func (c *conn) admit(m *aetherv1.ClientMessage) bool {
	switch b := m.GetBody().(type) {
	case *aetherv1.ClientMessage_Join:
		if !validRoomID(b.Join.GetRoomId()) || len(b.Join.GetSessionNonce()) > maxSessionNonceBytes {
			c.send(errorFrame("INVALID", "invalid room_id or session_nonce"))
			return false
		}
	case *aetherv1.ClientMessage_Commit:
		cm := b.Commit
		if size := proto.Size(cm.GetBody()); !validRoomID(cm.GetRoomId()) || size == 0 || size > maxCommitBodyBytes {
			c.send(nackFrame(echoRoomID(cm.GetRoomId()), cm.GetClientSeq(), aetherv1.NackReason_NACK_REASON_INVALID))
			return false
		}
	case *aetherv1.ClientMessage_Broadcast:
		bc := b.Broadcast
		if size := proto.Size(bc.GetBody()); !validRoomID(bc.GetRoomId()) || size == 0 || size > maxBroadcastBodyBytes {
			c.send(nackFrame(echoRoomID(bc.GetRoomId()), 0, aetherv1.NackReason_NACK_REASON_INVALID))
			return false
		}
	}
	return true
}

// validRoomID: 1..maxRoomIDBytes bytes, not the AllRooms wildcard, no control characters (room ids
// become store keys and Redis channel names). Proto3 already guarantees valid UTF-8.
func validRoomID(id string) bool {
	if id == "" || id == AllRooms || len(id) > maxRoomIDBytes {
		return false
	}
	for i := 0; i < len(id); i++ {
		if id[i] < 0x20 || id[i] == 0x7f {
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
