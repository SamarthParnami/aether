package redisfanout

import (
	"encoding/binary"
	"errors"
)

// Channel names (NODE-CONTRACT "Redis"): one durable-wake channel and one ephemeral channel per
// room. The room id sits inside a {hash tag} so both of a room's channels map to the same cluster
// slot — sharded pub/sub then keeps a room's traffic on one shard.
const (
	channelPrefix   = "aether:{"
	eventSuffix     = "}:ev"
	ephemeralSuffix = "}:eph"

	// probeChannel is what the capability probe and the breaker's probe publish to (nobody listens
	// to it). It sits inside the aether:{ namespace, so the least-privilege ACL, pub/sub on
	// "&aether:{*" alone, covers it. A probe outside that namespace is refused with NOPERM: the
	// shard mode then never settles, so every publish is dropped and every subscription attempt
	// fails, and the only signs are the PublishDropped counter and one "subscription lost" WARN.
	// It can never be a room's channel: those end in eventSuffix or ephemeralSuffix.
	probeChannel = channelPrefix + "probe}"
)

func eventChannel(roomID string) string     { return channelPrefix + roomID + eventSuffix }
func ephemeralChannel(roomID string) string { return channelPrefix + roomID + ephemeralSuffix }

// Frame layout of every message this package puts on a channel:
//
//	byte 0      frameVersion
//	bytes 1..8  origin — the publishing Client's id, big-endian uint64
//	bytes 9..   the protobuf body: the whole aether.v1.Ephemeral on the ephemeral tier; on the
//	            durable tier a wake-up, an aether.v1.Event carrying only room_seq (see eventWake)
//
// The origin is what lets a Client recognise its OWN publishes when Redis echoes them back: those
// were already delivered in-process (direct push), so delivering the echo too would hand every
// local subscriber the message twice — harmless for the durable tier (Tail re-reads the log) but a
// real duplicate on the ephemeral tier, which has no dedup. A reader drops any frame it doesn't
// understand (short, or a newer version) rather than guess: the durable tier's log poll covers the
// miss, and the ephemeral tier is lossy by contract.
//
// A body is at most maxBodyLen. The gateway caps a client frame at 1 MiB, so no legitimate message
// is larger; a reader drops a bigger frame (counted as Malformed) rather than decode and hand on
// whatever another process put on the channel, and a publisher never sends one.
const (
	frameVersion   = 1
	frameHeaderLen = 1 + 8
	maxBodyLen     = 1 << 20
	maxFrameLen    = frameHeaderLen + maxBodyLen
)

var errBadFrame = errors.New("redisfanout: malformed frame")

// encodeFrame prepends the frame header to an already-marshalled protobuf message.
func encodeFrame(origin uint64, body []byte) []byte {
	b := make([]byte, frameHeaderLen+len(body))
	b[0] = frameVersion
	binary.BigEndian.PutUint64(b[1:frameHeaderLen], origin)
	copy(b[frameHeaderLen:], body)
	return b
}

// decodeFrame splits a frame into its origin and protobuf body. The body aliases payload.
func decodeFrame(payload []byte) (origin uint64, body []byte, err error) {
	if len(payload) < frameHeaderLen || len(payload) > maxFrameLen || payload[0] != frameVersion {
		return 0, nil, errBadFrame
	}
	return binary.BigEndian.Uint64(payload[1:frameHeaderLen]), payload[frameHeaderLen:], nil
}
