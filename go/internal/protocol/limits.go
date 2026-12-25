package protocol

// Size caps on what a client may send, defined once so the gateway, the owner and the TS SDK draw
// the line in the same place (worst cases W26/W27).
//
// The body caps are measured on the ENCODED body, proto.Size(body), which is what the TS SDK
// measures before it sends: its local caps (MAX_BODY_BYTES and MAX_BROADCAST_BYTES in
// packages/client/src/room.ts) must equal these, so an app is told at once, locally, and never has
// a commit on the wire that the server will refuse.
// Over a cap the server answers with a definite refusal (Nack INVALID for that commit's
// client_seq) on an open connection, never a code anyone retries: the SDK keeps one commit on the
// wire and resends it after every reconnect, so a retried refusal would wedge its client for good.
const (
	// MaxEventBodyBytes caps one durable commit: the encoded EventBody, app payload included.
	//
	// Cost/gain: a durable write costs 1 WRU per KB (2 per KB inside a transaction), so this caps one
	// event's append at ≈64 WRU, ≈128 transactional: ≈$0.00004–0.00016 per event at on-demand list
	// prices. It keeps every stored event far below DynamoDB's 400 KB item limit (see the check
	// below). Classroom events are ~300 B (docs/09-cost.md), so legitimate traffic pays nothing for
	// it; big content belongs in an object store, with its address committed.
	MaxEventBodyBytes = 64 << 10

	// MaxEphemeralBodyBytes caps one ephemeral broadcast: the encoded EphemeralBody. Ephemerals never
	// reach the log, but each is copied to every subscriber in the room (fan-out bytes, cross-AZ at
	// ≈$0.01/GB each way); cursors and presence are tens of bytes, so 16 KiB is generous.
	MaxEphemeralBodyBytes = 16 << 10

	// MaxClientFrameBytes is the gateway's read limit for one client WebSocket frame. A frame over it
	// is never read: the socket is closed with 1009 (message too big), and the client reconnects and
	// resumes. Frames up to it are decoded and answered, so a body over its cap gets a definite
	// refusal rather than a hang-up. Twice the largest legal frame (a commit at MaxEventBodyBytes
	// plus its envelope) and no more, because the gateway may hold one frame per queued op: the worst
	// case is 64 queued ops × 128 KiB = 8 MiB per connection, down from 64 MiB at the old 1 MiB.
	MaxClientFrameBytes = 128 << 10
)

// eventEnvelopeBytes bounds what a stored Event adds around its body when its ids are within the
// caps field validation enforces (room_id and origin_client_id ≤ 128 bytes each): tags, length
// prefixes, two uint64 varints and server_time. The owner's worst-case event test measures it.
const eventEnvelopeBytes = 128 + 128 + 64

// logMaxEventBytes is the durable log's own cap on one marshalled event: DynamoDB's 400 KB item
// limit minus the item's other attributes.
// TODO(#108): compare against logstore.MaxEventBytes once the DynamoDB log is on main.
const logMaxEventBytes = 384 << 10

// Compile-time checks: a commit at the cap, in its worst-case envelope, fits the log; and a frame
// carrying one fits the read limit. If either stops holding, a constant below goes negative and
// this file no longer compiles.
const (
	_ = uint(logMaxEventBytes - MaxEventBodyBytes - eventEnvelopeBytes)
	_ = uint(MaxClientFrameBytes - MaxEventBodyBytes - eventEnvelopeBytes)
)
