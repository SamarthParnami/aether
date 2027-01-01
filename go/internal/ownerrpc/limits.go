package ownerrpc

import (
	"errors"
	"net/http"

	"connectrpc.com/connect"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/gen/aether/v1/aetherv1connect"
	"github.com/SamarthParnami/aether/go/internal/protocol"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

// maxRequestBytes is the owner's read limit for one RPC request (connect.WithReadMaxBytes, applied
// to the decompressed message too), so no internal caller can push a huge message into the owner.
// Over it Connect answers RESOURCE_EXHAUSTED before the handler runs. Four times
// protocol.MaxClientFrameBytes: a gateway relays at most one accepted client frame per request, so
// this never refuses one (checked below at compile time). (Responses are not limited by it; a Join
// snapshot can be bigger.)
const maxRequestBytes = 512 << 10

// relayOverheadBytes bounds what a request adds around the client frame the gateway relays in it:
// the gateway's client_id (hex HMAC-SHA256, 64 bytes) with its tag and length prefix. The frame's
// own ClientMessage wrapper is dropped, so the real overhead is under 80 bytes; 512 leaves room for a
// longer client_id or a new field. TestARelayedFullFrameFitsTheReadLimit measures it.
const relayOverheadBytes = 512

// Compile-time check: the request that relays one client frame of protocol.MaxClientFrameBytes
// fits the read limit. If maxRequestBytes ever drops below it, this constant goes negative and the
// package no longer compiles — the failure it prevents is silent otherwise: Connect would answer
// RESOURCE_EXHAUSTED, the gateway maps every RPC error to Nack{UNAVAILABLE}, and the SDK resubmits
// that commit forever (the wedge the definite Nack{INVALID} exists to avoid).
const _ = uint(maxRequestBytes - protocol.MaxClientFrameBytes - relayOverheadBytes)

// NewHandler returns the RoomService handler serving rt, and the path to mount it on, with the
// owner's request size limit applied. Mount this rather than aetherv1connect.NewRoomServiceHandler
// over NewServer, which has no limit. opts (interceptors, ...) are applied after the limit.
func NewHandler(rt *roomruntime.Runtime, opts ...connect.HandlerOption) (string, http.Handler) {
	return aetherv1connect.NewRoomServiceHandler(NewServer(rt),
		append([]connect.HandlerOption{connect.WithReadMaxBytes(maxRequestBytes)}, opts...)...)
}

// refusedCommit maps an owner-side refusal that no retry can fix onto a Nack for that exact commit
// (INVALID, or PERMISSION_DENIED for a participant who was removed), and returns nil for any other error (including nil).
//
// A Nack in the response, not an RPC error, on purpose: the gateway turns every RPC error into
// Nack{UNAVAILABLE}, which the SDK resubmits on LIVE, and here that would be forever, for a commit
// that can never fit. Neither FAILED_PRECONDITION (re-resolve and retry) nor UNAVAILABLE applies.
func refusedCommit(err error, m *aetherv1.CommitRequest) *connect.Response[aetherv1.CommitResponse] {
	reason := aetherv1.NackReason_NACK_REASON_INVALID
	switch {
	case errors.Is(err, roomruntime.ErrRemoved):
		reason = aetherv1.NackReason_NACK_REASON_PERMISSION_DENIED
	case !errors.Is(err, roomruntime.ErrEventBodyTooLarge):
		return nil
	}
	return connect.NewResponse(&aetherv1.CommitResponse{Outcome: &aetherv1.CommitResponse_Nack{Nack: &aetherv1.Nack{
		RoomId: m.GetRoomId(), ClientSeq: m.GetClientSeq(), Reason: reason,
	}}})
}
