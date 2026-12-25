package ownerrpc

import (
	"errors"
	"net/http"

	"connectrpc.com/connect"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/gen/aether/v1/aetherv1connect"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

// maxRequestBytes is the owner's read limit for one RPC request (connect.WithReadMaxBytes, applied
// to the decompressed message too), so no internal caller can push a huge message into the owner.
// Over it Connect answers RESOURCE_EXHAUSTED before the handler runs. Four times
// protocol.MaxClientFrameBytes: a gateway relays at most one accepted client frame per request, so
// this never refuses one. (Responses are not limited by it; a Join snapshot can be bigger.)
const maxRequestBytes = 512 << 10

// NewHandler returns the RoomService handler serving rt, and the path to mount it on, with the
// owner's request size limit applied. Mount this rather than aetherv1connect.NewRoomServiceHandler
// over NewServer, which has no limit. opts (interceptors, ...) are applied after the limit.
func NewHandler(rt *roomruntime.Runtime, opts ...connect.HandlerOption) (string, http.Handler) {
	return aetherv1connect.NewRoomServiceHandler(NewServer(rt),
		append([]connect.HandlerOption{connect.WithReadMaxBytes(maxRequestBytes)}, opts...)...)
}

// refusedCommit maps an owner-side refusal that no retry can fix onto Nack{INVALID} for that exact
// commit, and returns nil for any other error (including nil).
//
// A Nack in the response, not an RPC error, on purpose: the gateway turns every RPC error into
// Nack{UNAVAILABLE}, which the SDK resubmits on LIVE, and here that would be forever, for a commit
// that can never fit. Neither FAILED_PRECONDITION (re-resolve and retry) nor UNAVAILABLE applies.
func refusedCommit(err error, m *aetherv1.CommitRequest) *connect.Response[aetherv1.CommitResponse] {
	if !errors.Is(err, roomruntime.ErrEventBodyTooLarge) {
		return nil
	}
	return connect.NewResponse(&aetherv1.CommitResponse{Outcome: &aetherv1.CommitResponse_Nack{Nack: &aetherv1.Nack{
		RoomId: m.GetRoomId(), ClientSeq: m.GetClientSeq(), Reason: aetherv1.NackReason_NACK_REASON_INVALID,
	}}})
}
