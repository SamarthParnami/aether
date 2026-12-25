package roomruntime

import (
	"errors"
	"fmt"

	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/protocol"
)

// ErrEventBodyTooLarge is the owner's refusal of a commit whose encoded EventBody is over
// protocol.MaxEventBodyBytes. It is DEFINITE: the same commit can never succeed, so the RPC layer
// answers Nack{INVALID} and nobody retries it.
//
// The owner is where the event cap is enforced today (the gateway's own body check lands with
// feat/gateway-frame-limits); after that this stays the defence in depth for any caller that
// bypasses the gateway. It is checked before any I/O and before the room is touched, so an
// oversized commit costs no coord write and no log append, and cannot advance the room's dedup mark
// or room_seq without a matching append.
var ErrEventBodyTooLarge = errors.New("roomruntime: event body over the size limit")

// checkEventBody returns ErrEventBodyTooLarge, with the sizes, for a body over the cap.
func checkEventBody(body *aetherv1.EventBody) error {
	if n := proto.Size(body); n > protocol.MaxEventBodyBytes {
		return fmt.Errorf("%w: %d bytes, limit %d", ErrEventBodyTooLarge, n, protocol.MaxEventBodyBytes)
	}
	return nil
}
