package gateway

import (
	"context"

	"connectrpc.com/connect"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/gen/aether/v1/aetherv1connect"
)

// maxDeepResumes bounds how many deep resumes one relay attempt makes in a row. One is the normal
// case: the snapshot is taken at the head, which is never below the floor. A second is needed only
// if the floor overtakes the snapshot's seq before the re-subscribe lands, which takes several
// snapshot intervals of commits in that gap. Past the bound the relay's ordinary backoff takes over,
// so an owner that keeps answering OUT_OF_RANGE for a seq it just handed out cannot spin us.
const maxDeepResumes = 3

// streamOrDeepResume is the relay's subscription step: streamRoom, plus the deep resume of
// 05-design-gateway.md §4. When the owner ends the stream with OUT_OF_RANGE, the cursor is below the
// room's log floor — the events after it were compacted away, so no retry of that cursor can ever
// work. Instead of retrying it (which froze the room for good) the gateway fetches the room's current
// snapshot, sends the client a Joined carrying it (with the client's dedup mark), and subscribes
// again from the snapshot's seq. The client adopts the snapshot as its new base, exactly as on a
// fresh join — no terminal error, no reload. Every other ending returns to the relay unchanged.
//
// The answer is the same whether the cursor came from the client's resume Join or from a stream
// that fell behind while the floor rose under it, so this one call site covers both.
func (c *conn) streamOrDeepResume(
	ctx context.Context, roomID string, owner aetherv1connect.RoomServiceClient, cursor uint64, frozen *bool,
) (uint64, bool) {
	served := false
	for resumes := 0; ; resumes++ {
		next, confirmed, err := c.streamRoom(ctx, roomID, owner, cursor, frozen)
		served = served || confirmed
		if ctx.Err() != nil || connect.CodeOf(err) != connect.CodeOutOfRange || resumes == maxDeepResumes {
			return next, served
		}
		seq, ok := c.deepResume(ctx, roomID, owner, frozen)
		if !ok {
			return next, served // the relay retries; the next OUT_OF_RANGE brings us back here
		}
		cursor, served = seq, true
	}
}

// deepResume fetches the room's snapshot from owner and sends the client a Joined carrying it,
// returning the snapshot's room_seq to subscribe from. last_client_seq rides along for the same
// reason as on a fresh join (#86): commits the snapshot already holds will never be fanned out
// again, so the mark is how the client learns they are durable.
func (c *conn) deepResume(
	ctx context.Context, roomID string, owner aetherv1connect.RoomServiceClient, frozen *bool,
) (uint64, bool) {
	resp, err := owner.GetSnapshot(ctx, connect.NewRequest(&aetherv1.GetSnapshotRequest{
		RoomId: roomID, ClientId: c.clientID,
	}))
	if err != nil {
		return 0, false
	}
	seq := resp.Msg.GetRoomSeq()
	c.send(&aetherv1.ServerMessage{Body: &aetherv1.ServerMessage_Joined{Joined: &aetherv1.Joined{
		RoomId:        roomID,
		ClientId:      c.clientID,
		CurrentSeq:    seq,
		Snapshot:      &aetherv1.Snapshot{RoomSeq: seq, State: resp.Msg.GetState()},
		LastClientSeq: resp.Msg.GetLastClientSeq(),
	}}})
	// A Joined puts the client LIVE, as on a fresh join; if the re-subscribe then fails, the relay's
	// freeze has to be able to say FROZEN again.
	*frozen = false
	return seq, true
}
