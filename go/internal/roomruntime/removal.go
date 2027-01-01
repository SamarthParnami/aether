package roomruntime

import (
	"context"
	"errors"
	"fmt"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
)

// ErrRemoved refuses a participant who was removed from the room (aetherv1.RemovalSet). It goes by the
// room's state, which comes from the log, so it holds on every owner and after a restart.
var ErrRemoved = errors.New("roomruntime: the participant was removed from the room")

// CommitOption configures a single Commit.
type CommitOption func(*commitOptions)

type commitOptions struct{ participantID string }

// FromParticipant says who the commit is from, so that one who was removed is refused (ErrRemoved). The
// check and the write are one step: no commit of theirs comes after the removal in the log.
func FromParticipant(participantID string) CommitOption {
	return func(o *commitOptions) { o.participantID = participantID }
}

// ForParticipant says who joins, so that one who was removed is refused (ErrRemoved).
func ForParticipant(participantID string) JoinOption {
	return func(o *joinOptions) { o.participantID = participantID }
}

// Admits returns ErrRemoved if the participant was removed from the room, or why it cannot say. It takes
// the ownership like Join does.
func (r *Runtime) Admits(ctx context.Context, roomID, participantID string) error {
	unlock, err := r.lockRequest(ctx, roomID)
	if err != nil {
		return err
	}
	defer unlock()
	token, err := r.acquire(ctx, roomID)
	if err != nil {
		return err
	}
	room, err := r.ensureRoom(ctx, roomID, token)
	if err != nil {
		return err
	}
	return admitted(room, roomID, participantID)
}

// admitted does not put the participant into the error: errors reach logs.
func admitted(room interface{ Removed(string) bool }, roomID, participantID string) error {
	if participantID != "" && room.Removed(participantID) {
		return fmt.Errorf("%w: %q", ErrRemoved, roomID)
	}
	return nil
}

// leaveForRemoved has the others in the room see a removed participant leave at once, and not when their
// beats have been missing for long enough.
func (r *Runtime) leaveForRemoved(roomID string, body *aetherv1.EventBody) {
	rm := body.GetRemovalSet()
	if !rm.GetRemoved() {
		return
	}
	r.mu.Lock()
	rp := r.presence.rooms[roomID]
	if rp == nil {
		r.mu.Unlock()
		return
	}
	gone := rp.tracker.Remove(rm.GetParticipantId())
	r.armPresenceLocked(roomID, rp, r.now())
	r.mu.Unlock()
	r.publishLeaves(roomID, gone)
}
