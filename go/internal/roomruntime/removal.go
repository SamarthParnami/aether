package roomruntime

import (
	"context"
	"errors"
	"fmt"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/roomcore"
)

// ErrRemoved refuses a participant who was removed from the room (aetherv1.RemovalSet). It goes by the
// room's state, which comes from the log, so it holds on every owner and after a restart.
var ErrRemoved = errors.New("roomruntime: the participant was removed from the room")

// CommitOption configures a single Commit.
type CommitOption func(*commitOptions)

type commitOptions struct{ participantID string }

// FromParticipant says who a Commit or a Broadcast is from, so that one who was removed is refused
// (ErrRemoved). The check and the write are one step: no commit of theirs comes after the removal in the log.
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

// roomCopy is this node's copy of a room, and who was removed from it. The room is touched under its own lock
// only, and a write holds that for as long as the log takes. A Broadcast must not wait for it, so what it has
// to know is kept here a second time, guarded by r.mu.
type roomCopy struct {
	*roomcore.Room
	removed map[string]bool
}

func copyOf(room *roomcore.Room) *roomCopy {
	c := &roomCopy{Room: room, removed: map[string]bool{}}
	for _, who := range room.AllRemoved() {
		c.removed[who] = true
	}
	return c
}

// noteRemoval brings roomCopy.removed up to date with an event that is in the log. Caller must hold the room's
// lock, and not r.mu.
func (r *Runtime) noteRemoval(roomID string, body *aetherv1.EventBody) {
	rm := body.GetRemovalSet()
	if rm == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if c := r.rooms[roomID]; c != nil {
		c.removed[rm.GetParticipantId()] = rm.GetRemoved()
	}
}

// removedLocked reports whether the participant was removed from the room, and whether this node can say so:
// it cannot without a copy of the room. Caller must hold r.mu.
func (r *Runtime) removedLocked(roomID, participantID string) (removed, known bool) {
	if participantID == "" {
		return false, true // an older gateway
	}
	c := r.rooms[roomID]
	return c != nil && c.removed[participantID], c != nil
}

// admitted does not put the participant into the error: errors reach logs.
func admitted(room interface{ Removed(string) bool }, roomID, participantID string) error {
	if participantID != "" && room.Removed(participantID) {
		return errRemovedFrom(roomID)
	}
	return nil
}

func errRemovedFrom(roomID string) error { return fmt.Errorf("%w: %q", ErrRemoved, roomID) }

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
