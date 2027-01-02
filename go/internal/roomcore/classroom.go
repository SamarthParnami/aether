package roomcore

import (
	"slices"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
)

// foldMute is last-write-wins per participant. An unmute is stored as an explicit false.
func foldMute(state *aetherv1.RoomState, m *aetherv1.MuteSet) {
	id := m.GetParticipantId()
	if id == "" {
		return
	}
	if state.Mutes == nil {
		state.Mutes = map[string]bool{}
	}
	state.Mutes[id] = m.GetMuted()
}

// foldHand keeps raised_hands in the order the hands went up: raising a raised hand keeps its place.
func foldHand(state *aetherv1.RoomState, h *aetherv1.HandRaise) {
	id := h.GetParticipantId()
	if id == "" {
		return
	}
	if !h.GetRaised() {
		state.RaisedHands = slices.DeleteFunc(state.RaisedHands, func(up string) bool { return up == id })
	} else if !slices.Contains(state.RaisedHands, id) {
		state.RaisedHands = append(state.RaisedHands, id)
	}
}

// foldRemoval keeps the removed in the order they were removed. Their hand goes down with them.
func foldRemoval(state *aetherv1.RoomState, rm *aetherv1.RemovalSet) {
	id := rm.GetParticipantId()
	if id == "" {
		return
	}
	if !rm.GetRemoved() {
		state.Removed = slices.DeleteFunc(state.Removed, func(out string) bool { return out == id })
		return
	}
	if !slices.Contains(state.Removed, id) {
		state.Removed = append(state.Removed, id)
	}
	foldHand(state, &aetherv1.HandRaise{ParticipantId: id})
}

// Removed reports whether the participant was removed from the room and not let back in.
func (r *Room) Removed(participantID string) bool {
	return slices.Contains(r.state.GetRemoved(), participantID)
}

// AllRemoved returns who was removed from the room.
func (r *Room) AllRemoved() []string { return slices.Clone(r.state.GetRemoved()) }

// foldOverride pins or releases a value in the overlay. It never touches the base (slide, mutes),
// which keeps folding underneath, so a release brings back the latest base value.
func foldOverride(state *aetherv1.RoomState, o *aetherv1.AdminOverride) {
	switch a := o.GetAction().(type) {
	case *aetherv1.AdminOverride_Slide:
		if a.Slide == nil {
			return
		}
		overrides(state).Slide = &aetherv1.SlideOverride{Slide: copySlide(a.Slide), Reason: o.GetReason()}
	case *aetherv1.AdminOverride_Mute:
		id := a.Mute.GetParticipantId()
		if id == "" {
			return
		}
		pins := overrides(state)
		if pins.Mutes == nil {
			pins.Mutes = map[string]*aetherv1.MuteOverride{}
		}
		pins.Mutes[id] = &aetherv1.MuteOverride{Muted: a.Mute.GetMuted(), Reason: o.GetReason()}
	case *aetherv1.AdminOverride_Release:
		foldRelease(state, a.Release)
	}
}

// foldRelease removes exactly one pin.
func foldRelease(state *aetherv1.RoomState, r *aetherv1.OverrideRelease) {
	if state.Overrides == nil {
		return
	}
	switch t := r.GetTarget().(type) {
	case *aetherv1.OverrideRelease_Slide:
		if t.Slide { // a marker: false releases nothing
			state.Overrides.Slide = nil
		}
	case *aetherv1.OverrideRelease_MuteParticipantId:
		delete(state.Overrides.Mutes, t.MuteParticipantId)
	}
	dropEmptyOverrides(state)
}

// overrides returns the overlay, creating it for a caller that is about to pin something.
func overrides(state *aetherv1.RoomState) *aetherv1.Overrides {
	if state.Overrides == nil {
		state.Overrides = &aetherv1.Overrides{}
	}
	return state.Overrides
}

// dropEmptyOverrides keeps the canonical form: overrides is nil when nothing is pinned. Without it
// "pinned then released" and "never pinned" would be different states. A slide pin that holds no
// slide pins nothing.
func dropEmptyOverrides(state *aetherv1.RoomState) {
	o := state.Overrides
	if o == nil {
		return
	}
	if o.Slide.GetSlide() == nil {
		o.Slide = nil
	}
	if o.Slide == nil && len(o.Mutes) == 0 {
		state.Overrides = nil
	}
}

// copySlide copies only the known fields, so an event's unknown fields never enter room state.
func copySlide(s *aetherv1.SlideSet) *aetherv1.SlideSet {
	return &aetherv1.SlideSet{DeckId: s.GetDeckId(), SlideIndex: s.GetSlideIndex()}
}
