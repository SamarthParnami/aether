// Package reducer is the chaos harness's own copy of the room reducer: it folds durable event
// bodies into an aether.v1.RoomState exactly as go/internal/roomcore does (generic key/value plus
// the classroom fields: slide, mutes, raised hands, admin overrides, removals).
//
// The harness is black-box and may not import go/internal, so the checker (fold of the durable
// log) and the Go client driver (its materialized state) use this copy. It is kept in step with
// roomcore and the TypeScript reducer by the same golden vectors all three are tested against
// (testdata/golden/roomcore.json and classroom.json): change one reducer without the others and
// the golden test of the one left behind fails.
package reducer

import (
	"fmt"
	"slices"

	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
)

// Empty returns the genesis state.
func Empty() *aetherv1.RoomState { return &aetherv1.RoomState{Entries: map[string][]byte{}} }

// Clone deep-copies s into canonical form (Entries non-nil, no empty overrides). A nil s is genesis.
func Clone(s *aetherv1.RoomState) *aetherv1.RoomState {
	out := &aetherv1.RoomState{}
	if s != nil {
		proto.Merge(out, s)
	}
	if out.Entries == nil {
		out.Entries = map[string][]byte{}
	}
	dropEmptyOverrides(out)
	return out
}

// Replay folds bodies in order on top of a copy of snapshot (nil = genesis). It stops at the first
// body [Fold] cannot fold and returns the state folded so far with that error.
func Replay(snapshot *aetherv1.RoomState, bodies ...*aetherv1.EventBody) (*aetherv1.RoomState, error) {
	st := Clone(snapshot)
	for i, b := range bodies {
		if err := Fold(st, b); err != nil {
			return st, fmt.Errorf("body %d: %w", i, err)
		}
	}
	return st, nil
}

// Fold applies one event body to state, mutating it; everything stored is copied. A nil body, an
// unset oneof or a missing submessage changes nothing, as in roomcore.
//
// A oneof member this copy does not handle — a kind added to events.proto without extending this
// reducer — is an error, and so is a body carrying fields this build does not know: either way the
// harness cannot fold it the way roomcore does, and a checker that silently skipped it would judge
// every client against the wrong truth. The error leaves state unchanged.
func Fold(state *aetherv1.RoomState, body *aetherv1.EventBody) error {
	if body == nil {
		return nil
	}
	if len(body.ProtoReflect().GetUnknown()) > 0 {
		return fmt.Errorf("reducer: event body has fields unknown to this build: %v", body)
	}
	switch k := body.GetKind().(type) {
	case nil:
	case *aetherv1.EventBody_KvSet:
		foldKV(state, k.KvSet)
	case *aetherv1.EventBody_SlideSet:
		if k.SlideSet != nil {
			state.Slide = copySlide(k.SlideSet)
		}
	case *aetherv1.EventBody_MuteSet:
		foldMute(state, k.MuteSet)
	case *aetherv1.EventBody_HandRaise:
		foldHand(state, k.HandRaise)
	case *aetherv1.EventBody_AdminOverride:
		return foldOverride(state, k.AdminOverride)
	case *aetherv1.EventBody_RemovalSet:
		foldRemoval(state, k.RemovalSet)
	default:
		return fmt.Errorf("reducer: event body kind %T is not handled by the harness reducer", k)
	}
	return nil
}

func foldKV(state *aetherv1.RoomState, kv *aetherv1.KeyValueSet) {
	if kv == nil {
		return
	}
	if state.Entries == nil {
		state.Entries = map[string][]byte{}
	}
	v := kv.GetValue()
	cp := make([]byte, len(v))
	copy(cp, v)
	state.Entries[kv.GetKey()] = cp
}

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

// foldRemoval keeps the removed in the order they went. Their hand goes down with them.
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

func foldOverride(state *aetherv1.RoomState, o *aetherv1.AdminOverride) error {
	switch a := o.GetAction().(type) {
	case nil:
	case *aetherv1.AdminOverride_Slide:
		if a.Slide == nil {
			return nil
		}
		overrides(state).Slide = &aetherv1.SlideOverride{Slide: copySlide(a.Slide), Reason: o.GetReason()}
	case *aetherv1.AdminOverride_Mute:
		id := a.Mute.GetParticipantId()
		if id == "" {
			return nil
		}
		pins := overrides(state)
		if pins.Mutes == nil {
			pins.Mutes = map[string]*aetherv1.MuteOverride{}
		}
		pins.Mutes[id] = &aetherv1.MuteOverride{Muted: a.Mute.GetMuted(), Reason: o.GetReason()}
	case *aetherv1.AdminOverride_Release:
		return foldRelease(state, a.Release)
	default:
		return fmt.Errorf("reducer: admin override action %T is not handled by the harness reducer", a)
	}
	return nil
}

func foldRelease(state *aetherv1.RoomState, r *aetherv1.OverrideRelease) error {
	switch t := r.GetTarget().(type) {
	case nil:
	case *aetherv1.OverrideRelease_Slide:
		if t.Slide && state.Overrides != nil {
			state.Overrides.Slide = nil
		}
	case *aetherv1.OverrideRelease_MuteParticipantId:
		if state.Overrides != nil {
			delete(state.Overrides.Mutes, t.MuteParticipantId)
		}
	default:
		return fmt.Errorf("reducer: override release target %T is not handled by the harness reducer", t)
	}
	dropEmptyOverrides(state)
	return nil
}

func overrides(state *aetherv1.RoomState) *aetherv1.Overrides {
	if state.Overrides == nil {
		state.Overrides = &aetherv1.Overrides{}
	}
	return state.Overrides
}

// dropEmptyOverrides keeps the canonical form: overrides is nil when nothing is pinned.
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

func copySlide(s *aetherv1.SlideSet) *aetherv1.SlideSet {
	return &aetherv1.SlideSet{DeckId: s.GetDeckId(), SlideIndex: s.GetSlideIndex()}
}

// Equal reports whether two states are the same room state. nil equals genesis, and an empty
// value equals a nil one (protobuf does not distinguish them on the wire).
func Equal(a, b *aetherv1.RoomState) bool { return proto.Equal(Clone(a), Clone(b)) }
