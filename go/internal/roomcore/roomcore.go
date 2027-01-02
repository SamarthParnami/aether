// Package roomcore is the pure, I/O-free state machine for a single room.
//
// It folds durable events into RoomState, assigns the authoritative room_seq, and
// dedups replayed commits. It knows nothing about storage, networking, time, or
// concurrency — all of that is wrapped around it by the room-runtime service. Being
// pure makes it deterministic and exhaustively testable (see the property tests and
// golden vectors in this package).
package roomcore

import (
	"strings"

	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
)

// Room is the in-memory model the owner holds for one room.
type Room struct {
	state   *aetherv1.RoomState
	nextSeq uint64            // next room_seq to assign (starts at 1)
	dedup   map[string]uint64 // client_id -> highest client_seq processed
	calls   []string          // the client ids of the last MaxCalls one-off calls, oldest first; all in dedup too
	partial bool              // see Partial
}

// CallPrefix starts the client id of a one-off call: a client whose only commit has client_seq 1.
const CallPrefix = "call_"

// MaxCalls is how many one-off calls a room remembers. Each is a client of its own, so without a limit
// what a room has to remember, and to write with every snapshot, would grow with every call. It counts
// calls and not time, so that every replay of the log forgets the same ones.
const MaxCalls = 1000

// New returns an empty room. room_seq numbering starts at 1.
func New() *Room {
	return &Room{
		state:   &aetherv1.RoomState{Entries: map[string][]byte{}},
		nextSeq: 1,
		dedup:   map[string]uint64{},
	}
}

// State returns the current materialized state. Callers must not mutate it.
func (r *Room) State() *aetherv1.RoomState { return r.state }

// CopyState returns a copy of the current state that is the caller's own.
func (r *Room) CopyState() *aetherv1.RoomState { return cloneState(r.state) }

// Mark returns the highest client_seq of that client that the room has (0 if none).
func (r *Room) Mark(clientID string) uint64 { return r.dedup[clientID] }

// Seq returns the highest room_seq assigned so far (0 if none).
func (r *Room) Seq() uint64 { return r.nextSeq - 1 }

// Partial reports whether something in the room's log, or in the snapshot it was restored from, has a kind or a
// field that this version of the code does not know. The state is then as good as this version can make it, but
// must not become a snapshot: a newer version would restore from it, and never see what it lacks.
func (r *Room) Partial() bool { return r.partial }

// Apply processes a durable commit.
//
// For a new commit it assigns the next room_seq, folds the body into state, records
// the dedup high-water mark, and returns the resulting Event with applied=true. A
// replayed/duplicate commit (client_seq <= the high-water mark for that client) is
// ignored: it returns (nil, false) and leaves state and seq untouched. This is what
// makes durable writes exactly-once across reconnect replays.
//
// It is Next and Follow in one, for a caller with no log in between.
func (r *Room) Apply(clientID string, clientSeq uint64, body *aetherv1.EventBody) (*aetherv1.Event, bool) {
	ev, ok := r.Next(clientID, clientSeq, body)
	if ok {
		r.Follow(ev)
	}
	return ev, ok
}

// Next returns the event that a commit becomes, with the next room_seq, or false for a duplicate. It changes
// nothing: the room is as its log is, and the event is not in there yet. Once it is, Follow adds it.
func (r *Room) Next(clientID string, clientSeq uint64, body *aetherv1.EventBody) (*aetherv1.Event, bool) {
	if clientSeq <= r.dedup[clientID] {
		return nil, false // duplicate
	}
	return &aetherv1.Event{
		RoomSeq:         r.nextSeq,
		OriginClientId:  clientID,
		OriginClientSeq: clientSeq,
		Body:            body,
	}, true
}

// mark records the highest client_seq of a client, and forgets the oldest call past MaxCalls.
func (r *Room) mark(clientID string, clientSeq uint64) {
	_, known := r.dedup[clientID]
	r.dedup[clientID] = clientSeq
	if known || !strings.HasPrefix(clientID, CallPrefix) {
		return
	}
	r.calls = append(r.calls, clientID)
	if len(r.calls) > MaxCalls {
		delete(r.dedup, r.calls[0])
		r.calls = r.calls[1:]
	}
}

// Replay rebuilds state by folding events in order on top of a snapshot. It is pure:
// the snapshot is not mutated. This is the reconstruction path used on re-homing and
// cold start. Snapshot-equivalence — Replay(snapshot@N, tail) == Replay(genesis, all)
// — is verified by the property tests.
func Replay(snapshot *aetherv1.RoomState, events []*aetherv1.Event) *aetherv1.RoomState {
	state := cloneState(snapshot)
	for _, e := range events {
		fold(state, e.GetBody())
	}
	return state
}

// fold applies one event body to state (mutating state). An unknown kind, an unset oneof or a
// missing submessage changes nothing. Everything stored is copied, so state never aliases the event.
//
// It does not check permission: an unauthorised commit must be rejected before it is appended.
// The TypeScript mirror is packages/protocol/src/{reducer,classroom}.ts; the golden vectors keep
// the two in step.
func fold(state *aetherv1.RoomState, body *aetherv1.EventBody) {
	switch k := body.GetKind().(type) {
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
		foldOverride(state, k.AdminOverride)
	case *aetherv1.EventBody_RemovalSet:
		foldRemoval(state, k.RemovalSet)
	}
}

// foldKV is last-write-wins per key.
func foldKV(state *aetherv1.RoomState, kv *aetherv1.KeyValueSet) {
	if kv == nil {
		return
	}
	v := kv.GetValue()
	cp := make([]byte, len(v))
	copy(cp, v)
	state.Entries[kv.GetKey()] = cp
}

// cloneState deep-copies every field, keeps Entries non-nil, and puts overrides in canonical form.
func cloneState(s *aetherv1.RoomState) *aetherv1.RoomState {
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
