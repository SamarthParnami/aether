package roomcore

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"pgregory.net/rapid"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
)

// --- body builders ---

func slideSet(deck string, index uint32) *aetherv1.SlideSet {
	return &aetherv1.SlideSet{DeckId: deck, SlideIndex: index}
}

func slideBody(deck string, index uint32) *aetherv1.EventBody {
	return &aetherv1.EventBody{Kind: &aetherv1.EventBody_SlideSet{SlideSet: slideSet(deck, index)}}
}

func muteBody(id string, muted bool) *aetherv1.EventBody {
	return &aetherv1.EventBody{Kind: &aetherv1.EventBody_MuteSet{
		MuteSet: &aetherv1.MuteSet{ParticipantId: id, Muted: muted},
	}}
}

func handBody(id string, raised bool) *aetherv1.EventBody {
	return &aetherv1.EventBody{Kind: &aetherv1.EventBody_HandRaise{
		HandRaise: &aetherv1.HandRaise{ParticipantId: id, Raised: raised},
	}}
}

func overrideBody(o *aetherv1.AdminOverride) *aetherv1.EventBody {
	return &aetherv1.EventBody{Kind: &aetherv1.EventBody_AdminOverride{AdminOverride: o}}
}

func pinSlideBody(deck string, index uint32, reason string) *aetherv1.EventBody {
	return overrideBody(&aetherv1.AdminOverride{
		Reason: reason,
		Action: &aetherv1.AdminOverride_Slide{Slide: slideSet(deck, index)},
	})
}

func pinMuteBody(id string, muted bool, reason string) *aetherv1.EventBody {
	return overrideBody(&aetherv1.AdminOverride{
		Reason: reason,
		Action: &aetherv1.AdminOverride_Mute{Mute: &aetherv1.MuteSet{ParticipantId: id, Muted: muted}},
	})
}

func releaseBody(r *aetherv1.OverrideRelease) *aetherv1.EventBody {
	return overrideBody(&aetherv1.AdminOverride{Action: &aetherv1.AdminOverride_Release{Release: r}})
}

// genBody draws any durable body, no-ops included. The spaces are small so that streams overwrite,
// re-raise, pin and release the same things often.
func genBody(t *rapid.T) *aetherv1.EventBody {
	id := rapid.SampledFrom([]string{"p1", "p2", "p3", ""}).Draw(t, "participant")
	deck := rapid.SampledFrom([]string{"d1", "d2"}).Draw(t, "deck")
	index := rapid.Uint32Range(0, 3).Draw(t, "index")
	flag := rapid.Bool().Draw(t, "flag")
	reason := rapid.SampledFrom([]string{"", "r1", "r2"}).Draw(t, "reason")

	switch rapid.IntRange(0, 8).Draw(t, "kind") {
	case 0:
		return kvBody(rapid.SampledFrom(keySpace).Draw(t, "key"), rapid.StringN(0, 8, -1).Draw(t, "val"))
	case 1:
		return slideBody(deck, index)
	case 2:
		return muteBody(id, flag)
	case 3, 4:
		return handBody(id, flag)
	case 5:
		return pinSlideBody(deck, index, reason)
	case 6:
		return pinMuteBody(id, flag, reason)
	case 7:
		return releaseBody(&aetherv1.OverrideRelease{Target: &aetherv1.OverrideRelease_Slide{Slide: flag}})
	default:
		return releaseBody(&aetherv1.OverrideRelease{
			Target: &aetherv1.OverrideRelease_MuteParticipantId{MuteParticipantId: id},
		})
	}
}

func eventsOf(bodies ...*aetherv1.EventBody) []*aetherv1.Event {
	events := make([]*aetherv1.Event, len(bodies))
	for i, b := range bodies {
		events[i] = &aetherv1.Event{RoomSeq: uint64(i + 1), Body: b}
	}
	return events
}

// fullState has every RoomState field set.
func fullState() *aetherv1.RoomState {
	return Replay(emptyState(), eventsOf(
		kvBody("k", "v"),
		slideBody("d1", 1),
		muteBody("p1", true),
		handBody("p1", true),
		handBody("p2", true),
		pinSlideBody("d2", 2, "exam"),
		pinMuteBody("p2", true, "noise"),
		removalBody("p3", true),
	))
}

func removalBody(participantID string, removed bool) *aetherv1.EventBody {
	return &aetherv1.EventBody{Kind: &aetherv1.EventBody_RemovalSet{
		RemovalSet: &aetherv1.RemovalSet{ParticipantId: participantID, Removed: removed},
	}}
}

// What the owner goes by, also once the room was rebuilt from a snapshot and the events after it.
func TestRemovedSaysWhoMayNotBeHere(t *testing.T) {
	r := New()
	r.Apply("c", 1, removalBody("p1", true))
	r.Apply("c", 2, removalBody("p2", true))
	rebuilt := Restore(r.Snapshot())
	rebuilt.Apply("c", 3, removalBody("p1", false))
	for _, c := range []struct {
		room *Room
		who  string
		want bool
	}{{New(), "p1", false}, {r, "p1", true}, {r, "p2", true}, {r, "P1", false}, {r, "", false}, {rebuilt, "p1", false}, {rebuilt, "p2", true}} {
		if got := c.room.Removed(c.who); got != c.want {
			t.Errorf("at event %d, Removed(%q) = %v, want %v", c.room.Seq(), c.who, got, c.want)
		}
	}
}

// --- golden vectors ---

// classroomGoldenFile is read by the TS reducer and SDK tests too.
var classroomGoldenFile = filepath.Join("..", "..", "..", "testdata", "golden", "classroom.json")

type classroomSuite struct {
	Description string `json:"description"`
	Cases       []struct {
		Name     string            `json:"name"`
		Snapshot json.RawMessage   `json:"snapshot"`
		Events   []json.RawMessage `json:"events"`
		Expected json.RawMessage   `json:"expected"`
	} `json:"cases"`
}

func TestClassroomGoldenVectors(t *testing.T) {
	data, err := os.ReadFile(classroomGoldenFile)
	if err != nil {
		t.Fatalf("read golden file: %v", err)
	}
	var suite classroomSuite
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields() // a misspelt field must not quietly weaken a case
	if err := dec.Decode(&suite); err != nil {
		t.Fatalf("parse golden file: %v", err)
	}
	if len(suite.Cases) == 0 {
		t.Fatal("no golden cases found")
	}

	for _, tc := range suite.Cases {
		t.Run(tc.Name, func(t *testing.T) {
			parse := func(raw json.RawMessage, m proto.Message) {
				t.Helper()
				if err := protojson.Unmarshal(raw, m); err != nil {
					t.Fatalf("parse %s: %v", raw, err)
				}
			}
			snapshot, want := emptyState(), &aetherv1.RoomState{}
			if tc.Snapshot != nil {
				parse(tc.Snapshot, snapshot)
			}
			parse(tc.Expected, want)
			bodies := make([]*aetherv1.EventBody, len(tc.Events))
			for i, raw := range tc.Events {
				bodies[i] = &aetherv1.EventBody{}
				parse(raw, bodies[i])
			}
			events := eventsOf(bodies...)

			if got := Replay(snapshot, events); !proto.Equal(got, want) {
				t.Fatalf("Replay:\n got  %v\n want %v", got, want)
			}
			// A snapshot taken at any point must not change the outcome.
			for k := range len(events) + 1 {
				r := RestoreAndReplay(Snapshot{State: snapshot}, events[:k])
				if got := RestoreAndReplay(r.Snapshot(), events[k:]).State(); !proto.Equal(got, want) {
					t.Fatalf("snapshot after %d events:\n got  %v\n want %v", k, got, want)
				}
			}
		})
	}
}

// --- no-ops the JSON vectors cannot express ---

func TestFoldIgnoresMissingAndUnknown(t *testing.T) {
	unknown := &aetherv1.EventBody{}
	// Field 99, length-delimited, 2 bytes: a kind from a newer build.
	if err := proto.Unmarshal([]byte{0x9a, 0x06, 0x02, 0x08, 0x01}, unknown); err != nil {
		t.Fatal(err)
	}
	if len(unknown.ProtoReflect().GetUnknown()) == 0 {
		t.Fatal("the test body should carry an unknown field")
	}

	for name, body := range map[string]*aetherv1.EventBody{
		"nil body":             nil,
		"unknown kind":         unknown,
		"nil kv_set":           {Kind: &aetherv1.EventBody_KvSet{}},
		"nil slide_set":        {Kind: &aetherv1.EventBody_SlideSet{}},
		"nil mute_set":         {Kind: &aetherv1.EventBody_MuteSet{}},
		"nil hand_raise":       {Kind: &aetherv1.EventBody_HandRaise{}},
		"nil admin_override":   {Kind: &aetherv1.EventBody_AdminOverride{}},
		"nil override.slide":   overrideBody(&aetherv1.AdminOverride{Action: &aetherv1.AdminOverride_Slide{}}),
		"nil override.mute":    overrideBody(&aetherv1.AdminOverride{Action: &aetherv1.AdminOverride_Mute{}}),
		"nil override.release": releaseBody(nil),
	} {
		t.Run(name, func(t *testing.T) {
			for _, before := range []*aetherv1.RoomState{emptyState(), fullState()} {
				if got := Replay(before, eventsOf(body)); !proto.Equal(got, before) {
					t.Errorf("state changed:\n got  %v\n want %v", got, before)
				}
			}
		})
	}
}

// A field this build does not know, inside an event it does, must not enter room state.
func TestFoldDropsUnknownFieldsInsideEvents(t *testing.T) {
	s := slideSet("d1", 1)
	s.ProtoReflect().SetUnknown([]byte{0x98, 0x06, 0x01}) // field 99, varint
	got := Replay(emptyState(), eventsOf(
		&aetherv1.EventBody{Kind: &aetherv1.EventBody_SlideSet{SlideSet: s}},
		overrideBody(&aetherv1.AdminOverride{Action: &aetherv1.AdminOverride_Slide{Slide: s}}),
	))
	if len(got.GetSlide().ProtoReflect().GetUnknown()) != 0 ||
		len(got.GetOverrides().GetSlide().GetSlide().ProtoReflect().GetUnknown()) != 0 {
		t.Errorf("unknown fields reached state: %v", got)
	}
}

// --- snapshots and aliasing ---

func TestFullStateSurvivesSnapshotRestore(t *testing.T) {
	want := fullState()
	fields := want.ProtoReflect().Descriptor().Fields()
	for i := range fields.Len() { // so a field added to RoomState later cannot be forgotten here
		if !want.ProtoReflect().Has(fields.Get(i)) {
			t.Errorf("fullState does not set %s", fields.Get(i).Name())
		}
	}
	got := Restore(Restore(Snapshot{RoomSeq: 7, State: want}).Snapshot())
	if !proto.Equal(got.State(), want) {
		t.Errorf("round trip:\n got  %v\n want %v", got.State(), want)
	}
	if got.Seq() != 7 {
		t.Errorf("Seq() = %d, want 7", got.Seq())
	}
}

func TestCloneStateKeepsEntriesNonNil(t *testing.T) {
	for _, s := range []*aetherv1.RoomState{nil, {}} {
		if cloneState(s).Entries == nil {
			t.Errorf("cloneState(%v).Entries is nil; fold would panic", s)
		}
	}
}

// Writing to a clone, through every reference it holds, must not reach the original.
func TestCloneStateSharesNothing(t *testing.T) {
	orig := fullState()
	want := proto.Clone(orig)

	c := cloneState(orig)
	c.Entries["k"][0] = 'X'
	c.Entries["new"] = nil
	c.Slide.SlideIndex = 99
	c.Mutes["p1"] = false
	c.RaisedHands[0] = "X"
	c.Overrides.Slide.Reason = "X"
	c.Overrides.Slide.Slide.SlideIndex = 99
	c.Overrides.Mutes["p2"].Muted = false
	delete(c.Overrides.Mutes, "p2")

	if !proto.Equal(orig, want) {
		t.Errorf("a write to the clone reached the original:\n got  %v\n want %v", orig, want)
	}
}

// Neither a later fold nor a caller that reuses the event's memory may change a snapshot or state.
func TestProp_NoAliasing(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		head := rapid.SliceOfN(rapid.Custom(genBody), 0, 20).Draw(t, "head")
		tail := rapid.SliceOfN(rapid.Custom(genBody), 0, 20).Draw(t, "tail")

		r := New()
		for i, b := range head {
			r.Apply("c", uint64(i+1), b)
		}
		snap := r.Snapshot()
		want := proto.Clone(snap.State)

		for i, b := range tail { // fold on the live room, and on one restored from the snapshot
			r.Apply("c", uint64(len(head)+i+1), b)
		}
		RestoreAndReplay(snap, eventsOf(tail...))
		Replay(snap.State, eventsOf(tail...))
		if !proto.Equal(snap.State, want) {
			t.Fatalf("a later fold changed the snapshot:\n got  %v\n want %v", snap.State, want)
		}

		live := proto.Clone(r.State())
		for _, b := range append(head, tail...) {
			scribble(b)
		}
		if !proto.Equal(r.State(), live) {
			t.Fatalf("writing to a folded event changed state:\n got  %v\n want %v", r.State(), live)
		}
	})
}

// scribble overwrites the memory of an event that a careless fold could have kept.
func scribble(b *aetherv1.EventBody) {
	for i := range b.GetKvSet().GetValue() {
		b.GetKvSet().GetValue()[i] = 0xff
	}
	for _, s := range []*aetherv1.SlideSet{b.GetSlideSet(), b.GetAdminOverride().GetSlide()} {
		if s != nil {
			s.DeckId, s.SlideIndex = "scribbled", 99
		}
	}
}

// --- shape of the folded state ---

func TestProp_ClassroomStateIsCanonical(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := Replay(emptyState(), genEvents(t))
		if o := s.GetOverrides(); o != nil && o.GetSlide() == nil && len(o.GetMutes()) == 0 {
			t.Fatal("overrides is present but nothing is pinned")
		}
		seen := map[string]bool{"": true}
		for _, id := range s.GetRaisedHands() {
			if seen[id] {
				t.Fatalf("raised_hands has a duplicate or empty id: %q", s.GetRaisedHands())
			}
			seen[id] = true
		}
		if _, ok := s.GetMutes()[""]; ok {
			t.Fatal("mutes has an empty id")
		}
		if _, ok := s.GetOverrides().GetMutes()[""]; ok {
			t.Fatal("overrides.mutes has an empty id")
		}
	})
}
