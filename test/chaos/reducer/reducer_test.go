package reducer

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
)

// The golden vectors shared with go/internal/roomcore and the TypeScript reducer: this copy must
// reach the same states, or the checker would judge clients against the wrong truth.
var golden = filepath.Join("..", "..", "..", "testdata", "golden")

func TestClassroomGoldenVectors(t *testing.T) {
	data, err := os.ReadFile(filepath.Join(golden, "classroom.json"))
	if err != nil {
		t.Fatal(err)
	}
	var suite struct {
		Description string `json:"description"`
		Cases       []struct {
			Name     string            `json:"name"`
			Snapshot json.RawMessage   `json:"snapshot"`
			Events   []json.RawMessage `json:"events"`
			Expected json.RawMessage   `json:"expected"`
		} `json:"cases"`
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&suite); err != nil {
		t.Fatal(err)
	}
	if len(suite.Cases) == 0 {
		t.Fatal("no golden cases")
	}
	for _, tc := range suite.Cases {
		t.Run(tc.Name, func(t *testing.T) {
			parse := func(raw json.RawMessage, m proto.Message) {
				t.Helper()
				if err := protojson.Unmarshal(raw, m); err != nil {
					t.Fatalf("parse %s: %v", raw, err)
				}
			}
			snapshot, want := Empty(), &aetherv1.RoomState{}
			if tc.Snapshot != nil {
				parse(tc.Snapshot, snapshot)
			}
			parse(tc.Expected, want)
			bodies := make([]*aetherv1.EventBody, len(tc.Events))
			for i, raw := range tc.Events {
				bodies[i] = &aetherv1.EventBody{}
				parse(raw, bodies[i])
			}
			if got := mustReplay(t, snapshot, bodies...); !proto.Equal(got, want) {
				t.Fatalf("Replay:\n got  %v\n want %v", got, want)
			}
			// Folding through an intermediate snapshot (what a resuming client does) must agree.
			for k := range len(bodies) + 1 {
				mid := mustReplay(t, snapshot, bodies[:k]...)
				if got := mustReplay(t, mid, bodies[k:]...); !proto.Equal(got, want) {
					t.Fatalf("via snapshot after %d events:\n got  %v\n want %v", k, got, want)
				}
			}
		})
	}
}

func TestKeyValueGoldenVectors(t *testing.T) {
	data, err := os.ReadFile(filepath.Join(golden, "roomcore.json"))
	if err != nil {
		t.Fatal(err)
	}
	var suite struct {
		Cases []struct {
			Name   string `json:"name"`
			Events []struct {
				Key   string `json:"key"`
				Value string `json:"value"`
			} `json:"events"`
			Expected map[string]string `json:"expected"`
		} `json:"cases"`
	}
	if err := json.Unmarshal(data, &suite); err != nil {
		t.Fatal(err)
	}
	if len(suite.Cases) == 0 {
		t.Fatal("no golden cases")
	}
	for _, tc := range suite.Cases {
		t.Run(tc.Name, func(t *testing.T) {
			st := Empty()
			for _, e := range tc.Events {
				if err := Fold(st, &aetherv1.EventBody{Kind: &aetherv1.EventBody_KvSet{KvSet: &aetherv1.KeyValueSet{Key: e.Key, Value: []byte(e.Value)}}}); err != nil {
					t.Fatal(err)
				}
			}
			if len(st.Entries) != len(tc.Expected) {
				t.Fatalf("entries %v, want %v", st.Entries, tc.Expected)
			}
			for k, v := range tc.Expected {
				if string(st.Entries[k]) != v {
					t.Fatalf("entries[%q] = %q, want %q", k, st.Entries[k], v)
				}
			}
		})
	}
}

// What the JSON vectors cannot express: nil bodies and unset kinds change nothing, a body this
// build cannot read is an error (and changes nothing), and the state never aliases an event's bytes.
func TestFoldIgnoresUnsetAndCopies(t *testing.T) {
	for name, b := range map[string]*aetherv1.EventBody{
		"nil": nil, "unset kind": {}, "nil kv": {Kind: &aetherv1.EventBody_KvSet{}},
		"nil slide": {Kind: &aetherv1.EventBody_SlideSet{}}, "nil override": {Kind: &aetherv1.EventBody_AdminOverride{}},
		"override without action": {Kind: &aetherv1.EventBody_AdminOverride{AdminOverride: &aetherv1.AdminOverride{}}},
	} {
		if got := mustReplay(t, nil, b); !Equal(got, Empty()) {
			t.Errorf("%s changed the state: %v", name, got)
		}
	}
	unknown := &aetherv1.EventBody{}
	if err := proto.Unmarshal([]byte{0x9a, 0x06, 0x02, 0x08, 0x01}, unknown); err != nil { // field 99
		t.Fatal(err)
	}
	st := Empty()
	if err := Fold(st, unknown); err == nil || !Equal(st, Empty()) {
		t.Errorf("a body with an unknown field: err=%v state=%v, want an error and no change", err, st)
	}
	v := []byte("x")
	st = mustReplay(t, nil, &aetherv1.EventBody{Kind: &aetherv1.EventBody_KvSet{KvSet: &aetherv1.KeyValueSet{Key: "k", Value: v}}})
	v[0] = 'y'
	if string(st.Entries["k"]) != "x" {
		t.Fatal("state aliases the event's value")
	}
}

// Every oneof member of EventBody — and of the oneofs nested inside it (AdminOverride.action,
// OverrideRelease.target) — must be one the reducer handles. A member added to events.proto
// without a case here falls into Fold's default and fails this test, instead of being skipped
// by the checker's fold while roomcore folds it.
func TestFoldHandlesEveryEventBodyKind(t *testing.T) {
	bodies := variants((&aetherv1.EventBody{}).ProtoReflect().Descriptor())
	if len(bodies) < 8 { // 5 kinds today, 3 override actions, 2 release targets
		t.Fatalf("only %d variants enumerated: the walk is broken", len(bodies))
	}
	kinds := map[string]bool{}
	for _, m := range bodies {
		body := m.Interface().(*aetherv1.EventBody)
		kinds[fmt.Sprintf("%T", body.GetKind())] = true
		if err := Fold(Empty(), body); err != nil {
			t.Errorf("%v: %v", body, err)
		}
	}
	if n := (&aetherv1.EventBody{}).ProtoReflect().Descriptor().Oneofs().ByName("kind").Fields().Len(); len(kinds) != n {
		t.Fatalf("walked %d kinds, EventBody has %d", len(kinds), n)
	}
}

// variants returns one message of type md per leaf path through its real oneofs: each oneof
// member set (to an empty message, or a scalar's zero value), recursing into message members.
// A message without oneofs yields one empty message.
func variants(md protoreflect.MessageDescriptor) []protoreflect.Message {
	var out []protoreflect.Message
	oneofs := md.Oneofs()
	for i := range oneofs.Len() {
		o := oneofs.Get(i)
		if o.IsSynthetic() {
			continue
		}
		for j := range o.Fields().Len() {
			fd := o.Fields().Get(j)
			if fd.Message() == nil {
				m := newOf(md)
				m.Set(fd, fd.Default())
				out = append(out, m)
				continue
			}
			for _, sub := range variants(fd.Message()) {
				m := newOf(md)
				m.Set(fd, protoreflect.ValueOfMessage(sub))
				out = append(out, m)
			}
		}
	}
	if len(out) == 0 {
		out = append(out, newOf(md))
	}
	return out
}

// newOf returns a new, empty message of the generated Go type for md.
func newOf(md protoreflect.MessageDescriptor) protoreflect.Message {
	mt, err := protoregistry.GlobalTypes.FindMessageByName(md.FullName())
	if err != nil {
		panic(err)
	}
	return mt.New()
}

func mustReplay(t *testing.T, snapshot *aetherv1.RoomState, bodies ...*aetherv1.EventBody) *aetherv1.RoomState {
	t.Helper()
	st, err := Replay(snapshot, bodies...)
	if err != nil {
		t.Fatal(err)
	}
	return st
}
