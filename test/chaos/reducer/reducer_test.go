package reducer

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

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
			if got := Replay(snapshot, bodies...); !proto.Equal(got, want) {
				t.Fatalf("Replay:\n got  %v\n want %v", got, want)
			}
			// Folding through an intermediate snapshot (what a resuming client does) must agree.
			for k := range len(bodies) + 1 {
				mid := Replay(snapshot, bodies[:k]...)
				if got := Replay(mid, bodies[k:]...); !proto.Equal(got, want) {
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
				Fold(st, &aetherv1.EventBody{Kind: &aetherv1.EventBody_KvSet{KvSet: &aetherv1.KeyValueSet{Key: e.Key, Value: []byte(e.Value)}}})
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

// What the JSON vectors cannot express: nil and unknown bodies change nothing, and the state never
// aliases an event's bytes.
func TestFoldIgnoresUnknownAndCopies(t *testing.T) {
	unknown := &aetherv1.EventBody{}
	if err := proto.Unmarshal([]byte{0x9a, 0x06, 0x02, 0x08, 0x01}, unknown); err != nil { // field 99
		t.Fatal(err)
	}
	for name, b := range map[string]*aetherv1.EventBody{
		"nil": nil, "unknown": unknown, "nil kv": {Kind: &aetherv1.EventBody_KvSet{}},
		"nil slide": {Kind: &aetherv1.EventBody_SlideSet{}}, "nil override": {Kind: &aetherv1.EventBody_AdminOverride{}},
	} {
		if got := Replay(nil, b); !Equal(got, Empty()) {
			t.Errorf("%s changed the state: %v", name, got)
		}
	}
	v := []byte("x")
	st := Replay(nil, &aetherv1.EventBody{Kind: &aetherv1.EventBody_KvSet{KvSet: &aetherv1.KeyValueSet{Key: "k", Value: v}}})
	v[0] = 'y'
	if string(st.Entries["k"]) != "x" {
		t.Fatal("state aliases the event's value")
	}
}
