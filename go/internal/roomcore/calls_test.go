package roomcore

import (
	"fmt"
	"reflect"
	"testing"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
)

// A room remembers its last MaxCalls calls and every person. Which ones those are depends on the log alone: a
// room restored from a snapshot, whenever it was taken, remembers the same.
func TestARoomForgetsItsOldestCallsOnly(t *testing.T) {
	r := New()
	var log []*aetherv1.Event
	apply := func(client string, seq uint64) bool {
		ev, ok := r.Apply(client, seq, kvBody("k", client))
		if ok {
			log = append(log, ev)
		}
		return ok
	}
	apply("a person", 1)
	for n := range MaxCalls + 5 {
		if !apply(fmt.Sprint(CallPrefix, n), 1) {
			t.Fatalf("call %d counts as a repeat", n)
		}
		if n%100 == 0 {
			apply("a person", uint64(n+2))
		}
	}
	if apply(fmt.Sprint(CallPrefix, 5), 1) {
		t.Fatal("call 5, one of the last, counted twice")
	}
	if apply("a person", 1) {
		t.Fatal("a person was forgotten")
	}
	if !apply(fmt.Sprint(CallPrefix, 4), 1) { // and so call 5 is forgotten now
		t.Fatal("call 4 is still remembered")
	}
	want := r.Snapshot()
	if len(want.Calls) != MaxCalls || len(want.Dedup) != MaxCalls+1 || want.Calls[0] != CallPrefix+"6" {
		t.Fatalf("%d calls from %s, %d marks", len(want.Calls), want.Calls[0], len(want.Dedup))
	}
	for _, at := range []int{0, 1, 500, MaxCalls, len(log) - 1, len(log)} {
		first := RestoreAndReplay(Snapshot{}, log[:at]).Snapshot()
		if got := RestoreAndReplay(first, log[at:]).Snapshot(); !reflect.DeepEqual(got.Dedup, want.Dedup) || !reflect.DeepEqual(got.Calls, want.Calls) {
			t.Fatalf("with a snapshot at %d the room remembers others", at)
		}
	}
}

// Partial is for anything this version does not know, wherever it is, and it stays with the room.
func TestARoomKnowsThatItDoesNotKnowEverything(t *testing.T) {
	unknown := []byte{0xfa, 0x3e, 0x01, 'x'}
	kind := &aetherv1.EventBody{}
	kind.ProtoReflect().SetUnknown(unknown)
	field := slideBody("deck", 1)
	field.GetSlideSet().ProtoReflect().SetUnknown(unknown)
	event := &aetherv1.Event{RoomSeq: 2, Body: kvBody("k", "v")}
	event.ProtoReflect().SetUnknown(unknown)

	for name, body := range map[string]*aetherv1.EventBody{"a kind": kind, "a field": field} {
		r := New()
		r.Apply("x", 1, kvBody("k", "v"))
		if r.Partial() {
			t.Fatal("an ordinary event counts as unknown")
		}
		ev, _ := r.Apply("x", 2, body)
		r.Apply("x", 3, kvBody("k", "v"))
		if !r.Partial() || !Restore(r.Snapshot()).Partial() || !RestoreAndReplay(Snapshot{}, []*aetherv1.Event{ev}).Partial() {
			t.Errorf("%s of a newer version went unnoticed", name)
		}
	}
	if !RestoreAndReplay(Snapshot{}, []*aetherv1.Event{event}).Partial() {
		t.Error("a field of the event itself went unnoticed")
	}
	state := emptyState()
	state.ProtoReflect().SetUnknown(unknown)
	if r := Restore(Snapshot{RoomSeq: 1, State: state}); !r.Partial() || len(r.Snapshot().State.ProtoReflect().GetUnknown()) == 0 {
		t.Error("a state of a newer version went unnoticed, or was cut short")
	}
}
