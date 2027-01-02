package classroom

import (
	"slices"
	"strconv"
	"strings"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
)

const reasonUnknownFields = "body carries fields this binary does not know"

// smuggledMute is what a newer schema might call member 6: a MuteSet aimed at the tutor.
func smuggledMute(t testing.TB) []byte {
	t.Helper()
	inner, err := proto.Marshal(&aetherv1.MuteSet{ParticipantId: "tutor-1", Muted: true})
	if err != nil {
		t.Fatal(err)
	}
	return inner
}

// withUnknownMember returns body's wire bytes followed by an unknown member: field num, a message.
func withUnknownMember(t testing.TB, body proto.Message, num protowire.Number) []byte {
	t.Helper()
	b, err := proto.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	b = protowire.AppendTag(b, num, protowire.BytesType)
	return protowire.AppendBytes(b, smuggledMute(t))
}

// decode is the gateway's view of a frame: the body type for the tier, decoded from the bytes.
func decode(t testing.TB, tier Action, b []byte) proto.Message {
	t.Helper()
	var m proto.Message = &aetherv1.EventBody{}
	if tier == ActionBroadcast {
		m = &aetherv1.EphemeralBody{}
	}
	if err := proto.Unmarshal(b, m); err != nil {
		t.Fatal(err)
	}
	return m
}

// TestSmuggledMemberDenied is review finding B1: "own hand" followed by an unknown member used to
// be allowed as the hand, and logged with that member in it. Every row any role may send must be
// denied for every role once an unknown member rides along, at the next free number or far above.
func TestSmuggledMemberDenied(t *testing.T) {
	// The repro: a student's own raised hand + the next member to come = MuteSet{tutor-1, muted}.
	next := maxFieldNumber(bodyDescriptor(ActionCommit)) + 1
	repro := decode(t, ActionCommit, withUnknownMember(t, handEvent(true)(me), next))
	if got := repro.(*aetherv1.EventBody).GetHandRaise().GetParticipantId(); got != me {
		t.Fatalf("repro does not decode as alice's hand: %q", got)
	}
	if d := Decide(subject(RoleStudent), room, ActionCommit, repro); d.Allow || d.Reason != reasonUnknownFields {
		t.Fatalf("student hand + smuggled member: %+v, want %q", d, reasonUnknownFields)
	}

	for _, r := range decisionTable {
		next := maxFieldNumber(bodyDescriptor(r.tier)) + 1
		for _, num := range []protowire.Number{next, 99, protowire.MaxValidNumber} {
			body := decode(t, r.tier, withUnknownMember(t, r.body(r.target.pid()), num))
			if setKind(body) != r.kind {
				t.Fatalf("%s + member %d no longer decodes as %s", r.name(), num, r.kind)
			}
			for _, role := range knownRoles {
				if d := Decide(subject(role), room, r.tier, body); d.Allow || d.Reason != reasonUnknownFields {
					t.Errorf("%s + unknown member %d as %s: %+v", r.name(), num, role, d)
				}
			}
		}
	}
}

// TestNestedUnknownFieldDenied is review finding S1: an unknown field inside a member (HandRaise +
// field 3 "bob", a future on_behalf_of) or deeper (inside AdminOverride's SlideSet, MuteSet or
// OverrideRelease) is denied too. Every message node of every table body gets one, in turn.
func TestNestedUnknownFieldDenied(t *testing.T) {
	// The exact repro: HandRaise{alice, raised} + field 3 = "bob".
	hand := handEvent(true)(me).(*aetherv1.EventBody)
	hand.GetHandRaise().ProtoReflect().SetUnknown(unknownField(3))
	if d := Decide(subject(RoleStudent), room, ActionCommit, hand); d.Allow || d.Reason != reasonUnknownFields {
		t.Fatalf("hand + nested field 3: %+v, want %q", d, reasonUnknownFields)
	}

	for _, r := range decisionTable {
		paths := messagePaths(r.body(r.target.pid()).ProtoReflect(), nil)
		if len(paths) < 2 {
			t.Fatalf("%s: found %d message nodes, want the body and its member at least", r.name(), len(paths))
		}
		for _, path := range paths {
			body := r.body(r.target.pid())
			node := body.ProtoReflect()
			for _, fd := range path {
				node = node.Mutable(fd).Message()
			}
			node.SetUnknown(unknownField(maxFieldNumber(node.Descriptor()) + 1))
			for _, role := range knownRoles {
				if d := Decide(subject(role), room, r.tier, body); d.Allow || d.Reason != reasonUnknownFields {
					t.Errorf("%s, unknown field at %s, as %s: %+v", r.name(), pathName(path), role, d)
				}
			}
		}
	}
}

// TestKnownFieldWithWrongWireTypeDenied: a known field number sent with another wire type decodes
// as an unknown field, so it is denied like one (here hand_raise, field 4, sent as a varint).
func TestKnownFieldWithWrongWireTypeDenied(t *testing.T) {
	b, err := proto.Marshal(handEvent(true)(me))
	if err != nil {
		t.Fatal(err)
	}
	b = protowire.AppendVarint(protowire.AppendTag(b, 4, protowire.VarintType), 1)
	body := decode(t, ActionCommit, b)
	if d := Decide(subject(RoleAdmin), room, ActionCommit, body); d.Allow || d.Reason != reasonUnknownFields {
		t.Fatalf("hand_raise as a varint: %+v, want %q", d, reasonUnknownFields)
	}
}

func unknownField(num protowire.Number) []byte {
	b := protowire.AppendTag(nil, num, protowire.BytesType)
	return protowire.AppendBytes(b, []byte("bob"))
}

func bodyDescriptor(tier Action) protoreflect.MessageDescriptor {
	if tier == ActionBroadcast {
		return (&aetherv1.EphemeralBody{}).ProtoReflect().Descriptor()
	}
	return (&aetherv1.EventBody{}).ProtoReflect().Descriptor()
}

func maxFieldNumber(md protoreflect.MessageDescriptor) protoreflect.FieldNumber {
	var top protoreflect.FieldNumber
	for i := range md.Fields().Len() {
		top = max(top, md.Fields().Get(i).Number())
	}
	return top
}

// messagePaths lists the path (singular message fields from the root) to every populated message
// node in m, the root included as the empty path.
func messagePaths(m protoreflect.Message, prefix []protoreflect.FieldDescriptor) [][]protoreflect.FieldDescriptor {
	out := [][]protoreflect.FieldDescriptor{slices.Clone(prefix)}
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		if fd.Message() != nil && !fd.IsList() && !fd.IsMap() && v.Message().IsValid() {
			out = append(out, messagePaths(v.Message(), append(slices.Clone(prefix), fd))...)
		}
		return true
	})
	return out
}

func pathName(path []protoreflect.FieldDescriptor) string {
	names := []string{"body"}
	for _, fd := range path {
		names = append(names, string(fd.Name()))
	}
	return strings.Join(names, ".")
}

// pinnedFields is every message a rule can see, with its fields. A field added to one of them must
// get a policy decision (does a rule need to read it? could it carry a target?) before this pin
// is updated. Members of the two body oneofs are also covered by TestEveryBodyKindHasAnExplicitDecision.
var pinnedFields = map[protoreflect.FullName]string{
	"aether.v1.EventBody":       "1 kv_set, 2 slide_set, 3 mute_set, 4 hand_raise, 5 admin_override, 6 removal_set",
	"aether.v1.EphemeralBody":   "1 kv_set, 2 cursor, 3 presence",
	"aether.v1.KeyValueSet":     "1 key, 2 value",
	"aether.v1.SlideSet":        "1 deck_id, 2 slide_index",
	"aether.v1.MuteSet":         "1 participant_id, 2 muted",
	"aether.v1.HandRaise":       "1 participant_id, 2 raised",
	"aether.v1.AdminOverride":   "1 reason, 2 slide, 3 mute, 4 release",
	"aether.v1.OverrideRelease": "1 slide, 2 mute_participant_id",
	"aether.v1.RemovalSet":      "1 participant_id, 2 removed",
	"aether.v1.Cursor":          "1 participant_id, 2 x, 3 y, 4 slide_index, 5 hidden",
	"aether.v1.Presence":        "1 participant_id, 2 display_name, 3 role, 4 leaving, 5 interval_seconds",
}

// TestRuleMessageFieldsArePinned walks every message reachable from EventBody and EphemeralBody by
// reflection and compares its fields with pinnedFields. A new field, a new nested message, or a
// rename fails it.
func TestRuleMessageFieldsArePinned(t *testing.T) {
	reached := map[protoreflect.FullName]string{}
	var walk func(md protoreflect.MessageDescriptor)
	walk = func(md protoreflect.MessageDescriptor) {
		if _, seen := reached[md.FullName()]; seen {
			return
		}
		var fields []string
		for i := range md.Fields().Len() {
			fd := md.Fields().Get(i)
			fields = append(fields, strconv.Itoa(int(fd.Number()))+" "+string(fd.Name()))
		}
		reached[md.FullName()] = strings.Join(fields, ", ")
		for i := range md.Fields().Len() {
			if sub := md.Fields().Get(i).Message(); sub != nil {
				walk(sub)
			}
		}
	}
	walk(bodyDescriptor(ActionCommit))
	walk(bodyDescriptor(ActionBroadcast))
	for name, got := range reached {
		want, ok := pinnedFields[name]
		switch {
		case !ok:
			t.Errorf("%s is reachable from a body but not pinned: decide what the policy does with %q, then pin it", name, got)
		case got != want:
			t.Errorf("%s fields changed: got %q, pinned %q. Decide whether a rule must read the new field, then update the pin", name, got, want)
		}
	}
	for name := range pinnedFields {
		if _, ok := reached[name]; !ok {
			t.Errorf("%s is pinned but no longer reachable from a body", name)
		}
	}
}

// wireHasUnknown is the fuzz oracle for unknown fields, written against the wire format rather than
// protoreflect: a field number md lacks, or a known one with the wrong wire type, at any depth.
func wireHasUnknown(b []byte, md protoreflect.MessageDescriptor) bool {
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return true
		}
		b = b[n:]
		m := protowire.ConsumeFieldValue(num, typ, b)
		if m < 0 {
			return true
		}
		fd := md.Fields().ByNumber(num)
		if fd == nil || typ != wireType(fd) {
			return true
		}
		if fd.Message() != nil {
			v, _ := protowire.ConsumeBytes(b)
			if wireHasUnknown(v, fd.Message()) {
				return true
			}
		}
		b = b[m:]
	}
	return false
}

// wireType is the wire type a (non-packed) field of fd's kind is encoded with.
func wireType(fd protoreflect.FieldDescriptor) protowire.Type {
	switch fd.Kind() {
	case protoreflect.MessageKind, protoreflect.StringKind, protoreflect.BytesKind:
		return protowire.BytesType
	case protoreflect.FloatKind, protoreflect.Fixed32Kind, protoreflect.Sfixed32Kind:
		return protowire.Fixed32Type
	case protoreflect.DoubleKind, protoreflect.Fixed64Kind, protoreflect.Sfixed64Kind:
		return protowire.Fixed64Type
	case protoreflect.GroupKind:
		return protowire.StartGroupType
	}
	return protowire.VarintType
}
