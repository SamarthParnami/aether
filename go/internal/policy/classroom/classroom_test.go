package classroom

import (
	"go/parser"
	"go/token"
	"maps"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
)

// The subject every table row is decided for, and the room it is scoped to.
const (
	me    = "alice"
	other = "bob"
	room  = "room-a"
)

var knownRoles = []string{RoleStudent, RoleTutor, RoleAdmin}

// unknownRoles are near misses of real roles (case, whitespace, the proto enum's "teacher") and
// outright inventions. Every one must be denied everything.
var unknownRoles = []string{
	"", "Student", "STUDENT", "Tutor", "Admin", "ADMIN", " admin", "admin ", "admin\x00",
	"teacher", "ROLE_ADMIN", "superuser", "root", "*", "guardian", "recorder",
}

// target is whom a body is about.
type target string

const (
	targetNone  target = "n/a"   // the kind names no participant
	targetOwn   target = "own"   // participant_id == Subject.ID
	targetOther target = "other" // somebody else
)

func (t target) pid() string {
	if t == targetOwn {
		return me
	}
	return other
}

// row is one line of the decision table in the package doc. The table here is written out by hand,
// independently of the rules, so that a rule change shows up as a failing row.
type row struct {
	tier    Action            // ActionCommit or ActionBroadcast
	kind    protoreflect.Name // the oneof member the body sets
	variant string
	target  target
	body    func(pid string) proto.Message
	want    map[string]bool // by role
}

func (r row) name() string {
	return string(r.tier) + "/" + string(r.kind) + "/" + r.variant + "/" + string(r.target)
}

func want(student, tutor, admin bool) map[string]bool {
	return map[string]bool{RoleStudent: student, RoleTutor: tutor, RoleAdmin: admin}
}

// --- body builders ---

func kvEvent(string) proto.Message {
	return &aetherv1.EventBody{Kind: &aetherv1.EventBody_KvSet{KvSet: &aetherv1.KeyValueSet{Key: "k", Value: []byte("v")}}}
}

func slideEvent(string) proto.Message {
	return &aetherv1.EventBody{Kind: &aetherv1.EventBody_SlideSet{SlideSet: &aetherv1.SlideSet{DeckId: "d", SlideIndex: 7}}}
}

func muteEvent(muted bool) func(string) proto.Message {
	return func(pid string) proto.Message {
		return &aetherv1.EventBody{Kind: &aetherv1.EventBody_MuteSet{
			MuteSet: &aetherv1.MuteSet{ParticipantId: pid, Muted: muted},
		}}
	}
}

func handEvent(raised bool) func(string) proto.Message {
	return func(pid string) proto.Message {
		return &aetherv1.EventBody{Kind: &aetherv1.EventBody_HandRaise{
			HandRaise: &aetherv1.HandRaise{ParticipantId: pid, Raised: raised},
		}}
	}
}

func removal(removed bool) func(string) proto.Message {
	return func(pid string) proto.Message {
		return &aetherv1.EventBody{Kind: &aetherv1.EventBody_RemovalSet{
			RemovalSet: &aetherv1.RemovalSet{ParticipantId: pid, Removed: removed},
		}}
	}
}

// A backend that was removed could not let itself back in.
func TestNobodyRemovesABackend(t *testing.T) {
	for id, want := range map[string]bool{"service:lessons": false, "service:": false, "serviceman": true, "a service:": true, "": false} {
		for _, removed := range []bool{true, false} {
			if d := Decide(subject(RoleAdmin), room, ActionCommit, removal(removed)(id)); d.Allow != want {
				t.Errorf("removal of %q (%v): %+v, want allow %v", id, removed, d, want)
			}
		}
	}
}

func overrideEvent(o *aetherv1.AdminOverride) *aetherv1.EventBody {
	return &aetherv1.EventBody{Kind: &aetherv1.EventBody_AdminOverride{AdminOverride: o}}
}

func pinSlide(string) proto.Message {
	return overrideEvent(&aetherv1.AdminOverride{
		Reason: "audit", Action: &aetherv1.AdminOverride_Slide{Slide: &aetherv1.SlideSet{DeckId: "d"}},
	})
}

func pinMute(pid string) proto.Message {
	return overrideEvent(&aetherv1.AdminOverride{
		Reason: "audit", Action: &aetherv1.AdminOverride_Mute{Mute: &aetherv1.MuteSet{ParticipantId: pid, Muted: true}},
	})
}

func releaseSlide(string) proto.Message {
	return overrideEvent(&aetherv1.AdminOverride{Action: &aetherv1.AdminOverride_Release{
		Release: &aetherv1.OverrideRelease{Target: &aetherv1.OverrideRelease_Slide{Slide: true}},
	}})
}

func releaseMute(pid string) proto.Message {
	return overrideEvent(&aetherv1.AdminOverride{Action: &aetherv1.AdminOverride_Release{
		Release: &aetherv1.OverrideRelease{Target: &aetherv1.OverrideRelease_MuteParticipantId{MuteParticipantId: pid}},
	}})
}

func kvEphemeral(string) proto.Message {
	return &aetherv1.EphemeralBody{Kind: &aetherv1.EphemeralBody_KvSet{KvSet: &aetherv1.KeyValueSet{Key: "k"}}}
}

func cursorEphemeral(pid string) proto.Message {
	return &aetherv1.EphemeralBody{Kind: &aetherv1.EphemeralBody_Cursor{
		Cursor: &aetherv1.Cursor{ParticipantId: pid, X: 0.5, Y: 0.5},
	}}
}

func presenceEphemeral(r aetherv1.Role, leaving bool) func(string) proto.Message {
	return func(pid string) proto.Message {
		return &aetherv1.EphemeralBody{Kind: &aetherv1.EphemeralBody_Presence{
			Presence: &aetherv1.Presence{ParticipantId: pid, DisplayName: "A", Role: r, Leaving: leaving},
		}}
	}
}

func presence(r aetherv1.Role) func(string) proto.Message { return presenceEphemeral(r, false) }

// presenceBeat is a beat that states its interval (Presence.interval_seconds).
func presenceBeat(seconds uint32) func(string) proto.Message {
	return func(pid string) proto.Message {
		b := presence(aetherv1.Role_ROLE_UNSPECIFIED)(pid).(*aetherv1.EphemeralBody)
		b.GetPresence().IntervalSeconds = seconds
		return b
	}
}

// roleUndefined is a Role number events.proto does not define (a newer client, or a forged frame).
const roleUndefined aetherv1.Role = 99

// decisionTable is the package doc's table, row for row.
var decisionTable = []row{
	// Commit (EventBody).
	{ActionCommit, "kv_set", "set", targetNone, kvEvent, want(false, true, true)},
	{ActionCommit, "slide_set", "set", targetNone, slideEvent, want(false, true, true)},
	{ActionCommit, "mute_set", "mute", targetOwn, muteEvent(true), want(false, true, true)},
	{ActionCommit, "mute_set", "unmute", targetOwn, muteEvent(false), want(false, true, true)},
	{ActionCommit, "mute_set", "mute", targetOther, muteEvent(true), want(false, true, true)},
	{ActionCommit, "mute_set", "unmute", targetOther, muteEvent(false), want(false, true, true)},
	{ActionCommit, "hand_raise", "raise", targetOwn, handEvent(true), want(true, true, true)},
	{ActionCommit, "hand_raise", "lower", targetOwn, handEvent(false), want(true, true, true)},
	{ActionCommit, "hand_raise", "raise", targetOther, handEvent(true), want(false, false, true)},
	{ActionCommit, "hand_raise", "lower", targetOther, handEvent(false), want(false, true, true)},
	{ActionCommit, "admin_override", "pin-slide", targetNone, pinSlide, want(false, false, true)},
	{ActionCommit, "admin_override", "pin-mute", targetOwn, pinMute, want(false, false, true)},
	{ActionCommit, "admin_override", "pin-mute", targetOther, pinMute, want(false, false, true)},
	{ActionCommit, "admin_override", "release-slide", targetNone, releaseSlide, want(false, false, true)},
	{ActionCommit, "admin_override", "release-mute", targetOwn, releaseMute, want(false, false, true)},
	{ActionCommit, "admin_override", "release-mute", targetOther, releaseMute, want(false, false, true)},
	{ActionCommit, "removal_set", "remove", targetOwn, removal(true), want(false, false, true)},
	{ActionCommit, "removal_set", "remove", targetOther, removal(true), want(false, false, true)},
	{ActionCommit, "removal_set", "let-back-in", targetOwn, removal(false), want(false, false, true)},
	{ActionCommit, "removal_set", "let-back-in", targetOther, removal(false), want(false, false, true)},

	// Broadcast (EphemeralBody).
	{ActionBroadcast, "kv_set", "set", targetNone, kvEphemeral, want(false, true, true)},
	{ActionBroadcast, "cursor", "move", targetOwn, cursorEphemeral, want(true, true, true)},
	{ActionBroadcast, "cursor", "move", targetOther, cursorEphemeral, want(false, false, true)},
	// Presence: every role × every Role value (TestPresenceRowsCoverEveryRoleValue keeps this complete).
	// Own presence may announce only ROLE_UNSPECIFIED or the sender's own role (tutor = ROLE_TEACHER);
	// an admin's presence about someone else may state any defined role.
	{ActionBroadcast, "presence", "role-unspecified", targetOwn, presence(aetherv1.Role_ROLE_UNSPECIFIED), want(true, true, true)},
	{ActionBroadcast, "presence", "role-student", targetOwn, presence(aetherv1.Role_ROLE_STUDENT), want(true, false, false)},
	{ActionBroadcast, "presence", "role-teacher", targetOwn, presence(aetherv1.Role_ROLE_TEACHER), want(false, true, false)},
	{ActionBroadcast, "presence", "role-admin", targetOwn, presence(aetherv1.Role_ROLE_ADMIN), want(false, false, true)},
	{ActionBroadcast, "presence", "role-undefined-99", targetOwn, presence(roleUndefined), want(false, false, false)},
	{ActionBroadcast, "presence", "leaving", targetOwn, presenceEphemeral(aetherv1.Role_ROLE_UNSPECIFIED, true), want(true, true, true)},
	{ActionBroadcast, "presence", "role-unspecified", targetOther, presence(aetherv1.Role_ROLE_UNSPECIFIED), want(false, false, true)},
	{ActionBroadcast, "presence", "role-student", targetOther, presence(aetherv1.Role_ROLE_STUDENT), want(false, false, true)},
	{ActionBroadcast, "presence", "role-teacher", targetOther, presence(aetherv1.Role_ROLE_TEACHER), want(false, false, true)},
	{ActionBroadcast, "presence", "role-admin", targetOther, presence(aetherv1.Role_ROLE_ADMIN), want(false, false, true)},
	{ActionBroadcast, "presence", "role-undefined-99", targetOther, presence(roleUndefined), want(false, false, false)},
	{ActionBroadcast, "presence", "leaving", targetOther, presenceEphemeral(aetherv1.Role_ROLE_UNSPECIFIED, true), want(false, false, true)},
	// A beat that states its interval is decided like any other presence: interval_seconds is not a
	// policy input. Its range is the gateway's check (Nack INVALID), see TestPresenceIntervalIsNotAPolicyInput.
	{ActionBroadcast, "presence", "interval-30", targetOwn, presenceBeat(30), want(true, true, true)},
	{ActionBroadcast, "presence", "interval-60", targetOwn, presenceBeat(60), want(true, true, true)},
	{ActionBroadcast, "presence", "interval-30", targetOther, presenceBeat(30), want(false, false, true)},
	{ActionBroadcast, "presence", "interval-60", targetOther, presenceBeat(60), want(false, false, true)},
}

func subject(role string) Subject { return Subject{ID: me, Role: role, Rooms: []string{room}} }

// TestDecisionTable checks every row of the decision table for every role, and that every unknown
// role is denied the same row.
func TestDecisionTable(t *testing.T) {
	for _, r := range decisionTable {
		t.Run(r.name(), func(t *testing.T) {
			body := r.body(r.target.pid())
			if got := setKind(body); got != r.kind {
				t.Fatalf("row is labelled %s but its body sets %q", r.kind, got)
			}
			for _, role := range knownRoles {
				d := Decide(subject(role), room, r.tier, body)
				if d.Allow != r.want[role] {
					t.Errorf("%s: Allow = %v (%q), want %v", role, d.Allow, d.Reason, r.want[role])
				}
				if d.Reason == "" {
					t.Errorf("%s: empty Reason", role)
				}
			}
			for _, role := range unknownRoles {
				if d := Decide(Subject{ID: me, Role: role, Rooms: []string{room, AllRooms}}, room, r.tier, body); d.Allow {
					t.Errorf("unknown role %q allowed: %q", role, d.Reason)
				}
			}
		})
	}
}

// setKind is the name of the oneof member a body sets ("" when none).
func setKind(body proto.Message) protoreflect.Name {
	m := body.ProtoReflect()
	if fd := m.WhichOneof(m.Descriptor().Oneofs().ByName(kindOneof)); fd != nil {
		return fd.Name()
	}
	return ""
}

// tiers pairs each action that carries a body with its body type and its rule table.
var tiers = []struct {
	action Action
	body   protoreflect.MessageDescriptor
	rules  rules
}{
	{ActionCommit, (&aetherv1.EventBody{}).ProtoReflect().Descriptor(), commitRules},
	{ActionBroadcast, (&aetherv1.EphemeralBody{}).ProtoReflect().Descriptor(), broadcastRules},
}

// TestEveryBodyKindHasAnExplicitDecision walks the oneof members of EventBody and EphemeralBody by
// reflection. A member added to events.proto without a rule here, or without rows in the decision
// table, fails this test. (Decide would deny it in the meantime: see TestKindWithoutRuleIsDenied.)
func TestEveryBodyKindHasAnExplicitDecision(t *testing.T) {
	for _, tier := range tiers {
		od := tier.body.Oneofs().ByName(kindOneof)
		if od == nil {
			t.Fatalf("%s has no oneof %q", tier.body.FullName(), kindOneof)
		}
		members := map[protoreflect.Name]bool{}
		for i := range od.Fields().Len() {
			fd := od.Fields().Get(i)
			members[fd.Name()] = true
			if _, ok := tier.rules[fd.Name()]; !ok {
				t.Errorf("%s.%s has no policy rule: add one to the %s rules and the package doc table",
					tier.body.Name(), fd.Name(), tier.action)
			}
			targets := map[target]bool{}
			for _, r := range decisionTable {
				if r.tier == tier.action && r.kind == fd.Name() {
					targets[r.target] = true
				}
			}
			if len(targets) == 0 {
				t.Errorf("%s.%s has no row in decisionTable", tier.body.Name(), fd.Name())
			}
			if hasParticipant(fd.Message()) && (!targets[targetOwn] || !targets[targetOther]) {
				t.Errorf("%s.%s names a participant, so it needs both an own and an other row; have %v",
					tier.body.Name(), fd.Name(), slices.Collect(maps.Keys(targets)))
			}
		}
		for name := range tier.rules {
			if !members[name] {
				t.Errorf("%s rule %q is not a member of %s.%s (renamed or removed?)", tier.action, name, tier.body.Name(), kindOneof)
			}
		}
	}
}

// TestPresenceIntervalIsNotAPolicyInput: every presence row decides the same whatever interval it
// states, in range or not. The range is configurable and refused INVALID by the gateway; a deny here
// would reach the client as PERMISSION_DENIED, which says "you may not", not "malformed". A rule that
// starts reading interval_seconds fails this test.
func TestPresenceIntervalIsNotAPolicyInput(t *testing.T) {
	for _, r := range decisionTable {
		if r.tier != ActionBroadcast || r.kind != "presence" {
			continue
		}
		for _, sec := range []uint32{0, 1, 19, 20, 30, 60, 120, 121, 1 << 31, ^uint32(0)} {
			body := r.body(r.target.pid()).(*aetherv1.EphemeralBody)
			body.GetPresence().IntervalSeconds = sec
			for _, role := range knownRoles {
				if d := Decide(subject(role), room, r.tier, body); d.Allow != r.want[role] {
					t.Errorf("%s with interval_seconds %d as %s: Allow = %v (%q), want %v", r.name(), sec, role, d.Allow, d.Reason, r.want[role])
				}
			}
		}
	}
}

// TestPresenceRowsCoverEveryRoleValue walks the Role enum by reflection: every defined value, and
// one undefined value, needs a presence row about the sender and one about somebody else. A value
// added to Role later fails this test until the table says what it means.
func TestPresenceRowsCoverEveryRoleValue(t *testing.T) {
	covered := map[target]map[aetherv1.Role]bool{targetOwn: {}, targetOther: {}}
	for _, r := range decisionTable {
		if r.tier == ActionBroadcast && r.kind == "presence" {
			eb, _ := r.body(r.target.pid()).(*aetherv1.EphemeralBody)
			covered[r.target][eb.GetPresence().GetRole()] = true
		}
	}
	values := aetherv1.Role(0).Descriptor().Values()
	need := []aetherv1.Role{roleUndefined}
	for i := range values.Len() {
		need = append(need, aetherv1.Role(values.Get(i).Number()))
	}
	if values.ByNumber(protoreflect.EnumNumber(roleUndefined)) != nil {
		t.Fatalf("Role %d is defined now; pick another undefined number for roleUndefined", roleUndefined)
	}
	for _, tg := range []target{targetOwn, targetOther} {
		for _, v := range need {
			if !covered[tg][v] {
				t.Errorf("no presence row for %s with role %v", tg, v)
			}
		}
	}
}

// hasParticipant reports whether a kind's message carries a participant_id field.
func hasParticipant(md protoreflect.MessageDescriptor) bool {
	return md != nil && md.Fields().ByName("participant_id") != nil
}

// TestKindWithoutRuleIsDenied takes each rule out of its table in turn and checks that the kind is
// then denied, even for an admin, rather than falling through to an allow.
func TestKindWithoutRuleIsDenied(t *testing.T) {
	admin := Subject{ID: me, Role: RoleAdmin, Rooms: []string{AllRooms}}
	for _, tier := range tiers {
		for name := range tier.rules {
			missing := maps.Clone(tier.rules)
			delete(missing, name)
			commit, broadcast := commitRules, broadcastRules
			if tier.action == ActionCommit {
				commit = missing
			} else {
				broadcast = missing
			}
			for _, r := range decisionTable {
				if r.tier != tier.action || r.kind != name {
					continue
				}
				d := decide(admin, room, r.tier, r.body(r.target.pid()), commit, broadcast)
				if d.Allow || !strings.Contains(d.Reason, "no policy") {
					t.Errorf("%s with no rule: %+v, want a no-policy denial", r.name(), d)
				}
			}
		}
	}
}

// unknownMember is a body that sets only a oneof member this binary does not know (field 99, as a
// newer client would send it). It decodes into unknown fields.
func unknownMember(t *testing.T, m proto.Message) proto.Message {
	t.Helper()
	b := protowire.AppendTag(nil, 99, protowire.BytesType)
	b = protowire.AppendBytes(b, []byte{0x0a, 0x01, 'x'})
	if err := proto.Unmarshal(b, m); err != nil {
		t.Fatal(err)
	}
	if len(m.ProtoReflect().GetUnknown()) == 0 {
		t.Fatal("field 99 did not decode as unknown")
	}
	return m
}

// TestEmptyAndMalformedBodiesDenied checks every shape of "nothing to decide on", for every role.
func TestEmptyAndMalformedBodiesDenied(t *testing.T) {
	bodies := map[Action]map[string]proto.Message{
		ActionCommit: {
			"nil":                     nil,
			"typed-nil":               (*aetherv1.EventBody)(nil),
			"no-member":               &aetherv1.EventBody{},
			"nil-kv":                  &aetherv1.EventBody{Kind: &aetherv1.EventBody_KvSet{}},
			"nil-slide":               &aetherv1.EventBody{Kind: &aetherv1.EventBody_SlideSet{}},
			"nil-mute":                &aetherv1.EventBody{Kind: &aetherv1.EventBody_MuteSet{}},
			"nil-hand":                &aetherv1.EventBody{Kind: &aetherv1.EventBody_HandRaise{}},
			"nil-override":            &aetherv1.EventBody{Kind: &aetherv1.EventBody_AdminOverride{}},
			"unknown-member":          unknownMember(t, &aetherv1.EventBody{}),
			"ephemeral-body":          kvEphemeral(""),
			"bare-hand":               &aetherv1.HandRaise{ParticipantId: me, Raised: true},
			"mute-no-participant":     muteEvent(true)(""),
			"hand-no-participant":     handEvent(true)(""),
			"override-without-action": overrideEvent(&aetherv1.AdminOverride{Reason: "audit"}),
			"override-nil-slide-pin":  overrideEvent(&aetherv1.AdminOverride{Action: &aetherv1.AdminOverride_Slide{}}),
			"override-nil-mute-pin":   overrideEvent(&aetherv1.AdminOverride{Action: &aetherv1.AdminOverride_Mute{}}),
			"override-mute-pin-no-participant": overrideEvent(&aetherv1.AdminOverride{
				Action: &aetherv1.AdminOverride_Mute{Mute: &aetherv1.MuteSet{Muted: true}},
			}),
			"override-nil-release": overrideEvent(&aetherv1.AdminOverride{Action: &aetherv1.AdminOverride_Release{}}),
			"override-release-no-target": overrideEvent(&aetherv1.AdminOverride{
				Action: &aetherv1.AdminOverride_Release{Release: &aetherv1.OverrideRelease{}},
			}),
			"override-release-slide-false": overrideEvent(&aetherv1.AdminOverride{Action: &aetherv1.AdminOverride_Release{
				Release: &aetherv1.OverrideRelease{Target: &aetherv1.OverrideRelease_Slide{Slide: false}},
			}}),
			"override-release-mute-no-participant": releaseMute(""),
		},
		ActionBroadcast: {
			"nil":                     nil,
			"typed-nil":               (*aetherv1.EphemeralBody)(nil),
			"no-member":               &aetherv1.EphemeralBody{},
			"nil-kv":                  &aetherv1.EphemeralBody{Kind: &aetherv1.EphemeralBody_KvSet{}},
			"nil-cursor":              &aetherv1.EphemeralBody{Kind: &aetherv1.EphemeralBody_Cursor{}},
			"nil-presence":            &aetherv1.EphemeralBody{Kind: &aetherv1.EphemeralBody_Presence{}},
			"unknown-member":          unknownMember(t, &aetherv1.EphemeralBody{}),
			"event-body":              kvEvent(""),
			"bare-cursor":             &aetherv1.Cursor{ParticipantId: me},
			"cursor-no-participant":   cursorEphemeral(""),
			"presence-no-participant": presenceEphemeral(aetherv1.Role_ROLE_UNSPECIFIED, false)(""),
		},
	}
	for action, byName := range bodies {
		for name, body := range byName {
			for _, role := range knownRoles {
				s := Subject{ID: me, Role: role, Rooms: []string{AllRooms, room}}
				if d := Decide(s, room, action, body); d.Allow || d.Reason == "" {
					t.Errorf("%s %s as %s: %+v, want a denial with a reason", action, name, role, d)
				}
			}
		}
	}
}

// TestParticipantIDsAreCaseSensitive: "own" is byte-for-byte. A student "alice" must not be able to
// lower "Alice"'s hand or move "ALICE"'s cursor, and the same holds the other way round.
func TestParticipantIDsAreCaseSensitive(t *testing.T) {
	lookalikes := []struct{ subject, pid string }{
		{"alice", "Alice"},
		{"alice", "ALICE"},
		{"Alice", "alice"},
		{"alice", "alice "},
		{"alice", " alice"},
		{"ǅ", "ǆ"}, // a titlecase/lowercase pair that strings.EqualFold folds together
	}
	bodies := map[string]struct {
		action Action
		body   func(string) proto.Message
		tutor  bool // whether a tutor may send it about somebody else
	}{
		"raise-hand": {ActionCommit, handEvent(true), false},
		"lower-hand": {ActionCommit, handEvent(false), true},
		"cursor":     {ActionBroadcast, cursorEphemeral, false},
		"presence":   {ActionBroadcast, presenceEphemeral(aetherv1.Role_ROLE_UNSPECIFIED, false), false},
	}
	for _, l := range lookalikes {
		for name, b := range bodies {
			body := b.body(l.pid)
			for role, wantAllow := range map[string]bool{RoleStudent: false, RoleTutor: b.tutor} {
				s := Subject{ID: l.subject, Role: role, Rooms: []string{room}}
				if d := Decide(s, room, b.action, body); d.Allow != wantAllow {
					t.Errorf("%s %q about %q as %s: %+v, want Allow=%v", name, l.subject, l.pid, role, d, wantAllow)
				}
			}
		}
	}
}

// TestUnknownRolesDeny: a role that is not exactly student, tutor or admin is denied every action,
// even when every other input would let an admin through. (W24, policy part: a forged or misspelt
// role claim escalates nothing.)
func TestUnknownRolesDeny(t *testing.T) {
	for _, role := range unknownRoles {
		s := Subject{ID: me, Role: role, Rooms: []string{AllRooms, room}}
		if d := Decide(s, room, ActionJoin, nil); d.Allow || d.Reason != "unknown role" {
			t.Errorf("join as %q: %+v, want an unknown-role denial", role, d)
		}
		for _, r := range decisionTable {
			if d := Decide(s, room, r.tier, r.body(me)); d.Allow || d.Reason != "unknown role" {
				t.Errorf("%s as %q: %+v, want an unknown-role denial", r.name(), role, d)
			}
		}
	}
}

// TestEmptySubjectDenied: the zero Subject, and any subject without an id, is denied everything —
// including a hand body with an empty participant, which an "id == pid" check alone would call own.
// (W23/W24, policy part: an authenticator error path that leaks a zero principal grants nothing.)
func TestEmptySubjectDenied(t *testing.T) {
	for _, s := range []Subject{{}, {Role: RoleAdmin, Rooms: []string{AllRooms, room}}, {Role: RoleStudent, Rooms: []string{room}}} {
		if d := Decide(s, room, ActionJoin, nil); d.Allow {
			t.Errorf("join as %+v: allowed", s)
		}
		for _, r := range decisionTable {
			for _, pid := range []string{"", me} {
				if d := Decide(s, room, r.tier, r.body(pid)); d.Allow {
					t.Errorf("%s about %q as %+v: allowed", r.name(), pid, s)
				}
			}
		}
	}
}

// TestJoinScope is W25 (wrong-class sign-in) at the policy layer: a subject joins only the rooms its
// token names. "*" is an admin's scope and nobody else's; nil or empty Rooms grants nothing.
func TestJoinScope(t *testing.T) {
	cases := []struct {
		name  string
		role  string
		rooms []string
		join  string
		want  bool
	}{
		{"student own room", RoleStudent, []string{"room-a"}, "room-a", true},
		{"tutor second room", RoleTutor, []string{"room-a", "room-b"}, "room-b", true},
		{"admin named room", RoleAdmin, []string{"room-a"}, "room-a", true},
		{"admin wildcard", RoleAdmin, []string{AllRooms}, "room-b", true},
		{"student other room", RoleStudent, []string{"room-a"}, "room-b", false},
		{"tutor other room", RoleTutor, []string{"room-a"}, "room-b", false},
		{"admin without wildcard is scoped", RoleAdmin, []string{"room-a"}, "room-b", false},
		{"student nil rooms", RoleStudent, nil, "room-a", false},
		{"admin nil rooms", RoleAdmin, nil, "room-a", false},
		{"tutor empty rooms", RoleTutor, []string{}, "room-a", false},
		{"student wildcard grants nothing", RoleStudent, []string{AllRooms}, "room-a", false},
		{"tutor wildcard grants nothing", RoleTutor, []string{AllRooms}, "room-a", false},
		{"room ids are case-sensitive", RoleStudent, []string{"Room-A"}, "room-a", false},
		{"no trimming", RoleStudent, []string{"room-a"}, "room-a ", false},
		{"prefix is not a match", RoleStudent, []string{"room"}, "room-a", false},
		{"empty room id", RoleAdmin, []string{AllRooms, ""}, "", false},
		{"room named * as admin", RoleAdmin, []string{AllRooms}, AllRooms, false},
		{"room named * as student holding *", RoleStudent, []string{AllRooms}, AllRooms, false},
		{"unknown role in its own room", "teacher", []string{"room-a"}, "room-a", false},
	}
	for _, c := range cases {
		s := Subject{ID: me, Role: c.role, Rooms: c.rooms}
		if d := Decide(s, c.join, ActionJoin, nil); d.Allow != c.want || d.Reason == "" {
			t.Errorf("%s: %+v, want Allow=%v", c.name, d, c.want)
		}
	}
}

// TestScopeAppliesToCommitAndBroadcast is W25 past the Join: a body the role may send is still
// denied in a room the token does not name.
func TestScopeAppliesToCommitAndBroadcast(t *testing.T) {
	for _, r := range decisionTable {
		for _, role := range knownRoles {
			if !r.want[role] {
				continue
			}
			body := r.body(r.target.pid())
			if d := Decide(subject(role), "room-b", r.tier, body); d.Allow {
				t.Errorf("%s as %s in an unscoped room: allowed", r.name(), role)
			}
			if role == RoleAdmin {
				wild := Subject{ID: me, Role: role, Rooms: []string{AllRooms}}
				if d := Decide(wild, "room-b", r.tier, body); !d.Allow {
					t.Errorf("%s as admin with %q: %+v, want allowed", r.name(), AllRooms, d)
				}
			}
		}
	}
}

// TestUnknownActionDenied: only join, commit and broadcast exist, spelt exactly.
func TestUnknownActionDenied(t *testing.T) {
	admin := Subject{ID: me, Role: RoleAdmin, Rooms: []string{AllRooms}}
	for _, a := range []Action{"", "Join", "COMMIT", "broadcast ", "delete", "admin", "*"} {
		for _, body := range []proto.Message{nil, kvEvent(""), kvEphemeral("")} {
			if d := Decide(admin, room, a, body); d.Allow {
				t.Errorf("action %q: allowed", a)
			}
		}
	}
}

// TestDecideIsDeterministic: the same input gives the same Decision, and a decision never changes
// the body it reads.
func TestDecideIsDeterministic(t *testing.T) {
	for _, r := range decisionTable {
		body := r.body(r.target.pid())
		before := proto.Clone(body)
		for _, role := range knownRoles {
			first := Decide(subject(role), room, r.tier, body)
			for range 3 {
				if again := Decide(subject(role), room, r.tier, proto.Clone(body)); again != first {
					t.Fatalf("%s as %s: %+v then %+v", r.name(), role, first, again)
				}
			}
		}
		if !proto.Equal(before, body) {
			t.Errorf("%s: Decide changed the body", r.name())
		}
	}
}

// TestPackageIsPure keeps this package free of I/O, clocks and randomness: its non-test files may
// import only protobuf, the generated aether types, and roomcore, which is as pure.
func TestPackageIsPure(t *testing.T) {
	allowed := map[string]bool{
		"google.golang.org/protobuf/proto":                  true,
		"google.golang.org/protobuf/reflect/protoreflect":   true,
		"github.com/SamarthParnami/aether/go/gen/aether/v1": true,

		"github.com/SamarthParnami/aether/go/internal/roomcore": true,
	}
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		parsed, err := parser.ParseFile(token.NewFileSet(), f, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatal(err)
		}
		for _, imp := range parsed.Imports {
			path, _ := strconv.Unquote(imp.Path.Value)
			if !allowed[path] {
				t.Errorf("%s imports %s; the policy must stay pure", f, path)
			}
		}
	}
}

func BenchmarkDecide(b *testing.B) {
	s := subject(RoleStudent)
	body := handEvent(true)(me)
	for b.Loop() {
		if !Decide(s, room, ActionCommit, body).Allow {
			b.Fatal("denied")
		}
	}
}
