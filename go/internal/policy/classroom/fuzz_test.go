package classroom

import (
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
)

// FuzzDecide feeds arbitrary subjects, rooms, actions and wire bytes to Decide. It must never panic,
// and whatever it decides must keep these properties:
//   - an unknown role, or an empty subject id, is always denied;
//   - nothing is allowed outside the subject's room scope;
//   - a student is allowed only to join, or to send a hand, cursor or presence body about themselves;
//   - only an admin is allowed an admin_override;
//   - own presence announces only ROLE_UNSPECIFIED or the sender's own role, and no presence
//     announces a Role number events.proto does not define;
//   - every decision has a reason, and deciding twice gives the same answer.
//
// The seed corpus (every decision-table body, as every role) runs on every `go test`. Explore with:
//
//	go test -run '^$' -fuzz FuzzDecide -fuzztime 60s ./internal/policy/classroom/
func FuzzDecide(f *testing.F) {
	for _, r := range decisionTable {
		raw, err := proto.Marshal(r.body(r.target.pid()))
		if err != nil {
			f.Fatal(err)
		}
		for _, role := range []string{RoleStudent, RoleTutor, RoleAdmin, "Admin", ""} {
			f.Add(me, role, room, room, string(r.tier), raw)
		}
	}
	f.Add(me, RoleAdmin, AllRooms, "room-b", string(ActionCommit), []byte{0x2a, 0x00})
	f.Add(me, RoleStudent, AllRooms, AllRooms, string(ActionJoin), []byte(nil))
	f.Add("", "", "", "", "", []byte{0xff, 0xff})

	f.Fuzz(func(t *testing.T, id, role, roomsCSV, roomID, action string, raw []byte) {
		s := Subject{ID: id, Role: role}
		if roomsCSV != "" {
			s.Rooms = strings.Split(roomsCSV, ",")
		}
		// The body is whatever the bytes decode to, even partly: a decode error still leaves a message.
		var body proto.Message
		switch Action(action) {
		case ActionCommit:
			eb := &aetherv1.EventBody{}
			_ = proto.Unmarshal(raw, eb)
			body = eb
		case ActionBroadcast:
			eb := &aetherv1.EphemeralBody{}
			_ = proto.Unmarshal(raw, eb)
			body = eb
		}

		d := Decide(s, roomID, Action(action), body)
		if d.Reason == "" {
			t.Fatalf("empty reason: %+v", d)
		}
		if again := Decide(s, roomID, Action(action), body); again != d {
			t.Fatalf("not deterministic: %+v then %+v", d, again)
		}
		if !d.Allow {
			return
		}
		r := parseRole(role)
		if r == roleNone || id == "" {
			t.Fatalf("role %q id %q allowed: %+v", role, id, d)
		}
		if !inScope(caller{id: id, role: r}, s.Rooms, roomID) {
			t.Fatalf("allowed outside scope: rooms %q room %q: %+v", s.Rooms, roomID, d)
		}
		if r != roleAdmin {
			if eb, ok := body.(*aetherv1.EventBody); ok && eb.GetAdminOverride() != nil {
				t.Fatalf("%s allowed an admin_override: %+v", role, d)
			}
		}
		if r == roleStudent && Action(action) != ActionJoin && aboutWhom(body) != id {
			t.Fatalf("student %q allowed a body about %q: %v (%+v)", id, aboutWhom(body), body, d)
		}
		if eb, ok := body.(*aetherv1.EphemeralBody); ok && eb.GetPresence() != nil {
			claimed := eb.GetPresence().GetRole()
			if _, defined := aetherv1.Role_name[int32(claimed)]; !defined {
				t.Fatalf("presence with undefined role %d allowed: %+v", claimed, d)
			}
			if aboutWhom(body) == id && claimed != aetherv1.Role_ROLE_UNSPECIFIED && claimed != honestRole[role] {
				t.Fatalf("%s's own presence announcing %v allowed: %+v", role, claimed, d)
			}
		}
	})
}

// honestRole is the Presence.role that describes each gateway role, written out independently of
// the code under test.
var honestRole = map[string]aetherv1.Role{
	RoleStudent: aetherv1.Role_ROLE_STUDENT,
	RoleTutor:   aetherv1.Role_ROLE_TEACHER,
	RoleAdmin:   aetherv1.Role_ROLE_ADMIN,
}

// aboutWhom is the participant a hand, cursor or presence body names, and "" for any other body.
// It reads the generated getters directly, independently of the rules under test.
func aboutWhom(body proto.Message) string {
	switch b := body.(type) {
	case *aetherv1.EventBody:
		if h := b.GetHandRaise(); h != nil {
			return h.GetParticipantId()
		}
	case *aetherv1.EphemeralBody:
		if c := b.GetCursor(); c != nil {
			return c.GetParticipantId()
		}
		if p := b.GetPresence(); p != nil {
			return p.GetParticipantId()
		}
	}
	return ""
}
