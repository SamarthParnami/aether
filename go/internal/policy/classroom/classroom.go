package classroom

import (
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
)

// The roles a Subject may hold. They match the gateway's role claim values.
const (
	RoleStudent = "student"
	RoleTutor   = "tutor"
	RoleAdmin   = "admin"
)

// AllRooms is the Rooms entry that scopes an ADMIN to every room. It grants a student or tutor nothing.
const AllRooms = "*"

// Action is what a Subject is trying to do in a room. The values match the gateway's Action.
type Action string

// The actions this policy decides.
const (
	ActionJoin      Action = "join"
	ActionCommit    Action = "commit"
	ActionBroadcast Action = "broadcast"
)

// Subject is the authenticated identity a decision is about.
type Subject struct {
	ID    string   // the token's sub; "own" participant_id means exactly this
	Role  string   // RoleStudent, RoleTutor or RoleAdmin; anything else is denied
	Rooms []string // the rooms the token names; nil or empty grants none
}

// Decision is the policy's answer. Reason says why, for logs and Nack details; it is never empty.
type Decision struct {
	Allow  bool
	Reason string
}

// Decide is the whole policy: may s perform action in roomID with body? body is the Commit's
// *aetherv1.EventBody or the Broadcast's *aetherv1.EphemeralBody; Join ignores it.
func Decide(s Subject, roomID string, action Action, body proto.Message) Decision {
	return decide(s, roomID, action, body, commitRules, broadcastRules)
}

// decide takes the rule tables as arguments, so a test can drop one rule and check that its kind
// is then denied rather than allowed.
func decide(s Subject, roomID string, action Action, body proto.Message, commit, broadcast rules) Decision {
	if s.ID == "" {
		return deny("no subject id")
	}
	c := caller{id: s.ID, role: parseRole(s.Role)}
	if c.role == roleNone {
		return deny("unknown role")
	}
	if !inScope(c, s.Rooms, roomID) {
		return deny("room is not in the subject's rooms")
	}
	switch action {
	case ActionJoin:
		return allow("room is in the subject's rooms")
	case ActionCommit:
		eb, ok := body.(*aetherv1.EventBody)
		if !ok || eb == nil {
			return deny("a commit needs an EventBody")
		}
		return decideKind(c, eb.ProtoReflect(), commit)
	case ActionBroadcast:
		eb, ok := body.(*aetherv1.EphemeralBody)
		if !ok || eb == nil {
			return deny("a broadcast needs an EphemeralBody")
		}
		return decideKind(c, eb.ProtoReflect(), broadcast)
	}
	return deny("unknown action")
}

// inScope is the room check every action passes first. "" and AllRooms are never real room ids,
// so a student whose Rooms holds a literal "*" cannot join a room called "*".
func inScope(c caller, rooms []string, roomID string) bool {
	if roomID == "" || roomID == AllRooms {
		return false
	}
	for _, r := range rooms {
		if r == roomID || (r == AllRooms && c.role == roleAdmin) {
			return true
		}
	}
	return false
}

// kindOneof is the oneof that names the event in both EventBody and EphemeralBody.
const kindOneof protoreflect.Name = "kind"

// decideKind finds which oneof member the body carries and asks that member's rule. A body with
// fields this binary does not know, no member set, a member set to a nil message, or a member
// without a rule is denied.
func decideKind(c caller, m protoreflect.Message, table rules) Decision {
	// Unknown fields are checked first and anywhere in the body. The gateway forwards the bytes as
	// they came, so an unknown member next to a known one ("own hand" + a smuggled member 6) would be
	// decided as the hand but logged with both; once member 6 exists, every reader that knows it
	// folds the student's bytes as that event. Fail closed instead: deploy the gateway before clients.
	if hasUnknown(m) {
		return deny("body carries fields this binary does not know")
	}
	fd := m.WhichOneof(m.Descriptor().Oneofs().ByName(kindOneof))
	if fd == nil {
		return deny("body carries no known event type")
	}
	kind := m.Get(fd).Message()
	if !kind.IsValid() { // the member is set to a nil message: it would fold as an empty one
		return deny("body's " + string(fd.Name()) + " is empty")
	}
	decideFn, ok := table[fd.Name()]
	if !ok {
		return deny("no policy for event type " + string(fd.Name()))
	}
	return decideFn(c, kind.Interface())
}

// hasUnknown reports whether m, or any message nested in it, carries unknown fields (a field number
// the schema lacks, or a known number with the wrong wire type).
func hasUnknown(m protoreflect.Message) bool {
	if !m.IsValid() {
		return false
	}
	if len(m.GetUnknown()) > 0 {
		return true
	}
	found := false
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		switch {
		case fd.IsMap():
			if fd.MapValue().Message() != nil {
				v.Map().Range(func(_ protoreflect.MapKey, e protoreflect.Value) bool {
					found = hasUnknown(e.Message())
					return !found
				})
			}
		case fd.IsList():
			if fd.Message() != nil {
				for i := range v.List().Len() {
					if found = hasUnknown(v.List().Get(i).Message()); found {
						break
					}
				}
			}
		case fd.Message() != nil:
			found = hasUnknown(v.Message())
		}
		return !found
	})
	return found
}

// rule decides one oneof member. kind is that member's message, e.g. *aetherv1.HandRaise.
type rule func(c caller, kind proto.Message) Decision

// rules maps a oneof member's field name to its rule. A member missing here is denied.
type rules map[protoreflect.Name]rule

// commitRules is the durable-event column of the decision table in the package doc.
var commitRules = rules{
	"kv_set":         func(c caller, _ proto.Message) Decision { return staffOnly(c, "kv_set") },
	"slide_set":      func(c caller, _ proto.Message) Decision { return staffOnly(c, "slide_set") },
	"mute_set":       decideMute,
	"hand_raise":     decideHand,
	"admin_override": decideOverride,
	"removal_set":    decideRemoval,
}

// broadcastRules is the ephemeral column of the decision table in the package doc.
var broadcastRules = rules{
	"kv_set":   func(c caller, _ proto.Message) Decision { return staffOnly(c, "kv_set") },
	"cursor":   decideCursor,
	"presence": decidePresence,
}

func staffOnly(c caller, kind string) Decision {
	if c.role >= roleTutor {
		return allow(kind + " is allowed for a tutor or admin")
	}
	return deny(kind + " is tutor or admin only")
}

func decideMute(c caller, kind proto.Message) Decision {
	m, _ := kind.(*aetherv1.MuteSet)
	if m.GetParticipantId() == "" {
		return deny("mute_set names no participant")
	}
	// Not even their own: "unmute myself" would undo a tutor's mute.
	return staffOnly(c, "mute_set")
}

func decideHand(c caller, kind proto.Message) Decision {
	h, _ := kind.(*aetherv1.HandRaise)
	switch pid := h.GetParticipantId(); {
	case pid == "":
		return deny("hand_raise names no participant")
	case c.self(pid):
		return allow("own hand")
	case c.role == roleAdmin:
		return allow("an admin may raise or lower any hand")
	case c.role == roleTutor && !h.GetRaised():
		return allow("a tutor may lower any hand")
	case c.role == roleTutor:
		return deny("a tutor may lower another's hand, not raise it")
	}
	return deny("a student may raise or lower only their own hand")
}

// servicePrefix starts the id of a backend (gateway.ServicePrefix).
const servicePrefix = "service:"

func decideRemoval(c caller, kind proto.Message) Decision {
	rm, _ := kind.(*aetherv1.RemovalSet)
	switch pid := rm.GetParticipantId(); {
	case c.role != roleAdmin:
		return deny("removal_set is admin only")
	case pid == "":
		return deny("removal_set names no participant")
	case len(pid) >= len(servicePrefix) && pid[:len(servicePrefix)] == servicePrefix:
		return deny("a backend cannot be removed")
	}
	return allow("an admin may remove anybody, or let them back in")
}

// decideOverride is admin only. It also denies the overrides that fold to nothing (no action, a
// nil pin, a mute pin or release naming no participant, a release with no target or slide=false):
// each would only cost a log write. An action this binary does not know is denied.
func decideOverride(c caller, kind proto.Message) Decision {
	if c.role != roleAdmin {
		return deny("admin_override is admin only")
	}
	o, _ := kind.(*aetherv1.AdminOverride)
	switch a := o.GetAction().(type) {
	case *aetherv1.AdminOverride_Slide:
		if a.Slide == nil {
			return deny("admin_override pins no slide")
		}
	case *aetherv1.AdminOverride_Mute:
		if a.Mute.GetParticipantId() == "" {
			return deny("admin_override mute pin names no participant")
		}
	case *aetherv1.AdminOverride_Release:
		switch t := a.Release.GetTarget().(type) {
		case *aetherv1.OverrideRelease_Slide:
			if !t.Slide {
				return deny("admin_override release slide=false releases nothing")
			}
		case *aetherv1.OverrideRelease_MuteParticipantId:
			if t.MuteParticipantId == "" {
				return deny("admin_override release names no participant")
			}
		default:
			return deny("admin_override release has no target")
		}
	default:
		return deny("admin_override has no action")
	}
	return allow("admin override")
}

func decideCursor(c caller, kind proto.Message) Decision {
	cur, _ := kind.(*aetherv1.Cursor)
	return ownUnlessAdmin(c, "cursor", cur.GetParticipantId())
}

func decidePresence(c caller, kind proto.Message) Decision {
	p, _ := kind.(*aetherv1.Presence)
	pid, claimed := p.GetParticipantId(), p.GetRole()
	d := ownUnlessAdmin(c, "presence", pid)
	switch {
	case !d.Allow:
		return d
	case claimed.Descriptor().Values().ByNumber(protoreflect.EnumNumber(claimed)) == nil:
		return deny("presence announces a role events.proto does not define")
	case !c.self(pid):
		return d // an admin announcing someone else, whose role it may state
	case claimed != aetherv1.Role_ROLE_UNSPECIFIED && claimed != c.role.proto():
		// Own presence, every role: Presence.role is display-only, but a student announcing
		// ROLE_TEACHER would show a tutor badge. Only ROLE_UNSPECIFIED or the sender's own role.
		return deny("presence announces a role the subject does not hold")
	}
	return allow("own presence")
}

// ownUnlessAdmin allows a body about the subject themselves, and an admin's body about anyone.
func ownUnlessAdmin(c caller, kind, pid string) Decision {
	switch {
	case pid == "":
		return deny(kind + " names no participant")
	case c.self(pid):
		return allow("own " + kind)
	case c.role == roleAdmin:
		return allow("an admin may send any " + kind)
	}
	return deny(kind + " must be about the subject themselves")
}

// role is the parsed Subject.Role, ordered by privilege.
type role int

const (
	roleNone role = iota // unknown or empty: denied before any rule runs
	roleStudent
	roleTutor
	roleAdmin
)

// parseRole is exact and case-sensitive: a typo or a new role must not become some other role.
func parseRole(s string) role {
	switch s {
	case RoleStudent:
		return roleStudent
	case RoleTutor:
		return roleTutor
	case RoleAdmin:
		return roleAdmin
	}
	return roleNone
}

// proto is the Presence.role value that honestly describes r.
func (r role) proto() aetherv1.Role {
	switch r {
	case roleStudent:
		return aetherv1.Role_ROLE_STUDENT
	case roleTutor:
		return aetherv1.Role_ROLE_TEACHER
	case roleAdmin:
		return aetherv1.Role_ROLE_ADMIN
	}
	return aetherv1.Role_ROLE_UNSPECIFIED
}

// caller is a Subject that passed the identity and role checks.
type caller struct {
	id   string
	role role
}

// self reports whether a body's participant_id is the caller. Byte-for-byte: "Alice" is not "alice".
func (c caller) self(pid string) bool { return pid == c.id }

func allow(reason string) Decision { return Decision{Allow: true, Reason: reason} }

func deny(reason string) Decision { return Decision{Allow: false, Reason: reason} }
