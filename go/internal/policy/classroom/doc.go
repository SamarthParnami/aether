// Package classroom is the classroom role policy. It decides who may join a room, who may commit
// which durable event, and who may broadcast which ephemeral.
//
// It is pure and I/O-free, like roomcore: no clock, no network, no logging, no global state that
// changes. The same Subject, room, action and body always give the same Decision. The reducers
// apply whatever is in the log, so this check must run BEFORE a commit is appended.
//
// # Deny by default
//
// Every decision starts from "no". A request is allowed only when a row below says so. Each of
// these is denied for every role:
//   - an empty Subject.ID, or a role other than exactly "student", "tutor" or "admin"
//     (case-sensitive: "Admin" is not "admin");
//   - a room the subject is not scoped to (see Join below), for every action, not only Join;
//   - an action other than join, commit or broadcast;
//   - a nil body, a typed-nil body, the wrong body type for the action (an EphemeralBody on a
//     commit), a body with no oneof member set, a member set to a nil message, and a body that only
//     carries a member this binary does not know (it arrives as unknown fields);
//   - a oneof member that has no rule in this package. TestEveryBodyKindHasAnExplicitDecision fails
//     when a member is added to events.proto without one;
//   - a hand, mute, cursor or presence body whose participant_id is empty. The reducers fold those
//     as no-ops, so allowing them would only spend a log write.
//
// # Participants
//
// "own" means the body's participant_id equals Subject.ID (the token's sub) byte for byte. The
// comparison is case-sensitive: "Alice" and "alice" are two people. The app must therefore use the
// token's sub as the participant_id in hand, cursor and presence bodies.
//
// # Join
//
// A subject may join roomID when Subject.Rooms names it exactly, or when Rooms holds AllRooms ("*")
// AND the role is admin. A "*" held by a student or tutor grants nothing (the #58 review). A nil or
// empty Rooms grants no room. The room id "" and the room id "*" are never joinable. The same scope
// check runs before every commit and broadcast. That is defence in depth: the gateway also refuses a
// commit to a room the connection has not joined.
//
// # Commit (EventBody)
//
//	kind            body                     student   tutor     admin
//	kv_set          generic key/value        deny      allow     allow
//	slide_set       move the slide           deny      allow     allow
//	mute_set        mute/unmute, own         deny      allow     allow
//	mute_set        mute/unmute, other       deny      allow     allow
//	hand_raise      raise own                allow     allow     allow
//	hand_raise      lower own                allow     allow     allow
//	hand_raise      raise other              deny      deny      allow
//	hand_raise      lower other              deny      allow     allow
//	admin_override  pin slide/mute, release  deny      deny      allow
//
// kv_set carries no participant, so it is not per-participant state and stays staff-only. A student
// may not even mute themselves: "unmute myself" would undo a tutor's mute. Muting a microphone
// locally needs no room event. An admin_override with no action set is denied as an empty body.
//
// # Broadcast (EphemeralBody)
//
//	kind            body                     student   tutor     admin
//	kv_set          generic key/value        deny      allow     allow
//	cursor          own                      allow     allow     allow
//	cursor          other                    deny      deny      allow
//	presence        own                      allow*    allow*    allow*
//	presence        other                    deny      deny      allow
//
// * Presence.role is "for display only", but a student who announces ROLE_TEACHER would show up
// with a tutor's badge. So own presence may announce only ROLE_UNSPECIFIED or the sender's own role:
// student = ROLE_STUDENT, tutor = ROLE_TEACHER, admin = ROLE_ADMIN. Any other value is denied, for
// an admin too. An admin's presence about someone else may state any role events.proto defines (it
// describes that person). A Role number events.proto does not define is denied for everyone. The
// display name is not checked.
//
// # Cost
//
// $0 a month in infrastructure: the decision uses only the signed claims the gateway already holds
// and the frame it already decoded. No DynamoDB or Redis call is made. Each denied no-op body
// (empty participant, empty oneof) saves one log write (one DynamoDB write unit on-demand).
//
// # Wiring (follow-up, once the gateway Authorizer from #66 merges)
//
// The gateway's Action strings are the same as this package's, so the adapter is a conversion:
//
//	type classroomAuthorizer struct{}
//
//	func (classroomAuthorizer) Authorize(_ context.Context, p gateway.Principal, roomID string,
//		action gateway.Action, body proto.Message,
//	) error {
//		s := classroom.Subject{ID: p.ID, Role: p.Role, Rooms: p.Rooms}
//		if d := classroom.Decide(s, roomID, classroom.Action(action), body); !d.Allow {
//			return fmt.Errorf("%w: %s", gateway.ErrForbidden, d.Reason)
//		}
//		return nil
//	}
//
// Note for that PR: #66's RoomScopeAuthorizer treats nil Rooms (DevAuthenticator principals) as
// unrestricted. This package treats nil Rooms as no rooms, so dev principals need explicit rooms.
package classroom
