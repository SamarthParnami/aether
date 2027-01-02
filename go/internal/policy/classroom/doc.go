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
//     commit), a body with no oneof member set, and a member set to a nil message;
//   - a body with fields this binary does not know ANYWHERE in it: an unknown oneof member (alone or
//     next to a known one), or an unknown field inside a member or its nested messages. The gateway
//     forwards the bytes as they came, so an "own hand" carrying a smuggled member 6 would be logged
//     whole, and every reader that knows member 6 would fold the student's bytes as that event;
//   - a oneof member that has no rule in this package. TestEveryBodyKindHasAnExplicitDecision fails
//     when a member is added to events.proto without one;
//   - a hand, mute, removal, cursor or presence body whose participant_id is empty, and an admin_override
//     that folds to nothing (no action, a nil slide pin, a mute pin or release naming no participant,
//     a release with no target or slide=false). Each would only spend a log write.
//
// # Deploy order
//
// Because unknown fields are denied, a new event type, a new field or a new Role value must reach
// every gateway (with its rule here) BEFORE any client sends it: servers first, then clients, the
// usual order for an additive proto change. A client that is ahead is refused PERMISSION_DENIED, never
// silently let through. TestRuleMessageFieldsArePinned fails when a field is added to any message
// the rules read, so each new field gets a policy decision.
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
//	removal_set     remove, or let back in   deny      deny      allow
//
// Nobody can remove a backend ("service:…"): it acts in the room without being in it, and could not let
// itself back in.
//
// kv_set carries no participant, so it is not per-participant state and stays staff-only. A student
// may not even mute themselves: "unmute myself" would undo a tutor's mute. Muting a microphone
// locally needs no room event.
//
// Product impact (apps/web): a student's kv_set, commit or broadcast, is denied. The console
// `window.aether.write` in Classroom.tsx and useRoomState/useBroadcast with kvSet therefore work for
// a tutor or admin only. Student-written shared state (polls, reactions, quiz answers) needs new
// per-participant event types, each with a rule here.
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
// Presence.interval_seconds (how often the sender beats) is not a policy input either: every row
// above decides the same whatever it states. Its range is configurable (20–120 s by default) and the
// gateway refuses a value outside it with Nack INVALID, before this policy runs. A deny here would
// reach the client as PERMISSION_DENIED, which says "you may not", not "this frame is malformed".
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
// Notes for that PR, against #66 as it stands:
//   - Roles: pass the gateway's PARSED role, never "". gateway.ParseRole maps an absent JWT role
//     claim to "student"; this package denies "" (fail closed), so the normalising happens on the
//     gateway side, once.
//   - DevAuthenticator returns Rooms=[AllRooms] and Role "" unless RoleHeader is set. Under this
//     policy a dev principal without RoleHeader is denied everything, and a dev student or tutor
//     holding only "*" is denied every Join ("*" is admin-only here; #66's MayAccess grants it to
//     any role). Dev setups need RoleHeader and explicit rooms, or admin. Both sides already treat
//     nil or empty Rooms as no rooms.
package classroom
