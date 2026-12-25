package protocol

import (
	"errors"
	"fmt"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
)

// Body limits. The gateway refuses a body that breaks one before it reaches an owner, and answers
// with a PERMANENT Nack (NACK_REASON_INVALID): no retry can make such a body valid.
//
// Two layers check a body, and they split the work. This one is policy-free and shape-only: size,
// UTF-8, the length caps on ids, keys, names and reasons, and the reserved map keys. It runs on every
// frame before authorization (gateway admit). The classroom policy (internal/policy/classroom, run by
// the gateway's Authorizer) decides who may write what. It also refuses a body with fields this build
// does not know, anywhere in it, so this layer lets an unknown kind through on size alone and leaves
// the decision to the policy. A deployment without that policy keeps forward compatibility instead:
// the fold ignores an unknown kind.
//
// Sizing and cost. A durable event is one log item. DynamoDB bills 1 write unit per KB and a
// TransactWriteItems write twice that, so a body at MaxEventBodyBytes costs about 512 WRU (≈ $0.00036
// at ap-south-1's $0.71 per million on-demand, docs/09-cost.md), against 2–4 WRU for a typical
// 300-byte classroom event. It also stays under DynamoDB's 400 KB item limit with room for the item's
// other attributes, so it can never be a poison write the store refuses forever.
// Classroom state is bytes, not kilobytes. The limit is the SDK's MAX_BODY_BYTES, so an SDK never
// sends a commit the gateway refuses on size. Ephemerals are fanned to every subscriber, so their
// cost multiplies by the audience; they get a much tighter limit.
const (
	MaxEventBodyBytes     = 256 << 10 // = the SDK's MAX_BODY_BYTES
	MaxEphemeralBodyBytes = 16 << 10
	MaxIDBytes            = 128  // participant_id, deck_id
	MaxKeyBytes           = 256  // KeyValueSet.key
	MaxNameBytes          = 256  // Presence.display_name
	MaxReasonBytes        = 1024 // AdminOverride.reason (audit text)
)

// ErrInvalidBody is wrapped by every validation failure.
var ErrInvalidBody = errors.New("protocol: invalid body")

// reservedKeys are refused as participant ids and kv keys. Both become map keys in RoomState, and a
// JavaScript client (protobuf-es) decodes a proto map into a plain object, where these names reach
// the object's prototype instead of an own property.
var reservedKeys = map[string]bool{"__proto__": true, "constructor": true, "prototype": true}

// ValidateEventBody checks a durable event body: its encoded size is 1..MaxEventBodyBytes, and every
// id, key, name and reason in it is valid UTF-8 within its cap, with no reserved key. A body of a
// kind this build doesn't know (only unknown fields, from a newer client) passes on size alone; see
// the package note above for who refuses it.
func ValidateEventBody(b *aetherv1.EventBody) error {
	if err := checkSize(proto.Size(b), MaxEventBodyBytes); err != nil {
		return err
	}
	switch k := b.GetKind().(type) {
	case *aetherv1.EventBody_KvSet:
		return checkKey(k.KvSet.GetKey())
	case *aetherv1.EventBody_SlideSet:
		return checkSlide(k.SlideSet)
	case *aetherv1.EventBody_MuteSet:
		return checkParticipant("mute_set.participant_id", k.MuteSet.GetParticipantId())
	case *aetherv1.EventBody_HandRaise:
		return checkParticipant("hand_raise.participant_id", k.HandRaise.GetParticipantId())
	case *aetherv1.EventBody_AdminOverride:
		return checkOverride(k.AdminOverride)
	}
	return nil
}

// ValidateEphemeralBody checks an ephemeral body the same way, with MaxEphemeralBodyBytes.
func ValidateEphemeralBody(b *aetherv1.EphemeralBody) error {
	if err := checkSize(proto.Size(b), MaxEphemeralBodyBytes); err != nil {
		return err
	}
	switch k := b.GetKind().(type) {
	case *aetherv1.EphemeralBody_KvSet:
		return checkKey(k.KvSet.GetKey())
	case *aetherv1.EphemeralBody_Cursor:
		return checkParticipant("cursor.participant_id", k.Cursor.GetParticipantId())
	case *aetherv1.EphemeralBody_Presence:
		p := k.Presence
		if err := checkText("presence.display_name", p.GetDisplayName(), MaxNameBytes); err != nil {
			return err
		}
		return checkParticipant("presence.participant_id", p.GetParticipantId())
	}
	return nil
}

func checkSize(size, limit int) error {
	switch {
	case size == 0:
		return fmt.Errorf("%w: empty body", ErrInvalidBody)
	case size > limit:
		return fmt.Errorf("%w: body is %d bytes, the limit is %d", ErrInvalidBody, size, limit)
	}
	return nil
}

func checkSlide(s *aetherv1.SlideSet) error {
	return checkText("slide.deck_id", s.GetDeckId(), MaxIDBytes)
}

func checkOverride(o *aetherv1.AdminOverride) error {
	if err := checkText("admin_override.reason", o.GetReason(), MaxReasonBytes); err != nil {
		return err
	}
	switch a := o.GetAction().(type) {
	case *aetherv1.AdminOverride_Slide:
		return checkSlide(a.Slide)
	case *aetherv1.AdminOverride_Mute:
		return checkParticipant("admin_override.mute.participant_id", a.Mute.GetParticipantId())
	case *aetherv1.AdminOverride_Release:
		if t, ok := a.Release.GetTarget().(*aetherv1.OverrideRelease_MuteParticipantId); ok {
			return checkParticipant("admin_override.release.mute_participant_id", t.MuteParticipantId)
		}
	}
	return nil
}

// checkParticipant: an id ("" is the documented no-op) that is not a reserved key.
func checkParticipant(field, id string) error {
	if reservedKeys[id] {
		return fmt.Errorf("%w: %s %q is reserved", ErrInvalidBody, field, id)
	}
	return checkText(field, id, MaxIDBytes)
}

func checkKey(key string) error {
	if reservedKeys[key] {
		return fmt.Errorf("%w: kv key %q is reserved", ErrInvalidBody, key)
	}
	return checkText("kv key", key, MaxKeyBytes)
}

// checkText: valid UTF-8 and at most limit bytes. Decoding a proto3 string already enforces UTF-8;
// this also covers a body built in process.
func checkText(field, s string, limit int) error {
	if len(s) > limit {
		return fmt.Errorf("%w: %s is %d bytes, the limit is %d", ErrInvalidBody, field, len(s), limit)
	}
	if !utf8.ValidString(s) {
		return fmt.Errorf("%w: %s is not valid UTF-8", ErrInvalidBody, field)
	}
	return nil
}
