package protocol_test

import (
	"errors"
	"strings"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/protocol"
)

// Limits pinned so a silent change to one fails a test. The event limit is the SDK's MAX_BODY_BYTES
// (packages/client/src/room.ts): lowering it would refuse commits the SDK lets through.
const (
	wantEventCap     = 256 << 10
	wantEphemeralCap = 16 << 10
	wantID           = 128
	wantKey          = 256
	wantName         = 256
	wantReason       = 1024
)

func kv(key, value string) *aetherv1.EventBody {
	return &aetherv1.EventBody{Kind: &aetherv1.EventBody_KvSet{KvSet: &aetherv1.KeyValueSet{Key: key, Value: []byte(value)}}}
}

func hand(id string) *aetherv1.EventBody {
	return &aetherv1.EventBody{Kind: &aetherv1.EventBody_HandRaise{HandRaise: &aetherv1.HandRaise{ParticipantId: id, Raised: true}}}
}

func mute(id string) *aetherv1.EventBody {
	return &aetherv1.EventBody{Kind: &aetherv1.EventBody_MuteSet{MuteSet: &aetherv1.MuteSet{ParticipantId: id, Muted: true}}}
}

func slide(deck string) *aetherv1.EventBody {
	return &aetherv1.EventBody{Kind: &aetherv1.EventBody_SlideSet{SlideSet: &aetherv1.SlideSet{DeckId: deck, SlideIndex: 3}}}
}

func override(reason string, action func(*aetherv1.AdminOverride)) *aetherv1.EventBody {
	o := &aetherv1.AdminOverride{Reason: reason}
	action(o)
	return &aetherv1.EventBody{Kind: &aetherv1.EventBody_AdminOverride{AdminOverride: o}}
}

func pinSlide(deck string) func(*aetherv1.AdminOverride) {
	return func(o *aetherv1.AdminOverride) {
		o.Action = &aetherv1.AdminOverride_Slide{Slide: &aetherv1.SlideSet{DeckId: deck}}
	}
}

func pinMute(id string) func(*aetherv1.AdminOverride) {
	return func(o *aetherv1.AdminOverride) {
		o.Action = &aetherv1.AdminOverride_Mute{Mute: &aetherv1.MuteSet{ParticipantId: id, Muted: true}}
	}
}

func releaseMute(id string) func(*aetherv1.AdminOverride) {
	return func(o *aetherv1.AdminOverride) {
		o.Action = &aetherv1.AdminOverride_Release{Release: &aetherv1.OverrideRelease{
			Target: &aetherv1.OverrideRelease_MuteParticipantId{MuteParticipantId: id},
		}}
	}
}

func releaseSlide(o *aetherv1.AdminOverride) {
	o.Action = &aetherv1.AdminOverride_Release{Release: &aetherv1.OverrideRelease{Target: &aetherv1.OverrideRelease_Slide{Slide: true}}}
}

// kvOfSize returns a KvSet body whose encoded size is exactly n bytes.
func kvOfSize(t *testing.T, n int) *aetherv1.EventBody {
	t.Helper()
	for v := n; v > 0; v-- {
		if b := kv("k", strings.Repeat("x", v)); proto.Size(b) == n {
			return b
		}
	}
	t.Fatalf("no KvSet body encodes to %d bytes", n)
	return nil
}

func ephKVOfSize(t *testing.T, n int) *aetherv1.EphemeralBody {
	t.Helper()
	for v := n; v > 0; v-- {
		b := &aetherv1.EphemeralBody{Kind: &aetherv1.EphemeralBody_KvSet{KvSet: &aetherv1.KeyValueSet{Key: "k", Value: []byte(strings.Repeat("x", v))}}}
		if proto.Size(b) == n {
			return b
		}
	}
	t.Fatalf("no ephemeral KvSet body encodes to %d bytes", n)
	return nil
}

// unknownKind is a body from a newer client: one field this build does not know.
func unknownKind(t *testing.T) *aetherv1.EventBody {
	t.Helper()
	b := &aetherv1.EventBody{}
	raw := protowire.AppendBytes(protowire.AppendTag(nil, 99, protowire.BytesType), []byte("future"))
	if err := proto.Unmarshal(raw, b); err != nil {
		t.Fatal(err)
	}
	return b
}

func TestValidateEventBody(t *testing.T) {
	long := func(n int) string { return strings.Repeat("p", n) }
	for _, tc := range []struct {
		name string
		body *aetherv1.EventBody
		ok   bool
	}{
		{"nil body", nil, false},
		{"empty body", &aetherv1.EventBody{}, false},
		{"kv at the size cap", kvOfSize(t, wantEventCap), true},
		{"kv one byte over the cap", kvOfSize(t, wantEventCap+1), false},
		{"unknown kind (newer client)", unknownKind(t), true},

		{"kv key", kv("poll/1", "v"), true},
		{"kv empty key", kv("", "v"), true},
		{"kv key at the cap", kv(long(wantKey), "v"), true},
		{"kv key over the cap", kv(long(wantKey+1), "v"), false},
		{"kv key __proto__", kv("__proto__", "v"), false},
		{"kv key constructor", kv("constructor", "v"), false},
		{"kv key prototype", kv("prototype", "v"), false},
		{"kv key __PROTO__ (not reserved)", kv("__PROTO__", "v"), true},
		{"kv key invalid UTF-8", kv("a\xffb", "v"), false},

		{"hand raise", hand("student-1"), true},
		{"hand raise empty id (no-op)", hand(""), true},
		{"hand raise id at the cap", hand(long(wantID)), true},
		{"hand raise id over the cap", hand(long(wantID + 1)), false},
		{"hand raise __proto__", hand("__proto__"), false},
		{"hand raise constructor", hand("constructor"), false},
		{"hand raise prototype", hand("prototype"), false},
		{"hand raise _proto__ (not reserved)", hand("_proto__"), true},
		{"hand raise invalid UTF-8", hand("s\xc31"), false},

		{"mute", mute("student-1"), true},
		{"mute __proto__", mute("__proto__"), false},
		{"mute id over the cap", mute(long(wantID + 1)), false},

		{"slide", slide("deck-1"), true},
		{"slide deck at the cap", slide(long(wantID)), true},
		{"slide deck over the cap", slide(long(wantID + 1)), false},

		{"override slide", override("reset", pinSlide("deck-1")), true},
		{"override slide deck over the cap", override("", pinSlide(long(wantID+1))), false},
		{"override mute", override("", pinMute("s")), true},
		{"override mute __proto__", override("", pinMute("__proto__")), false},
		{"override release mute", override("", releaseMute("s")), true},
		{"override release mute prototype", override("", releaseMute("prototype")), false},
		{"override release mute id over the cap", override("", releaseMute(long(wantID+1))), false},
		{"override release slide", override("", releaseSlide), true},
		{"override reason at the cap", override(strings.Repeat("r", wantReason), releaseSlide), true},
		{"override reason over the cap", override(strings.Repeat("r", wantReason+1), releaseSlide), false},
		{"override reason may hold a newline", override("line 1\nline 2", releaseSlide), true},
		{"override reason invalid UTF-8", override("r\xff", releaseSlide), false},
		{"override with no action (a newer action, or a no-op)", override("why", func(*aetherv1.AdminOverride) {}), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := protocol.ValidateEventBody(tc.body)
			if tc.ok != (err == nil) {
				t.Fatalf("ok = %v, err = %v", tc.ok, err)
			}
			if err != nil && !errors.Is(err, protocol.ErrInvalidBody) {
				t.Fatalf("err %v does not wrap ErrInvalidBody", err)
			}
		})
	}
}

func TestValidateEphemeralBody(t *testing.T) {
	cursor := func(id string, x, y float32) *aetherv1.EphemeralBody {
		return &aetherv1.EphemeralBody{Kind: &aetherv1.EphemeralBody_Cursor{Cursor: &aetherv1.Cursor{ParticipantId: id, X: x, Y: y}}}
	}
	presence := func(id, name string) *aetherv1.EphemeralBody {
		return &aetherv1.EphemeralBody{Kind: &aetherv1.EphemeralBody_Presence{Presence: &aetherv1.Presence{ParticipantId: id, DisplayName: name}}}
	}
	ekv := func(key string) *aetherv1.EphemeralBody {
		return &aetherv1.EphemeralBody{Kind: &aetherv1.EphemeralBody_KvSet{KvSet: &aetherv1.KeyValueSet{Key: key, Value: []byte("1")}}}
	}
	for _, tc := range []struct {
		name string
		body *aetherv1.EphemeralBody
		ok   bool
	}{
		{"nil body", nil, false},
		{"empty body", &aetherv1.EphemeralBody{}, false},
		{"kv at the size cap", ephKVOfSize(t, wantEphemeralCap), true},
		{"kv one byte over the cap", ephKVOfSize(t, wantEphemeralCap+1), false},
		{"kv key __proto__", ekv("__proto__"), false},
		{"kv key over the cap", ekv(strings.Repeat("k", wantKey+1)), false},

		{"cursor", cursor("s", 0.5, 0.25), true},
		{"cursor just off the slide", cursor("s", -0.01, 1.01), true},
		{"cursor __proto__", cursor("__proto__", 0, 0), false},
		{"cursor id over the cap", cursor(strings.Repeat("p", wantID+1), 0, 0), false},

		{"presence", presence("s", "Ada Lovelace"), true},
		{"presence name at the cap", presence("s", strings.Repeat("n", wantName)), true},
		{"presence name over the cap", presence("s", strings.Repeat("n", wantName+1)), false},
		{"presence name invalid UTF-8", presence("s", "Ada\xff"), false},
		{"presence constructor", presence("constructor", "x"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := protocol.ValidateEphemeralBody(tc.body)
			if tc.ok != (err == nil) {
				t.Fatalf("ok = %v, err = %v", tc.ok, err)
			}
			if err != nil && !errors.Is(err, protocol.ErrInvalidBody) {
				t.Fatalf("err %v does not wrap ErrInvalidBody", err)
			}
		})
	}
}

// The exported limits are the contract; a change to one must be deliberate.
func TestBodyLimits(t *testing.T) {
	for name, got := range map[string][2]int{
		"MaxEventBodyBytes":     {protocol.MaxEventBodyBytes, wantEventCap},
		"MaxEphemeralBodyBytes": {protocol.MaxEphemeralBodyBytes, wantEphemeralCap},
		"MaxIDBytes":            {protocol.MaxIDBytes, wantID},
		"MaxKeyBytes":           {protocol.MaxKeyBytes, wantKey},
		"MaxNameBytes":          {protocol.MaxNameBytes, wantName},
		"MaxReasonBytes":        {protocol.MaxReasonBytes, wantReason},
	} {
		if got[0] != got[1] {
			t.Errorf("%s = %d, want %d", name, got[0], got[1])
		}
	}
}
