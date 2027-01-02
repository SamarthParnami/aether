package node

import (
	"context"
	"io"
	"strings"
	"testing"
	"time"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/presence"
)

// The presence beat settings (D-PRES): 30s default, 20s–120s accepted, configurable, and a setting
// that cannot work (min > default, default > max, not whole seconds, not a duration) stops the node
// at startup with exit 2, like any other configuration error.
func TestPresenceIntervalSettings(t *testing.T) {
	cfg, err := Load(Flags{}, MapEnv(prodEnv(map[string]string{
		"AETHER_PRESENCE_INTERVAL": "60s", "AETHER_PRESENCE_INTERVAL_MIN": "30s", "AETHER_PRESENCE_INTERVAL_MAX": "90s",
	})))
	if err != nil {
		t.Fatal(err)
	}
	if iv := cfg.PresenceIntervals(); iv.Default != 60*time.Second || iv.Min != 30*time.Second || iv.Max != 90*time.Second {
		t.Fatalf("PresenceIntervals = %+v, want 60s in [30s, 90s]", iv)
	}
	for name, env := range map[string]map[string]string{
		"min above default":  {"AETHER_PRESENCE_INTERVAL_MIN": "45s"},
		"default above max":  {"AETHER_PRESENCE_INTERVAL": "121s"},
		"max below min":      {"AETHER_PRESENCE_INTERVAL_MAX": "10s"},
		"not whole seconds":  {"AETHER_PRESENCE_INTERVAL": "30500ms"},
		"zero":               {"AETHER_PRESENCE_INTERVAL_MIN": "0s"},
		"not a duration":     {"AETHER_PRESENCE_INTERVAL": "thirty"},
		"bare number (no s)": {"AETHER_PRESENCE_INTERVAL_MAX": "120"},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := Load(Flags{}, MapEnv(prodEnv(env))); err == nil || !strings.Contains(err.Error(), "AETHER_PRESENCE_INTERVAL") {
				t.Fatalf("Load = %v, want an AETHER_PRESENCE_INTERVAL error", err)
			}
			var out strings.Builder
			if code := Main([]string{"-dev"}, MapEnv(testEnv("n", env)), io.Discard, &out); code != 2 {
				t.Fatalf("exit %d, want 2; output:\n%s", code, out.String())
			}
			if !strings.Contains(out.String(), "AETHER_PRESENCE_INTERVAL") {
				t.Fatalf("output does not name the setting:\n%s", out.String())
			}
		})
	}
}

// A node started with AETHER_PRESENCE_INTERVAL=60s / _MIN=25s / _MAX=90s advertises 60 in Joined,
// relays a beat stating 90 (it echoes on the sender's own ephemeral relay) and refuses one stating
// 24 with Nack{INVALID, client_seq 0}: both settings reach the gateway.
func TestNodePresenceIntervalReachesTheGateway(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	n := startNode(t, testConfig(t, "node-p", map[string]string{
		"AETHER_PRESENCE_INTERVAL": "60s", "AETHER_PRESENCE_INTERVAL_MIN": "25s", "AETHER_PRESENCE_INTERVAL_MAX": "90s",
	}))
	c := dialNode(ctx, t, n, "alice")
	c.join(ctx, "room-p", "nonce-p", 0)
	joined := c.mustRecv(ctx).GetJoined()
	if got := joined.GetPresenceIntervalSeconds(); got != 60 {
		t.Fatalf("Joined.presence_interval_seconds = %d, want 60 (frame %v)", got, joined)
	}
	// The owner gets the same setting: otherwise a beat stating 0 (the advertised 60 s) would be
	// declared gone after 100 s, not 190 s.
	want := presence.Intervals{Default: 60 * time.Second, Min: 25 * time.Second, Max: 90 * time.Second}
	if got := n.rt.PresenceIntervals(); got != want {
		t.Fatalf("owner presence intervals = %+v, want %+v", got, want)
	}
	beat := func(sec uint32) {
		c.send(ctx, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Broadcast{Broadcast: &aetherv1.Broadcast{
			RoomId: "room-p",
			Body: &aetherv1.EphemeralBody{Kind: &aetherv1.EphemeralBody_Presence{Presence: &aetherv1.Presence{
				ParticipantId: "alice", IntervalSeconds: sec,
			}}},
		}}})
	}
	beat(24)
	for {
		m := c.mustRecv(ctx)
		if nack := m.GetNack(); nack != nil {
			if nack.GetReason() != aetherv1.NackReason_NACK_REASON_INVALID || nack.GetClientSeq() != 0 || nack.GetRoomId() != "room-p" {
				t.Fatalf("nack = %v, want {room-p, client_seq 0, INVALID}", nack)
			}
			break
		}
		if m.GetEphemeral() != nil {
			t.Fatalf("a 24 s beat was relayed: %v", m)
		}
	}
	// The ephemeral relay subscribes asynchronously after the Joined, so a single beat may be
	// broadcast before it listens: repeat the in-range beat until it echoes (ephemerals are lossy).
	tick := time.NewTicker(200 * time.Millisecond)
	defer tick.Stop()
	frames := c.pump(ctx)
	beat(90)
	for {
		select {
		case m, ok := <-frames:
			if !ok {
				t.Fatal("connection closed before the 90 s beat echoed")
			}
			if m.GetNack() != nil {
				t.Fatalf("90 s beat refused: %v", m)
			}
			if e := m.GetEphemeral(); e != nil && e.GetBody().GetPresence().GetIntervalSeconds() == 90 {
				return
			}
		case <-tick.C:
			beat(90)
		case <-ctx.Done():
			t.Fatal("the 90 s beat never echoed")
		}
	}
}
