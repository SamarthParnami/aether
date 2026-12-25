package gateway

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/ownerrpc"
	"github.com/SamarthParnami/aether/go/internal/presence"
)

// beat is a Presence broadcast from user-1 stating interval seconds (0 = not stated).
func beat(room string, seconds uint32) *aetherv1.ClientMessage {
	return &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Broadcast{Broadcast: &aetherv1.Broadcast{
		RoomId: room,
		Body: &aetherv1.EphemeralBody{Kind: &aetherv1.EphemeralBody_Presence{Presence: &aetherv1.Presence{
			ParticipantId: "user-1", DisplayName: "U", IntervalSeconds: seconds,
		}}},
	}}}
}

// countingAuthorizer allows everything and counts the broadcasts it was asked about.
type countingAuthorizer struct{ broadcasts atomic.Int64 }

func (a *countingAuthorizer) Authorize(_ context.Context, _ Principal, _ string, action Action, _ proto.Message) error {
	if action == ActionBroadcast {
		a.broadcasts.Add(1)
	}
	return nil
}

// presenceRig is one owner and one joined gateway connection on fake time.
type presenceRig struct {
	t      *testing.T
	client *framePipe
	authz  *countingAuthorizer
	joined *aetherv1.Joined
	stop   func()
}

// newPresenceRig must run inside a synctest bubble.
func newPresenceRig(t *testing.T, opts ...ServerOption) *presenceRig {
	t.Helper()
	co := coord.NewMemory()
	n := newDSTNet()
	rt := newRoutedOwner(co, logstore.NewMemory(), "owner")
	stopOwner := serveOwnerHandler(n, "owner", ownerrpc.NewServer(rt))
	if _, applied, err := rt.Commit(context.Background(), "room", "A", 1, eventBody("k", "1")); err != nil || !applied {
		t.Fatalf("seed: applied=%v err=%v", applied, err)
	}
	authz := &countingAuthorizer{}
	opts = append([]ServerOption{WithAuthorizer(authz)}, opts...)
	srv := NewServer(DevAuthenticator{Header: "X"}, NewOwnerLocator(co, WithLocatorHTTPClient(n.httpClient())), opts...)
	client, hangUp := dialGateway(srv, "user-1")
	joined := joinFresh(t, client, "room")
	synctest.Wait() // the relays are subscribed and idle
	return &presenceRig{t: t, client: client, authz: authz, joined: joined, stop: func() { hangUp(); stopOwner() }}
}

// drain returns every frame the gateway sends once the bubble is quiet.
func (r *presenceRig) drain() []*aetherv1.ServerMessage {
	r.t.Helper()
	var out []*aetherv1.ServerMessage
	for {
		synctest.Wait()
		select {
		case data := <-r.client.recv:
			var m aetherv1.ServerMessage
			if err := proto.Unmarshal(data, &m); err != nil {
				r.t.Fatal(err)
			}
			out = append(out, &m)
		default:
			return out
		}
	}
}

// send writes a beat stating seconds and reports what came back: the Ephemeral echoes and Nacks.
func (r *presenceRig) send(seconds uint32) (echoes []*aetherv1.Ephemeral, nacks []*aetherv1.Nack) {
	r.t.Helper()
	writePipe(context.Background(), r.t, r.client, beat("room", seconds))
	for _, m := range r.drain() {
		if e := m.GetEphemeral(); e != nil {
			echoes = append(echoes, e)
		}
		if n := m.GetNack(); n != nil {
			nacks = append(nacks, n)
		}
		if e := m.GetError(); e != nil {
			r.t.Fatalf("beat %d s: unexpected Error %v", seconds, e)
		}
	}
	return echoes, nacks
}

// wantAccepted: the beat reached the owner and echoed back once, with its interval intact.
func (r *presenceRig) wantAccepted(seconds uint32) {
	r.t.Helper()
	before := r.authz.broadcasts.Load()
	echoes, nacks := r.send(seconds)
	if len(nacks) != 0 || len(echoes) != 1 {
		r.t.Fatalf("beat %d s: %d echoes, nacks %v; want accepted (one echo, no nack)", seconds, len(echoes), nacks)
	}
	if got := echoes[0].GetBody().GetPresence().GetIntervalSeconds(); got != seconds {
		r.t.Fatalf("beat %d s echoed with interval_seconds %d", seconds, got)
	}
	if got := r.authz.broadcasts.Load() - before; got != 1 {
		r.t.Fatalf("beat %d s: Authorizer asked %d times, want 1", seconds, got)
	}
}

// wantRefused: Nack{INVALID, client_seq 0, room_id}, nothing relayed, and no Authorizer work.
func (r *presenceRig) wantRefused(seconds uint32) {
	r.t.Helper()
	before := r.authz.broadcasts.Load()
	echoes, nacks := r.send(seconds)
	if len(echoes) != 0 || len(nacks) != 1 {
		r.t.Fatalf("beat %d s: %d echoes, nacks %v; want refused (one nack, no echo)", seconds, len(echoes), nacks)
	}
	n := nacks[0]
	if n.GetReason() != aetherv1.NackReason_NACK_REASON_INVALID || n.GetClientSeq() != 0 || n.GetRoomId() != "room" {
		r.t.Fatalf("beat %d s: nack %v, want {room, client_seq 0, INVALID}", seconds, n)
	}
	if got := r.authz.broadcasts.Load() - before; got != 0 {
		r.t.Fatalf("beat %d s: refused frame still asked the Authorizer %d times", seconds, got)
	}
}

// TestPresenceIntervalDefaultRange is the contract with the Phase 2 client: 0 (not stated), 30 and
// 60 are relayed; the range is 20–120 s inclusive; 19 and 121 (and absurd values) are refused with
// Nack{INVALID, client_seq 0, room_id}. Joined advertises the default, 30.
func TestPresenceIntervalDefaultRange(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newPresenceRig(t)
		defer r.stop()
		if got := r.joined.GetPresenceIntervalSeconds(); got != 30 {
			t.Fatalf("Joined.presence_interval_seconds = %d, want 30", got)
		}
		for _, sec := range []uint32{30, 60, 0, 20, 120} {
			r.wantAccepted(sec)
		}
		for _, sec := range []uint32{19, 121, 15, 14, 1, 3600, ^uint32(0)} {
			r.wantRefused(sec)
		}
		r.wantAccepted(30) // a refused beat leaves the connection usable
	})
}

// TestPresenceIntervalConfigured: WithPresenceIntervals moves both the advertised default (on a
// fresh and on a resume Joined) and the accepted range.
func TestPresenceIntervalConfigured(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newPresenceRig(t, WithPresenceIntervals(presence.Intervals{
			Default: 60 * time.Second, Min: 25 * time.Second, Max: 90 * time.Second,
		}))
		defer r.stop()
		if got := r.joined.GetPresenceIntervalSeconds(); got != 60 {
			t.Fatalf("fresh Joined.presence_interval_seconds = %d, want 60", got)
		}
		writePipe(context.Background(), t, r.client, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Join{Join: &aetherv1.Join{
			RoomId: "room", SessionNonce: "n", FromSeq: r.joined.GetCurrentSeq(),
		}}})
		var resumed *aetherv1.Joined
		for _, m := range r.drain() {
			if j := m.GetJoined(); j != nil {
				resumed = j
			}
		}
		if resumed == nil || resumed.GetSnapshot() != nil {
			t.Fatalf("resume Join: got %v, want a Joined without a snapshot", resumed)
		}
		if got := resumed.GetPresenceIntervalSeconds(); got != 60 {
			t.Fatalf("resume Joined.presence_interval_seconds = %d, want 60", got)
		}
		synctest.Wait() // the re-Join's relays are subscribed
		for _, sec := range []uint32{0, 25, 60, 90} {
			r.wantAccepted(sec)
		}
		for _, sec := range []uint32{24, 91, 20, 120} {
			r.wantRefused(sec)
		}
	})
}

// TestPresenceIntervalResumeAdvertisesDefault: the resume Joined carries the default too, not 0.
func TestPresenceIntervalResumeAdvertisesDefault(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newPresenceRig(t)
		defer r.stop()
		writePipe(context.Background(), t, r.client, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Join{Join: &aetherv1.Join{
			RoomId: "room", SessionNonce: "n", FromSeq: r.joined.GetCurrentSeq(),
		}}})
		for _, m := range r.drain() {
			if j := m.GetJoined(); j != nil {
				if got := j.GetPresenceIntervalSeconds(); got != 30 {
					t.Fatalf("resume Joined.presence_interval_seconds = %d, want 30", got)
				}
				return
			}
		}
		t.Fatal("resume Join: no Joined frame")
	})
}

// TestPresenceIntervalLeaveNeverRefused: a goodbye (leaving: true) goes through whatever interval it
// states. Refusing it would keep the person listed until every client's expiry.
func TestPresenceIntervalLeaveNeverRefused(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newPresenceRig(t)
		defer r.stop()
		for _, sec := range []uint32{5, 19, 121, ^uint32(0), 0, 30} {
			writePipe(context.Background(), t, r.client, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Broadcast{Broadcast: &aetherv1.Broadcast{
				RoomId: "room",
				Body: &aetherv1.EphemeralBody{Kind: &aetherv1.EphemeralBody_Presence{Presence: &aetherv1.Presence{
					ParticipantId: "user-1", Leaving: true, IntervalSeconds: sec,
				}}},
			}}})
			var echoes int
			for _, m := range r.drain() {
				if m.GetNack() != nil || m.GetError() != nil {
					t.Fatalf("leave stating %d s refused: %v", sec, m)
				}
				if e := m.GetEphemeral(); e != nil && e.GetBody().GetPresence().GetLeaving() {
					echoes++
				}
			}
			if echoes != 1 {
				t.Fatalf("leave stating %d s: %d echoes, want 1", sec, echoes)
			}
		}
		r.wantRefused(19) // a beat (not a leave) stating 19 is still refused
	})
}

// A non-presence broadcast carries no interval and is never refused by the interval check.
func TestPresenceIntervalCheckIgnoresOtherBroadcasts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newPresenceRig(t, WithPresenceIntervals(presence.Intervals{
			Default: 30 * time.Second, Min: 30 * time.Second, Max: 30 * time.Second,
		}))
		defer r.stop()
		writePipe(context.Background(), t, r.client, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Broadcast{Broadcast: &aetherv1.Broadcast{
			RoomId: "room", Body: ephemeral("cursor", "1,1"),
		}}})
		var echoes int
		for _, m := range r.drain() {
			if m.GetNack() != nil || m.GetError() != nil {
				t.Fatalf("cursor broadcast refused: %v", m)
			}
			if m.GetEphemeral() != nil {
				echoes++
			}
		}
		if echoes != 1 {
			t.Fatalf("cursor broadcast: %d echoes, want 1", echoes)
		}
	})
}

// NewServer refuses intervals that cannot work, loudly, rather than serving with a range that
// refuses every beat. A binary validates its settings first (presence.Intervals.Validate).
func TestNewServerPanicsOnInvalidPresenceIntervals(t *testing.T) {
	defer func() {
		r := recover()
		if s, _ := r.(string); !strings.Contains(s, presence.ErrInvalidIntervals.Error()) {
			t.Fatalf("recover() = %v, want a panic naming %q", r, presence.ErrInvalidIntervals)
		}
	}()
	NewServer(DevAuthenticator{Header: "X"}, NewOwnerLocator(coord.NewMemory()), WithPresenceIntervals(presence.Intervals{
		Default: 10 * time.Second, Min: 20 * time.Second, Max: 120 * time.Second,
	}))
}
