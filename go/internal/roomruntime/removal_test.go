package roomruntime

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/fanout"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/presence"
)

func removal(participantID string, removed bool) *aetherv1.EventBody {
	return &aetherv1.EventBody{Kind: &aetherv1.EventBody_RemovalSet{
		RemovalSet: &aetherv1.RemovalSet{ParticipantId: participantID, Removed: removed},
	}}
}

func value(v string) *aetherv1.EventBody {
	return &aetherv1.EventBody{Kind: &aetherv1.EventBody_KvSet{KvSet: &aetherv1.KeyValueSet{Key: "k", Value: []byte(v)}}}
}

// Whoever was removed gets in nowhere, on every owner that reads the same log, and can write nothing. The
// others do not notice.
func TestTheOwnerRefusesWhoWasRemoved(t *testing.T) {
	ctx := t.Context()
	log := logstore.NewMemory()
	rt := New(log, fanout.NewMemory())
	admin := FromParticipant("teacher")
	commit := func(seq uint64, body *aetherv1.EventBody) {
		t.Helper()
		if _, applied, err := rt.Commit(ctx, "room", "T", seq, body, admin); err != nil || !applied {
			t.Fatalf("commit %d: %v %v", seq, applied, err)
		}
	}
	check := func(when, who string, in bool) {
		t.Helper()
		var want error
		if !in {
			want = ErrRemoved
		}
		if _, err := rt.Join(ctx, "room", ForParticipant(who)); !errors.Is(err, want) {
			t.Errorf("%s, Join of %s: %v, want %v", when, who, err, want)
		}
		if err := rt.Admits(ctx, "room", who); !errors.Is(err, want) {
			t.Errorf("%s, Admits %s: %v, want %v", when, who, err, want)
		}
	}
	check("before", "sam", true)
	if _, applied, err := rt.Commit(ctx, "room", "S", 1, value("1"), FromParticipant("sam")); err != nil || !applied {
		t.Fatalf("sam writes: %v %v", applied, err)
	}

	commit(1, removal("sam", true))
	check("removed", "sam", false)
	check("removed", "asha", true)
	check("removed", "", true) // an older gateway does not say who it is
	for what, seq := range map[string]uint64{"a new write": 2, "the one from before, again": 1} {
		if _, applied, err := rt.Commit(ctx, "room", "S", seq, value("2"), FromParticipant("sam")); applied || !errors.Is(err, ErrRemoved) {
			t.Errorf("%s of sam: applied %v, %v, want ErrRemoved", what, applied, err)
		} else if strings.Contains(err.Error(), "sam") {
			t.Errorf("the error names who it is: %v", err)
		}
	}
	if err := rt.Admits(ctx, "other", "sam"); err != nil {
		t.Errorf("another room: %v", err)
	}

	rt = New(log, fanout.NewMemory()) // every server was started again
	check("after a restart", "sam", false)
	check("after a restart", "asha", true)
	commit(2, removal("sam", false))
	check("let back in", "sam", true)
	if events, _ := log.Read(ctx, "room", 0); len(events) != 3 {
		t.Errorf("%d events in the log, want 3", len(events))
	}
}

// The others see a removed participant leave at once, with every connection they had.
func TestARemovalIsALeaveForTheOthers(t *testing.T) {
	ctx := t.Context()
	now := time.Unix(1000, 0)
	rt := New(logstore.NewMemory(), fanout.NewMemory(), WithClock(func() time.Time { return now }),
		WithPresenceTimer(func(time.Duration, func()) func() bool { return func() bool { return true } }))
	var left []string
	heard := make(chan string, 16)
	tctx, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = rt.TailEphemeral(tctx, "room", func(e *aetherv1.Ephemeral) error {
			if p := e.GetBody().GetPresence(); p.GetLeaving() {
				heard <- e.GetOriginClientId() + " " + p.GetParticipantId()
			} else {
				heard <- "beat"
			}
			return nil
		})
	}()
	beat := func(conn, who string) {
		t.Helper()
		for { // until the stream is there
			if err := rt.Broadcast(ctx, "room", conn, &aetherv1.EphemeralBody{Kind: &aetherv1.EphemeralBody_Presence{
				Presence: &aetherv1.Presence{ParticipantId: who},
			}}); err != nil {
				t.Fatal(err)
			}
			select {
			case <-heard:
				return
			case <-time.After(20 * time.Millisecond):
			}
		}
	}
	beat("sam-2", "sam")
	beat("sam-1", "sam")
	beat("asha-1", "asha")
	for seq, body := range []*aetherv1.EventBody{removal("sam", true), removal("sam", true), removal("asha", false)} {
		if _, _, err := rt.Commit(ctx, "room", "T", uint64(seq)+1, body); err != nil {
			t.Fatal(err)
		}
	}
	for len(heard) > 0 || len(left) < 2 {
		select {
		case l := <-heard:
			left = append(left, l)
		case <-time.After(5 * time.Second):
			t.Fatalf("only these left: %v", left)
		}
	}
	stop()
	<-done
	if want := []string{"sam-1 sam", "sam-2 sam"}; !slices.Equal(left, want) {
		t.Errorf("left: %v, want %v", left, want)
	}
	// Only asha is still tracked, and their time has not changed.
	now = now.Add(presence.Expiry(presence.DefaultIntervals().Default))
	rt.mu.Lock()
	gone := rt.presence.rooms["room"].tracker.Expire(now)
	rt.mu.Unlock()
	if len(gone) != 1 || gone[0].ParticipantID != "asha" {
		t.Errorf("still tracked: %v, want asha", gone)
	}
}

// countedReads is a log that counts how often it is read.
type countedReads struct {
	logstore.LogStore
	n atomic.Int64
}

func (l *countedReads) Read(ctx context.Context, room string, from uint64) ([]*aetherv1.Event, error) {
	l.n.Add(1)
	return l.LogStore.Read(ctx, room, from)
}

// The same goes for cursors and presence, which are in no log: an owner that has just begun looks the removal up
// once, and then knows it by heart.
func TestARemovedParticipantBroadcastsNothing(t *testing.T) {
	ctx := t.Context()
	log := &countedReads{LogStore: logstore.NewMemory()}
	bus := fanout.NewMemoryEphemeral()
	var heard []string
	sub := bus.Subscribe("room", func(e *aetherv1.Ephemeral) { heard = append(heard, e.GetOriginClientId()) })
	defer sub.Cancel()
	rt := New(log, fanout.NewMemory(), WithEphemeralFanout(bus))
	send := func(who string, want error) {
		t.Helper()
		heard = nil
		err := rt.Broadcast(ctx, "room", who+"-1", &aetherv1.EphemeralBody{Kind: &aetherv1.EphemeralBody_Presence{
			Presence: &aetherv1.Presence{ParticipantId: who, DisplayName: "any text"},
		}}, FromParticipant(who))
		if !errors.Is(err, want) || (len(heard) == 1) != (want == nil) {
			t.Errorf("a beat of %s: %v, and the others heard %q; want %v", who, err, heard, want)
		}
	}
	send("sam", nil)
	if _, _, err := rt.Commit(ctx, "room", "T", 1, removal("sam", true)); err != nil {
		t.Fatal(err)
	}
	send("sam", ErrRemoved)
	send("asha", nil)
	if got := log.n.Load(); got != 1 {
		t.Errorf("the log was read %d times, want once", got)
	}
	if _, tracked := rt.presence.rooms["room"].tracker.Next(); !tracked || len(rt.presence.rooms["room"].tracker.Remove("sam")) != 0 {
		t.Error("sam is in the presence table again")
	}

	rt = New(log, fanout.NewMemory(), WithEphemeralFanout(bus))
	send("sam", ErrRemoved)
	send("sam", ErrRemoved) // from memory now
	send("asha", nil)
	if err := rt.Broadcast(ctx, "room", "x", &aetherv1.EphemeralBody{}); err != nil {
		t.Errorf("an older gateway, which does not say who it is: %v", err)
	}
	if got := log.n.Load(); got != 2 {
		t.Errorf("the log was read %d times, want once by each owner", got)
	}
	if _, _, err := rt.Commit(ctx, "room", "T", 2, removal("sam", false)); err != nil {
		t.Fatal(err)
	}
	send("sam", nil)
}

// A beat is on its way when its sender is removed. The others may get it after the leave, so they get another.
func TestABeatThatCrossesTheRemoval(t *testing.T) {
	bus := fanout.NewMemoryEphemeral()
	rt := New(logstore.NewMemory(), fanout.NewMemory(), WithEphemeralFanout(bus))
	beat := func() error {
		return rt.Broadcast(t.Context(), "room", "sam-1", &aetherv1.EphemeralBody{Kind: &aetherv1.EphemeralBody_Presence{
			Presence: &aetherv1.Presence{ParticipantId: "sam"},
		}}, FromParticipant("sam"))
	}
	if err := beat(); err != nil {
		t.Fatal(err)
	}
	var heard []string
	during := true
	sub := bus.Subscribe("room", func(e *aetherv1.Ephemeral) {
		if during { // the beat is out, and its Broadcast is not over
			during = false
			if _, _, err := rt.Commit(t.Context(), "room", "T", 1, removal("sam", true)); err != nil {
				t.Error(err)
			}
		}
		if e.GetBody().GetPresence().GetLeaving() {
			heard = append(heard, "leave")
		} else {
			heard = append(heard, "beat")
		}
	})
	defer sub.Cancel()
	if err := beat(); err != nil {
		t.Fatal(err)
	}
	if want := []string{"leave", "beat", "leave"}; !slices.Equal(heard, want) {
		t.Errorf("the others got %q, want %q", heard, want)
	}
}
