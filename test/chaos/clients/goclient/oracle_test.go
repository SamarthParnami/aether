package goclient_test

import (
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/test/chaos/check"
	"github.com/SamarthParnami/aether/test/chaos/clients/goclient"
	"github.com/SamarthParnami/aether/test/chaos/history"
	"github.com/SamarthParnami/aether/test/chaos/internal/drivertest"
	"github.com/SamarthParnami/aether/test/chaos/internal/fakegw"
)

// These run the full checker (#93) over real Go-driver histories, so the driver and the checker
// agree on what a clean run and a broken one look like (review S1), and they pin the fake
// gateway's fan-out faults that a driver bug would otherwise get through (review S3).

// Three writers commit through gateway crashes that follow real progress; the judge sees every
// writer, the seeding client included, so StrictAttribution can hold every log row to a recorded
// client. The verdict must be clean, and the run must actually have crashed and resumed.
func TestCheckerJudgesCrashHistoriesClean(t *testing.T) {
	drivertest.NoLeak(t)
	gw, url := gateway(t, fakegw.Options{})
	hSeed := seedRoom(t, url)
	const n, per, dropEvery = 3, 5, 4
	cs := make([]*goclient.Client, n)
	for i := range cs {
		cs[i] = newClient(t, fmt.Sprintf("x%d", i), uint64(i+1), []string{url}, nil)
	}
	for _, c := range cs {
		waitFor(t, c, c.Connected)
	}
	ctx := ctxT(t, 60*time.Second)
	drops := 0
	var chaos sync.WaitGroup
	chaos.Go(func() {
		for head := uint64(1 + dropEvery); head <= n*per+1; head += dropEvery {
			if err := gw.WaitHead(ctx, room, head); err != nil {
				t.Error(err)
				return
			}
			gw.DropAll()
			drops++
		}
	})
	var wg sync.WaitGroup
	for i, c := range cs {
		wg.Go(func() {
			if err := tryCommitN(c, fmt.Sprintf("x%d", i), per); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	chaos.Wait()
	head := gw.Head(room)
	hs := []history.Client{hSeed}
	expect := map[string][]string{"seed": {room}}
	for _, c := range cs {
		if err := c.WaitCursor(ctx, head); err != nil {
			t.Fatal(err)
		}
		h := c.Close()
		hs = append(hs, h)
		expect[h.Name] = []string{room}
	}
	rep := drivertest.Judge(room, gw.Log(room), check.Options{
		Abandoned:         map[string]bool{"seed": true}, // it left after seeding: nothing to catch up on
		StrictAttribution: true,
		ExpectRooms:       expect,
	}, hs...)
	if err := rep.Err(); err != nil {
		t.Fatalf("valid Go-driver histories rejected:\n%v\n%s", err, rep.String())
	}
	st := rep.Stats
	if drops != n*per/dropEvery || st.Confirms != n*per+1 || st.Resumes == 0 || st.Reconnects < drops || st.Clients != n+1 {
		t.Fatalf("drops=%d, stats %s: want %d crashes, %d confirms, resumes, ≥ one reconnect per crash and %d clients",
			drops, rep.String(), n*per/dropEvery, n*per+1, n+1)
	}
}

// A gateway that forgets dedup applies a resend twice; the checker must flag it from the driver's
// own history and the log (duplicate-commit), not pass it. The first copy is persisted at
// room_seq 2 but never fanned out, so nothing can confirm it before the retry timer re-sends it:
// at least one resend is certain, however slow the machine.
func TestCheckerFlagsForgottenDedup(t *testing.T) {
	drivertest.NoLeak(t)
	gw, url := gateway(t, fakegw.Options{})
	seedRoom(t, url)
	ctx := ctxT(t, 30*time.Second)
	c := newClient(t, "a", 1, []string{url}, func(cfg *goclient.Config) { cfg.CommitRetry = 20 * time.Millisecond })
	waitFor(t, c, c.Connected)
	gw.SetMutations(fakegw.Mutations{ForgetDedup: true, SkipFanoutSeqs: []uint64{2}})
	commitN(t, c, "k", 1)
	if err := c.WaitCursor(ctx, gw.Head(room)); err != nil {
		t.Fatal(err)
	}
	h := c.Close()
	log := gw.Log(room)
	if drivertest.Count(h, history.Resend) == 0 || len(drivertest.ExactlyOnce(log)) == 0 {
		t.Fatalf("resends=%d, duplicates %v: want a resend applied twice\n%s", drivertest.Count(h, history.Resend), drivertest.ExactlyOnce(log), drivertest.Dump(h))
	}
	rep := drivertest.Judge(room, log, check.Options{}, h)
	if !slices.Contains(rep.Kinds(), check.DuplicateCommit) {
		t.Fatalf("checker kinds %v, want duplicate-commit\n%s", rep.Kinds(), rep.String())
	}
}

// Worst case W25 (a commit to a room outside the token's claim) as the driver records it: the
// Nack PERMISSION_DENIED for a room the client was never admitted to is the authorization check
// working, so the checker must judge the history clean — and the permitted room still works.
func TestCheckerJudgesForbiddenRoomCommitClean(t *testing.T) {
	drivertest.NoLeak(t)
	gw, url := gateway(t, fakegw.Options{TokenAuth: true})
	tok := gw.IssueToken("u", room)
	c := newClient(t, "a", 1, []string{url}, func(cfg *goclient.Config) {
		cfg.Header = map[string][]string{"Authorization": {"Bearer " + tok}}
	})
	waitFor(t, c, c.Connected)
	if err := c.SendMessage(&aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Commit{Commit: &aetherv1.Commit{
		RoomId: "forbidden", ClientSeq: 1, Body: drivertest.KV("k", "v"),
	}}}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, c, func() bool { return drivertest.Count(c.History(), history.Nack) > 0 })
	commitN(t, c, "k", 1)
	h := c.Close()
	if len(gw.Log("forbidden")) != 0 {
		t.Fatal("a forbidden commit was applied")
	}
	rep := drivertest.Clean(t, room, gw.Log(room), h)
	if rep.Stats.Nacks[aetherv1.NackReason_NACK_REASON_PERMISSION_DENIED.String()] != 1 || rep.Stats.Confirms != 1 {
		t.Fatalf("want the one refusal and the one confirm counted: %s", rep.String())
	}
}

// A fan-out that delivers every event twice (a redelivery; two relays) must be absorbed: the
// second copy reaches a client at its cursor and is recorded as a replay, never applied again. A
// driver that re-applies replays (mutant D3) is caught here.
func TestDuplicatedFanoutIsAppliedOnce(t *testing.T) {
	drivertest.NoLeak(t)
	gw, url := gateway(t, fakegw.Options{})
	gw.SetMutations(fakegw.Mutations{DuplicateFanout: true})
	const commits = 5
	a := newClient(t, "a", 1, []string{url}, nil)
	b := newClient(t, "b", 2, []string{url}, nil)
	waitFor(t, a, a.Connected)
	waitFor(t, b, b.Connected)
	commitN(t, a, "a", commits)
	// Both copies of every event go down each client's one connection in order: wait for all.
	for _, c := range []*goclient.Client{a, b} {
		waitFor(t, c, func() bool { return drivertest.Count(c.History(), history.Event) == 2*commits })
	}
	ha, hb := a.Close(), b.Close()
	log := gw.Log(room)
	for _, h := range []history.Client{ha, hb} {
		drivertest.Check(t, h, log)
		replays := 0
		for _, r := range h.Records {
			if r.Kind == history.Event && !r.Applied {
				replays++
			}
		}
		if replays != commits {
			t.Fatalf("%s recorded %d replays, want %d (one per duplicated event)\n%s", h.Name, replays, commits, drivertest.Dump(h))
		}
	}
	rep := drivertest.Clean(t, room, log, ha, hb)
	if f := gw.Faults(); f.DuplicatedFanouts != commits || rep.Stats.Replays != 2*commits || len(log) != commits {
		t.Fatalf("faults %+v, stats %s, log %d: want %d duplicated fan-outs absorbed as replays", f, rep.String(), len(log), commits)
	}
	if a.Stats().Reconnects != 0 || b.Stats().Reconnects != 0 {
		t.Fatal("a duplicate made a client resume: it is a replay, not a gap")
	}
}

// A commit lost on its way to the owner must not be confirmed by another client's event that
// happens to carry the same client_seq: only its own Event, after the resend, confirms it. A
// driver that matches acks on client_seq alone (mutant D5) confirms a write that was never
// persisted.
func TestDroppedCommitIsNotConfirmedByAnotherClientsEvent(t *testing.T) {
	drivertest.NoLeak(t)
	gw, url := gateway(t, fakegw.Options{})
	ctx := ctxT(t, 30*time.Second)
	noTimer := func(cfg *goclient.Config) { cfg.CommitRetry = time.Hour } // only the re-Join re-sends
	a := newClient(t, "a", 1, []string{url}, noTimer)
	b := newClient(t, "b", 2, []string{url}, noTimer)
	waitFor(t, a, a.Connected)
	waitFor(t, b, b.Connected)
	gw.SetMutations(fakegw.Mutations{DropCommits: 1})
	h := a.Commit(drivertest.KV("a", "once lost"))
	// The gateway handles one connection's frames in order: by the Pong, a's commit was dropped.
	if err := a.Ping(ctx, "after-commit"); err != nil {
		t.Fatal(err)
	}
	if f := gw.Faults(); f.DroppedCommits != 1 {
		t.Fatalf("faults %+v, want a's commit dropped", f)
	}
	commitN(t, b, "b", 1) // client_seq 1 as well, at room_seq 1
	if err := a.WaitCursor(ctx, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := a.WaitConfirmed(done(), h); err == nil {
		t.Fatalf("a's dropped commit was confirmed by b's event with the same client_seq\n%s", drivertest.Dump(a.History()))
	}
	gw.DropAll() // the re-Join re-sends a's head commit
	at, err := a.WaitConfirmed(ctx, h)
	if err != nil || at != 2 {
		t.Fatalf("WaitConfirmed = %d, %v; want room_seq 2 after the resend\n%s", at, err, drivertest.Dump(a.History()))
	}
	if err := b.WaitCursor(ctx, 2); err != nil {
		t.Fatal(err)
	}
	ha, hb := a.Close(), b.Close()
	log := gw.Log(room)
	for _, hh := range []history.Client{ha, hb} {
		drivertest.Check(t, hh, log)
	}
	drivertest.Clean(t, room, log, ha, hb)
	if len(log) != 2 || log[1].GetOriginClientId() != a.ClientID() || drivertest.Count(ha, history.Resend) == 0 {
		t.Fatalf("log %v, a resent %d: want b's commit then a's, a's only after a resend", log, drivertest.Count(ha, history.Resend))
	}
}

// A re-join asks for exactly what the client lacks: from_seq is its cursor, the last room_seq it
// applied, so on a quiet room the resume brings no event at all. (A re-join from an older cursor
// is still correct — the replays are dropped — but it re-ships the room's tail on every reconnect,
// and a driver that does it hides the replay path the other tests count on.)
func TestResumeAsksOnlyForWhatItLacks(t *testing.T) {
	gw, url := gateway(t, fakegw.Options{})
	seedRoom(t, url)
	c := newClient(t, "a", 1, []string{url}, nil)
	commitN(t, c, "k", 3)
	if err := c.WaitCursor(ctxT(t, 10*time.Second), 4); err != nil {
		t.Fatal(err)
	}
	for drop := 1; drop <= 3; drop++ {
		dials := c.Stats().Dials
		gw.DropAll()
		waitFor(t, c, func() bool { return c.Stats().Dials > dials && c.Connected() })
		// The Joined and any catch-up are queued before the Pong on the same connection.
		if err := c.Ping(ctxT(t, 10*time.Second), fmt.Sprint("after-drop-", drop)); err != nil {
			t.Fatal(err)
		}
	}
	h := c.Close()
	drivertest.Check(t, h, gw.Log(room))
	joins := 0
	for _, r := range h.Records {
		switch {
		case r.Kind == history.Join:
			joins++
			if joins > 1 && r.Seq != 4 {
				t.Errorf("re-join %d from_seq %d, want the cursor 4", joins-1, r.Seq)
			}
		case r.Kind == history.Event && !r.Applied:
			t.Errorf("a resume on a quiet room replayed room_seq %d", r.Seq)
		}
	}
	if joins != 4 {
		t.Fatalf("joins = %d, want 4 (the first and one per drop)", joins)
	}
}
