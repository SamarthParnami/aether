package goclient_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"strings"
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

const room = "room-1"

func gateway(t *testing.T, opts fakegw.Options) (*fakegw.Server, string) {
	t.Helper()
	gw := fakegw.New(opts)
	url := gw.Start()
	t.Cleanup(gw.Close)
	return gw, url
}

func newClient(t *testing.T, name string, seed uint64, urls []string, mut func(*goclient.Config)) *goclient.Client {
	t.Helper()
	cfg := goclient.Config{
		URLs:        urls,
		Header:      http.Header{fakegw.DefaultPrincipalHeader: {"user-" + name}},
		Room:        room,
		Name:        name,
		Rand:        rand.New(rand.NewPCG(seed, 99)),
		CommitRetry: 100 * time.Millisecond,
	}
	if mut != nil {
		mut(&cfg)
	}
	c := goclient.New(cfg)
	c.Start(context.Background())
	t.Cleanup(func() { c.Close() })
	return c
}

func ctxT(t *testing.T, d time.Duration) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
}

func commitN(t *testing.T, c *goclient.Client, prefix string, n int) {
	t.Helper()
	if err := tryCommitN(c, prefix, n); err != nil {
		t.Fatal(err)
	}
}

// tryCommitN commits n bodies one after another, waiting for each confirmation. On failure the
// error carries the driver's history so a stuck run explains itself. Safe off the test goroutine.
func tryCommitN(c *goclient.Client, prefix string, n int) error {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for i := range n {
		seq := c.Commit(drivertest.KV(fmt.Sprintf("%s-%d", prefix, i%3), fmt.Sprintf("v%d", i)))
		if _, err := c.WaitConfirmed(ctx, seq); err != nil {
			return fmt.Errorf("%w\n%s", err, drivertest.Dump(c.History()))
		}
	}
	return nil
}

// seedRoom puts one event in the room before the clients under test join, so that every one of
// them joins at a cursor > 0 and every re-Join is a resume (a replay), not a fresh Join from 0 with
// a snapshot. A commit whose ack is lost at cursor 0 is the snapshot's business: settled by
// Joined.last_client_seq (TestLostAckOnEmptyCursorSettledByLastClientSeq), or unconfirmable on a
// gateway from before #86 (TestLostAckOnEmptyCursorIsUnconfirmable, worst case W28).
// It returns the seeding client's history ("seed"), for a judge that wants every writer recorded.
func seedRoom(t *testing.T, url string) history.Client {
	t.Helper()
	s := newClient(t, "seed", 1000, []string{url}, nil)
	commitN(t, s, "seed", 1)
	return s.Close()
}

func TestJoinCommitConfirm(t *testing.T) {
	drivertest.NoLeak(t)
	gw, url := gateway(t, fakegw.Options{})
	c := newClient(t, "a", 1, []string{url}, nil)
	commitN(t, c, "k", 5)
	if err := c.WaitCursor(ctxT(t, 5*time.Second), 5); err != nil {
		t.Fatal(err)
	}
	h := c.Close()
	drivertest.Check(t, h, gw.Log(room))
	if got := drivertest.Count(h, history.Confirm); got != 5 {
		t.Fatalf("confirms = %d, want 5", got)
	}
	if h.Records[len(h.Records)-1].Kind != history.Final {
		t.Fatalf("last record %q, want final", h.Records[len(h.Records)-1].Kind)
	}
	var joined *history.Record
	for i := range h.Records {
		if h.Records[i].Kind == history.Joined {
			joined = &h.Records[i]
			break
		}
	}
	if joined == nil || !joined.Snapshot || joined.ClientID == "" {
		t.Fatalf("first Joined = %+v, want a snapshot and a client_id", joined)
	}
}

func TestPing(t *testing.T) {
	_, url := gateway(t, fakegw.Options{})
	c := newClient(t, "a", 1, []string{url}, nil)
	waitFor(t, c, c.Connected)
	if err := c.Ping(ctxT(t, 5*time.Second), "p1"); err != nil {
		t.Fatal(err)
	}
}

// After every connection is dropped the driver must re-Join from its cursor (no snapshot, i.e. no
// reload) and catch up on what it missed.
func TestResumeAfterDropAll(t *testing.T) {
	drivertest.NoLeak(t)
	gw, url := gateway(t, fakegw.Options{})
	seedRoom(t, url)
	a := newClient(t, "a", 1, []string{url}, nil)
	b := newClient(t, "b", 2, []string{url}, nil)
	commitN(t, a, "a", 3)
	if err := b.WaitCursor(ctxT(t, 5*time.Second), 4); err != nil {
		t.Fatal(err)
	}
	gw.DropAll()
	commitN(t, a, "a2", 3)
	if err := b.WaitCursor(ctxT(t, 5*time.Second), 7); err != nil {
		t.Fatal(err)
	}
	for _, c := range []*goclient.Client{a, b} {
		h := c.Close()
		drivertest.Check(t, h, gw.Log(room))
		joins, snaps := 0, 0
		for _, r := range h.Records {
			switch {
			case r.Kind == history.Join:
				joins++
			case r.Kind == history.Joined && r.Snapshot:
				snaps++
			}
		}
		if joins < 2 || snaps != 1 {
			t.Fatalf("%s: joins=%d snapshots=%d, want ≥2 joins and only the first with a snapshot", h.Name, joins, snaps)
		}
	}
}

// A slow reader with a fast retry timer re-sends commits before their ack arrives; the server's
// dedup must keep the log exactly-once and the driver must still confirm each commit once.
func TestResendsAreDeduped(t *testing.T) {
	gw, url := gateway(t, fakegw.Options{})
	c := newClient(t, "a", 1, []string{url}, func(cfg *goclient.Config) {
		cfg.CommitRetry = 5 * time.Millisecond
		cfg.SlowRead = 20 * time.Millisecond
	})
	commitN(t, c, "k", 6)
	h := c.Close()
	drivertest.Check(t, h, gw.Log(room))
	if d := drivertest.ExactlyOnce(gw.Log(room)); len(d) > 0 {
		t.Fatalf("duplicates in log: %v", d)
	}
	if drivertest.Count(h, history.Resend) == 0 {
		t.Fatal("no resends happened; the test did not exercise dedup")
	}
	if got := drivertest.Count(h, history.Confirm); got != 6 {
		t.Fatalf("confirms = %d, want 6", got)
	}
}

// A persisted commit whose ack is lost (the connection dies before the fan-out reaches the
// originator) must be confirmed by the resume replay after the reconnect.
func TestLostAckConfirmedByResumeReplay(t *testing.T) {
	gw, url := gateway(t, fakegw.Options{})
	seedRoom(t, url)
	c := newClient(t, "a", 1, []string{url}, nil)
	waitFor(t, c, c.Connected)
	gw.SetMutations(fakegw.Mutations{DropOriginBeforeAck: 1})
	commitN(t, c, "k", 3)
	h := c.Close()
	drivertest.Check(t, h, gw.Log(room))
	if d := drivertest.ExactlyOnce(gw.Log(room)); len(d) > 0 {
		t.Fatalf("duplicates: %v", d)
	}
	if c.Stats().Reconnects == 0 {
		t.Fatal("the lost-ack fault did not fire")
	}
}

// done is an already-cancelled context: a wait on it reports only what has already happened.
func done() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}

func snapshotJoins(c *goclient.Client) int {
	n := 0
	for _, r := range c.History().Records {
		if r.Kind == history.Joined && r.Snapshot {
			n++
		}
	}
	return n
}

// settledBySnapshot waits for c's n-th snapshot Joined and then requires the commit with handle h
// to be settled already: step 2 of Joined.last_client_seq runs while that Joined is handled, so
// there is nothing more to wait for.
func settledBySnapshot(ctx context.Context, t *testing.T, c *goclient.Client, n int, h uint64) {
	t.Helper()
	if err := c.Wait(ctx, func() bool { return snapshotJoins(c) >= n }); err != nil {
		t.Fatalf("no snapshot Joined #%d: %v\n%s", n, err, drivertest.Dump(c.History()))
	}
	if at, err := c.WaitConfirmed(done(), h); err != nil || at != 0 {
		t.Fatalf("commit %d after snapshot Joined #%d: room_seq=%d err=%v, want settled (0, nil)\n%s", h, n, at, err, drivertest.Dump(c.History()))
	}
}

// Seed 3 of the chaos lane's first real scenario, pinned. A client still at cursor 0 commits; its
// fan-out is lost (here: kept off the live stream) and the next event shows it a room_seq gap, so
// it re-Joins from its cursor — from_seq 0, a fresh Join. The snapshot it gets already holds its
// commit and the relay streams only what follows the snapshot, so the commit's Event never comes,
// and every resend is a dedup no-op: the driver used to wait forever. Joined.last_client_seq
// (step 2) must settle it while that Joined is handled.
func TestSnapshotHoldingOurCommitSettlesIt(t *testing.T) {
	drivertest.NoLeak(t)
	gw, url := gateway(t, fakegw.Options{})
	ctx := ctxT(t, 30*time.Second)
	protocolOnly := func(cfg *goclient.Config) { cfg.CommitRetry = time.Hour } // no timer re-drives
	s3 := newClient(t, "s3", 3, []string{url}, protocolOnly)
	if err := s3.Wait(ctx, s3.Connected); err != nil {
		t.Fatal(err)
	}
	gw.SetMutations(fakegw.Mutations{SkipFanoutSeqs: []uint64{1}})
	h := s3.Commit(drivertest.KV("s3", "v"))
	if err := gw.WaitHead(ctx, room, 1); err != nil { // persisted at room_seq 1, not fanned out
		t.Fatal(err)
	}
	w := newClient(t, "w", 4, []string{url}, protocolOnly) // joins at the snapshot of room_seq 1
	commitN(t, w, "w", 1)                                  // room_seq 2, fanned out: s3 sees the gap
	settledBySnapshot(ctx, t, s3, 2, h)

	hs3, hw := s3.Close(), w.Close()
	log := gw.Log(room)
	for _, hh := range []history.Client{hs3, hw} {
		drivertest.Check(t, hh, log)
	}
	drivertest.Clean(t, room, log, hs3, hw)
	if f := gw.Faults(); f.SkippedFanouts != 1 {
		t.Fatalf("faults %+v, want exactly one skipped fan-out", f)
	}
	if len(log) != 2 || log[0].GetOriginClientId() != s3.ClientID() || log[0].GetOriginClientSeq() != 1 {
		t.Fatalf("log %v, want s3's commit once at room_seq 1 and w's at 2", log)
	}
	var joins []uint64
	var snapNote string
	for _, r := range hs3.Records {
		switch {
		case r.Kind == history.Join:
			joins = append(joins, r.Seq)
		case r.Kind == history.Joined && r.Snapshot && r.Seq == 2:
			snapNote = r.Note
		case r.Kind == history.Event && r.ClientID == s3.ClientID():
			t.Fatalf("s3 received its own Event %+v: the scenario did not lose it", r)
		}
	}
	if len(joins) != 2 || joins[0] != 0 || joins[1] != 0 || snapNote != "last_client_seq=1" {
		t.Fatalf("joins from %v, snapshot Joined note %q: want two fresh Joins and a snapshot at 2 with last_client_seq=1\n%s",
			joins, snapNote, drivertest.Dump(hs3))
	}
	if drivertest.Count(hs3, history.Gap) != 1 || drivertest.Count(hs3, history.Resend) != 0 || drivertest.Count(hs3, history.Confirm) != 1 {
		t.Fatalf("want one gap, no resend and one confirm\n%s", drivertest.Dump(hs3))
	}
}

// The same hole reached by a lost ack instead of a gap: the commit is persisted and the
// originator's connection dies before its Event, at cursor 0, so the re-Join is fresh and its
// snapshot holds the commit. The mark settles it; nothing is re-sent.
func TestLostAckOnEmptyCursorSettledByLastClientSeq(t *testing.T) {
	drivertest.NoLeak(t)
	gw, url := gateway(t, fakegw.Options{})
	ctx := ctxT(t, 30*time.Second)
	c := newClient(t, "a", 1, []string{url}, func(cfg *goclient.Config) { cfg.CommitRetry = time.Hour })
	if err := c.Wait(ctx, c.Connected); err != nil {
		t.Fatal(err)
	}
	gw.SetMutations(fakegw.Mutations{DropOriginBeforeAck: 1})
	h := c.Commit(drivertest.KV("k", "v"))
	settledBySnapshot(ctx, t, c, 2, h)
	hc := c.Close()
	drivertest.Check(t, hc, gw.Log(room))
	drivertest.Clean(t, room, gw.Log(room), hc)
	if f := gw.Faults(); f.DroppedOrigins != 1 {
		t.Fatalf("faults %+v, want the lost ack to have fired once", f)
	}
	if drivertest.Count(hc, history.Resend) != 0 || len(gw.Log(room)) != 1 {
		t.Fatalf("resends=%d log=%d, want 0 and the commit exactly once\n%s", drivertest.Count(hc, history.Resend), len(gw.Log(room)), drivertest.Dump(hc))
	}
}

// Worst case W28, on a gateway from before #86 (no last_client_seq): the same lost ack at cursor 0
// is a protocol gap the SDK documents as CommitUnconfirmedError — the fresh snapshot holds the
// write, every resend is deduped, so nothing can confirm it. The driver must give up loudly
// (Unconfirmed) after CommitMaxAttempts, the log must hold the commit exactly once, and the checker
// must call the give-up a terminal error.
func TestLostAckOnEmptyCursorIsUnconfirmable(t *testing.T) {
	gw, url := gateway(t, fakegw.Options{NoLastClientSeq: true})
	ctx := ctxT(t, 30*time.Second)
	c := newClient(t, "a", 1, []string{url}, func(cfg *goclient.Config) {
		cfg.CommitRetry = time.Hour // only re-Joins re-drive the commit: the count is exact
		cfg.CommitMaxAttempts = 2
	})
	if err := c.Wait(ctx, c.Connected); err != nil {
		t.Fatal(err)
	}
	gw.SetMutations(fakegw.Mutations{DropOriginBeforeAck: 1})
	seq := c.Commit(drivertest.KV("k", "v"))
	// Send 1 is persisted and its ack lost; the fresh re-Join re-sends it (send 2, a dedup no-op).
	if err := c.Wait(ctx, func() bool { return drivertest.Count(c.History(), history.Resend) == 1 }); err != nil {
		t.Fatal(err)
	}
	gw.DropAll() // the next re-Join finds it sent CommitMaxAttempts times
	if _, err := c.WaitConfirmed(ctx, seq); !errors.Is(err, goclient.ErrUnconfirmed) {
		t.Fatalf("WaitConfirmed = %v, want ErrUnconfirmed\n%s", err, drivertest.Dump(c.History()))
	}
	h := c.Close()
	drivertest.Check(t, h, gw.Log(room))
	if drivertest.Count(h, history.Unconfirmed) != 1 || drivertest.Count(h, history.Confirm) != 0 {
		t.Fatalf("unconfirmed=%d confirm=%d, want 1/0", drivertest.Count(h, history.Unconfirmed), drivertest.Count(h, history.Confirm))
	}
	if len(gw.Log(room)) != 1 || gw.Faults().DroppedOrigins != 1 {
		t.Fatalf("log has %d entries, faults %+v; want the commit exactly once and one lost ack", len(gw.Log(room)), gw.Faults())
	}
	rep := drivertest.Judge(room, gw.Log(room), check.Options{}, h)
	if k := rep.Kinds(); len(k) != 1 || k[0] != check.TerminalError {
		t.Fatalf("checker kinds %v, want only terminal-error (the give-up)\n%s", k, rep.String())
	}
}

// Step 1 of Joined.last_client_seq end to end: a second driver reusing a session_nonce gets the
// same client_id, whose dedup mark (3) is ahead of its fresh counter. The commits it queued before
// its first Joined must go out renumbered above the mark: at client_seq 1 and 2 they would be
// silent dedup no-ops against the first driver's commits.
func TestReusedNonceCountsOnFromTheMark(t *testing.T) {
	drivertest.NoLeak(t)
	gw, url := gateway(t, fakegw.Options{})
	same := func(cfg *goclient.Config) {
		cfg.SessionNonce = "reused-nonce"
		cfg.Header = http.Header{fakegw.DefaultPrincipalHeader: {"user-same"}}
		cfg.CommitRetry = time.Hour
	}
	first := newClient(t, "first", 1, []string{url}, same)
	commitN(t, first, "a", 3)
	hFirst := first.Close()

	cfg := goclient.Config{URLs: []string{url}, Room: room, Name: "second", Rand: rand.New(rand.NewPCG(2, 99))}
	same(&cfg)
	second := goclient.New(cfg)
	t.Cleanup(func() { second.Close() })
	hs := []uint64{second.Commit(drivertest.KV("b-0", "x")), second.Commit(drivertest.KV("b-1", "y"))}
	second.Start(context.Background())
	ctx := ctxT(t, 30*time.Second)
	for _, h := range hs {
		if err := second.Wait(ctx, second.Connected); err != nil {
			t.Fatal(err)
		}
		// The head commit was queued before this Ping (as the Joined, or the previous confirm, was
		// handled), and the gateway answers in order: if it applied the commit, its Event — the
		// ack — arrives before the Pong.
		if err := second.Ping(ctx, fmt.Sprint("p", h)); err != nil {
			t.Fatal(err)
		}
		if _, err := second.WaitConfirmed(done(), h); err != nil {
			t.Fatalf("commit %d not acked by the time of the Pong: %v\n%s", h, err, drivertest.Dump(second.History()))
		}
	}
	hSecond := second.Close()
	if second.ClientID() != first.ClientID() {
		t.Fatal("the drivers got different client_ids: the test needs a reused one")
	}
	log := gw.Log(room)
	drivertest.Check(t, hSecond, log)
	if len(log) != 5 || log[3].GetOriginClientSeq() != 4 || log[4].GetOriginClientSeq() != 5 {
		t.Fatalf("log %v, want the second driver's commits at client_seq 4 and 5", log)
	}
	if st := gw.State(room); string(st["b-0"]) != "x" || string(st["b-1"]) != "y" {
		t.Fatalf("room state %v, want the second driver's writes applied", st)
	}
	for _, r := range hSecond.Records {
		if r.Kind == history.Commit && r.ClientSeq < 4 {
			t.Fatalf("Commit record at client_seq %d: an un-renumbered commit went out\n%s", r.ClientSeq, drivertest.Dump(hSecond))
		}
	}
	// The first driver left before the second wrote (a reload): it has nothing to catch up on.
	rep := drivertest.Judge(room, log, check.Options{Abandoned: map[string]bool{"first": true}}, hFirst, hSecond)
	if err := rep.Err(); err != nil {
		t.Fatalf("%v\n%s", err, rep.String())
	}
}

// A lossy fan-out (every 3rd event not pushed live) leaves readers with room_seq gaps. The driver
// must notice, resume from its cursor and apply everything in order.
func TestGapTriggersResume(t *testing.T) {
	drivertest.NoLeak(t)
	gw, url := gateway(t, fakegw.Options{})
	seedRoom(t, url)
	gw.SetMutations(fakegw.Mutations{SkipFanoutEvery: 3})
	reader := newClient(t, "reader", 1, []string{url}, nil)
	writer := newClient(t, "writer", 2, []string{url}, func(cfg *goclient.Config) {
		cfg.CommitRetry = 20 * time.Millisecond
		cfg.ResumeAfterResends = 2
	})
	waitFor(t, reader, reader.Connected)
	commitN(t, writer, "w", 12)
	// A skipped LAST event leaves no later event to reveal the gap; one more, fanned out, does.
	gw.SetMutations(fakegw.Mutations{})
	commitN(t, writer, "w-final", 1)
	head := gw.Head(room)
	if err := reader.WaitCursor(ctxT(t, 10*time.Second), head); err != nil {
		t.Fatalf("%v\n%s", err, drivertest.Dump(reader.History()))
	}
	for _, c := range []*goclient.Client{reader, writer} {
		drivertest.Check(t, c.Close(), gw.Log(room))
	}
	if drivertest.Count(reader.Close(), history.Gap) == 0 {
		t.Fatal("reader saw no gap; the mutation did not bite")
	}
}

// While FROZEN the gateway Nacks commits UNAVAILABLE; the driver keeps them and re-sends on LIVE
// (the retry timer is long enough here that only the LIVE edge can be what re-sends).
func TestFrozenNackResendOnLive(t *testing.T) {
	gw, url := gateway(t, fakegw.Options{})
	c := newClient(t, "a", 1, []string{url}, func(cfg *goclient.Config) { cfg.CommitRetry = time.Hour })
	commitN(t, c, "warm", 1)
	gw.Freeze(room)
	seq := c.Commit(drivertest.KV("k", "frozen"))
	waitFor(t, c, func() bool { return drivertest.Count(c.History(), history.Nack) > 0 })
	gw.Unfreeze(room)
	if _, err := c.WaitConfirmed(ctxT(t, 5*time.Second), seq); err != nil {
		t.Fatal(err)
	}
	h := c.Close()
	drivertest.Check(t, h, gw.Log(room))
	var sawNack, sawLive, sawResend bool
	for _, r := range h.Records {
		switch {
		case r.Kind == history.Nack && r.Reason == aetherv1.NackReason_NACK_REASON_UNAVAILABLE.String():
			sawNack = true
		case r.Kind == history.Status && r.Live && sawNack:
			sawLive = true
		case r.Kind == history.Resend && sawLive:
			sawResend = true
		}
	}
	if !sawNack || !sawLive || !sawResend {
		t.Fatalf("nack=%v live=%v resend-after-live=%v", sawNack, sawLive, sawResend)
	}
}

// A slow reader (sleeping before each frame) still applies every event in order and catches up.
func TestSlowReaderCatchesUp(t *testing.T) {
	drivertest.NoLeak(t)
	gw, url := gateway(t, fakegw.Options{})
	const delay, n = 2 * time.Millisecond, 60
	slow := newClient(t, "slow", 1, []string{url}, func(cfg *goclient.Config) { cfg.SlowRead = delay })
	waitFor(t, slow, slow.Connected)
	writers := make([]*goclient.Client, 3)
	for i := range writers {
		writers[i] = newClient(t, fmt.Sprintf("w%d", i), uint64(10+i), []string{url}, nil)
	}
	began := time.Now()
	var wg sync.WaitGroup
	for i, w := range writers {
		wg.Go(func() {
			if err := tryCommitN(w, fmt.Sprintf("w%d", i), n/3); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if err := slow.WaitCursor(ctxT(t, 20*time.Second), n); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(began); took < n*delay {
		t.Fatalf("slow reader caught up in %v < %v: it was not slow", took, n*delay)
	}
	drivertest.Check(t, slow.Close(), gw.Log(room))
}

// Malformed and non-binary frames draw an INVALID Error on a connection that stays usable; an
// oversized frame gets the connection closed (1009), and the driver reconnects and resumes.
//
// The oversized frame is one byte over the cap. The gateway reads up to the cap and stops, so a
// bigger frame leaves the driver's writer blocked on bytes nobody reads; its answer to the 1009
// close then waits out the websocket library's 5 s close timeouts, and the test timed out under
// load (B1). One byte over is refused just the same and leaves nothing unread that matters.
func TestBrokenAndOversizedFrames(t *testing.T) {
	drivertest.NoLeak(t)
	gw, url := gateway(t, fakegw.Options{})
	c := newClient(t, "a", 1, []string{url}, nil)
	commitN(t, c, "k", 1)
	if err := c.SendRaw([]byte{0xff, 0xff, 0xff}, true); err != nil {
		t.Fatal(err)
	}
	if err := c.SendRaw([]byte("hello"), false); err != nil {
		t.Fatal(err)
	}
	waitFor(t, c, func() bool { return drivertest.Count(c.History(), history.Error) >= 2 })
	commitN(t, c, "k", 1)
	if got := c.Stats().Reconnects; got != 0 {
		t.Fatalf("reconnects after malformed frames = %d, want 0 (connection should survive)", got)
	}
	if err := c.SendOversized(fakegw.MaxFrameBytes + 1); err != nil {
		t.Fatal(err)
	}
	waitFor(t, c, func() bool { return c.Stats().Reconnects >= 1 && c.Connected() })
	commitN(t, c, "k", 1)
	h := c.Close()
	drivertest.Check(t, h, gw.Log(room))
	if !hasDrop(h, "1009") {
		t.Fatalf("no drop with close code 1009 after an oversized frame\n%s", drivertest.Dump(h))
	}
}

func hasDrop(h history.Client, code string) bool {
	for _, r := range h.Records {
		if r.Kind == history.Drop && r.Code == code {
			return true
		}
	}
	return false
}

// A handshake with no, a forged or a revoked (expired) credential is refused 401: recorded,
// visible via LastDialError, retried, never joined.
func TestUnauthenticatedHandshakeIsRecorded(t *testing.T) {
	drivertest.NoLeak(t)
	gw, url := gateway(t, fakegw.Options{TokenAuth: true})
	revoked := gw.IssueToken("u")
	gw.RevokeToken(revoked)
	for name, hdr := range map[string]http.Header{
		"none":    nil,
		"forged":  {"Authorization": {"Bearer not-a-real-token"}},
		"revoked": {"Authorization": {"Bearer " + revoked}},
	} {
		c := newClient(t, name, 1, []string{url}, func(cfg *goclient.Config) { cfg.Header = hdr })
		waitFor(t, c, func() bool { return c.Stats().DialFailure >= 2 })
		if de := c.LastDialError(); de == nil || de.Status != http.StatusUnauthorized {
			t.Fatalf("%s: LastDialError = %v, want status 401", name, de)
		}
		h := c.Close()
		if !hasDrop(h, "401") || drivertest.Count(h, history.Joined) != 0 {
			t.Fatalf("%s: want a recorded 401 and no Joined\n%s", name, drivertest.Dump(h))
		}
	}
}

// A Join of a room the token does not permit is refused PERMISSION_DENIED: terminal (no retry
// loop), outstanding commits given up, the room never joined.
func TestJoinPermissionDeniedIsTerminal(t *testing.T) {
	drivertest.NoLeak(t)
	gw, url := gateway(t, fakegw.Options{TokenAuth: true})
	tok := gw.IssueToken("u", "some-other-room")
	c := newClient(t, "a", 1, []string{url}, func(cfg *goclient.Config) {
		cfg.Header = http.Header{"Authorization": {"Bearer " + tok}}
	})
	seq := c.Commit(drivertest.KV("k", "v"))
	if _, err := c.WaitConfirmed(ctxT(t, 5*time.Second), seq); !errors.Is(err, goclient.ErrJoinRejected) {
		t.Fatalf("WaitConfirmed = %v, want ErrJoinRejected", err)
	}
	if je := c.JoinRejected(); je == nil || je.GetCode() != "PERMISSION_DENIED" {
		t.Fatalf("JoinRejected = %v, want PERMISSION_DENIED", je)
	}
	dials := c.Stats().Dials
	time.Sleep(300 * time.Millisecond)
	if got := c.Stats().Dials; got != dials {
		t.Fatalf("driver kept dialing after a terminal Join refusal (%d → %d)", dials, got)
	}
	h := c.Close()
	if drivertest.Count(h, history.Joined) != 0 || drivertest.Count(h, history.Unconfirmed) != 1 || drivertest.Count(h, history.Fatal) != 1 {
		t.Fatalf("want no Joined, one Unconfirmed and one Fatal\n%s", drivertest.Dump(h))
	}
	if len(gw.Log(room)) != 0 {
		t.Fatal("a denied client wrote to the room")
	}
}

// A Commit to a room the token does not permit draws Nack PERMISSION_DENIED and is not applied.
func TestCommitToForbiddenRoomIsNacked(t *testing.T) {
	gw, url := gateway(t, fakegw.Options{TokenAuth: true})
	tok := gw.IssueToken("u", room)
	c := newClient(t, "a", 1, []string{url}, func(cfg *goclient.Config) {
		cfg.Header = http.Header{"Authorization": {"Bearer " + tok}}
	})
	waitFor(t, c, c.Connected)
	err := c.SendMessage(&aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Commit{Commit: &aetherv1.Commit{
		RoomId: "forbidden", ClientSeq: 1, Body: drivertest.KV("k", "v"),
	}}})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, c, func() bool {
		for _, r := range c.History().Records {
			if r.Kind == history.Nack && r.Room == "forbidden" && r.Reason == aetherv1.NackReason_NACK_REASON_PERMISSION_DENIED.String() {
				return true
			}
		}
		return false
	})
	if len(gw.Log("forbidden")) != 0 {
		t.Fatal("a forbidden commit was applied")
	}
	commitN(t, c, "k", 1) // the permitted room still works
	drivertest.Check(t, c.Close(), gw.Log(room))
}

// Token expiry mid-session closes the socket with 4401; the driver reconnects with a FRESH token
// from its HeaderFunc and resumes from its cursor — no reload.
func TestTokenExpiryReconnectsWithFreshToken(t *testing.T) {
	drivertest.NoLeak(t)
	gw, url := gateway(t, fakegw.Options{TokenAuth: true})
	seedTok := gw.IssueToken("seed")
	seed := newClient(t, "seed", 9, []string{url}, func(cfg *goclient.Config) {
		cfg.Header = http.Header{"Authorization": {"Bearer " + seedTok}}
	})
	commitN(t, seed, "s", 1)
	seed.Close()

	var mu sync.Mutex
	minted := 0
	c := newClient(t, "a", 1, []string{url}, func(cfg *goclient.Config) {
		cfg.HeaderFunc = func() http.Header {
			mu.Lock()
			defer mu.Unlock()
			minted++
			return http.Header{"Authorization": {"Bearer " + gw.IssueToken("alice", room)}}
		}
	})
	commitN(t, c, "k", 2)
	gw.ExpireSession("alice")
	waitFor(t, c, func() bool { return c.Stats().Reconnects >= 1 && c.Connected() })
	commitN(t, c, "k", 2)
	h := c.Close()
	drivertest.Check(t, h, gw.Log(room))
	if !hasDrop(h, "4401") {
		t.Fatalf("no 4401 drop recorded\n%s", drivertest.Dump(h))
	}
	for _, r := range h.Records {
		if r.Kind == history.Drop && r.Code == "4401" && r.Msg != "token expired" {
			t.Fatalf("4401 reason %q, want %q", r.Msg, "token expired")
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if minted < 2 {
		t.Fatalf("HeaderFunc called %d times, want a fresh token per dial", minted)
	}
}

// Reconnects rotate across gateway URLs (two listeners on one fake gateway here).
func TestReconnectRotatesURLs(t *testing.T) {
	gw, url1 := gateway(t, fakegw.Options{})
	url2 := gw.Start()
	c := newClient(t, "a", 7, []string{url1, url2}, nil)
	for i := range 8 {
		waitFor(t, c, func() bool { return c.Connected() && c.Stats().Reconnects >= i })
		gw.DropAll()
		waitFor(t, c, func() bool { return c.Stats().Reconnects > i })
	}
	h := c.Close()
	used := map[string]bool{}
	for _, r := range h.Records {
		if r.Kind == history.Dial {
			used[r.Note] = true
		}
	}
	if !used[url1] || !used[url2] {
		t.Fatalf("dialed %v, want both gateways", used)
	}
}

// Many drivers committing concurrently through repeated gateway crashes converge: everyone ends at
// the head with the same state as the fold of the log, the log is exactly-once, and every commit
// was confirmed.
func TestConcurrentClientsConverge(t *testing.T) {
	drivertest.NoLeak(t)
	gw, url := gateway(t, fakegw.Options{})
	seedRoom(t, url)
	const n, per = 5, 20
	cs := make([]*goclient.Client, n)
	for i := range cs {
		cs[i] = newClient(t, fmt.Sprintf("c%d", i), uint64(i+1), []string{url}, nil)
	}
	for _, c := range cs {
		waitFor(t, c, c.Connected)
	}
	// Crash the gateway after every dropEvery commits reach the log, not on a timer: each crash
	// follows real progress however slow the machine is, and the run always sees the same number of
	// crashes (a 40 ms timer either starved the clients or never fired — B1).
	// The loop ends by itself after the last crash point the run reaches (head 100 of 101), so the
	// count never depends on who wins a race with the end of the run.
	const dropEvery = 9
	chaosCtx := ctxT(t, 60*time.Second)
	drops := 0
	var chaos sync.WaitGroup
	chaos.Go(func() {
		for head := uint64(1 + dropEvery); head <= n*per+1; head += dropEvery {
			if err := gw.WaitHead(chaosCtx, room, head); err != nil {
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
			if err := tryCommitN(c, fmt.Sprintf("c%d", i), per); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	chaos.Wait()
	head := gw.Head(room)
	if head != n*per+1 {
		t.Fatalf("log head = %d, want %d", head, n*per+1)
	}
	if want := int(n*per) / dropEvery; drops != want {
		t.Fatalf("gateway crashed %d times, want %d (one per %d commits)", drops, want, dropEvery)
	}
	log := gw.Log(room)
	if d := drivertest.ExactlyOnce(log); len(d) > 0 {
		t.Fatalf("duplicates: %v", d)
	}
	for _, c := range cs {
		if err := c.WaitCursor(ctxT(t, 10*time.Second), head); err != nil {
			t.Fatal(err)
		}
		h := c.Close()
		drivertest.Check(t, h, log)
		if got := drivertest.Count(h, history.Confirm); got != per {
			t.Fatalf("%s confirmed %d, want %d", h.Name, got, per)
		}
	}
}

// The fake gateway's mutations must actually break what they claim to, or a checker proof built on
// them proves nothing.
func TestMutationsBite(t *testing.T) {
	t.Run("ForgetDedup duplicates resends", func(t *testing.T) {
		gw, url := gateway(t, fakegw.Options{})
		gw.SetMutations(fakegw.Mutations{ForgetDedup: true})
		c := newClient(t, "a", 1, []string{url}, func(cfg *goclient.Config) {
			cfg.CommitRetry = 5 * time.Millisecond
			cfg.SlowRead = 20 * time.Millisecond
		})
		commitN(t, c, "k", 4)
		c.Close()
		if d := drivertest.ExactlyOnce(gw.Log(room)); len(d) == 0 {
			t.Fatal("ForgetDedup produced no duplicate log entries")
		}
	})
	t.Run("LoseWrites loses confirmed commits", func(t *testing.T) {
		gw, url := gateway(t, fakegw.Options{})
		gw.SetMutations(fakegw.Mutations{LoseWrites: true})
		c := newClient(t, "a", 1, []string{url}, nil)
		seq := c.Commit(drivertest.KV("k", "v"))
		if _, err := c.WaitConfirmed(ctxT(t, 5*time.Second), seq); err != nil {
			t.Fatal(err)
		}
		h := c.Close()
		p := drivertest.Problems(h, gw.Log(room))
		if !strings.Contains(strings.Join(p, "\n"), "confirmed commit 1 is not in the log") {
			t.Fatalf("LoseWrites not detected; problems: %v", p)
		}
	})
}

// waitFor blocks until cond holds. It is event-driven: cond is re-checked on every change c makes
// (a frame handled, a record, a connection up or down), never on a timer, so a slow machine only
// makes it later, not wrong. The bound turns a hang into a failure that shows c's history.
func waitFor(t *testing.T, c *goclient.Client, cond func() bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := c.Wait(ctx, cond); err != nil {
		t.Fatalf("%v\n%s", err, drivertest.Dump(c.History()))
	}
}
