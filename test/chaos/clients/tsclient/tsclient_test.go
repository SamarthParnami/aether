package tsclient_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"os/exec"
	"sync"
	"testing"
	"time"

	"github.com/SamarthParnami/aether/test/chaos/clients/goclient"
	"github.com/SamarthParnami/aether/test/chaos/clients/tsclient"
	"github.com/SamarthParnami/aether/test/chaos/history"
	"github.com/SamarthParnami/aether/test/chaos/internal/drivertest"
	"github.com/SamarthParnami/aether/test/chaos/internal/fakegw"
	"github.com/SamarthParnami/aether/test/chaos/testenv"
)

const room = "room-1"

// sdkRoot is the current repo's built SDK, or the test is skipped (failed under
// AETHER_REQUIRE_INTEGRATION=1): build it with `yarn install --immutable && yarn build`.
func sdkRoot(t *testing.T) string {
	t.Helper()
	if _, err := exec.LookPath("node"); err != nil {
		unavailable(t, "node is not on PATH")
	}
	root, ok := tsclient.RepoSDKRoot()
	if !ok {
		unavailable(t, fmt.Sprintf("SDK not built under %q (run `yarn install --immutable && yarn build`, or set AETHER_CHAOS_SDK_ROOT)", root))
	}
	return root
}

func unavailable(t *testing.T, why string) {
	t.Helper()
	if testenv.Required() {
		t.Fatal(why)
	}
	t.Skip(why)
}

func start(t *testing.T, root, name string, seed uint64, urls []string, mut func(*tsclient.Config)) *tsclient.Client {
	t.Helper()
	cfg := tsclient.Config{
		SDKRoot:     root,
		URLs:        urls,
		Header:      http.Header{fakegw.DefaultPrincipalHeader: {"user-" + name}},
		Room:        room,
		Name:        name,
		Seed:        seed,
		CommitRetry: 200 * time.Millisecond,
	}
	if mut != nil {
		mut(&cfg)
	}
	ctx, cancel := context.WithCancel(context.Background())
	c, err := tsclient.Start(ctx, cfg)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = c.Close()
		cancel()
	})
	return c
}

func ctxT(t *testing.T, d time.Duration) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
}

func commitN(c *tsclient.Client, prefix string, n int) error {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for i := range n {
		seq, err := c.Commit(fmt.Sprintf("%s-%d", prefix, i%3), fmt.Appendf(nil, "v%d", i))
		if err != nil {
			return err
		}
		if _, err := c.WaitConfirmed(ctx, seq); err != nil {
			return fmt.Errorf("%w\n%s", err, drivertest.Dump(c.History()))
		}
	}
	return nil
}

func closeAndCheck(t *testing.T, c *tsclient.Client, gw *fakegw.Server) history.Client {
	t.Helper()
	h, err := c.Close()
	if err != nil {
		t.Fatal(err)
	}
	drivertest.Check(t, h, gw.Log(room))
	return h
}

func TestTSJoinCommitConfirm(t *testing.T) {
	root := sdkRoot(t)
	gw := fakegw.New(fakegw.Options{})
	url := gw.Start()
	t.Cleanup(gw.Close)
	c := start(t, root, "ts-a", 1, []string{url}, nil)
	if err := c.WaitReady(ctxT(t, 10*time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := commitN(c, "k", 5); err != nil {
		t.Fatal(err)
	}
	h := closeAndCheck(t, c, gw)
	if got := drivertest.Count(h, history.Confirm); got != 5 {
		t.Fatalf("confirms = %d, want 5\n%s", got, drivertest.Dump(h))
	}
	for _, r := range h.Records {
		if r.Kind == history.Confirm && r.Seq == 0 {
			t.Fatalf("confirm without its room_seq: %+v", r)
		}
	}
}

// The real SDK resumes from its cursor after the gateway drops every connection (no reload).
func TestTSResumeAfterDropAll(t *testing.T) {
	root := sdkRoot(t)
	gw := fakegw.New(fakegw.Options{})
	url := gw.Start()
	t.Cleanup(gw.Close)
	a := start(t, root, "ts-a", 1, []string{url}, nil)
	b := start(t, root, "ts-b", 2, []string{url}, nil)
	for _, c := range []*tsclient.Client{a, b} {
		if err := c.WaitReady(ctxT(t, 10*time.Second)); err != nil {
			t.Fatal(err)
		}
	}
	if err := commitN(a, "a", 3); err != nil {
		t.Fatal(err)
	}
	if err := b.WaitCursor(ctxT(t, 10*time.Second), 3); err != nil {
		t.Fatal(err)
	}
	gw.DropAll()
	if err := commitN(a, "a2", 3); err != nil {
		t.Fatal(err)
	}
	if err := b.WaitCursor(ctxT(t, 10*time.Second), 6); err != nil {
		t.Fatal(err)
	}
	for _, c := range []*tsclient.Client{a, b} {
		h := closeAndCheck(t, c, gw)
		if drivertest.Count(h, history.Drop) == 0 || drivertest.Count(h, history.Joined) < 2 {
			t.Fatalf("%s: no drop+rejoin recorded\n%s", h.Name, drivertest.Dump(h))
		}
	}
}

// A 401 handshake is recorded with its status (probed, since the WebSocket API hides it), and a
// token refreshed over the "auth" command is used by the next dial.
func TestTSUnauthorizedThenFreshToken(t *testing.T) {
	root := sdkRoot(t)
	gw := fakegw.New(fakegw.Options{TokenAuth: true})
	url := gw.Start()
	t.Cleanup(gw.Close)
	c := start(t, root, "ts-a", 1, []string{url}, func(cfg *tsclient.Config) {
		cfg.Header = http.Header{"Authorization": {"Bearer forged"}}
	})
	if err := c.WaitRecord(ctxT(t, 10*time.Second), func(r history.Record) bool {
		return r.Kind == history.Drop && r.Code == "401"
	}); err != nil {
		t.Fatal(err)
	}
	if err := c.SetHeader(http.Header{"Authorization": {"Bearer " + gw.IssueToken("alice", room)}}); err != nil {
		t.Fatal(err)
	}
	if err := c.WaitReady(ctxT(t, 15*time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := commitN(c, "k", 2); err != nil {
		t.Fatal(err)
	}
	closeAndCheck(t, c, gw)
}

// Token expiry mid-session (close 4401): the SDK reconnects with the fresh token and resumes.
func TestTSTokenExpiryResumes(t *testing.T) {
	root := sdkRoot(t)
	gw := fakegw.New(fakegw.Options{TokenAuth: true})
	url := gw.Start()
	t.Cleanup(gw.Close)
	c := start(t, root, "ts-a", 1, []string{url}, func(cfg *tsclient.Config) {
		cfg.Header = http.Header{"Authorization": {"Bearer " + gw.IssueToken("alice", room)}}
	})
	if err := c.WaitReady(ctxT(t, 10*time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := commitN(c, "k", 2); err != nil {
		t.Fatal(err)
	}
	// Expiry revokes every token alice holds, so the fresh one is minted after it. The SDK may
	// redial before the new header lands and draw a 401 first — it must ride that out too.
	gw.ExpireSession("alice")
	if err := c.SetHeader(http.Header{"Authorization": {"Bearer " + gw.IssueToken("alice", room)}}); err != nil {
		t.Fatal(err)
	}
	if err := c.WaitRecord(ctxT(t, 10*time.Second), func(r history.Record) bool {
		return r.Kind == history.Drop && r.Code == "4401" && r.Msg == "token expired"
	}); err != nil {
		t.Fatal(err)
	}
	if err := commitN(c, "k2", 2); err != nil {
		t.Fatal(err)
	}
	closeAndCheck(t, c, gw)
}

// A Join refused PERMISSION_DENIED surfaces as a recorded Error; the TS SDK treats only INVALID as
// terminal, so this records what the SDK does with it (no join, no write).
func TestTSJoinPermissionDenied(t *testing.T) {
	root := sdkRoot(t)
	gw := fakegw.New(fakegw.Options{TokenAuth: true})
	url := gw.Start()
	t.Cleanup(gw.Close)
	c := start(t, root, "ts-a", 1, []string{url}, func(cfg *tsclient.Config) {
		cfg.Header = http.Header{"Authorization": {"Bearer " + gw.IssueToken("alice", "other-room")}}
	})
	if err := c.WaitRecord(ctxT(t, 10*time.Second), func(r history.Record) bool {
		return r.Kind == history.Error && r.Code == "PERMISSION_DENIED"
	}); err != nil {
		t.Fatal(err)
	}
	h, err := c.Close()
	if err != nil {
		t.Fatal(err)
	}
	if drivertest.Count(h, history.Joined) != 0 || len(gw.Log(room)) != 0 {
		t.Fatalf("a denied SDK client joined or wrote\n%s", drivertest.Dump(h))
	}
}

// A lossy fan-out leaves the real SDK with room_seq gaps: the driver records each gap and never
// marks the out-of-order event applied, and a reconnect's resume from the cursor fills the hole.
// The SDK on main waits for a reconnect rather than re-Joining on a gap (PR #60 changes that), so
// the test drops the connection itself once the writer is done.
func TestTSGapIsNotAppliedAndResumeFillsIt(t *testing.T) {
	root := sdkRoot(t)
	gw := fakegw.New(fakegw.Options{})
	url := gw.Start()
	t.Cleanup(gw.Close)
	reader := start(t, root, "ts-reader", 1, []string{url}, nil)
	if err := reader.WaitReady(ctxT(t, 10*time.Second)); err != nil {
		t.Fatal(err)
	}
	// The writer is the Go driver, which resumes after unanswered resends; the SDK's resend of a
	// commit whose fan-out was skipped is deduped and never answered until a reconnect.
	writer := goclient.New(goclient.Config{
		URLs:               []string{url},
		Header:             http.Header{fakegw.DefaultPrincipalHeader: {"user-writer"}},
		Room:               room,
		Name:               "go-writer",
		Rand:               rand.New(rand.NewPCG(2, 99)),
		CommitRetry:        20 * time.Millisecond,
		ResumeAfterResends: 2,
	})
	writer.Start(context.Background())
	t.Cleanup(func() { writer.Close() })
	gw.SetMutations(fakegw.Mutations{SkipFanoutEvery: 3})
	for i := range 10 {
		if i == 9 { // the last event is fanned out, so it reaches the reader and reveals the gap
			gw.SetMutations(fakegw.Mutations{})
		}
		seq := writer.Commit(drivertest.KV(fmt.Sprintf("w-%d", i%3), fmt.Sprintf("v%d", i)))
		if _, err := writer.WaitConfirmed(ctxT(t, 10*time.Second), seq); err != nil {
			t.Fatalf("%v\n%s", err, drivertest.Dump(writer.History()))
		}
	}
	head := gw.Head(room)
	if err := reader.WaitRecord(ctxT(t, 10*time.Second), func(r history.Record) bool {
		return r.Kind == history.Event && r.Seq == head
	}); err != nil {
		t.Fatal(err)
	}
	if reader.Cursor() >= head {
		t.Fatalf("reader cursor %d reached head %d through a lossy fan-out; the mutation did not bite", reader.Cursor(), head)
	}
	gw.DropAll()
	if err := reader.WaitCursor(ctxT(t, 10*time.Second), head); err != nil {
		t.Fatalf("%v\n%s", err, drivertest.Dump(reader.History()))
	}
	h := closeAndCheck(t, reader, gw)
	if drivertest.Count(h, history.Gap) == 0 {
		t.Fatalf("no gap recorded\n%s", drivertest.Dump(h))
	}
	for _, r := range h.Records {
		if r.Kind == history.Gap && r.Applied {
			t.Fatalf("gap record marked applied: %+v", r)
		}
	}
	drivertest.Check(t, writer.Close(), gw.Log(room))
}

// A killed driver process leaves a history without a Final record (a crashed client).
func TestTSKillHasNoFinal(t *testing.T) {
	root := sdkRoot(t)
	gw := fakegw.New(fakegw.Options{})
	url := gw.Start()
	t.Cleanup(gw.Close)
	c := start(t, root, "ts-a", 1, []string{url}, nil)
	if err := c.WaitReady(ctxT(t, 10*time.Second)); err != nil {
		t.Fatal(err)
	}
	h := c.Kill()
	if drivertest.Count(h, history.Final) != 0 {
		t.Fatal("a killed driver printed a final record")
	}
	if _, err := c.WaitConfirmed(ctxT(t, time.Second), 1); !errors.Is(err, tsclient.ErrExited) {
		t.Fatalf("WaitConfirmed on a dead driver = %v, want ErrExited", err)
	}
}

// Several real SDK clients committing concurrently through gateway crashes converge on the log.
func TestTSConcurrentConverge(t *testing.T) {
	root := sdkRoot(t)
	gw := fakegw.New(fakegw.Options{})
	url := gw.Start()
	t.Cleanup(gw.Close)
	seed := start(t, root, "ts-seed", 100, []string{url}, nil)
	if err := seed.WaitReady(ctxT(t, 10*time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := commitN(seed, "seed", 1); err != nil {
		t.Fatal(err)
	}
	const n, per = 3, 10
	cs := make([]*tsclient.Client, n)
	for i := range cs {
		cs[i] = start(t, root, fmt.Sprintf("ts-%d", i), uint64(i+1), []string{url}, nil)
		if err := cs[i].WaitReady(ctxT(t, 10*time.Second)); err != nil {
			t.Fatal(err)
		}
	}
	stop := make(chan struct{})
	var chaos sync.WaitGroup
	chaos.Go(func() {
		for {
			select {
			case <-stop:
				return
			case <-time.After(150 * time.Millisecond):
				gw.DropAll()
			}
		}
	})
	var wg sync.WaitGroup
	for i, c := range cs {
		wg.Go(func() {
			if err := commitN(c, fmt.Sprintf("c%d", i), per); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	close(stop)
	chaos.Wait()
	head := gw.Head(room)
	if head != n*per+1 {
		t.Fatalf("head = %d, want %d", head, n*per+1)
	}
	if d := drivertest.ExactlyOnce(gw.Log(room)); len(d) > 0 {
		t.Fatalf("duplicates: %v", d)
	}
	for _, c := range append(cs, seed) {
		if err := c.WaitCursor(ctxT(t, 15*time.Second), head); err != nil {
			t.Fatal(err)
		}
		closeAndCheck(t, c, gw)
	}
}
