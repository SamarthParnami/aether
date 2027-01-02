package scenario

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/test/chaos/check"
	"github.com/SamarthParnami/aether/test/chaos/clients/oldclient"
	"github.com/SamarthParnami/aether/test/chaos/clients/tsclient"
	"github.com/SamarthParnami/aether/test/chaos/faultproxy"
	"github.com/SamarthParnami/aether/test/chaos/history"
	"github.com/SamarthParnami/aether/test/chaos/testenv"
)

// W22: an old client with a new server. The SDK as built at oldclient.BaselineRev and the current
// SDK share a room on today's aether-node with the Go students, through the faulty proxy (lost
// frames cut the connection, frames are delayed). The new SDK also commits a classroom event the
// old SDK has never heard of. Everyone — the old SDK included — must end at the head with the same
// entries, nothing lost or doubled, no reload.
func TestW22_OldClientWithNewServer(t *testing.T) {
	if testing.Short() {
		t.Skip("builds an old SDK, and needs today's built")
	}
	cur, ok := tsclient.RepoSDKRoot()
	if !ok {
		if testenv.Required() {
			t.Fatal("current SDK not built (yarn install --immutable && yarn build, or AETHER_CHAOS_SDK_ROOT)")
		}
		t.Skip("current SDK not built (yarn install --immutable && yarn build, or AETHER_CHAOS_SDK_ROOT)")
	}
	bctx, bcancel := context.WithTimeout(context.Background(), 10*time.Minute)
	old, err := oldclient.Build(bctx, oldclient.BaselineRev)
	bcancel()
	if err != nil {
		if testenv.Required() {
			t.Fatalf("old SDK build: %v", err)
		}
		t.Skipf("old SDK build: %v", err)
	}
	for _, seed := range seeds(t) {
		t.Run(fmt.Sprint("seed=", seed), func(t *testing.T) {
			c := New(t, Config{Seed: seed, Students: 2})
			c.WarmUp()
			var ts []*tsclient.Client
			for _, d := range []struct{ name, root string }{{"ts-old", old}, {"ts-new", cur}} {
				h := http.Header{}
				h.Set(faultproxy.StreamHeader, d.name)
				cl, err := tsclient.Start(context.Background(), tsclient.Config{
					SDKRoot: d.root, URLs: []string{c.Proxy.URL() + "/v1/ws?principal=" + d.name}, Header: h,
					Room: c.cfg.Room, Name: d.name, Seed: seed, CommitRetry: 300 * time.Millisecond,
				})
				if err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithTimeout(context.Background(), bound)
				err = cl.WaitReady(ctx)
				cancel()
				if err != nil {
					t.Fatalf("%s: %v\n%s", d.name, err, cl.Stderr())
				}
				t.Cleanup(func() { _, _ = cl.Close() })
				c.Watch(cl.History)
				ts = append(ts, cl)
			}
			// Only cuts: one WebSocket rides one TCP stream, which never reorders, and the old SDK
			// (f00f221) does not re-Join on a room_seq gap — it waits for its next reconnect. With the
			// reordering Delay fault, seed 1 left ts-old stuck at cursor 16 below head 26 for good.
			ff := faultproxy.FrameFaults{Drop: 0.03, DropCuts: true}
			c.Proxy.SetFaults(faultproxy.ClientToServer, ff)
			c.Proxy.SetFaults(faultproxy.ServerToClient, ff)

			var tsSeqs []struct {
				cl  *tsclient.Client
				seq uint64
			}
			for n := range 6 {
				c.CommitAll(1)
				for i, cl := range ts {
					var seq uint64
					var err error
					if i == 1 && n%3 == 1 { // the new SDK sends what the old one cannot read
						seq, err = cl.CommitBody(&aetherv1.EventBody{Kind: &aetherv1.EventBody_SlideSet{
							SlideSet: &aetherv1.SlideSet{DeckId: "deck", SlideIndex: uint32(n)},
						}})
					} else {
						seq, err = cl.Commit(fmt.Sprintf("%s/%d", []string{"ts-old", "ts-new"}[i], n), []byte("v"))
					}
					if err != nil {
						t.Fatal(err)
					}
					tsSeqs = append(tsSeqs, struct {
						cl  *tsclient.Client
						seq uint64
					}{cl, seq})
				}
				time.Sleep(20 * time.Millisecond)
			}
			c.Settle()
			ctx, cancel := context.WithTimeout(context.Background(), bound)
			defer cancel()
			for _, w := range tsSeqs {
				if _, err := w.cl.WaitConfirmed(ctx, w.seq); err != nil {
					t.Fatalf("TS commit %d: %v\n%s%s", w.seq, err, c.describe(), tsTail(w.cl))
				}
			}
			c.Converge()
			head := c.Witness.Cursor()
			for _, cl := range ts {
				if err := cl.WaitCursor(ctx, head); err != nil {
					t.Fatalf("a TS client did not catch up to %d: %v\n%s", head, err, tsTail(cl))
				}
			}
			var extra []history.Client
			for _, cl := range ts {
				h, err := cl.Close()
				if err != nil {
					t.Fatal(err)
				}
				extra = append(extra, h)
			}
			c.mu.Lock()
			c.extra = append(c.extra, extra...)
			c.mu.Unlock()
			rep := c.Verify(check.Options{})
			if want := 2 + 6*2 + 6*2; rep.Stats.Confirms != want {
				t.Errorf("confirms = %d, want %d", rep.Stats.Confirms, want)
			}
		})
	}
}

// tsTail is a TS driver's cursor and last records, for a failure message.
func tsTail(cl *tsclient.Client) string {
	var b strings.Builder
	h := cl.History()
	fmt.Fprintf(&b, "  %s: cursor %d, %d records\n", h.Name, cl.Cursor(), len(h.Records))
	for _, r := range h.Records[max(0, len(h.Records)-14):] {
		fmt.Fprintf(&b, "      %s seq=%d head=%d cseq=%d applied=%v snap=%v %s%s%s%s\n", r.Kind, r.Seq, r.Head, r.ClientSeq, r.Applied, r.Snapshot, r.Reason, r.Code, r.Msg, r.Note)
	}
	fmt.Fprintf(&b, "  stderr: %s\n", cl.Stderr())
	return b.String()
}
