package oldclient_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/test/chaos/clients/goclient"
	"github.com/SamarthParnami/aether/test/chaos/clients/oldclient"
	"github.com/SamarthParnami/aether/test/chaos/clients/tsclient"
	"github.com/SamarthParnami/aether/test/chaos/history"
	"github.com/SamarthParnami/aether/test/chaos/internal/drivertest"
	"github.com/SamarthParnami/aether/test/chaos/internal/fakegw"
	"github.com/SamarthParnami/aether/test/chaos/testenv"
)

const room = "room-1"

func unavailable(t *testing.T, why string) {
	t.Helper()
	if testenv.Required() {
		t.Fatal(why)
	}
	t.Skip(why)
}

// oldSDK builds (or reuses the cached build of) the baseline SDK revision.
func oldSDK(t *testing.T) string {
	t.Helper()
	if testing.Short() {
		t.Skip("building an old SDK revision is slow; skipped under -short")
	}
	for _, bin := range []string{"git", "node", "yarn", "buf"} {
		if _, err := exec.LookPath(bin); err != nil {
			unavailable(t, bin+" is not on PATH")
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	began := time.Now()
	root, err := oldclient.Build(ctx, oldclient.BaselineRev)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("old SDK %s at %s (ready in %v)", oldclient.BaselineRev, root, time.Since(began).Round(time.Millisecond))
	if !tsclient.Built(root) {
		t.Fatalf("Build returned %s, which is not a built SDK root", root)
	}
	return root
}

func TestBuildIsCachedAndComplete(t *testing.T) {
	root := oldSDK(t)
	marker, err := os.ReadFile(filepath.Join(root, ".aether-sdk-complete"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(string(marker), "rev ") {
		t.Fatalf("marker %q", marker)
	}
	began := time.Now()
	again, err := oldclient.Build(context.Background(), oldclient.BaselineRev)
	if err != nil || again != root {
		t.Fatalf("second Build = %q, %v; want the cached %q", again, err, root)
	}
	if took := time.Since(began); took > 5*time.Second {
		t.Fatalf("cached Build took %v; it rebuilt", took)
	}
}

func TestUnknownRevisionFails(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		unavailable(t, "git is not on PATH")
	}
	if _, err := oldclient.Build(context.Background(), "0000000000000000000000000000000000000bad"); err == nil {
		t.Fatal("Build of a nonexistent revision succeeded")
	}
}

// Old SDK + current SDK + Go driver in one room, through gateway crashes: all converge on the log,
// exactly-once, every commit confirmed.
func TestMixedClientsConverge(t *testing.T) {
	old := oldSDK(t)
	cur, ok := tsclient.RepoSDKRoot()
	if !ok {
		unavailable(t, "current SDK not built (yarn install --immutable && yarn build)")
	}
	gw := fakegw.New(fakegw.Options{})
	url := gw.Start()
	t.Cleanup(gw.Close)

	seed := goclient.New(goclient.Config{
		URLs: []string{url}, Header: http.Header{fakegw.DefaultPrincipalHeader: {"seed"}},
		Room: room, Name: "go-seed", Rand: rand.New(rand.NewPCG(9, 9)), CommitRetry: 100 * time.Millisecond,
	})
	seed.Start(context.Background())
	sctx, scancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer scancel()
	if _, err := seed.WaitConfirmed(sctx, seed.Commit(drivertest.KV("seed", "x"))); err != nil {
		t.Fatal(err)
	}

	type driver struct {
		name   string
		commit func(i int) error
		close  func() (history.Client, error)
		cursor func(ctx context.Context, seq uint64) error
	}
	var drivers []driver
	for i, root := range map[string]string{"ts-old": old, "ts-new": cur} {
		c, err := tsclient.Start(context.Background(), tsclient.Config{
			SDKRoot: root, URLs: []string{url}, Header: http.Header{fakegw.DefaultPrincipalHeader: {i}},
			Room: room, Name: i, Seed: uint64(len(i)), CommitRetry: 200 * time.Millisecond,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _, _ = c.Close() })
		// Start-up speed is not under test: a cold node start took 11.5s at load ~100.
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		if err := c.WaitReady(ctx); err != nil {
			cancel()
			t.Fatal(err)
		}
		cancel()
		drivers = append(drivers, driver{
			name: i,
			commit: func(n int) error {
				ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
				defer cancel()
				var seq uint64
				var err error
				if i == "ts-new" && n%3 == 1 {
					// A classroom event the old SDK has never heard of: it must skip it (no reducer
					// for it) and still converge on everything else.
					seq, err = c.CommitBody(&aetherv1.EventBody{Kind: &aetherv1.EventBody_SlideSet{
						SlideSet: &aetherv1.SlideSet{DeckId: "deck", SlideIndex: uint32(n)},
					}})
				} else {
					seq, err = c.Commit(fmt.Sprintf("%s-%d", i, n%3), fmt.Appendf(nil, "v%d", n))
				}
				if err != nil {
					return err
				}
				_, err = c.WaitConfirmed(ctx, seq)
				return err
			},
			close:  c.Close,
			cursor: c.WaitCursor,
		})
	}
	g := goclient.New(goclient.Config{
		URLs: []string{url}, Header: http.Header{fakegw.DefaultPrincipalHeader: {"go"}},
		Room: room, Name: "go", Rand: rand.New(rand.NewPCG(5, 5)), CommitRetry: 100 * time.Millisecond,
	})
	g.Start(context.Background())
	drivers = append(drivers, driver{
		name: "go",
		commit: func(n int) error {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			_, err := g.WaitConfirmed(ctx, g.Commit(drivertest.KV(fmt.Sprintf("go-%d", n%3), fmt.Sprintf("v%d", n))))
			return err
		},
		close:  func() (history.Client, error) { return g.Close(), nil },
		cursor: g.WaitCursor,
	})

	stop := make(chan struct{})
	var chaos sync.WaitGroup
	chaos.Go(func() {
		for {
			select {
			case <-stop:
				return
			case <-time.After(200 * time.Millisecond):
				gw.DropAll()
			}
		}
	})
	const per = 8
	var wg sync.WaitGroup
	for _, d := range drivers {
		wg.Go(func() {
			for n := range per {
				if err := d.commit(n); err != nil {
					t.Errorf("%s commit %d: %v", d.name, n, err)
					return
				}
			}
		})
	}
	wg.Wait()
	close(stop)
	chaos.Wait()

	head := gw.Head(room)
	if want := uint64(len(drivers)*per + 1); head != want {
		t.Fatalf("head = %d, want %d", head, want)
	}
	log := gw.Log(room)
	if d := drivertest.ExactlyOnce(log); len(d) > 0 {
		t.Fatalf("duplicates: %v", d)
	}
	for _, d := range drivers {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		err := d.cursor(ctx, head)
		cancel()
		if err != nil {
			t.Fatalf("%s: %v", d.name, err)
		}
		h, err := d.close()
		if err != nil {
			t.Fatal(err)
		}
		drivertest.Check(t, h, log)
		if got := drivertest.Count(h, history.Confirm); got != per {
			t.Fatalf("%s confirmed %d, want %d", d.name, got, per)
		}
		final := h.Records[len(h.Records)-1]
		switch d.name {
		case "ts-old":
			if final.RoomState != nil {
				t.Fatalf("the old SDK has no classroom reducer, yet its final record carries rs")
			}
		case "ts-new":
			var rs aetherv1.RoomState
			if err := proto.Unmarshal(final.RoomState, &rs); err != nil {
				t.Fatalf("ts-new final rs: %v", err)
			}
			if got, want := rs.GetSlide().GetSlideIndex(), uint32(7); got != want || rs.GetSlide().GetDeckId() != "deck" {
				t.Fatalf("ts-new final slide = %v, want deck/%d", rs.GetSlide(), want)
			}
			if len(rs.GetEntries()) != len(final.State) {
				t.Fatalf("ts-new rs entries %d != state %d", len(rs.GetEntries()), len(final.State))
			}
		}
	}
	drivertest.Check(t, seed.Close(), log)
}
