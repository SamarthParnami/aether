package gateway

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/gen/aether/v1/aetherv1connect"
	"github.com/SamarthParnami/aether/go/internal/coord"
)

// The ephemeral relay's retry loop on fake time (testing/synctest): the jittered backoff schedule,
// its reproducibility under a seed, when it resets, that a refusal ends the attempt instead of
// retrying, and that the goroutine exits on cancel.

// scriptedEphemeral is an owner whose SubscribeEphemeral follows a script: call i (from 0) sends
// sends[i] ephemerals, then fails with code. It records the fake time of every call.
type scriptedEphemeral struct {
	aetherv1connect.UnimplementedRoomServiceHandler

	code  connect.Code
	sends map[int]int

	mu sync.Mutex
	at []time.Time
}

func (s *scriptedEphemeral) SubscribeEphemeral(
	_ context.Context, _ *connect.Request[aetherv1.SubscribeEphemeralRequest],
	stream *connect.ServerStream[aetherv1.SubscribeEphemeralResponse],
) error {
	s.mu.Lock()
	i := len(s.at)
	s.at = append(s.at, time.Now())
	s.mu.Unlock()
	for range s.sends[i] {
		if err := stream.Send(&aetherv1.SubscribeEphemeralResponse{Ephemeral: &aetherv1.Ephemeral{}}); err != nil {
			return err
		}
	}
	return connect.NewError(s.code, errors.New("scripted"))
}

func (s *scriptedEphemeral) calls() []time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.at)
}

// cancelGuard parks a relay that keeps dialing after its ctx is cancelled, so a leak shows up as a
// synctest deadlock at once instead of a loop that spins fake time forever.
type cancelGuard struct {
	aetherv1connect.RoomServiceClient
	afterCancel atomic.Int64
}

func (g *cancelGuard) SubscribeEphemeral(
	ctx context.Context, req *connect.Request[aetherv1.SubscribeEphemeralRequest],
) (*connect.ServerStreamForClient[aetherv1.SubscribeEphemeralResponse], error) {
	if ctx.Err() != nil && g.afterCancel.Add(1) > 1 {
		<-make(chan struct{})
	}
	return g.RoomServiceClient.SubscribeEphemeral(ctx, req)
}

type ephemeralRun struct {
	gaps  []time.Duration // fake time between consecutive SubscribeEphemeral calls
	calls int
	ended bool // endAttempt was called
}

// runEphemeralRelay runs one ephemeralRelay against h until h has seen want calls (or the relay
// returned), then cancels it and checks that the goroutine exits.
func runEphemeralRelay(t *testing.T, seed uint64, h *scriptedEphemeral, want int) ephemeralRun {
	t.Helper()
	var run ephemeralRun
	synctest.Test(t, func(t *testing.T) {
		httpClient, stop := serveHandler(h)
		defer stop()
		owner := &cancelGuard{RoomServiceClient: aetherv1connect.NewRoomServiceClient(httpClient, "http://owner")}
		srv := NewServer(DevAuthenticator{Header: "X"}, NewOwnerLocator(coord.NewMemory()))
		c := newConn(srv, Principal{ID: "watcher"}, nil)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var ended atomic.Bool
		done := make(chan struct{})
		go func() {
			defer close(done)
			c.ephemeralRelay(ctx, "room", owner, newAttemptJitter(newLockedRand(seed)), func() {
				ended.Store(true)
				cancel()
			})
		}()
		for deadline := time.Now().Add(5 * time.Minute); len(h.calls()) < want; {
			select {
			case <-done:
			case <-time.After(10 * time.Millisecond):
				if time.Now().After(deadline) {
					t.Fatalf("only %d SubscribeEphemeral calls in 5 min of fake time; want %d", len(h.calls()), want)
				}
				continue
			}
			break
		}
		synctest.Wait() // let the relay act on the last answer (retry sleep, or return on a refusal)
		cancel()
		synctest.Wait()
		select {
		case <-done:
		default:
			t.Fatal("ephemeralRelay did not return after its ctx was cancelled")
		}
		at := h.calls()
		for i := 1; i < len(at); i++ {
			run.gaps = append(run.gaps, at[i].Sub(at[i-1]))
		}
		run.calls, run.ended = len(at), ended.Load()
	})
	return run
}

// checkSchedule asserts each gap is the half-jittered backoff [d/2, d] for the d in want.
func checkSchedule(t *testing.T, gaps, want []time.Duration) {
	t.Helper()
	if len(gaps) < len(want) {
		t.Fatalf("gaps %v, want at least %d", gaps, len(want))
	}
	for i, d := range want {
		if g := gaps[i]; g < d/2 || g > d {
			t.Fatalf("gap %d = %v, want in [%v, %v] (gaps %v)", i, g, d/2, d, gaps)
		}
	}
}

func ms(n int) time.Duration { return time.Duration(n) * time.Millisecond }

func TestEphemeralRelayRetryBacksOffToTheCap(t *testing.T) {
	// A transport-like failure (UNAVAILABLE, not a refusal) with nothing ever received: the backoff
	// doubles from 200 ms and holds at the 5 s cap. It must not reset when SubscribeEphemeral merely
	// returns, which connect-go does before the owner has answered.
	run := runEphemeralRelay(t, 7, &scriptedEphemeral{code: connect.CodeUnavailable}, 10)
	checkSchedule(t, run.gaps, []time.Duration{ms(200), ms(400), ms(800), ms(1600), ms(3200), ms(5000), ms(5000), ms(5000), ms(5000)})
	if run.ended {
		t.Fatal("an UNAVAILABLE stream end ended the attempt; only a refusal should")
	}
}

func TestEphemeralRelayRetryIsReproducibleUnderASeed(t *testing.T) {
	a := runEphemeralRelay(t, 42, &scriptedEphemeral{code: connect.CodeUnavailable}, 8)
	b := runEphemeralRelay(t, 42, &scriptedEphemeral{code: connect.CodeUnavailable}, 8)
	if !slices.Equal(a.gaps, b.gaps) {
		t.Fatalf("same seed, different retry gaps:\n%v\n%v", a.gaps, b.gaps)
	}
	if c := runEphemeralRelay(t, 43, &scriptedEphemeral{code: connect.CodeUnavailable}, 8); slices.Equal(a.gaps, c.gaps) {
		t.Fatalf("seeds 42 and 43 drew identical gaps %v: the jitter is not drawn from the seed", a.gaps)
	}
}

func TestEphemeralRelayRetryResetsOnlyAfterAMessage(t *testing.T) {
	// Calls 0-2 fail at once; call 3 delivers one ephemeral, then fails. Only that receipt resets the
	// backoff, so the gap after call 3 is back to 200 ms and then grows again.
	run := runEphemeralRelay(t, 9, &scriptedEphemeral{code: connect.CodeUnavailable, sends: map[int]int{3: 1}}, 7)
	checkSchedule(t, run.gaps, []time.Duration{ms(200), ms(400), ms(800), ms(200), ms(400), ms(800)})
}

func TestEphemeralRelayRefusalEndsTheAttempt(t *testing.T) {
	for _, code := range []connect.Code{connect.CodeFailedPrecondition, connect.CodeResourceExhausted} {
		t.Run(code.String(), func(t *testing.T) {
			run := runEphemeralRelay(t, 1, &scriptedEphemeral{code: code}, 1)
			if !run.ended || run.calls != 1 {
				t.Fatalf("after a %v refusal: endAttempt called = %v, calls = %d; want true, 1 (no re-dial)",
					code, run.ended, run.calls)
			}
		})
	}
}
