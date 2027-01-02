package gateway

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/fanout"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

// What pacing a slow client must not break: the room's lease, and the ephemeral tier's share of the
// stream slots. Ported from the #91 review (its R1, R6, R7 and R9).

// pacedRoom is one owner serving "room" over the in-memory transport, with backlog commits in it,
// and a gateway in front of it.
func pacedRoom(t *testing.T, backlog int) (*roomruntime.Runtime, *coord.Memory, *Server) {
	t.Helper()
	co := coord.NewMemory()
	rt := roomruntime.New(logstore.NewMemory(), fanout.NewMemory(),
		roomruntime.WithNodeID("owner"), roomruntime.WithAddr("owner"), roomruntime.WithCoordinator(co), roomruntime.WithSnapshotEvery(0)) // the whole backlog stays to be resumed from
	// Run the lease renewal loop, as a production host does, where the runtime has one: #101 adds
	// Start/Stop and moves renewal out of Tail into that loop. Asserted through an interface so this
	// compiles before #101 too; there TestLeaseHeldDuringPacedCatchUp fails, as it should. Once #101
	// is on main this becomes a plain rt.Start() / rt.Stop().
	if loop, ok := any(rt).(interface {
		Start()
		Stop()
	}); ok {
		loop.Start()
		t.Cleanup(loop.Stop)
	}
	httpClient, stop := serveInMemOwner(rt)
	t.Cleanup(stop)
	for i := 1; i <= backlog; i++ {
		if _, _, err := rt.Commit(context.Background(), "room", "presenter", uint64(i), eventBody("room", fmt.Sprint(i))); err != nil {
			t.Fatal(err)
		}
	}
	return rt, co, NewServer(DevAuthenticator{Header: "X-Aether-Principal"}, NewOwnerLocator(co, WithLocatorHTTPClient(httpClient)))
}

func joinRoomFrom(ctx context.Context, t *testing.T, c frameConn, nonce string, from uint64) {
	t.Helper()
	writePipe(ctx, t, c, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Join{Join: &aetherv1.Join{
		RoomId: "room", SessionNonce: nonce, FromSeq: from,
	}}})
}

func cursorEphemeral(i int) *aetherv1.EphemeralBody {
	return &aetherv1.EphemeralBody{Kind: &aetherv1.EphemeralBody_KvSet{KvSet: &aetherv1.KeyValueSet{Key: "cursor", Value: []byte(fmt.Sprint(i))}}}
}

// A room with no writers whose only subscriber is being paced through a long catch-up keeps its
// lease: a late joiner is admitted mid catch-up, and the lease is still held after it. Where Tail
// renews the lease from the goroutine that a paced send parks (main before #101), the lease lapses
// one TTL in and this fails; #101 moves renewal into its own per-room loop.
func TestLeaseHeldDuringPacedCatchUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		bg, stopAll := context.WithCancel(context.Background())
		defer stopAll()
		const backlog = 1000
		_, co, srv := pacedRoom(t, backlog)

		// The slow client (20 ms a frame), with the SDK's reconnect loop: cut, 100 ms, resume.
		var cursor atomic.Uint64
		cursor.Store(1)
		var cuts atomic.Int64
		var wg sync.WaitGroup
		slow, late := devPrincipal(t, "slow"), devPrincipal(t, "late")
		wg.Add(1)
		go func() {
			defer wg.Done()
			for bg.Err() == nil {
				client, server := newFramePipe()
				ctx, cancel := context.WithCancel(bg)
				done := make(chan struct{})
				go func() { defer close(done); newConn(srv, slow, server).run(ctx) }()
				data, _ := proto.Marshal(&aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Join{Join: &aetherv1.Join{
					RoomId: "room", SessionNonce: "n", FromSeq: cursor.Load(),
				}}})
				if client.WriteFrame(ctx, data) != nil {
					cancel()
					<-done
					continue
				}
				for {
					data, err := client.ReadFrame(ctx)
					if err != nil {
						break
					}
					time.Sleep(20 * time.Millisecond)
					var m aetherv1.ServerMessage
					if proto.Unmarshal(data, &m) == nil && m.GetEvent().GetRoomSeq() == cursor.Load()+1 {
						cursor.Add(1)
					}
				}
				cancel()
				_ = client.Close()
				<-done
				if bg.Err() == nil {
					cuts.Add(1)
					time.Sleep(100 * time.Millisecond)
				}
			}
		}()

		time.Sleep(15 * time.Second) // mid catch-up: 1000 frames at 20 ms is ~20 s
		_, held, err := co.Current(bg, "room", time.Now())
		t.Logf("t=15s cursor=%d cuts=%d lease held=%v err=%v", cursor.Load(), cuts.Load(), held, err)

		c2, s2 := newFramePipe()
		done2 := make(chan struct{})
		go func() { defer close(done2); newConn(srv, late, s2).run(bg) }()
		joinRoomFrom(bg, t, c2, "n2", 0)
		m := readPipe(bg, t, c2)
		lateRefused := m.GetError() != nil
		t.Logf("late joiner got: %v", m)

		time.Sleep(30 * time.Second) // well past the catch-up
		_, heldAfter, _ := co.Current(bg, "room", time.Now())
		t.Logf("t=45s cursor=%d cuts=%d lease held=%v", cursor.Load(), cuts.Load(), heldAfter)
		stopAll()
		_ = c2.Close()
		<-done2
		wg.Wait()
		if !held || lateRefused || !heldAfter {
			t.Errorf("a room with no writers lost its lease while its only reader was paced "+
				"(held at 15s=%v, late joiner refused=%v, held at 45s=%v)", held, lateRefused, heldAfter)
		}
		if cursor.Load() != backlog {
			t.Errorf("the paced client reached %d of %d", cursor.Load(), backlog)
		}
	})
}

// A 1 kHz ephemeral flood beside a paced catch-up: ephemerals drop first. They neither slow the
// durable catch-up (more than 20%) nor take more than a tenth of what the client reads.
func TestEphemeralFloodBesidePacedCatchUp(t *testing.T) {
	const backlog = 1000
	run := func(t *testing.T, flood bool) (took time.Duration, evs, ephs int) {
		synctest.Test(t, func(t *testing.T) {
			bg, stopAll := context.WithCancel(context.Background())
			defer stopAll()
			rt, _, srv := pacedRoom(t, backlog)
			client, server := newFramePipe()
			cn := newConn(srv, devPrincipal(t, "slow"), server)
			done := make(chan struct{})
			go func() { defer close(done); cn.run(bg) }()
			joinRoomFrom(bg, t, client, "n", 1)
			var fwg sync.WaitGroup
			if flood {
				fwg.Add(1)
				go func() {
					defer fwg.Done()
					tick := time.NewTicker(time.Millisecond)
					defer tick.Stop()
					for i := 0; ; i++ {
						select {
						case <-bg.Done():
							return
						case <-tick.C:
						}
						_ = rt.Broadcast(bg, "room", "other", cursorEphemeral(i))
					}
				}()
			}
			start := time.Now()
			cursor := uint64(1)
			rctx, rc := context.WithTimeout(bg, 2*time.Minute)
			defer rc()
			for cursor < backlog {
				m := readPipe(rctx, t, client)
				time.Sleep(2 * time.Millisecond)
				switch {
				case m.GetEvent() != nil:
					if m.GetEvent().GetRoomSeq() != cursor+1 {
						t.Fatalf("event %d after %d", m.GetEvent().GetRoomSeq(), cursor)
					}
					cursor++
					evs++
				case m.GetEphemeral() != nil:
					ephs++
				}
			}
			took = time.Since(start)
			stopAll()
			fwg.Wait()
			_ = client.Close()
			<-done
		})
		return took, evs, ephs
	}
	base, _, _ := run(t, false)
	fl, evs, ephs := run(t, true)
	t.Logf("catch-up without a flood %s, with a 1 kHz flood %s; %d events, %d ephemerals interleaved", base, fl, evs, ephs)
	if float64(fl) > 1.2*float64(base) {
		t.Errorf("an ephemeral flood slowed the durable catch-up from %s to %s: ephemerals are not dropping first", base, fl)
	}
	if ephs*10 > evs {
		t.Errorf("%d ephemerals interleaved into a %d-event catch-up: ephemerals took stream slots under pressure", ephs, evs)
	}
}

// Ephemerals give their slots back: after three times streamOutLimit of them, each read as it comes,
// no slot is held and an Event still goes out. A writer that kept an ephemeral's slot would wedge
// events here.
func TestEphemeralsReturnSlots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		bg, stopAll := context.WithCancel(context.Background())
		defer stopAll()
		rt, _, srv := pacedRoom(t, 1)
		client, server := newFramePipe()
		cn := newConn(srv, devPrincipal(t, "c"), server)
		done := make(chan struct{})
		go func() { defer close(done); cn.run(bg) }()
		joinRoomFrom(bg, t, client, "n", 1)
		if readPipe(bg, t, client).GetJoined() == nil {
			t.Fatal("want Joined")
		}
		synctest.Wait()
		got := 0
		for i := range 3 * streamOutLimit {
			_ = rt.Broadcast(bg, "room", "other", cursorEphemeral(i))
			synctest.Wait()
			rctx, rc := context.WithTimeout(bg, time.Second)
			data, err := client.ReadFrame(rctx)
			rc()
			if err == nil {
				var m aetherv1.ServerMessage
				_ = proto.Unmarshal(data, &m)
				if m.GetEphemeral() != nil {
					got++
				}
			}
		}
		if got != 3*streamOutLimit {
			t.Fatalf("delivered %d of %d ephemerals, each read as it came", got, 3*streamOutLimit)
		}
		synctest.Wait()
		if n := len(cn.slots); n != 0 {
			t.Fatalf("%d stream slots still held with an empty queue", n)
		}
		if _, _, err := rt.Commit(bg, "room", "presenter", 2, eventBody("k", "2")); err != nil {
			t.Fatal(err)
		}
		rctx, rc := context.WithTimeout(bg, 10*time.Second)
		defer rc()
		if ev := readPipe(rctx, t, client).GetEvent(); ev.GetRoomSeq() != 2 {
			t.Fatalf("want event 2, got %v", ev)
		}
		stopAll()
		_ = client.Close()
		<-done
	})
}

// Ephemerals queued while the client is paused through a cursor flood, then a commit burst, then
// Pings: the ephemerals and events together stay inside streamOutLimit, so the control reserve is
// still there for the Pongs. Nothing is cut, and every event arrives in order.
func TestQueuedEphemeralsThenBurstKeepReserve(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		bg, stopAll := context.WithCancel(context.Background())
		defer stopAll()
		rt, _, srv := pacedRoom(t, 1)
		client, server := newFramePipe()
		done := make(chan struct{})
		paused := devPrincipal(t, "paused")
		go func() { defer close(done); newConn(srv, paused, server).run(bg) }()
		joinRoomFrom(bg, t, client, "n", 1)
		if readPipe(bg, t, client).GetJoined() == nil {
			t.Fatal("want Joined")
		}
		synctest.Wait()
		for i := range 200 { // the client is not reading now
			_ = rt.Broadcast(bg, "room", "other", cursorEphemeral(i))
			time.Sleep(time.Millisecond)
		}
		synctest.Wait()
		for i := 2; i <= 101; i++ {
			if _, _, err := rt.Commit(bg, "room", "presenter", uint64(i), eventBody("room", fmt.Sprint(i))); err != nil {
				t.Fatal(err)
			}
		}
		synctest.Wait()
		const pings = 4
		for i := range pings {
			writePipe(bg, t, client, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Ping{Ping: &aetherv1.Ping{Id: fmt.Sprint(i)}}})
		}
		synctest.Wait()
		cursor, pongs, ephsFirst := uint64(1), 0, 0
		rctx, rc := context.WithTimeout(bg, time.Minute)
		defer rc()
		for cursor < 101 || pongs < pings {
			m := readPipe(rctx, t, client) // fails the test if the connection was cut
			switch {
			case m.GetEvent() != nil:
				if m.GetEvent().GetRoomSeq() != cursor+1 {
					t.Fatalf("event %d after %d", m.GetEvent().GetRoomSeq(), cursor)
				}
				cursor++
			case m.GetPong() != nil:
				pongs++
			case m.GetEphemeral() != nil && cursor == 1:
				ephsFirst++
			}
		}
		// Ephemerals drop first: they stop queueing at ephemeralOutLimit, so the events wait behind at
		// most that many (plus the one the writer was handing over when the client paused), not behind
		// every stream slot.
		if ephsFirst > ephemeralOutLimit+1 {
			t.Errorf("the first event waited behind %d ephemerals; ephemerals stop queueing at %d",
				ephsFirst, ephemeralOutLimit)
		}
		stopAll()
		_ = client.Close()
		<-done
	})
}
