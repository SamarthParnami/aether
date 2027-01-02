package gateway

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/ownerrpc"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

func sendLeave(t *testing.T, client *framePipe, room string) {
	t.Helper()
	writePipe(context.Background(), t, client, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Leave{Leave: &aetherv1.Leave{RoomId: room}}})
}

// backend is a connection with many rooms on it, as the server SDK has one.
type backend struct {
	*testing.T
	log    *lateLog
	rt     *roomruntime.Runtime
	owner  *linesOwner
	conn   *conn
	client *framePipe
	done   chan struct{}
}

// lateLog is a log in which one room can expire.
type lateLog struct {
	logstore.LogStore
	mu    sync.Mutex
	fresh map[string]logstore.LogStore
}

func (l *lateLog) of(room string) logstore.LogStore {
	l.mu.Lock()
	defer l.mu.Unlock()
	if fresh := l.fresh[room]; fresh != nil {
		return fresh
	}
	return l.LogStore
}

func (l *lateLog) expire(room string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.fresh = map[string]logstore.LogStore{room: logstore.NewMemory()}
}

func (l *lateLog) Append(ctx context.Context, room string, seq, epoch uint64, ev *aetherv1.Event) error {
	return l.of(room).Append(ctx, room, seq, epoch, ev)
}

func (l *lateLog) Read(ctx context.Context, room string, from uint64) ([]*aetherv1.Event, error) {
	return l.of(room).Read(ctx, room, from)
}

func (l *lateLog) Head(ctx context.Context, room string) (uint64, error) {
	return l.of(room).Head(ctx, room)
}

// linesOwner hangs on the room "slow", until it is woken, and counts the streams for signals.
type linesOwner struct {
	*ownerrpc.Server
	awake   chan struct{}
	signals atomic.Int64
}

func (o *linesOwner) hang(ctx context.Context, room string) error {
	if room != "slow" {
		return nil
	}
	select {
	case <-o.awake:
		return nil
	case <-ctx.Done():
		return connect.NewError(connect.CodeUnavailable, ctx.Err())
	}
}

func (o *linesOwner) GetSnapshot(
	ctx context.Context, req *connect.Request[aetherv1.GetSnapshotRequest],
) (*connect.Response[aetherv1.GetSnapshotResponse], error) {
	if err := o.hang(ctx, req.Msg.GetRoomId()); err != nil {
		return nil, err
	}
	return o.Server.GetSnapshot(ctx, req)
}

func (o *linesOwner) SubscribeEphemeral(
	ctx context.Context, req *connect.Request[aetherv1.SubscribeEphemeralRequest], s *connect.ServerStream[aetherv1.SubscribeEphemeralResponse],
) error {
	o.signals.Add(1)
	return o.Server.SubscribeEphemeral(ctx, req, s)
}

func withBackend(t *testing.T, test func(b *backend), opts ...ServerOption) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		co, n := coord.NewMemory(), newDSTNet()
		b := &backend{T: t, log: &lateLog{LogStore: logstore.NewMemory()}, done: make(chan struct{})}
		b.rt = newRoutedOwner(co, b.log, "owner", roomruntime.WithLeaseTTL(time.Hour), roomruntime.WithSnapshotEvery(0))
		b.owner = &linesOwner{Server: ownerrpc.NewServer(b.rt), awake: make(chan struct{})}
		stop := serveOwnerHandler(n, "owner", b.owner)
		defer stop()
		srv := NewServer(DevAuthenticator{Header: "X"}, NewOwnerLocator(co, WithLocatorHTTPClient(n.httpClient())), opts...)
		client, server := newFramePipe()
		ctx, cancel := context.WithCancel(t.Context())
		b.client, b.conn = client, newConn(srv, Principal{ID: "service:lessons", Role: RoleAdmin, Rooms: []string{AllRooms}}, server)
		go func() { defer close(b.done); b.conn.run(ctx) }()
		defer func() {
			cancel()
			<-b.done
			if left := drainConnGoroutines(t); left != 0 {
				t.Errorf("%d goroutines are left of the connection", left)
			}
		}()
		test(b)
	})
}

func (b *backend) send(m *aetherv1.ClientMessage) {
	b.Helper()
	writePipe(b.Context(), b.T, b.client, m)
}

func (b *backend) join(room string, from uint64, signals bool) {
	b.Helper()
	if _, err := b.rt.Join(b.Context(), room); err != nil { // the room has an owner: there is no placement here
		b.Fatal(err)
	}
	b.send(&aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Join{Join: &aetherv1.Join{
		RoomId: room, FromSeq: from, SessionNonce: "n", Shared: true, WithoutSignals: !signals,
	}}})
}

func (b *backend) commit(room string, seq uint64) {
	b.Helper()
	sendCommit(b.T, b.client, room, seq, room)
}

func (b *backend) read() *aetherv1.ServerMessage {
	b.Helper()
	return readWithin(b.T, b.client, time.Minute)
}

// write has somebody else write to a room.
func (b *backend) write(room string, seq uint64) {
	b.Helper()
	if _, _, err := b.rt.Commit(b.Context(), room, "ola", seq, eventBody("ola", fmt.Sprint(seq))); err != nil {
		b.Fatal(err)
	}
}

// A backend that comes back joins all its rooms at once. Every one is answered, none of the answers counts as a
// slow client, and each room then works. When they are all left, nothing stays behind.
func TestHundredsOfRoomsOnOneConnection(t *testing.T) {
	const rooms = 500
	withBackend(t, func(b *backend) {
		name := func(n int) string { return fmt.Sprint("room-", n) }
		for n := range rooms {
			b.join(name(n), 0, false) // and nothing is read meanwhile
		}
		id, joined := "", map[string]bool{}
		for len(joined) < rooms {
			j := b.read().GetJoined()
			if j == nil || joined[j.GetRoomId()] || (id != "" && j.GetClientId() != id) {
				t.Fatalf("after %d rooms: %v (as %s)", len(joined), j, id)
			}
			id, joined[j.GetRoomId()] = j.GetClientId(), true
		}
		for n := range rooms {
			b.commit(name(n), uint64(n+1)) // one counter for the whole connection
		}
		acked := map[string]bool{}
		for len(acked) < rooms {
			ev := b.read().GetEvent()
			if ev.GetOriginClientId() != id || name(int(ev.GetOriginClientSeq())-1) != ev.GetRoomId() || ev.GetRoomSeq() != 1 {
				t.Fatalf("after %d writes: %v", len(acked), ev)
			}
			acked[ev.GetRoomId()] = true
		}
		if got := b.owner.signals.Load(); got != 0 {
			t.Errorf("%d streams for signals, which nobody asked for", got)
		}
		for n := range rooms {
			sendLeave(t, b.client, name(n))
		}
		synctest.Wait()
		b.conn.mu.Lock()
		defer b.conn.mu.Unlock()
		if len(b.conn.lines) != 0 || b.conn.rooms != 0 || b.conn.queued != 0 || b.conn.queuedBytes != 0 {
			t.Errorf("after the last Leave: %d lines, %d rooms, %d frames of %d bytes", len(b.conn.lines), b.conn.rooms, b.conn.queued, b.conn.queuedBytes)
		}
	})
}

// A room whose owner hangs holds up itself and no other room, neither their joins nor their writes.
func TestARoomThatHangsHoldsUpNoOther(t *testing.T) {
	withBackend(t, func(b *backend) {
		start := time.Now()
		b.join("slow", 0, false)
		b.commit("slow", 1) // has to wait for the Join
		b.join("a", 0, false)
		if j := b.read().GetJoined(); j.GetRoomId() != "a" {
			t.Fatalf("got %v, want a to be joined", j)
		}
		b.commit("a", 2)
		if ev := b.read().GetEvent(); ev.GetRoomId() != "a" || time.Since(start) != 0 {
			t.Fatalf("got %v after %v, want the write at once", ev, time.Since(start))
		}
		time.Sleep(time.Second)
		close(b.owner.awake)
		if j := b.read().GetJoined(); j.GetRoomId() != "slow" {
			t.Fatalf("got %v, want the slow room to be joined", j)
		}
		if ev := b.read().GetEvent(); ev.GetRoomId() != "slow" || ev.GetOriginClientSeq() != 1 {
			t.Fatalf("got %v, want the write that waited for its Join", ev)
		}
	})
}

// One room has a long backlog to catch up with. The others get theirs in between, and not after it.
func TestALongBacklogDoesNotHoldUpOtherRooms(t *testing.T) {
	const backlog = 2000
	withBackend(t, func(b *backend) {
		for seq := range uint64(backlog) {
			b.write("long", seq+1)
		}
		b.join("short", 0, false)
		b.read()
		b.join("long", 1, false)
		synctest.Wait() // the queue is full of it
		b.write("short", 1)
		for n := 0; ; n++ {
			if ev := b.read().GetEvent(); ev.GetRoomId() == "short" {
				if n > 2*outQueue {
					t.Fatalf("the short room's event came after %d of the long one", n)
				}
				return
			}
		}
	})
}

// What would close the connection of a single room ends only that room on a shared one: when it started over, and
// when the client was removed from it. The others notice nothing.
func TestWhatEndsOneRoomLeavesTheOthersAlone(t *testing.T) {
	remove := func(b *backend, removed bool, seq uint64) {
		b.Helper()
		body := &aetherv1.EventBody{Kind: &aetherv1.EventBody_RemovalSet{RemovalSet: &aetherv1.RemovalSet{ParticipantId: "service:lessons", Removed: removed}}}
		if _, _, err := b.rt.Commit(b.Context(), "a", "admin", seq, body); err != nil {
			b.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name   string
		end    func(b *backend)
		reason aetherv1.ErrorReason
		again  func(b *backend, m *aetherv1.ServerMessage) bool // whether this is the right answer to the next Join
	}{
		{"it started over", func(b *backend) {
			b.log.expire("a")
			_, _, _ = b.rt.Commit(b.Context(), "a", "eve", 1, eventBody("k", "new")) // a conflict: the owner finds out
			if _, _, err := b.rt.Commit(b.Context(), "a", "eve", 1, eventBody("k", "new")); err != nil {
				b.Fatal(err)
			}
		}, aetherv1.ErrorReason_ERROR_REASON_JOIN_AGAIN, func(_ *backend, m *aetherv1.ServerMessage) bool {
			return m.GetJoined().GetSnapshot().GetRoomSeq() == 1
		}},
		{"the client was removed", func(b *backend) { remove(b, true, 1) }, aetherv1.ErrorReason_ERROR_REASON_REMOVED, func(_ *backend, m *aetherv1.ServerMessage) bool {
			return m.GetError().GetReason() == aetherv1.ErrorReason_ERROR_REASON_REMOVED && m.GetError().GetRoomId() == "a"
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			withBackend(t, func(b *backend) {
				for _, room := range []string{"a", "b"} {
					for seq := range uint64(3) {
						b.write(room, seq+1)
					}
					b.join(room, 0, false)
					b.read()
				}
				tc.end(b)
				var e *aetherv1.Error
				for e == nil { // a room that started over is FROZEN first
					m := b.read()
					if e = m.GetError(); e == nil && m.GetRoomStatus().GetRoomId() != "a" {
						t.Fatalf("got %v", m)
					}
				}
				if e.GetRoomId() != "a" || e.GetReason() != tc.reason {
					t.Fatalf("got %v, want the end of room a with %v", e, tc.reason)
				}
				b.commit("a", 1)
				if n := b.read().GetNack(); n.GetReason() != aetherv1.NackReason_NACK_REASON_NOT_JOINED {
					t.Fatalf("a write to it = %v, want NOT_JOINED", n)
				}
				b.commit("b", 2)
				if ev := b.read().GetEvent(); ev.GetRoomId() != "b" || ev.GetRoomSeq() != 4 {
					t.Fatalf("a write to the other room = %v", ev)
				}
				b.join("a", 3, false)
				if m := b.read(); !tc.again(b, m) {
					t.Fatalf("joining again = %v", m)
				}
			})
		})
	}
}

// A room gets signals or none, as its Join asked.
func TestSignalsAreForThoseWhoAskedForThem(t *testing.T) {
	withBackend(t, func(b *backend) {
		for _, room := range []string{"with", "without"} {
			b.join(room, 0, room == "with")
			b.read()
		}
		synctest.Wait()
		if got := b.owner.signals.Load(); got != 1 {
			t.Fatalf("%d streams for signals, want 1", got)
		}
		for _, room := range []string{"without", "with"} {
			if err := b.rt.Broadcast(t.Context(), room, "ola", ephemeral("cursor", "1")); err != nil {
				t.Fatal(err)
			}
		}
		if e := b.read().GetEphemeral(); e.GetRoomId() != "with" {
			t.Fatalf("got %v, want the signal of the room that asked", e)
		}
		drainSendBroadcast(t, b.client, "without", "2") // it may still send them
		assertNoPendingFrame(t, b.client)
	})
}

// There is a limit to the rooms of a connection. One that is left makes place for another.
func TestTheRoomsOfAConnectionHaveALimit(t *testing.T) {
	withBackend(t, func(b *backend) {
		b.join("first", 0, false)
		b.read()
		b.conn.mu.Lock()
		b.conn.rooms += maxRooms - 2 // as if they were there
		b.conn.mu.Unlock()
		b.join("last", 0, false)
		if j := b.read().GetJoined(); j.GetRoomId() != "last" {
			t.Fatalf("the last room that fits = %v", j)
		}
		b.join("too many", 0, false)
		if e := b.read().GetError(); e.GetCode() != "INVALID" || e.GetRoomId() != "too many" {
			t.Fatalf("one room more = %v, want INVALID", e)
		}
		b.join("first", 0, false) // it has its place already
		if j := b.read().GetJoined(); j.GetRoomId() != "first" {
			t.Fatalf("joining a room again = %v", j)
		}
		sendLeave(t, b.client, "first")
		synctest.Wait()
		b.join("too many", 0, false)
		if j := b.read().GetJoined(); j.GetRoomId() != "too many" {
			t.Fatalf("once another was left = %v", j)
		}
	})
}

// A room that is joined again has one relay and not two, and what is left of the one before cannot end it. A room
// that is left, or could not be joined, leaves nothing behind.
func TestOneRoomHasOneSeat(t *testing.T) {
	withBackend(t, func(b *backend) {
		left := func(rooms int, lines ...string) {
			b.Helper()
			synctest.Wait()
			b.conn.mu.Lock()
			defer b.conn.mu.Unlock()
			if got := slices.Sorted(maps.Keys(b.conn.lines)); b.conn.rooms != rooms || !slices.Equal(got, lines) {
				b.Fatalf("%d rooms and the lines %q, want %d and %q", b.conn.rooms, got, rooms, lines)
			}
		}
		b.join("b", 0, false)
		b.read()
		b.join("a", 0, false)
		b.read()
		synctest.Wait()
		b.conn.mu.Lock()
		before := b.conn.lines["a"].seat
		b.conn.mu.Unlock()
		b.join("a", 0, false)
		b.read()
		b.conn.unseat("a", before) // as its relay does when it ends
		left(2, "a", "b")

		b.write("a", 1)
		b.commit("b", 1)
		rooms := []string{b.read().GetEvent().GetRoomId(), b.read().GetEvent().GetRoomId()}
		slices.Sort(rooms)
		if !slices.Equal(rooms, []string{"a", "b"}) {
			b.Fatalf("one event in each room came as %q", rooms)
		}

		sendLeave(t, b.client, "a")
		left(1, "b")
		b.write("a", 2)
		b.commit("b", 2)
		if ev := b.read().GetEvent(); ev.GetRoomId() != "b" {
			b.Fatalf("after room a was left, this came: %v", ev)
		}

		// It has no owner, and nobody who would take it.
		b.send(&aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Join{Join: &aetherv1.Join{RoomId: "nobody's", SessionNonce: "n", Shared: true}}})
		if e := b.read().GetError(); e.GetRoomId() != "nobody's" {
			b.Fatalf("joining it = %v", e)
		}
		left(1, "b")
		b.conn.mu.Lock()
		seat := b.conn.lines["b"].seat
		b.conn.mu.Unlock()
		b.conn.unseat("b", seat) // when no frame of the room is being served
		left(0)
	})
}

// The first Joins of a connection decide its client_id together. Another nonce is refused, in its room only.
func TestAllRoomsOfAConnectionHaveOneNonce(t *testing.T) {
	withBackend(t, func(b *backend) {
		b.join("a", 0, false)
		b.read()
		b.send(&aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Join{Join: &aetherv1.Join{RoomId: "b", SessionNonce: "another", Shared: true}}})
		if e := b.read().GetError(); e.GetCode() != "INVALID" || e.GetRoomId() != "b" {
			t.Fatalf("another nonce = %v, want INVALID for room b", e)
		}
		b.commit("a", 1)
		if ev := b.read().GetEvent(); ev.GetRoomId() != "a" {
			t.Fatalf("got %v", ev)
		}
	})
}

// slowDoor decides by the token's rooms, and takes its time over one room.
type slowDoor struct{ came, open chan struct{} }

func (d *slowDoor) Authorize(ctx context.Context, p Principal, room string, _ Action, _ proto.Message) error {
	if room == "physics" && p.ExpiresAt.Minute() == 1 { // on the first token only
		d.came <- struct{}{}
		<-d.open
	}
	if !p.MayAccess(room) {
		return ErrForbidden
	}
	return ctx.Err()
}

// A Refresh comes while a room is being joined. Whatever comes first, nobody ends up in a room that the token
// they then have does not open.
func TestARefreshWhileARoomIsBeingJoined(t *testing.T) {
	door := &slowDoor{}
	tokens := func(start time.Time) tokenBook {
		door.came, door.open = make(chan struct{}), make(chan struct{}) // of this bubble
		return tokenBook{
			"first":   asha(RoleTutor, start.Truncate(time.Hour).Add(time.Hour+time.Minute), "maths-7b", "physics"),
			"without": asha(RoleTutor, start.Truncate(time.Hour).Add(2*time.Hour), "maths-7b"),
			"with":    asha(RoleTutor, start.Truncate(time.Hour).Add(2*time.Hour), "maths-7b", "physics"),
		}
	}
	for _, tc := range []struct {
		token string
		join  string // the code, "" for Joined
	}{{"without", codePermissionDenied}, {"with", ""}} {
		t.Run("the room is still at the door, the new token is "+tc.token, func(t *testing.T) {
			inRefreshScene(t, tokens, func(s *refreshScene) {
				s.join("maths-7b")
				joinRoom(s.ctx, s.T, s.client, "physics", "nonce")
				<-door.came
				if r := s.refresh(tc.token); r.GetRefusal() != accepted {
					t.Fatalf("the refresh = %v", r)
				}
				close(door.open)
				m := s.until(func(m *aetherv1.ServerMessage) bool { return m.GetJoined() != nil || m.GetError() != nil })
				if got := m.GetError().GetCode(); got != tc.join {
					t.Fatalf("the Join = %v, want the code %q", m, tc.join)
				}
			}, WithAuthorizer(door))
		})
	}
	t.Run("the room is let in, and not answered yet", func(t *testing.T) {
		inRefreshScene(t, func(start time.Time) tokenBook {
			return tokens(start)
		}, func(s *refreshScene) {
			s.join("maths-7b")
			// As a Join leaves it that waits for the room's owner.
			s.conn.mu.Lock()
			s.conn.lines["physics"] = &line{serving: true, joining: true}
			s.conn.rooms++
			s.conn.mu.Unlock()
			if r := s.refresh("without"); r.GetRefusal() != aetherv1.RefreshRefusal_REFRESH_REFUSAL_NO_ACCESS {
				t.Fatalf("the refresh = %v, want NO_ACCESS", r)
			}
			if r := s.refresh("with"); r.GetRefusal() != accepted {
				t.Fatalf("the refresh = %v", r)
			}
		}, WithAuthorizer(door))
	})
}
