package gateway

import (
	"bytes"
	"context"
	"errors"
	"log"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
)

// tokenBook is an Authenticator that takes the tokens it was given, each for a Principal or an error.
type tokenBook map[string]any

// slowToken is good, and the check takes a while.
type slowToken struct{ Principal }

func (b tokenBook) Authenticate(ctx context.Context, r *http.Request) (Principal, error) {
	return b.Verify(ctx, r.Header.Get("X-Token"))
}

func (b tokenBook) Verify(ctx context.Context, token string) (Principal, error) {
	switch v := b[token].(type) {
	case Principal:
		return v, nil
	case slowToken:
		time.Sleep(time.Second)
		return v.Principal, nil
	case error:
		return Principal{}, v
	case time.Duration: // a check that takes that long
		select {
		case <-time.After(v):
			return Principal{}, ErrUnauthenticated
		case <-ctx.Done():
			return Principal{}, ctx.Err()
		}
	}
	return Principal{}, ErrUnauthenticated
}

// refreshScene is asha in maths-7b, on a token that lasts a minute. Time stands still but for Sleep.
type refreshScene struct {
	*testing.T
	ctx    context.Context
	srv    *Server
	conn   *conn
	client *framePipe
	closed chan closeSeen
	start  time.Time
	counts []aetherv1.RefreshRefusal
}

func asha(role string, ends time.Time, rooms ...string) Principal {
	return Principal{ID: "asha", Role: role, Rooms: rooms, ExpiresAt: ends}
}

func inRefreshScene(t *testing.T, tokens func(start time.Time) tokenBook, test func(s *refreshScene), opts ...ServerOption) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		c, _ := newDSTCluster(1, 1, 0)
		defer c.stopAll()
		c.owners[0].Start() // it keeps the rooms while time runs
		defer c.owners[0].Stop()
		for _, room := range []string{"maths-7b", "physics"} {
			if _, err := c.owners[0].Join(t.Context(), room); err != nil {
				t.Fatal(err)
			}
		}
		s := &refreshScene{T: t, start: time.Now(), closed: make(chan closeSeen, 1)}
		ctx, cancel := context.WithCancel(t.Context())
		s.ctx = ctx
		book := tokens(s.start)
		opts := append([]ServerOption{WithObserver(Observer{TokenRefresh: func(r aetherv1.RefreshRefusal) { s.counts = append(s.counts, r) }})}, opts...)
		s.srv = NewServer(book, NewOwnerLocator(c.co, WithLocatorHTTPClient(c.net.httpClient())), opts...)
		first, err := book.Verify(ctx, "first")
		if err != nil {
			t.Fatal(err)
		}
		client, server := newFramePipe()
		s.client = client
		s.conn = newConn(s.srv, first, &closePipe{framePipe: server, closed: s.closed})
		done := make(chan struct{})
		go func() { defer close(done); s.conn.run(ctx) }()
		defer func() { cancel(); <-done }()
		test(s)
	})
}

func (s *refreshScene) join(room string) *aetherv1.Joined {
	s.Helper()
	joinRoom(s.ctx, s.T, s.client, room, "nonce")
	return s.until(func(m *aetherv1.ServerMessage) bool { return m.GetJoined() != nil }).GetJoined()
}

func (s *refreshScene) until(want func(*aetherv1.ServerMessage) bool) *aetherv1.ServerMessage {
	s.Helper()
	for {
		m := readPipe(s.ctx, s.T, s.client)
		if want(m) {
			return m
		}
		if m.GetError() != nil {
			s.Fatalf("the server says %v", m)
		}
	}
}

func refreshMsg(token string) *aetherv1.ClientMessage {
	return &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Refresh{Refresh: &aetherv1.Refresh{Token: token}}}
}

func (s *refreshScene) refresh(token string) *aetherv1.Refreshed {
	s.Helper()
	writePipe(s.ctx, s.T, s.client, refreshMsg(token))
	return s.until(func(m *aetherv1.ServerMessage) bool { return m.GetRefreshed() != nil }).GetRefreshed()
}

// commit writes as asha and returns what came back: her own event, or the reason why not.
func (s *refreshScene) commit(room string, seq uint64) aetherv1.NackReason {
	s.Helper()
	writeCommit(s.ctx, s.T, s.client, room, seq)
	return s.until(func(m *aetherv1.ServerMessage) bool {
		return m.GetNack() != nil || m.GetEvent().GetOriginClientSeq() == seq
	}).GetNack().GetReason()
}

// stillOpen fails if the server has closed the connection by now.
func (s *refreshScene) stillOpen() {
	s.Helper()
	synctest.Wait()
	select {
	case c := <-s.closed:
		s.Fatalf("closed %v after the start with %d %q", time.Since(s.start), c.code, c.reason)
	default:
	}
}

// closesAt fails unless the server closes the connection at just that time, and not before.
func (s *refreshScene) closesAt(after time.Duration, reason string) {
	s.Helper()
	time.Sleep(after - time.Since(s.start) - time.Nanosecond)
	s.stillOpen()
	time.Sleep(time.Nanosecond)
	synctest.Wait()
	select {
	case c := <-s.closed:
		if c.code != CloseTokenExpired || c.reason != reason {
			s.Fatalf("closed with %d %q, want 4401 %q", c.code, c.reason, reason)
		}
	default:
		s.Fatalf("still open %v after the start", after)
	}
}

const accepted = aetherv1.RefreshRefusal_REFRESH_REFUSAL_UNSPECIFIED

// The point of it all: the same connection goes on past the end of the token it was opened with, and
// ends with the new one.
func TestRefreshOutlivesTheFirstToken(t *testing.T) {
	inRefreshScene(t, func(start time.Time) tokenBook {
		return tokenBook{
			"first":  asha(RoleTutor, start.Add(time.Minute), "maths-7b"),
			"second": asha(RoleTutor, start.Add(10*time.Minute+700*time.Millisecond), "maths-7b"),
			"third":  asha(RoleTutor, start.Add(20*time.Minute), "maths-7b"),
		}
	}, func(s *refreshScene) {
		if j := s.join("maths-7b"); j.GetTokenExpiresInSeconds() != 60 {
			t.Fatalf("Joined says %d s, want 60", j.GetTokenExpiresInSeconds())
		}
		id := s.conn.clientID
		time.Sleep(45 * time.Second)
		if r := s.refresh("second"); r.GetRefusal() != accepted || r.GetTokenExpiresInSeconds() != 555 {
			t.Fatalf("at 45 s: %v, want accepted and 555 s left (rounded down)", r)
		}
		time.Sleep(5 * time.Minute)
		if why := s.commit("maths-7b", 1); why != 0 || s.conn.clientID != id {
			t.Fatalf("a write after the first token ended: %v, as client %q (was %q)", why, s.conn.clientID, id)
		}
		if r := s.refresh("third"); r.GetRefusal() != accepted {
			t.Fatalf("a second refresh: %v", r)
		}
		s.closesAt(20*time.Minute, CloseTokenExpiredReason)
		if !slices.Equal(s.counts, []aetherv1.RefreshRefusal{accepted, accepted}) {
			t.Fatalf("the observer heard %v", s.counts)
		}
	})
}

// Whatever is wrong with the new token, the old one goes on as if nobody had asked.
func TestARefusedRefreshChangesNothing(t *testing.T) {
	later := func(start time.Time) time.Time { return start.Add(time.Hour) }
	for name, tc := range map[string]struct {
		next func(start time.Time) any
		want aetherv1.RefreshRefusal
	}{
		"not a token":       {func(time.Time) any { return nil }, aetherv1.RefreshRefusal_REFRESH_REFUSAL_INVALID_TOKEN},
		"another person":    {func(s time.Time) any { p := asha(RoleTutor, later(s), "maths-7b"); p.ID = "bilal"; return p }, aetherv1.RefreshRefusal_REFRESH_REFUSAL_OTHER_PERSON},
		"a room is missing": {func(s time.Time) any { return asha(RoleTutor, later(s), "maths-7b", "chess") }, aetherv1.RefreshRefusal_REFRESH_REFUSAL_NO_ACCESS},
		"no rooms at all":   {func(s time.Time) any { return asha(RoleTutor, later(s)) }, aetherv1.RefreshRefusal_REFRESH_REFUSAL_NO_ACCESS},
		"cannot tell":       {func(time.Time) any { return errors.New("the key service is down") }, aetherv1.RefreshRefusal_REFRESH_REFUSAL_UNAVAILABLE},
		"takes too long":    {func(time.Time) any { return 30 * time.Second }, aetherv1.RefreshRefusal_REFRESH_REFUSAL_UNAVAILABLE},
	} {
		t.Run(name, func(t *testing.T) {
			inRefreshScene(t, func(start time.Time) tokenBook {
				return tokenBook{"first": asha(RoleStudent, start.Add(time.Minute), "maths-7b", "physics"), "next": tc.next(start)}
			}, func(s *refreshScene) {
				s.join("maths-7b")
				s.join("physics")
				before := s.conn.who()
				time.Sleep(20 * time.Second)
				r := s.refresh("next")
				if left := 60 - int(time.Since(s.start)/time.Second); r.GetRefusal() != tc.want || int(r.GetTokenExpiresInSeconds()) != left {
					t.Fatalf("%v, want %v and %d s left of the old token", r, tc.want, left)
				}
				if s.conn.who() != before {
					t.Fatalf("the connection now is %+v", s.conn.who())
				}
				if why := s.commit("physics", 1); why != 0 {
					t.Fatalf("a write under the old token: %v", why)
				}
				if !slices.Equal(s.counts, []aetherv1.RefreshRefusal{tc.want}) {
					t.Fatalf("the observer heard %v", s.counts)
				}
				s.closesAt(time.Minute, CloseTokenExpiredReason)
			})
		})
	}
}

// onlyTutorsWrite is the kind of rule that a role decides.
type onlyTutorsWrite struct{}

func (onlyTutorsWrite) Authorize(_ context.Context, p Principal, room string, a Action, _ proto.Message) error {
	if !p.MayAccess(room) || (a == ActionCommit && p.Role != RoleTutor) {
		return ErrForbidden
	}
	return nil
}

// The new token's role and rooms count from then on, for what comes after it and for nothing before it.
func TestRefreshBringsTheNewRoleAndRooms(t *testing.T) {
	inRefreshScene(t, func(start time.Time) tokenBook {
		return tokenBook{
			"first":   asha(RoleStudent, start.Add(time.Minute), "maths-7b"),
			"tutor":   slowToken{asha(RoleTutor, start.Add(time.Hour), "maths-7b", "physics")},
			"student": asha(RoleStudent, start.Add(time.Hour), "maths-7b", "physics"),
		}
	}, func(s *refreshScene) {
		s.join("maths-7b")
		for seq, token := range []string{"", "tutor", "student"} { // all at once, so that the order decides
			if token != "" {
				writePipe(s.ctx, t, s.client, refreshMsg(token))
			}
			writeCommit(s.ctx, t, s.client, "maths-7b", uint64(seq+1))
		}
		var got []uint64 // who wrote, by client_seq; refused ones count from 100
		for len(got) < 3 {
			switch m := readPipe(s.ctx, t, s.client); {
			case m.GetNack().GetReason() == aetherv1.NackReason_NACK_REASON_PERMISSION_DENIED:
				got = append(got, 100+m.GetNack().GetClientSeq())
			case m.GetEvent() != nil:
				got = append(got, m.GetEvent().GetOriginClientSeq())
			}
		}
		slices.Sort(got)
		if !slices.Equal(got, []uint64{2, 101, 103}) {
			t.Fatalf("got %v, want write 2 alone to count (refused ones are shown as 100+)", got)
		}
		if j := s.join("physics"); j.GetTokenExpiresInSeconds() != 3599 {
			t.Fatalf("a room of the new token: %v", j)
		}
	}, WithAuthorizer(onlyTutorsWrite{}))
}

// A leak closes the connections that the leaked secret vouches for now, whatever they were opened with.
func TestALeakGoesByTheTokenThatCounts(t *testing.T) {
	old, next := make(chan struct{}), make(chan struct{})
	inRefreshScene(t, func(start time.Time) tokenBook {
		old, next = make(chan struct{}), make(chan struct{}) // of this bubble
		first, second := asha(RoleTutor, start.Add(time.Hour), "maths-7b"), asha(RoleTutor, start.Add(time.Hour), "maths-7b")
		first.Revoked, second.Revoked = old, next
		return tokenBook{"first": first, "second": second}
	}, func(s *refreshScene) {
		s.join("maths-7b")
		close(old)
		synctest.Wait() // it now waits for its turn to be closed, somewhere in the next minute
		if r := s.refresh("second"); r.GetRefusal() != accepted {
			t.Fatal(r)
		}
		time.Sleep(10 * time.Minute)
		s.stillOpen()
		close(next)
		time.Sleep(DefaultRevokeSpread)
		synctest.Wait()
		if c := <-s.closed; c.reason != CloseTokenRevokedReason {
			t.Fatalf("closed with %q", c.reason)
		}
	})
}

// The old token can end in the very moment in which the new one takes its place.
func TestTheOldEndDoesNotCloseARefreshedConnection(t *testing.T) {
	inRefreshScene(t, func(start time.Time) tokenBook {
		return tokenBook{"first": asha(RoleTutor, start.Add(time.Minute), "maths-7b")}
	}, func(s *refreshScene) {
		s.join("maths-7b")
		next := asha(RoleTutor, s.start.Add(2*time.Minute), "maths-7b")
		s.conn.principal.Store(&next) // as refresh does, just before it tells closeWithCredential
		s.closesAt(2*time.Minute, CloseTokenExpiredReason)
	})
}

// A token without an end has nothing to refresh, and the client is told so. One that does it anyway gets
// what its new token says, its end included.
func TestRefreshOfATokenWithoutAnEnd(t *testing.T) {
	inRefreshScene(t, func(start time.Time) tokenBook {
		return tokenBook{
			"first":  asha(RoleTutor, time.Time{}, "maths-7b"),
			"second": asha(RoleTutor, start.Add(time.Minute), "maths-7b"),
		}
	}, func(s *refreshScene) {
		if j := s.join("maths-7b"); j.GetTokenExpiresInSeconds() != 0 {
			t.Fatalf("Joined says %d s, want 0", j.GetTokenExpiresInSeconds())
		}
		if r := s.refresh("second"); r.GetRefusal() != accepted || r.GetTokenExpiresInSeconds() != 60 {
			t.Fatal(r)
		}
		s.closesAt(time.Minute, CloseTokenExpiredReason)
	})
}

// Less than a second left is not 0 seconds: that would say that there is nothing to refresh.
func TestTheLastSecondOfATokenIsStillOne(t *testing.T) {
	inRefreshScene(t, func(start time.Time) tokenBook {
		return tokenBook{"first": asha(RoleTutor, start.Add(time.Minute), "maths-7b")}
	}, func(s *refreshScene) {
		s.join("maths-7b") // somebody has to be there, or the owner lets go of the room
		time.Sleep(time.Minute - 200*time.Millisecond)
		if j := s.join("maths-7b"); j.GetTokenExpiresInSeconds() != 1 {
			t.Fatalf("Joined says %d s, want 1", j.GetTokenExpiresInSeconds())
		}
	})
}

// A server that cannot check a token on its own says 0 in Joined, and refuses.
func TestRefreshWithoutAVerifier(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, gws := newDSTCluster(1, 1, 1)
		defer c.stopAll()
		if _, err := c.owners[0].Join(t.Context(), "maths-7b"); err != nil {
			t.Fatal(err)
		}
		client, server := newFramePipe()
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			defer close(done)
			newConn(gws[0], asha(RoleTutor, time.Now().Add(time.Minute), "maths-7b"), server).run(ctx)
		}()
		defer func() { cancel(); <-done }()
		joinRoom(t.Context(), t, client, "maths-7b", "nonce")
		if j := readPipe(t.Context(), t, client).GetJoined(); j == nil || j.GetTokenExpiresInSeconds() != 0 {
			t.Fatalf("got %v, want a Joined that says 0", j)
		}
		writePipe(t.Context(), t, client, refreshMsg("anything"))
		if r := readPipe(t.Context(), t, client).GetRefreshed(); r.GetRefusal() != aetherv1.RefreshRefusal_REFRESH_REFUSAL_INVALID_TOKEN || r.GetTokenExpiresInSeconds() != 0 {
			t.Fatalf("got %v", r)
		}
	})
}

// The one refusal that is worth a line in the log gets it here as it does in a handshake, without the token.
func TestAWildcardRefusedInARefreshIsLogged(t *testing.T) {
	var logs bytes.Buffer
	log.SetOutput(&logs)
	defer log.SetOutput(log.Default().Writer())
	inRefreshScene(t, func(start time.Time) tokenBook {
		return tokenBook{
			"first":        asha(RoleTutor, start.Add(time.Minute), "maths-7b"),
			"secret-token": errors.Join(ErrUnauthenticated, ErrWildcardNotAdmin),
		}
	}, func(s *refreshScene) {
		s.join("maths-7b")
		if r := s.refresh("secret-token"); r.GetRefusal() != aetherv1.RefreshRefusal_REFRESH_REFUSAL_INVALID_TOKEN {
			t.Fatal(r)
		}
	})
	if got := logs.String(); !strings.Contains(got, "gateway: refresh refused: "+ErrWildcardNotAdmin.Error()) || strings.Contains(got, "secret-token") {
		t.Fatalf("logged %q", got)
	}
}

// roster is an Authorizer that looks things up, and cannot when it is down.
type roster struct{ down atomic.Bool }

func (r *roster) Authorize(context.Context, Principal, string, Action, proto.Message) error {
	if r.down.Load() {
		return errors.New("the roster does not answer")
	}
	return nil
}

// Nobody knows if the new token opens the rooms they are in. That is not a yes.
func TestARefreshWhenNobodyCanSayIfTheyMayStay(t *testing.T) {
	r := &roster{}
	inRefreshScene(t, func(start time.Time) tokenBook {
		return tokenBook{
			"first":  asha(RoleTutor, start.Add(time.Minute), "maths-7b"),
			"second": asha(RoleTutor, start.Add(time.Hour), "maths-7b"),
		}
	}, func(s *refreshScene) {
		s.join("maths-7b")
		r.down.Store(true)
		if got := s.refresh("second"); got.GetRefusal() != aetherv1.RefreshRefusal_REFRESH_REFUSAL_UNAVAILABLE || got.GetTokenExpiresInSeconds() != 60 {
			s.Errorf("Refreshed = %v, want UNAVAILABLE and the 60 s of the old token", got)
		}
		s.closesAt(time.Minute, CloseTokenExpiredReason)
	}, WithAuthorizer(r))
}
