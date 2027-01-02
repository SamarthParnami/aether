package gateway_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/gateway"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/roomcore"
)

// One-off calls: a backend writes one event to a room that it never joins (POST /v1/commit).

// backends takes these tokens, each for a Principal.
type backends map[string]gateway.Principal

func (b backends) Authenticate(ctx context.Context, r *http.Request) (gateway.Principal, error) {
	return b.Verify(ctx, strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
}

func (b backends) Verify(_ context.Context, token string) (gateway.Principal, error) {
	if token == "no-answer" {
		return gateway.Principal{}, errors.New("the keys cannot be read")
	}
	if p, ok := b[token]; ok {
		return p, nil
	}
	return gateway.Principal{}, gateway.ErrUnauthenticated
}

var someBackends = backends{
	"lessons": {ID: "service:lessons", Role: gateway.RoleAdmin, Rooms: []string{gateway.AllRooms}},
	"jobs":    {ID: "service:jobs", Role: gateway.RoleAdmin, Rooms: []string{"room", "other"}},
	"person":  {ID: "asha", Role: gateway.RoleAdmin, Rooms: []string{gateway.AllRooms}},
}

type callAnswer struct {
	status   int
	header   http.Header
	Repeated bool   `json:"repeated"`
	RoomSeq  uint64 `json:"roomSeq"`
	Code     string `json:"code"`
	Message  string `json:"message"`
}

func callWith(t *testing.T, srv *gateway.Server, body string, auth ...string) callAnswer {
	t.Helper()
	r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, gateway.PathCommit, strings.NewReader(body))
	r.Header["Authorization"] = auth
	w := httptest.NewRecorder()
	srv.ServeCommit(w, r)
	a := callAnswer{status: w.Code, header: w.Header()}
	if err := json.Unmarshal(w.Body.Bytes(), &a); err != nil {
		t.Fatalf("the answer is not JSON: %v", err)
	}
	return a
}

// setSlide puts room on this slide, as a backend.
func setSlide(t *testing.T, srv *gateway.Server, backend, room, key string, slide int) callAnswer {
	t.Helper()
	with := ""
	if key != "" {
		with = fmt.Sprintf(`,"idempotencyKey":%q`, key)
	}
	return callWith(t, srv, fmt.Sprintf(
		`{"roomId":%q,"event":{"slideSet":{"deckId":"deck","slideIndex":%d}}%s}`, room, slide, with), "Bearer "+backend)
}

func wantWritten(t *testing.T, a callAnswer, seq uint64) {
	t.Helper()
	if a.status != http.StatusOK || a.Repeated || a.RoomSeq != seq {
		t.Errorf("answer = %+v, want event %d", a, seq)
	}
}

func wantRepeated(t *testing.T, a callAnswer) {
	t.Helper()
	if a.status != http.StatusOK || !a.Repeated || a.RoomSeq != 0 {
		t.Errorf("answer = %+v, want a repeat", a)
	}
}

// slides are the slides in the room's log, in order.
func slides(t *testing.T, log logstore.LogStore, room string) []uint32 {
	t.Helper()
	events, err := log.Read(t.Context(), room, 0)
	if err != nil {
		t.Fatal(err)
	}
	var out []uint32
	for _, ev := range events {
		out = append(out, ev.GetBody().GetSlideSet().GetSlideIndex())
	}
	return out
}

func TestACallIsSeenByTheRoom(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	co := coord.NewMemory()
	owner, _ := startOwner(t, co, "owner")
	if _, err := owner.Join(ctx, "room"); err != nil {
		t.Fatal(err)
	}
	heard := map[string]int{}
	srv := gateway.NewServer(someBackends, gateway.NewOwnerLocator(co),
		gateway.WithObserver(gateway.Observer{Call: func(backend, code string) { heard[backend+" "+code]++ }}))
	gw := httptest.NewServer(gateway.NewServer(gateway.DevAuthenticator{Header: authHeader}, gateway.NewOwnerLocator(co)))
	defer gw.Close()
	ws := dial(ctx, t, gw, "user-1")
	sendJoin(ctx, t, ws, "room", 0, "n")
	readFrame(ctx, t, ws) // Joined

	a := setSlide(t, srv, "lessons", "room", "k1", 7)
	wantWritten(t, a, 1)
	if got := a.header.Get("Cache-Control"); got != "no-store" {
		t.Errorf("Cache-Control = %q", got)
	}
	ev := readFrame(ctx, t, ws).GetEvent()
	if ev.GetRoomSeq() != 1 || ev.GetBody().GetSlideSet().GetSlideIndex() != 7 {
		t.Errorf("the room sees %v, want slide 7 as event 1", ev)
	}
	if !strings.HasPrefix(ev.GetOriginClientId(), roomcore.CallPrefix) {
		t.Errorf("the call's client is %q: the owner would remember it for ever", ev.GetOriginClientId())
	}
	setSlide(t, srv, "lessons", "room", "k1", 7)
	setSlide(t, srv, "person", "room", "k1", 7)
	setSlide(t, srv, "nobody", "room", "k1", 7)
	want := map[string]int{"lessons OK": 2, " NOT_ALLOWED": 1, " TOKEN_REFUSED": 1}
	if fmt.Sprint(heard) != fmt.Sprint(want) {
		t.Errorf("the observer heard %v, want %v", heard, want)
	}
}

func TestARepeatCountsOnce(t *testing.T) {
	co, log := coord.NewMemory(), logstore.NewMemory()
	secret := gateway.WithClientIDSecret([]byte("the same on every server"))
	owner, stop := startOwnerWithLog(t, co, log, "first")
	for _, room := range []string{"room", "other"} {
		if _, err := owner.Join(t.Context(), room); err != nil {
			t.Fatal(err)
		}
	}
	srv := gateway.NewServer(someBackends, gateway.NewOwnerLocator(co), secret)
	another := gateway.NewServer(someBackends, gateway.NewOwnerLocator(co), secret)

	wantWritten(t, setSlide(t, srv, "lessons", "room", "k1", 1), 1)
	wantRepeated(t, setSlide(t, srv, "lessons", "room", "k1", 1))
	wantRepeated(t, setSlide(t, another, "lessons", "room", "k1", 1))
	wantRepeated(t, setSlide(t, srv, "lessons", "room", "k1", 9)) // it goes by the key alone

	// Another key, another backend with the same key, and no key are all calls of their own.
	wantWritten(t, setSlide(t, srv, "lessons", "room", "k2", 2), 2)
	wantWritten(t, setSlide(t, srv, "jobs", "room", "k1", 3), 3)
	wantWritten(t, setSlide(t, srv, "lessons", "room", "", 4), 4)
	wantWritten(t, setSlide(t, srv, "lessons", "room", "", 5), 5)
	wantWritten(t, setSlide(t, srv, "lessons", "other", "k1", 6), 1)

	// The next owner knows the keys from the log.
	stop()
	if err := co.Release(t.Context(), "room", "first"); err != nil {
		t.Fatal(err)
	}
	next, _ := startOwnerWithLog(t, co, log, "second")
	if _, err := next.Join(t.Context(), "room"); err != nil {
		t.Fatal(err)
	}
	wantRepeated(t, setSlide(t, srv, "lessons", "room", "k1", 1))
	wantWritten(t, setSlide(t, srv, "lessons", "room", "k3", 7), 6)
	if got, want := slides(t, log, "room"), []uint32{1, 2, 3, 4, 5, 7}; !slices.Equal(got, want) {
		t.Errorf("the log has the slides %v, want %v", got, want)
	}
}

// A backend that also has a connection numbers its writes from 1, as every call does.
func TestAKeyIsNotASessionNonce(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	co := coord.NewMemory()
	owner, _ := startOwner(t, co, "owner")
	if _, err := owner.Join(ctx, "room"); err != nil {
		t.Fatal(err)
	}
	srv := gateway.NewServer(someBackends, gateway.NewOwnerLocator(co))
	wantWritten(t, setSlide(t, srv, "lessons", "room", "same", 1), 1)

	gw := httptest.NewServer(gateway.NewServer(gateway.DevAuthenticator{Header: authHeader}, gateway.NewOwnerLocator(co)))
	defer gw.Close()
	ws := dial(ctx, t, gw, "service:lessons")
	sendJoin(ctx, t, ws, "room", 1, "same")
	readFrame(ctx, t, ws) // Joined
	sendCommit(ctx, t, ws, "room", 1, "v")
	if ev := readFrame(ctx, t, ws).GetEvent(); ev.GetRoomSeq() != 2 {
		t.Errorf("the connection's first write was taken for the call: %v", ev)
	}
}

func TestCallsThatAreRefused(t *testing.T) {
	co, log := coord.NewMemory(), logstore.NewMemory()
	owner, _ := startOwnerWithLog(t, co, log, "owner")
	if _, err := owner.Join(t.Context(), "room"); err != nil {
		t.Fatal(err)
	}
	srv := gateway.NewServer(someBackends, gateway.NewOwnerLocator(co))
	good := `{"roomId":"room","event":{"slideSet":{"deckId":"a","slideIndex":1}},"idempotencyKey":"k"}`
	with := func(part, other string) string {
		if !strings.Contains(good, part) {
			t.Fatalf("%q is not in the call", part)
		}
		return strings.Replace(good, part, other, 1)
	}
	lessons := []string{"Bearer lessons"}
	long := strings.Repeat("k", 257)
	for _, c := range []struct {
		name, body string
		auth       []string
		status     int
		code       string
	}{
		{"no token", good, nil, 401, "TOKEN_REFUSED"},
		{"a token that is not good", good, []string{"Bearer other"}, 401, "TOKEN_REFUSED"},
		{"another scheme", good, []string{"Basic lessons"}, 401, "TOKEN_REFUSED"},
		{"two tokens", good, []string{"Bearer lessons", "Bearer lessons"}, 401, "TOKEN_REFUSED"},
		{"a token that cannot be checked", good, []string{"Bearer no-answer"}, 503, "UNAVAILABLE"},
		{"a person's token", good, []string{"Bearer person"}, 403, "NOT_ALLOWED"},
		{"a room that is not the backend's", with(`"room"`, `"third"`), []string{"Bearer jobs"}, 403, "NOT_ALLOWED"},
		{"no body", ``, lessons, 400, "INVALID_REQUEST"},
		{"an empty key", with(`"k"`, `""`), lessons, 400, "INVALID_REQUEST"},
		{"a key that is null", with(`"k"`, `null`), lessons, 400, "INVALID_REQUEST"},
		{"not an object", `[]`, lessons, 400, "INVALID_REQUEST"},
		{"cut short", good[:len(good)-1], lessons, 400, "INVALID_REQUEST"},
		{"something after it", good + `{}`, lessons, 400, "INVALID_REQUEST"},
		{"a field twice", with(`"idempotencyKey"`, `"idempotencyKey":"j","idempotencyKey"`), lessons, 400, "INVALID_REQUEST"},
		{"a misspelled key", with(`idempotencyKey`, `idempotencykey`), lessons, 400, "INVALID_REQUEST"},
		{"no room", with(`"roomId":"room",`, ``), lessons, 400, "INVALID_REQUEST"},
		{"a room of the wrong type", with(`"room"`, `7`), lessons, 400, "INVALID_REQUEST"},
		{"not a room id", with(`"room"`, `"a room\u0000"`), lessons, 400, "INVALID_REQUEST"},
		{"every room", with(`"room"`, `"*"`), lessons, 400, "INVALID_REQUEST"},
		{"no event", with(`"event":{"slideSet":{"deckId":"a","slideIndex":1}},`, ``), lessons, 400, "INVALID_REQUEST"},
		{"an empty event", with(`{"slideSet":{"deckId":"a","slideIndex":1}}`, `{}`), lessons, 400, "INVALID_REQUEST"},
		{"an event of no known kind", with(`slideSet`, `slidesSet`), lessons, 400, "INVALID_REQUEST"},
		{"a field that the event does not have", with(`slideIndex`, `index`), lessons, 400, "INVALID_REQUEST"},
		{"a key that is too long", with(`"k"`, `"`+long+`"`), lessons, 400, "INVALID_REQUEST"},
		{"a key that is broken text", with(`"k"`, "\"\xff\""), lessons, 400, "INVALID_REQUEST"},
		{"half a character as a key", with(`"k"`, `"\ud800"`), lessons, 400, "INVALID_REQUEST"},
		{"an event over the limit", with(`"deckId":"a"`, `"deckId":"`+strings.Repeat("a", 64<<10)+`"`), lessons, 400, "INVALID_REQUEST"},
		{"a body over the limit", with(`"deckId":"a"`, `"deckId":"`+strings.Repeat("a", 128<<10)+`"`), lessons, 400, "INVALID_REQUEST"},
	} {
		t.Run(c.name, func(t *testing.T) {
			a := callWith(t, srv, c.body, c.auth...)
			if a.status != c.status || a.Code != c.code || a.Message == "" {
				t.Errorf("= %d %s (%s), want %d %s", a.status, a.Code, a.Message, c.status, c.code)
			}
			if got := a.header.Get("WWW-Authenticate"); (got != "") != (c.status == 401) {
				t.Errorf("WWW-Authenticate = %q", got)
			}
		})
	}
	if got := slides(t, log, "room"); len(got) != 0 {
		t.Errorf("something got into the log: %v", got)
	}
	if a := callWith(t, srv, strings.Repeat(" ", 200<<10)+good, lessons...); !strings.Contains(a.Message, "over 131072 bytes") {
		t.Errorf("200 KiB are read: %+v", a)
	}
	// What was refused has not used the key up.
	wantWritten(t, callWith(t, srv, good, "bearer  lessons"), 1)
	// A server that cannot check tokens takes no calls.
	deaf := gateway.NewServer(gateway.DevAuthenticator{Header: authHeader}, gateway.NewOwnerLocator(co))
	if a := callWith(t, deaf, good, "Bearer lessons"); a.Code != "TOKEN_REFUSED" {
		t.Errorf("without a TokenVerifier: %+v", a)
	}
}

// rooms decides by the room's name.
type rooms struct{}

func (rooms) Authorize(ctx context.Context, p gateway.Principal, room string, action gateway.Action, body proto.Message) error {
	switch {
	case action != gateway.ActionCommit || p.ID != "service:lessons" || body.(*aetherv1.EventBody).GetSlideSet() == nil:
		return errors.New("asked about something else")
	case room == "denied":
		return gateway.ErrForbidden
	case room == "unsure":
		return errors.New("no answer")
	case room == "hangs":
		<-ctx.Done()
		return ctx.Err()
	}
	return nil
}

func TestTheAuthorizerDecidesCalls(t *testing.T) {
	co := coord.NewMemory()
	owner, _ := startOwner(t, co, "owner")
	if _, err := owner.Join(t.Context(), "fine"); err != nil {
		t.Fatal(err)
	}
	srv := gateway.NewServer(someBackends, gateway.NewOwnerLocator(co, gateway.WithOwnerCallTimeout(200*time.Millisecond)),
		gateway.WithAuthorizer(rooms{}))
	wantWritten(t, setSlide(t, srv, "lessons", "fine", "k", 1), 1)
	if a := setSlide(t, srv, "lessons", "denied", "k", 1); a.status != 403 || a.Code != "NOT_ALLOWED" {
		t.Errorf("denied: %+v", a)
	}
	for _, room := range []string{"unsure", "hangs"} {
		if a := setSlide(t, srv, "lessons", room, "k", 1); a.status != 503 || a.Code != "UNAVAILABLE" {
			t.Errorf("no decision (%s): %+v", room, a)
		}
	}
}

// betweenOwners is a directory in which the room has no owner when it is first asked.
type betweenOwners struct {
	coord.Coordinator
	asked atomic.Int32
}

func (b *betweenOwners) Current(ctx context.Context, room string, now time.Time) (coord.Lease, bool, error) {
	if b.asked.Add(1) == 1 {
		return coord.Lease{}, false, nil
	}
	return b.Coordinator.Current(ctx, room, now)
}

func TestACallWaitsAMomentForTheNextOwner(t *testing.T) {
	co := &betweenOwners{Coordinator: coord.NewMemory()}
	owner, _ := startOwner(t, co.Coordinator, "owner")
	if _, err := owner.Join(t.Context(), "room"); err != nil {
		t.Fatal(err)
	}
	wantWritten(t, setSlide(t, gateway.NewServer(someBackends, gateway.NewOwnerLocator(co)), "lessons", "room", "k", 1), 1)
}

// Nobody is in the room, and no server has it.
func TestACallToARoomWithoutAnOwner(t *testing.T) {
	f := newFleet(t, coord.NewMemory(), 3)
	srv := gateway.NewServer(someBackends, placingLocator(t, f.co, f.reg))
	wantWritten(t, setSlide(t, srv, "lessons", "empty", "k", 1), 1)
	wantRepeated(t, setSlide(t, srv, "lessons", "empty", "k", 1))
	if got, want := f.owner(t, "empty"), f.primary(t, "empty"); got != want {
		t.Errorf("the room went to %q, want %q", got, want)
	}

	nowhere := gateway.NewServer(someBackends, gateway.NewOwnerLocator(coord.NewMemory()))
	if a := setSlide(t, nowhere, "lessons", "empty", "k", 1); a.status != 503 || a.Code != "UNAVAILABLE" {
		t.Errorf("with no server to ask: %+v", a)
	}
}

// An owner that does not answer holds a call no longer than one owner call.
func TestACallDoesNotWaitForAnOwnerThatHangs(t *testing.T) {
	hangs, err := net.Listen("tcp", "127.0.0.1:0") // the system takes connections, and nobody reads them
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = hangs.Close() }()
	co := coord.NewMemory()
	mustClaim(t, co, "room", "hangs", hangs.Addr().String(), time.Now(), time.Minute)
	srv := gateway.NewServer(someBackends, gateway.NewOwnerLocator(co, gateway.WithOwnerCallTimeout(200*time.Millisecond)))
	start := time.Now()
	a := setSlide(t, srv, "lessons", "room", "k", 1)
	if took := time.Since(start); a.status != 503 || a.Code != "UNAVAILABLE" || took > 2*time.Second {
		t.Errorf("after %v: %+v", took, a)
	}
}

// slowStore takes its time over an Append, and counts the reads of a whole room.
type slowStore struct {
	logstore.LogStore
	came  chan struct{}
	whole atomic.Int64
}

func (l *slowStore) Append(ctx context.Context, room string, seq, epoch uint64, ev *aetherv1.Event) error {
	l.came <- struct{}{}
	select {
	case <-time.After(50 * time.Millisecond):
		return l.LogStore.Append(ctx, room, seq, epoch, ev)
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (l *slowStore) Read(ctx context.Context, room string, from uint64) ([]*aetherv1.Event, error) {
	if from == 0 {
		l.whole.Add(1)
	}
	return l.LogStore.Read(ctx, room, from)
}

// The backend hangs up while its write is on the way to the store. The write is finished all the same: cut off,
// nobody would know whether it got there, and the owner would have to read the whole room again to find out.
func TestACallIsFinishedAfterItsCallerHasGone(t *testing.T) {
	co, log := coord.NewMemory(), &slowStore{LogStore: logstore.NewMemory(), came: make(chan struct{}, 1)}
	owner, _ := startOwnerWithLog(t, co, log, "owner")
	if _, err := owner.Join(t.Context(), "room"); err != nil {
		t.Fatal(err)
	}
	srv := gateway.NewServer(someBackends, gateway.NewOwnerLocator(co))
	ctx, hangUp := context.WithCancel(t.Context())
	go func() { <-log.came; hangUp() }()
	r := httptest.NewRequestWithContext(ctx, http.MethodPost, gateway.PathCommit, strings.NewReader(
		`{"roomId":"room","event":{"slideSet":{"deckId":"deck","slideIndex":3}},"idempotencyKey":"k"}`))
	r.Header.Set("Authorization", "Bearer lessons")
	srv.ServeCommit(httptest.NewRecorder(), r)
	if got := slides(t, log.LogStore, "room"); len(got) != 1 || got[0] != 3 {
		t.Errorf("the room has the slides %v, want 3", got)
	}
	go func() { <-log.came }()
	wantRepeated(t, setSlide(t, srv, "lessons", "room", "k", 3))
	if n := log.whole.Load(); n != 1 {
		t.Errorf("the room was read as a whole %d times, want once, by the Join", n)
	}
}
