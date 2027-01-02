package signin

import (
	"errors"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

func load(t *testing.T, s *Secrets, entries ...Entry) {
	t.Helper()
	if err := s.Load(list(t, entries...)); err != nil {
		t.Fatal(err)
	}
}

func ask(s *Secrets, authorization ...string) (Caller, error) {
	r, _ := http.NewRequest(http.MethodPost, "http://aether.example.com/v1/token", nil)
	r.Header["Authorization"] = authorization
	return s.Authenticate(r.Context(), r)
}

func mustRefuse(t *testing.T, s *Secrets, what string, authorization ...string) {
	t.Helper()
	c, err := ask(s, authorization...)
	if !errors.Is(err, ErrRefused) || !reflect.DeepEqual(c, Caller{}) {
		t.Errorf("%s: got %+v, %v; want it refused", what, c, err)
	}
	for _, a := range authorization {
		if _, secret, ok := strings.Cut(a, " "); ok && secret != "" && err != nil && strings.Contains(err.Error(), secret) {
			t.Errorf("%s: the error repeats what was presented", what)
		}
	}
}

func TestASecretSaysWhoAsksAndTheMostTheyMayGet(t *testing.T) {
	s := NewSecrets()
	secret, e := newEntry(t, Entry{
		Backend: "lesson-service", Roles: []string{"student", "tutor"}, Rooms: []string{"maths-7b"}, MaxTTLSeconds: 900,
	})
	mustRefuse(t, s, "before there is a list", "Bearer "+secret)
	load(t, s, e)

	want := Caller{
		Name: "lesson-service", Credential: e.ID,
		Roles: []string{"student", "tutor"}, Rooms: []string{"maths-7b"}, MaxTTL: 15 * time.Minute,
	}
	for _, scheme := range []string{"Bearer ", "bearer ", "BEARER  "} {
		if got, err := ask(s, scheme+secret); err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("%q: got %+v, %v; want %+v", scheme, got, err, want)
		}
	}

	// A caller that changes its copy does not widen the limits of the next one.
	got, _ := ask(s, "Bearer "+secret)
	got.Roles[0], got.Rooms[0] = "admin", "*"
	if again, _ := ask(s, "Bearer "+secret); !reflect.DeepEqual(again, want) {
		t.Fatalf("the limits changed to %+v", again)
	}
}

func TestWhoIsNotLetIn(t *testing.T) {
	s := NewSecrets()
	secret, e := newEntry(t, lessonService())
	load(t, s, e)
	mustRefuse(t, s, "no header")
	mustRefuse(t, s, "an empty one", "")
	mustRefuse(t, s, "no secret", "Bearer ")
	mustRefuse(t, s, "no scheme", secret)
	mustRefuse(t, s, "another scheme", "Basic "+secret)
	mustRefuse(t, s, "a secret that is not in the list", "Bearer "+newSecret())
	mustRefuse(t, s, "a typo", "Bearer "+secret[:len(secret)-1]+"!")
	mustRefuse(t, s, "the hash itself", "Bearer "+e.SHA256)
	mustRefuse(t, s, "two headers", "Bearer "+secret, "Bearer "+secret)
}

// A backend changes its secret: both work for a while, then the old one is removed.
func TestTwoSecretsForOneBackend(t *testing.T) {
	s := NewSecrets()
	oldSecret, oldEntry := newEntry(t, lessonService())
	nextSecret, nextEntry := newEntry(t, lessonService())
	load(t, s, oldEntry, nextEntry)
	for _, tc := range []struct{ secret, id string }{{oldSecret, oldEntry.ID}, {nextSecret, nextEntry.ID}} {
		if c, err := ask(s, "Bearer "+tc.secret); err != nil || c.Name != "lesson-service" || c.Credential != tc.id {
			t.Fatalf("got %+v, %v", c, err)
		}
	}

	oldTokens := s.Revoked(oldEntry.ID)
	load(t, s, nextEntry)
	mustRefuse(t, s, "the removed secret", "Bearer "+oldSecret)
	if _, err := ask(s, "Bearer "+nextSecret); err != nil {
		t.Fatalf("the next secret: %v", err)
	}
	if isClosed(oldTokens) || isClosed(s.Revoked(oldEntry.ID)) {
		t.Fatal("the tokens of a secret that was only removed must run out by themselves")
	}
}

func TestALeakedSecretTakesItsTokensWithIt(t *testing.T) {
	s := NewSecrets()
	secret, e := newEntry(t, lessonService())
	otherSecret, other := newEntry(t, lessonService())
	load(t, s, e, other)
	tokens, otherTokens := s.Revoked(e.ID), s.Revoked(other.ID)

	leaked := e
	leaked.Leaked = true
	load(t, s, leaked, other)
	mustRefuse(t, s, "the leaked secret", "Bearer "+secret)
	if !isClosed(tokens) {
		t.Fatal("the tokens from before the leak are still good")
	}
	if !isClosed(s.Revoked(e.ID)) {
		t.Fatal("a token that is shown after the leak is still good")
	}
	if _, err := ask(s, "Bearer "+otherSecret); err != nil || isClosed(otherTokens) {
		t.Fatalf("the backend's other secret went with it: %v", err)
	}
	load(t, s, leaked, other) // read again: nothing to close twice

	// Somebody tidies the list up too early.
	load(t, s, other)
	if !isClosed(s.Revoked(e.ID)) {
		t.Fatal("the tokens of a leaked secret became good again when its entry was deleted")
	}

	// It was a mistake: the entry is back without the mark.
	load(t, s, e, other)
	if _, err := ask(s, "Bearer "+secret); err != nil || isClosed(s.Revoked(e.ID)) {
		t.Fatalf("taking the mark back does not help: %v", err)
	}
	if !isClosed(tokens) {
		t.Fatal("a channel was opened again")
	}
	// And leaked after all.
	again := s.Revoked(e.ID)
	load(t, s, leaked, other)
	if !isClosed(again) {
		t.Fatal("the second leak did not count")
	}
}

// A server that starts after the leak knows of it only from the list.
func TestAServerThatStartsAfterTheLeakRefusesItsTokens(t *testing.T) {
	s := NewSecrets()
	_, e := newEntry(t, lessonService())
	e.Leaked = true
	load(t, s, e)
	if !isClosed(s.Revoked(e.ID)) {
		t.Fatal("its tokens are good here")
	}
}

// Every connection that signs in around the moment of a leak has to hear of it. Run with -race, this is
// also what holds the locks in place.
func TestALeakReachesEveryoneWhoSignsInAtThatMoment(t *testing.T) {
	for range 300 {
		s := NewSecrets()
		secret, e := newEntry(t, lessonService())
		load(t, s, e)
		e.Leaked = true
		leaked := list(t, e)
		var all [8]<-chan struct{}
		var wg sync.WaitGroup
		for i := range all {
			wg.Go(func() { all[i] = s.Revoked(e.ID) })
		}
		wg.Go(func() { _ = s.Load(leaked) })
		wg.Go(func() { _, _ = ask(s, "Bearer "+secret) })
		wg.Wait()
		for i, ch := range all {
			if !isClosed(ch) {
				t.Fatalf("connection %d never hears of the leak", i)
			}
		}
		mustRefuse(t, s, "the leaked secret", "Bearer "+secret)
	}
}

// Somebody puts the next secret into the entry of the leaked one. The id is in the leaked tokens.
func TestANewSecretCannotTakeTheIDOfALeakedOne(t *testing.T) {
	s := NewSecrets()
	_, e := newEntry(t, lessonService())
	nextSecret, next := newEntry(t, lessonService())
	leaked := e
	leaked.Leaked = true
	load(t, s, leaked)
	next.ID = e.ID
	if err := s.Load(list(t, next)); err == nil || !strings.Contains(err.Error(), "belongs to a secret that leaked") {
		t.Errorf("err = %v", err)
	}
	if !isClosed(s.Revoked(e.ID)) {
		t.Error("the tokens of the leaked secret are good again")
	}
	mustRefuse(t, s, "the next secret, from a list that was refused", "Bearer "+nextSecret)
}

// The leak is found only after the secret was removed: its entry comes back, with the mark.
func TestARemovedSecretCanStillTurnOutToHaveLeaked(t *testing.T) {
	s := NewSecrets()
	_, e := newEntry(t, lessonService())
	load(t, s, e)
	load(t, s)
	tokens := s.Revoked(e.ID)
	e.Leaked = true
	load(t, s, e)
	if !isClosed(tokens) {
		t.Fatal("its tokens are still good")
	}
}

func TestABadListChangesNothing(t *testing.T) {
	s := NewSecrets()
	secret, e := newEntry(t, lessonService())
	load(t, s, e)
	tokens := s.Revoked(e.ID)

	leakedAndBroken, broken := e, e
	leakedAndBroken.Leaked, broken.ID, broken.SHA256 = true, "other", "nothing"
	if err := s.Load(list(t, leakedAndBroken, broken)); err == nil {
		t.Fatal("a bad list was accepted")
	}
	if _, err := ask(s, "Bearer "+secret); err != nil || isClosed(tokens) {
		t.Fatalf("half of a bad list was used: %v", err)
	}
}
