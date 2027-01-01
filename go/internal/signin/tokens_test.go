package signin

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/SamarthParnami/aether/go/internal/gateway"
)

// server is one Aether server as far as sign-in goes.
type server struct {
	*Tokens
	secrets *Secrets
	keys    *Keys
	clock   *clock
	asked   []string // "backend code", one for each request
}

func newServer(t *testing.T, c *clock, keys []Key, entries ...Entry) *server {
	t.Helper()
	s := &server{secrets: NewSecrets(), keys: NewKeys(c.now, 0), clock: c}
	load(t, s.secrets, entries...)
	loadKeys(t, s.keys, keys...)
	tokens, err := NewTokens(s.secrets, s.keys, c.now, func(c Caller, code string) {
		s.asked = append(s.asked, c.Name+" "+code)
	})
	if err != nil {
		t.Fatal(err)
	}
	s.Tokens = tokens
	return s
}

type answer struct {
	status  int
	header  http.Header
	Token   string `json:"token"`
	Expires int64  `json:"expiresInSeconds"`
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (s *server) post(t *testing.T, secret, body string) answer {
	t.Helper()
	r := httptest.NewRequest(http.MethodPost, PathToken, strings.NewReader(body))
	if secret != "" {
		r.Header.Set("Authorization", "Bearer "+secret)
	}
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	a := answer{status: w.Code, header: w.Header()}
	if err := json.Unmarshal(w.Body.Bytes(), &a); err != nil {
		t.Fatalf("the answer is not JSON: %v", err)
	}
	return a
}

// token asks for one that lasts ttl seconds, for user-42 in maths-7b.
func (s *server) token(t *testing.T, secret string, ttl int) answer {
	t.Helper()
	a := s.post(t, secret, fmt.Sprintf(`{"participantId":"user-42","name":"Asha","role":"student","rooms":["maths-7b"],"ttlSeconds":%d}`, ttl))
	if a.status != http.StatusOK {
		t.Fatalf("no token: %d %s %s", a.status, a.Code, a.Message)
	}
	return a
}

// signIn shows a token at the WebSocket address.
func (s *server) signIn(token string) (gateway.Principal, error) {
	r := httptest.NewRequest(http.MethodGet, "/v1/ws", nil)
	r.Header.Set("Authorization", "Bearer "+token)
	return s.Authenticate(r.Context(), r)
}

// sharedCases is testdata/signin/cases.json, which the server SDKs are tested with too.
type sharedCases struct {
	Secrets map[string]struct {
		Entry
		State string `json:"state"`
	} `json:"secrets"`
	Cases []struct {
		Name   string          `json:"name"`
		Secret string          `json:"secret"`
		Ask    json.RawMessage `json:"ask"`
		Code   string          `json:"code"`
		Status int             `json:"status"`
		Lasts  [2]int64        `json:"lasts"`
	} `json:"cases"`
}

func TestSharedCases(t *testing.T) {
	data, err := os.ReadFile("../../../testdata/signin/cases.json")
	if err != nil {
		t.Fatal(err)
	}
	var shared sharedCases
	if err := json.Unmarshal(data, &shared); err != nil {
		t.Fatal(err)
	}
	secrets := map[string]string{"unknown": newSecret()}
	ids := map[string]string{}
	var entries []Entry
	for name, s := range shared.Secrets {
		secret, e := newEntry(t, s.Entry)
		secrets[name], ids[name] = secret, e.ID
		e.Leaked = s.State == "leaked"
		if s.State != "removed" {
			entries = append(entries, e)
		}
	}
	srv := newServer(t, &clock{start}, []Key{newKey(start)}, entries...)
	seen := map[string]int{}
	for _, tc := range shared.Cases {
		t.Run(tc.Name, func(t *testing.T) {
			secret, ok := secrets[tc.Secret]
			if !ok {
				t.Fatalf("the case names a secret that there is not: %q", tc.Secret)
			}
			seen[tc.Code]++
			a := srv.post(t, secret, string(tc.Ask))
			if a.status != tc.Status || a.header.Get("Cache-Control") != "no-store" || a.header.Get("Content-Type") != "application/json" {
				t.Fatalf("status %d (%s %s), headers %v; want %d", a.status, a.Code, a.Message, a.header, tc.Status)
			}
			if tc.Code != "OK" {
				if a.Code != tc.Code || a.Message == "" || a.Token != "" {
					t.Fatalf("got %+v, want the code %s, a message and no token", a, tc.Code)
				}
				if strings.Contains(a.Message, secret) {
					t.Fatal("the message repeats the secret")
				}
				return
			}
			if a.Expires < tc.Lasts[0] || a.Expires > tc.Lasts[1] {
				t.Fatalf("lasts %d s, want %v", a.Expires, tc.Lasts)
			}
			var ask struct {
				ParticipantID, Name, Role string
				Rooms                     []string
			}
			if err := json.Unmarshal(tc.Ask, &ask); err != nil {
				t.Fatal(err)
			}
			p, err := srv.signIn(a.Token)
			if err != nil {
				t.Fatalf("the token does not work: %v", err)
			}
			if p.ID != ask.ParticipantID || p.Name != ask.Name || p.Role != ask.Role ||
				!reflect.DeepEqual(p.Rooms, ask.Rooms) || p.Credential != ids[tc.Secret] || p.Revoked == nil {
				t.Fatalf("signed in as %+v, asked for %+v", p, ask)
			}
		})
	}
	if seen["OK"] < 6 || seen["SECRET_REFUSED"] < 4 || seen["NOT_ALLOWED"] < 5 || seen["INVALID_REQUEST"] < 11 {
		t.Errorf("cases went missing: %v", seen)
	}
}

// Requests that no SDK can send.
func TestBodiesThatAreNotARequest(t *testing.T) {
	secret, e := newEntry(t, lessonService())
	srv := newServer(t, &clock{start}, []Key{newKey(start)}, e)
	good := `{"participantId":"user-42","role":"student","rooms":["maths-7b"]}`
	if a := srv.post(t, secret, good); a.status != 200 {
		t.Fatalf("the good one: %+v", a)
	}
	long := strings.Repeat("x", 257)
	for name, body := range map[string]string{
		"nothing": "", "not JSON": "hello", "null": "null", "an array": "[]", "two": good + good,
		// Passing over "ttl" would give a longer token than was asked for.
		"a field twice":             strings.Replace(good, `"role"`, `"Rooms":["other"],"role"`, 1),
		"a field that there is not": strings.Replace(good, `"role"`, `"ttl":60,"role"`, 1),
		"a number as a string":      strings.Replace(good, `"role"`, `"ttlSeconds":"60","role"`, 1),
		"part of a second":          strings.Replace(good, `"role"`, `"ttlSeconds":60.5,"role"`, 1),
		"a length below zero":       strings.Replace(good, `"role"`, `"ttlSeconds":-9223372036854775808,"role"`, 1),
		"broken text in the id":     strings.Replace(good, "user-42", "user-\xff", 1),
		"a longer id":               strings.Replace(good, "user-42", long, 1),
		"too many rooms":            strings.Replace(good, `"maths-7b"`, strings.Repeat(`"a",`, 50)+`"a"`, 1),
		"a token that gets too big": strings.Replace(good, `"role"`, `"name":"`+strings.Repeat("x", 9000)+`","role"`, 1),
		"a huge body":               good + strings.Repeat(" ", 32<<10),
		"a field in capitals":       strings.Replace(good, `"role"`, `"ROLE"`, 1),
		"an id with a hidden part":  strings.Replace(good, "user-42", `user\u200b-42`, 1),
		"an id that turns around":   strings.Replace(good, "user-42", `user\u202e-42`, 1),
	} {
		if a := srv.post(t, secret, body); a.status != 400 || a.Code != CodeInvalidRequest || a.Token != "" {
			t.Errorf("%s: %d %s %s, want 400", name, a.status, a.Code, a.Message)
		}
	}
	if a := srv.post(t, secret, strings.Replace(good, `"role"`, `"ttlSeconds":9223372036854775807,"role"`, 1)); a.status != 403 {
		t.Errorf("the longest number there is: %+v", a)
	}
	if a := srv.post(t, "", good); a.status != 401 || a.header.Get("WWW-Authenticate") != "Bearer" {
		t.Errorf("no secret: %+v", a)
	}
	if first, last := srv.asked[0], srv.asked[len(srv.asked)-1]; first != "lesson-service OK" || last != " SECRET_REFUSED" {
		t.Errorf("heard %q first and %q last", first, last)
	}
}

// A class that signs in together must not come back together: each token ends up to a tenth early.
func TestTokensEndSpreadOut(t *testing.T) {
	secret, e := newEntry(t, lessonService())
	c := &clock{start.Add(700 * time.Millisecond)}
	srv := newServer(t, c, []Key{newKey(start)}, e)
	const n = 700
	var tenths [10]int
	for range n {
		a := srv.token(t, secret, 3600)
		p, err := srv.signIn(a.Token)
		if err != nil {
			t.Fatal(err)
		}
		end := p.ExpiresAt.Add(-gateway.DefaultJWTLeeway)
		early := start.Add(time.Hour).Sub(end)
		if early < 0 || early > 6*time.Minute {
			t.Fatalf("ends %v early, want 0 to 6 minutes", early)
		}
		tenths[min(int(early*10/(6*time.Minute)), 9)]++
		// What the app is told must be true, whatever the part of a second.
		if told := time.Duration(a.Expires) * time.Second; c.t.Add(told).After(end) || c.t.Add(told+time.Second).Before(end) {
			t.Fatalf("told %v, but the token ends in %v", told, end.Sub(c.t))
		}
	}
	for i, got := range tenths {
		// 70 expected, with a standard deviation of 7.9: 6 of them either way.
		if got < 23 || got > 117 {
			t.Errorf("%d of %d tokens end in part %d of 10: %v", got, n, i, tenths)
		}
	}
}

// Servers share the two files and nothing else.
func TestAnyServerChecksWhatAnotherSigned(t *testing.T) {
	c := &clock{start}
	old, next := newKey(start), newKey(start.Add(15*time.Minute))
	secret, e := newEntry(t, lessonService())
	a, b := newServer(t, c, []Key{old, next}, e), newServer(t, c, []Key{next, old}, e)
	first := a.token(t, secret, 3600).Token
	if _, err := b.signIn(first); err != nil {
		t.Fatalf("the other server: %v", err)
	}

	// The next key takes over on both by itself, and the old tokens stay good.
	c.t = start.Add(20 * time.Minute)
	second := b.token(t, secret, 3600).Token
	kid := func(token string) any {
		p, _, err := jwt.NewParser().ParseUnverified(token, jwt.MapClaims{})
		if err != nil {
			t.Fatal(err)
		}
		return p.Header["kid"]
	}
	if kid(first) != old.ID || kid(second) != next.ID {
		t.Fatalf("signed by %v, then by %v", kid(first), kid(second))
	}
	for _, token := range []string{first, second} {
		if _, err := a.signIn(token); err != nil {
			t.Errorf("during the change: %v", err)
		}
	}

	// The old key is dropped once its longest token has ended.
	loadKeys(t, a.keys, next)
	if _, err := a.signIn(first); !errors.Is(err, gateway.ErrUnauthenticated) {
		t.Errorf("a token of a dropped key: %v", err)
	}
	if _, err := a.signIn(second); err != nil {
		t.Errorf("a token of the key that stays: %v", err)
	}

	// A server of another cluster, with keys of its own.
	elsewhere := newServer(t, c, []Key{newKey(start)}, e)
	stolen := newKey(start)
	stolen.ID = next.ID
	sameKid := newServer(t, c, []Key{stolen}, e)
	for _, s := range []*server{elsewhere, sameKid} {
		if _, err := a.signIn(s.token(t, secret, 60).Token); !errors.Is(err, gateway.ErrUnauthenticated) {
			t.Errorf("a token that somebody else signed: %v", err)
		}
	}
}

func TestATokenEnds(t *testing.T) {
	secret, e := newEntry(t, lessonService())
	c := &clock{start}
	srv := newServer(t, c, []Key{newKey(start)}, e)
	a := srv.token(t, secret, 60)
	c.t = start.Add(time.Duration(a.Expires)*time.Second + gateway.DefaultJWTLeeway - time.Second)
	if _, err := srv.signIn(a.Token); err != nil {
		t.Fatalf("just before its end: %v", err)
	}
	c.t = c.t.Add(3 * time.Second)
	if _, err := srv.signIn(a.Token); !errors.Is(err, gateway.ErrUnauthenticated) {
		t.Fatalf("after its end: %v", err)
	}
}

func TestTokensOfARemovedAndOfALeakedSecret(t *testing.T) {
	secret, e := newEntry(t, lessonService())
	srv := newServer(t, &clock{start}, []Key{newKey(start)}, e)
	token := srv.token(t, secret, 3600).Token

	load(t, srv.secrets)
	if a := srv.post(t, secret, `{}`); a.Code != CodeSecretRefused {
		t.Errorf("the removed secret: %+v", a)
	}
	p, err := srv.signIn(token)
	if err != nil {
		t.Fatalf("its token must run out by itself: %v", err)
	}
	refreshed, err := srv.Verify(t.Context(), token)
	if err != nil {
		t.Fatalf("nor is it refused on an open connection: %v", err)
	}

	e.Leaked = true
	load(t, srv.secrets, e)
	if !isClosed(p.Revoked) || !isClosed(refreshed.Revoked) {
		t.Error("the connection of a leaked token stays open")
	}
	for how, check := range map[string]func(string) (gateway.Principal, error){
		"signs in": srv.signIn,
		"takes over an open connection": func(token string) (gateway.Principal, error) {
			return srv.Verify(t.Context(), token)
		},
	} {
		if p, err := check(token); !errors.Is(err, gateway.ErrUnauthenticated) || p.ID != "" {
			t.Errorf("a leaked token %s as %+v: %v", how, p, err)
		} else if strings.Contains(err.Error(), token) {
			t.Errorf("a leaked token %s: the error repeats it", how)
		}
	}
}

// A token that names no secret could not be taken back when one leaks.
func TestATokenMustNameItsSecret(t *testing.T) {
	_, e := newEntry(t, lessonService())
	srv := newServer(t, &clock{start}, []Key{newKey(start)}, e)
	key, _ := srv.keys.signer()
	for name, tc := range map[string]struct {
		secret any
		ok     bool
	}{"one": {e.ID, true}, "none": {nil, false}, "an empty one": {"", false}, "a number": {7, false}} {
		claims := jwt.MapClaims{
			"iss": "aether", "aud": "aether", "sub": "user-42", "role": "student", "rooms": []string{"maths-7b"},
			"iat": start.Unix(), "exp": start.Add(time.Minute).Unix(), "secret": tc.secret,
		}
		token := jwt.NewWithClaims(jwt.SigningMethodEdDSA, claims)
		token.Header["kid"] = key.id
		signed, err := token.SignedString(key.private)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := srv.signIn(signed); (err == nil) != tc.ok {
			t.Errorf("naming %s: %v", name, err)
		}
	}
}

// A backend's own token (POST /v1/service-token).
func TestABackendsOwnToken(t *testing.T) {
	c := &clock{t: time.Unix(1_800_000_000, 0)}
	entry := func(backend string, ttl int64, roles, rooms []string) (string, Entry) {
		secret, e, err := NewEntry(Entry{Backend: backend, Roles: roles, Rooms: rooms, MaxTTLSeconds: ttl})
		if err != nil {
			t.Fatal(err)
		}
		return secret, e
	}
	all := []string{gateway.AllRooms}
	admin, e1 := entry("night-jobs", 86400, []string{"student", "admin"}, all)
	lessons, e2 := entry("lessons", 3600, []string{"student", "tutor"}, all) // what new-secret makes
	short, e3 := entry("trials", 60, []string{"tutor"}, []string{"maths-7b", "physics"})
	student, e4 := entry("sign-up", 3600, []string{"student"}, all)
	s := newServer(t, c, []Key{NewKey(c.now())}, e1, e2, e3, e4)
	ask := func(secret, body string) answer {
		t.Helper()
		r := httptest.NewRequest(http.MethodPost, PathServiceToken, strings.NewReader(body))
		if secret != "" {
			r.Header.Set("Authorization", "Bearer "+secret)
		}
		w := httptest.NewRecorder()
		s.ServeService(w, r)
		a := answer{status: w.Code, header: w.Header()}
		if err := json.Unmarshal(w.Body.Bytes(), &a); err != nil {
			t.Fatalf("the answer is not JSON: %v", err)
		}
		return a
	}

	for _, g := range []struct {
		secret, body, id, role string
		rooms                  []string
		lasts                  int64
	}{
		{admin, `{"rooms":["*"]}`, "service:night-jobs", "admin", all, 300},
		{admin, `{"rooms":["maths-7b"]}`, "service:night-jobs", "admin", []string{"maths-7b"}, 300},
		{lessons, `{"rooms":["maths-7b","art"]}`, "service:lessons", "tutor", []string{"maths-7b", "art"}, 300},
		{short, `{"rooms":["physics"]}`, "service:trials", "tutor", []string{"physics"}, 60},
	} {
		a := ask(g.secret, g.body)
		if a.status != http.StatusOK || a.Expires > g.lasts || a.Expires < g.lasts*9/10 {
			t.Errorf("%s: %d %s, lasts %d s, want %d at most", g.id, a.status, a.Code, a.Expires, g.lasts)
			continue
		}
		p, err := s.signIn(a.Token)
		if err != nil || p.ID != g.id || p.Role != g.role || !reflect.DeepEqual(p.Rooms, g.rooms) {
			t.Errorf("%s: the token is for %+v, %v", g.id, p, err)
		}
	}

	for name, b := range map[string]struct {
		secret, body string
		status       int
		code         string
	}{
		"no secret":                      {"", `{"rooms":["art"]}`, 401, CodeSecretRefused},
		"a secret that nobody has":       {newSecret(), `{"rooms":["art"]}`, 401, CodeSecretRefused},
		"no body":                        {admin, ``, 400, CodeInvalidRequest},
		"no rooms":                       {admin, `{}`, 400, CodeInvalidRequest},
		"too many rooms":                 {admin, `{"rooms":["art"` + strings.Repeat(`,"art"`, maxRooms) + `]}`, 400, CodeInvalidRequest},
		"not a room":                     {admin, `{"rooms":["an art room"]}`, 400, CodeInvalidRequest},
		"for somebody":                   {admin, `{"rooms":["art"],"participantId":"asha"}`, 400, CodeInvalidRequest},
		"with a role":                    {admin, `{"rooms":["art"],"role":"student"}`, 400, CodeInvalidRequest},
		"students only":                  {student, `{"rooms":["art"]}`, 403, CodeNotAllowed},
		"every room, not as admin":       {lessons, `{"rooms":["*"]}`, 403, CodeNotAllowed},
		"a room that it may not ask for": {short, `{"rooms":["physics","art"]}`, 403, CodeNotAllowed},
	} {
		if a := ask(b.secret, b.body); a.status != b.status || a.Code != b.code || a.Token != "" {
			t.Errorf("%s = %d %s, want %d %s", name, a.status, a.Code, b.status, b.code)
		}
	}
	if got := s.asked[0] + ", " + s.asked[len(s.asked)-1]; !strings.HasPrefix(got, "night-jobs OK, ") {
		t.Errorf("the hook heard %q", s.asked)
	}

	// A leaked secret takes the backend's own token along too.
	a := ask(lessons, `{"rooms":["art"]}`)
	e2.Leaked = true
	if _, err := s.signIn(a.Token); err != nil {
		t.Errorf("before the leak: %v", err)
	}
	load(t, s.secrets, e1, e2)
	if _, err := s.signIn(a.Token); !errors.Is(err, gateway.ErrUnauthenticated) {
		t.Errorf("the token of a leaked secret still counts: %v", err)
	}
}
