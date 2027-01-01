package signin

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

// a backend that may sign in students and tutors anywhere, for an hour.
func lessonService() Entry {
	return Entry{Backend: "lesson-service", Roles: []string{"student", "tutor"}, Rooms: []string{"*"}, MaxTTLSeconds: 3600}
}

func newEntry(t *testing.T, e Entry) (string, Entry) {
	t.Helper()
	secret, e, err := NewEntry(e)
	if err != nil {
		t.Fatal(err)
	}
	return secret, e
}

func list(t *testing.T, entries ...Entry) []byte {
	t.Helper()
	data, err := json.Marshal(listFile{Secrets: append([]Entry{}, entries...)})
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestNewEntryGoesStraightIntoTheList(t *testing.T) {
	secret, e := newEntry(t, lessonService())
	data := list(t, e)
	got, err := parseList(data)
	if err != nil || len(got) != 1 {
		t.Fatalf("parseList = %v, %v", got, err)
	}
	if got[0].ID == "" || got[0].Leaked {
		t.Fatalf("entry = %+v", got[0])
	}
	if strings.Contains(string(data), secret) || strings.Contains(string(data), secret[len(secretPrefix):len(secretPrefix)+8]) {
		t.Fatal("the entry gives the secret away")
	}
	_, again := newEntry(t, lessonService())
	if again.ID == e.ID || again.SHA256 == e.SHA256 {
		t.Fatal("two secrets share an id or a hash")
	}
}

func mustJSON(v any) []byte {
	data, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return data
}

func TestListsThatAreRefused(t *testing.T) {
	_, good := newEntry(t, lessonService())
	with := func(change func(*Entry)) string {
		e := good
		change(&e)
		return string(list(t, e))
	}
	_, other := newEntry(t, lessonService())
	sameID, sameHash := other, other
	sameID.ID = strings.ToUpper(good.ID)
	sameHash.SHA256 = strings.ToUpper(good.SHA256)
	ok := string(list(t, good))

	for name, tc := range map[string]struct{ data, want string }{
		"empty file":       {"", "not a list of secrets"},
		"cut in half":      {ok[:len(ok)/2], "not a list of secrets"},
		"two lists":        {ok + ok, "something after it"},
		"no secrets field": {"{}", `no "secrets"`},
		"null":             {`{"secrets": null}`, `no "secrets"`},
		"an array":         {"[]", "not a list of secrets"},
		// The one mistake that must not be passed over in silence.
		"leaked misspelled": {strings.Replace(ok, `"id"`, `"leeked":true,"id"`, 1), "unknown field"},

		"no id":            {with(func(e *Entry) { e.ID = "" }), "id must be"},
		"id with a space":  {with(func(e *Entry) { e.ID = "a b" }), "id must be"},
		"no backend":       {with(func(e *Entry) { e.Backend = "" }), "backend must be"},
		"backend with a :": {with(func(e *Entry) { e.Backend = "a:b" }), "backend must be"},
		"no hash":          {with(func(e *Entry) { e.SHA256 = "" }), "sha256 must be"},
		"half a hash":      {with(func(e *Entry) { e.SHA256 = e.SHA256[:32] }), "sha256 must be"},
		"no roles":         {with(func(e *Entry) { e.Roles = nil }), "roles must name"},
		"an empty role":    {with(func(e *Entry) { e.Roles = []string{""} }), "empty entry"},
		"an unknown role":  {with(func(e *Entry) { e.Roles = []string{"teacher"} }), `"teacher" is not`},
		"no rooms":         {with(func(e *Entry) { e.Rooms = nil }), "rooms must name"},
		"not a room id":    {with(func(e *Entry) { e.Rooms = []string{"a b"} }), `"a b" is not a room id`},
		"secrets twice":    {`{"secrets": [], "secrets": []}`, "a field twice"},
		// Two lists put together by hand, and a mark that is taken back in the same breath.
		"leaked twice":                {strings.Replace(ok, `"id"`, `"leaked":true,"leaked":false,"id"`, 1), "a field twice"},
		"LEAKED":                      {strings.Replace(ok, `"id"`, `"LEAKED":true,"id"`, 1), "unknown field"},
		"an entry in the wrong place": {`{"id": "x", "secrets": []}`, "unknown field"},
		"9 seconds":                   {with(func(e *Entry) { e.MaxTTLSeconds = 9 }), "maxTtlSeconds must be"},
		"no longest token":            {with(func(e *Entry) { e.MaxTTLSeconds = 0 }), "maxTtlSeconds must be"},
		"longer than a day":           {with(func(e *Entry) { e.MaxTTLSeconds = 86401 }), "maxTtlSeconds must be"},
		"longer than an int":          {with(func(e *Entry) { e.MaxTTLSeconds = 1 << 62 }), "maxTtlSeconds must be"},
		"the same id":                 {string(list(t, good, sameID)), "secret 2: its id is there twice"},
		"the same hash":               {string(list(t, good, sameHash)), "secret 2: its sha256 is there twice"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := parseList([]byte(tc.data))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want %q in it", err, tc.want)
			}
		})
	}
	if _, err := parseList([]byte(`{"secrets": []}`)); err != nil {
		t.Errorf("an empty list, after the last secret was removed: %v", err)
	}
}

// Whoever pastes the secret where its hash belongs must not find it in the log.
func TestAnErrorNeverRepeatsASecret(t *testing.T) {
	secret, e := newEntry(t, lessonService())
	for name, change := range map[string]func(*Entry){
		"as the hash":    func(e *Entry) { e.SHA256 = secret },
		"as the id":      func(e *Entry) { e.ID = secret },
		"as the backend": func(e *Entry) { e.Backend = secret },
		"as a role":      func(e *Entry) { e.Roles = []string{secret} },
		"as a room":      func(e *Entry) { e.Rooms = []string{secret} },
		"with Bearer":    func(e *Entry) { e.Rooms = []string{"Bearer " + secret} },
	} {
		bad := e
		change(&bad)
		refusedWithout(t, name, list(t, bad), secret)
	}
	refusedWithout(t, "as a field", []byte(strings.Replace(string(list(t, e)), `"id"`, `"`+secret+`":1,"id"`, 1)), secret)
	refusedWithout(t, "instead of an entry", []byte(`{"secrets": ["`+secret+`"]}`), secret)
	refusedWithout(t, "instead of the list", []byte(secret), secret)
}

func refusedWithout(t *testing.T, name string, data []byte, secret string) {
	t.Helper()
	if _, err := parseList(data); err == nil {
		t.Errorf("%s: accepted", name)
	} else if strings.Contains(err.Error(), secret) {
		t.Errorf("%s: the error repeats the secret", name)
	}
}

func TestTheLongestTokenIsOneThatServersAccept(t *testing.T) {
	if MaxTTL != 24*time.Hour {
		t.Fatalf("MaxTTL = %v", MaxTTL)
	}
}
