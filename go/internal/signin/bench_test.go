package signin

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// BenchmarkToken is the work of one token without the network, and BenchmarkSignIn that of checking
// one when an app connects.
func BenchmarkToken(b *testing.B) {
	srv, secret := benchServer(b)
	for b.Loop() {
		srv.bench(b, secret)
	}
}

func BenchmarkSignIn(b *testing.B) {
	srv, secret := benchServer(b)
	token := srv.bench(b, secret)
	for b.Loop() {
		if _, err := srv.signIn(token); err != nil {
			b.Fatal(err)
		}
	}
}

func benchServer(b *testing.B) (*server, string) {
	b.Helper()
	secret, e, err := NewEntry(lessonService())
	if err != nil {
		b.Fatal(err)
	}
	s := &server{secrets: NewSecrets(), keys: NewKeys(time.Now, 0)}
	e.Leaked = false
	if err := s.secrets.Load(mustJSON(listFile{Secrets: []Entry{e}})); err != nil {
		b.Fatal(err)
	}
	if err := s.keys.Load(mustJSON(keyFile{Keys: []Key{NewKey(time.Now())}})); err != nil {
		b.Fatal(err)
	}
	if s.Tokens, err = NewTokens(s.secrets, s.keys, time.Now, nil); err != nil {
		b.Fatal(err)
	}
	return s, secret
}

func (s *server) bench(b *testing.B, secret string) (token string) {
	r := httptest.NewRequest(http.MethodPost, PathToken,
		strings.NewReader(`{"participantId":"user-42","name":"Asha","role":"student","rooms":["maths-7b"]}`))
	r.Header.Set("Authorization", "Bearer "+secret)
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	if w.Code != http.StatusOK {
		b.Fatal(w.Body)
	}
	_, token, _ = strings.Cut(w.Body.String(), `"token":"`)
	token, _, _ = strings.Cut(token, `"`)
	return token
}
