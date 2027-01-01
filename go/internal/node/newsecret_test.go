package node

import (
	"bytes"
	"encoding/json"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/SamarthParnami/aether/go/internal/signin"
)

var (
	secretInText = regexp.MustCompile(`aether_sk_[0-9A-Za-z]+`)
	entryInText  = regexp.MustCompile(`(?m)^\s*(\{.*\})$`)
)

// runNewSecret runs `aether-node new-secret` and returns what an operator copies from its output.
func runNewSecret(t *testing.T, args ...string) (secret, entry string) {
	t.Helper()
	var out, errs bytes.Buffer
	if code := Main(append([]string{"new-secret"}, args...), MapEnv(nil), &out, &errs); code != 0 || errs.Len() > 0 {
		t.Fatalf("new-secret %q: exit %d, stderr %s", args, code, errs.String())
	}
	secrets, entries := secretInText.FindAllString(out.String(), -1), entryInText.FindAllStringSubmatch(out.String(), -1)
	if len(secrets) != 1 || len(entries) != 1 {
		t.Fatalf("printed %d secrets and %d entries, want one of each", len(secrets), len(entries))
	}
	return secrets[0], entries[0][1]
}

// What the command prints works as it is: the entry goes into the list, and the secret lets its backend
// in with the limits that were asked for.
func TestNewSecretCommand(t *testing.T) {
	secret, entry := runNewSecret(t, "-backend", "lesson-service")
	adminSecret, adminEntry := runNewSecret(t, "-backend", "night-jobs", "-roles", "admin", "-rooms", "maths-7b, physics-101", "-max-ttl", "5m")
	s := signin.NewSecrets()
	if err := s.Load([]byte(`{"secrets": [` + entry + `,` + adminEntry + `]}`)); err != nil {
		t.Fatal(err)
	}
	caller := func(secret string) signin.Caller {
		r, _ := http.NewRequest(http.MethodPost, "http://aether.example.com", nil)
		r.Header.Set("Authorization", "Bearer "+secret)
		c, err := s.Authenticate(r.Context(), r)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	if c := caller(secret); c.Name != "lesson-service" || !slices.Equal(c.Roles, []string{"student", "tutor"}) ||
		!slices.Equal(c.Rooms, []string{"*"}) || c.MaxTTL != time.Hour {
		t.Errorf("without flags: %+v; want students and tutors, every room, an hour", c)
	}
	if c := caller(adminSecret); c.Name != "night-jobs" || !slices.Equal(c.Roles, []string{"admin"}) ||
		!slices.Equal(c.Rooms, []string{"maths-7b", "physics-101"}) || c.MaxTTL != 5*time.Minute {
		t.Errorf("with every flag: %+v", c)
	}

	var e signin.Entry
	if err := json.Unmarshal([]byte(entry), &e); err != nil || strings.Contains(entry, secret) || e.Leaked {
		t.Errorf("entry %+v, %v", e, err)
	}
}

func TestNewSecretCommandMistakes(t *testing.T) {
	for _, tc := range []struct {
		args []string
		want string
	}{
		{nil, "backend must be"},
		{[]string{"-backend", "Lesson Service"}, "backend must be"},
		{[]string{"-backend", "x", "-roles", "teacher"}, `"teacher" is not`},
		{[]string{"-backend", "x", "-roles", ""}, "roles must name"},
		{[]string{"-backend", "x", "-rooms", ""}, "rooms must name"},
		{[]string{"-backend", "x", "-max-ttl", "48h"}, "maxTtlSeconds must be"},
		{[]string{"-backend", "x", "-max-ttl", "1"}, "invalid value"},
		{[]string{"-backend", "x", "y"}, "unexpected arguments"},
		{[]string{"-leaked"}, "not defined"},
	} {
		var out, errs bytes.Buffer
		code := Main(append([]string{"new-secret"}, tc.args...), MapEnv(nil), &out, &errs)
		if code != 2 || out.Len() > 0 || !strings.Contains(errs.String(), tc.want) {
			t.Errorf("%q: exit %d, %d bytes printed, stderr %q; want 2, none, and %q", tc.args, code, out.Len(), errs.String(), tc.want)
		}
	}
	var out, errs bytes.Buffer
	if code := Main([]string{"new-secret", "-h"}, MapEnv(nil), &out, &errs); code != 0 || !strings.Contains(errs.String(), "-max-ttl") {
		t.Errorf("-h: exit %d, %q", code, errs.String())
	}
}

// The same for a signing key: servers take its entry as it is.
func TestNewSigningKeyCommand(t *testing.T) {
	var out, errs bytes.Buffer
	if code := Main([]string{"new-signing-key"}, MapEnv(nil), &out, &errs); code != 0 || errs.Len() > 0 {
		t.Fatalf("exit %d, %s", code, errs.String())
	}
	entries := entryInText.FindAllStringSubmatch(out.String(), -1)
	if len(entries) != 1 {
		t.Fatalf("printed %d entries", len(entries))
	}
	if err := signin.NewKeys(time.Now, 0).Load([]byte(`{"keys": [` + entries[0][1] + `]}`)); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	if code := Main([]string{"new-signing-key", "x"}, MapEnv(nil), &out, &errs); code != 2 || out.Len() > 0 {
		t.Errorf("with an argument: exit %d, %d bytes printed", code, out.Len())
	}
}
