package node

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/SamarthParnami/aether/go/internal/gateway"
	"github.com/SamarthParnami/aether/go/internal/signin"
)

// postJSON posts body with the token and returns the status and the answer.
func postJSON(t *testing.T, url, token, body string) (int, map[string]any) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	var a map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&a)
	return resp.StatusCode, a
}

// One-off calls on a running node: the backend's own token, and with it one event into a class.
func TestProcessOneOffCalls(t *testing.T) {
	f := newSignInFiles(t)
	secret, e := newTestSecret(t, "lesson-service")
	e.Roles, e.Rooms = []string{"student", "admin"}, []string{"room-a", "room-b"}
	f.setSecrets(e)
	f.setKeys(signin.NewKey(time.Now()))
	c := spawn(t, f.env(nil))
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	backends := "http://" + c.addrs["tokens"]
	status, a := postJSON(t, backends+signin.PathServiceToken, secret, "")
	own, _ := a["token"].(string)
	if status != http.StatusOK || own == "" {
		t.Fatalf("POST %s = %d %v", signin.PathServiceToken, status, a["code"])
	}
	_, token := askTokenFor(t, c.addrs["tokens"], secret, "alice", "student")
	alice := signInToClass(ctx, t, c.addrs["http"], token, "alice")
	// A backend that stays in a room connects to the address that it has already.
	lessons := signInToClass(ctx, t, c.addrs["tokens"], own, "service:lesson-service")

	slide := func(room string, n int, key string) string {
		return fmt.Sprintf(`{"roomId":%q,"event":{"slideSet":{"deckId":"d","slideIndex":%d}},"idempotencyKey":%q}`, room, n, key)
	}
	status, a = postJSON(t, backends+gateway.PathCommit, own, slide("room-a", 4, "k1"))
	if status != http.StatusOK || a["roomSeq"] != 1.0 || a["repeated"] != false {
		t.Errorf("the call = %d %v, want event 1", status, a)
	}
	if ev := alice.mustRecv(ctx).GetEvent(); ev.GetRoomSeq() != 1 || ev.GetBody().GetSlideSet().GetSlideIndex() != 4 {
		t.Errorf("the class sees %v, want slide 4", ev)
	}
	if ev := lessons.mustRecv(ctx).GetEvent(); ev.GetRoomSeq() != 1 || ev.GetBody().GetSlideSet().GetSlideIndex() != 4 {
		t.Errorf("the backend in the room sees %v, want slide 4", ev)
	}
	status, a = postJSON(t, backends+gateway.PathCommit, own, slide("room-a", 4, "k1"))
	if status != http.StatusOK || a["repeated"] != true {
		t.Errorf("the same call again = %d %v, want a repeat", status, a)
	}
	// A room that nobody is in, and that no node has.
	if status, a = postJSON(t, backends+gateway.PathCommit, own, slide("room-b", 1, "k1")); status != http.StatusOK || a["roomSeq"] != 1.0 {
		t.Errorf("a call to an empty room = %d %v, want event 1", status, a)
	}

	for name, r := range map[string]struct {
		token, body string
		status      int
		code        string
	}{
		"the secret in the token's place": {secret, slide("room-a", 5, "k2"), 401, "TOKEN_REFUSED"},
		"a person's token":                {token, slide("room-a", 5, "k2"), 403, "NOT_ALLOWED"},
		"a room of somebody else":         {own, slide("room-c", 5, "k2"), 403, "NOT_ALLOWED"},
		"an event that does nothing":      {own, `{"roomId":"room-a","event":{"adminOverride":{}}}`, 403, "NOT_ALLOWED"},
	} {
		if status, a := postJSON(t, backends+gateway.PathCommit, r.token, r.body); status != r.status || a["code"] != r.code {
			t.Errorf("%s = %d %v, want %d %s", name, status, a["code"], r.status, r.code)
		}
	}
	for _, path := range []string{signin.PathServiceToken, gateway.PathCommit} {
		for _, other := range []string{"http", "metrics", "admin", "rpc"} {
			if status, _ := postJSON(t, "http://"+c.addrs[other]+path, own, slide("room-a", 5, "k2")); status != http.StatusNotFound {
				t.Errorf("POST %s on the %s listener = %d, want 404", path, other, status)
			}
		}
		if got := httpStatus(t, backends+path); got != http.StatusMethodNotAllowed {
			t.Errorf("GET %s = %d, want 405", path, got)
		}
	}
	resp, err := http.Get("http://" + c.addrs["metrics"] + PathMetrics)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	m := parseExposition(t, resp.Body)
	for series, want := range map[string]float64{
		`aether_calls_total{backend="lesson-service",code="OK"}`:          3,
		`aether_calls_total{backend="lesson-service",code="NOT_ALLOWED"}`: 2,
		`aether_calls_total{backend="",code="NOT_ALLOWED"}`:               1,
		`aether_calls_total{backend="",code="TOKEN_REFUSED"}`:             1,
	} {
		if m[series] != want {
			t.Errorf("%s = %v, want %v", series, m[series], want)
		}
	}
}
