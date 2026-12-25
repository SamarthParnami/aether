package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/gateway"

	"github.com/coder/websocket"
)

func TestListensOnLoopbackOnly(t *testing.T) {
	for _, addr := range []string{"0.0.0.0:0", "[::]:0", ":0"} {
		if l, err := listenLoopback(addr); err == nil {
			_ = l.Close()
			t.Errorf("listened on %s", addr)
		}
	}
	l, err := listenLoopback("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	_ = l.Close()
}

// TestMain lets a test start this binary as the server itself, so that it can really be killed.
func TestMain(m *testing.M) {
	if os.Getenv("AETHER_E2E_SERVE") != "" {
		main()
		return
	}
	os.Exit(m.Run())
}

func command(t *testing.T, args ...string) *exec.Cmd {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	cmd := exec.CommandContext(ctx, os.Args[0], args...) //nolint:gosec // this test binary
	cmd.Env = append(os.Environ(), "AETHER_E2E_SERVE=1")
	return cmd
}

// node starts the server over dir as its own process. kill is kill -9.
func node(t *testing.T, dir string) (addr string, kill func()) {
	t.Helper()
	cmd := command(t, "-addr", "127.0.0.1:0", "-data", dir)
	stderr, err := cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	kill = sync.OnceFunc(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	t.Cleanup(kill)
	var log strings.Builder
	for lines := bufio.NewScanner(stderr); lines.Scan(); {
		log.WriteString(lines.Text() + "\n")
		if _, rest, ok := strings.Cut(lines.Text(), "listening addr="); ok {
			if !strings.Contains(log.String(), "TEST SERVER — not for production") {
				t.Error("started without the warning")
			}
			go func() { _, _ = io.Copy(io.Discard, stderr) }()
			addr, _, _ = strings.Cut(rest, " ")
			return addr, kill
		}
	}
	t.Fatalf("did not start:\n%s", &log)
	return "", nil
}

func TestRefusesToServeOtherMachines(t *testing.T) {
	out, err := command(t, "-addr", "0.0.0.0:0", "-data", t.TempDir()).CombinedOutput()
	if err == nil || !strings.Contains(string(out), "not a loopback address") {
		t.Errorf("err %v, output:\n%s", err, out)
	}
}

// A lease token never comes back, whether or not a room was written under it.
func TestTokensGrowOverRestarts(t *testing.T) {
	ctx, dir, now := context.Background(), t.TempDir(), time.Now()
	var last uint64
	for start := 1; start <= 3; start++ {
		store := openT(t, dir)
		n, err := newSoleNode(store, "a")
		if err != nil {
			t.Fatal(err)
		}
		for i := range 3 { // each claim finds the lease before it expired
			lease, ok, err := n.Current(ctx, "r", now.Add(time.Duration(i)*2*leaseTTL))
			if err != nil || !ok || lease.Token <= last {
				t.Fatalf("start %d: token %d after %d (%v, %v)", start, lease.Token, last, ok, err)
			}
			last = lease.Token
		}
		killT(t, store)
	}
}

func TestSecretIsPrivateAndNeverReplaced(t *testing.T) {
	name := filepath.Join(t.TempDir(), "secret")
	first, err := loadSecret(name)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(name, 0o644); err != nil { //nolint:gosec // the point of the test
		t.Fatal(err)
	}
	again, err := loadSecret(name)
	if err != nil || !bytes.Equal(first, again) {
		t.Errorf("another secret on the second start (%v)", err)
	}
	if info, err := os.Stat(name); err != nil || info.Mode().Perm() != 0o600 {
		t.Errorf("mode %v, %v; want 0600", info.Mode(), err)
	}
	if err := os.WriteFile(name, first[:31], 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadSecret(name); err == nil {
		t.Error("replaced a damaged secret: every client would come back as someone else")
	}
}

func TestMintRefusesABadRoom(t *testing.T) {
	for room, want := range map[string]int{
		"physics-101": http.StatusOK, "Physics 101": http.StatusBadRequest, "*": http.StatusBadRequest, "": http.StatusBadRequest,
		startsRoom: http.StatusBadRequest,
	} {
		body, err := json.Marshal(map[string]any{"sub": "tara", "rooms": []string{"r", room}})
		if err != nil {
			t.Fatal(err)
		}
		w := httptest.NewRecorder()
		mint(make([]byte, secretSize)).ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(body)))
		if w.Code != want {
			t.Errorf("room %q: %d, want %d", room, w.Code, want)
		}
	}
}

func TestAnExpiredTokenIsRefusedAtOnce(t *testing.T) {
	addr, _ := node(t, t.TempDir())
	tok := mintT(t, addr, `{"sub":"tara","role":"tutor","rooms":["r"],"ttl_seconds":1}`)
	time.Sleep(2100 * time.Millisecond)
	_, res, err := websocket.Dial(context.Background(), "ws://"+addr+"/v1/ws?access_token="+tok, nil) //nolint:bodyclose // the library closes it
	if err == nil || res == nil || res.StatusCode != http.StatusUnauthorized {
		t.Errorf("err %v, response %v; want 401", err, res)
	}
}

func token(t *testing.T, addr, role string) string {
	t.Helper()
	return mintT(t, addr, `{"sub":"tara","name":"Tara","role":"`+role+`","rooms":["r"]}`)
}

func mintT(t *testing.T, addr, body string) string {
	t.Helper()
	res, err := http.Post("http://"+addr+"/v1/dev/mint", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	var out struct{ Token string }
	if err := json.NewDecoder(res.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	return out.Token
}

// join opens a session and returns its first answer.
func join(t *testing.T, addr, token string) (*websocket.Conn, *aetherv1.ServerMessage) {
	t.Helper()
	ws, _, err := websocket.Dial( //nolint:bodyclose // the library closes it
		context.Background(), "ws://"+addr+"/v1/ws?access_token="+token, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ws.CloseNow() })
	say(t, ws, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Join{
		Join: &aetherv1.Join{RoomId: "r", SessionNonce: "n"},
	}})
	return ws, hear(t, ws)
}

func say(t *testing.T, ws *websocket.Conn, m *aetherv1.ClientMessage) {
	t.Helper()
	b, err := proto.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	if err := ws.Write(context.Background(), websocket.MessageBinary, b); err != nil {
		t.Fatal(err)
	}
}

func hear(t *testing.T, ws *websocket.Conn) *aetherv1.ServerMessage {
	t.Helper()
	_, b, err := ws.Read(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	m := &aetherv1.ServerMessage{}
	if err := proto.Unmarshal(b, m); err != nil {
		t.Fatal(err)
	}
	return m
}

func slide(clientSeq uint64) *aetherv1.ClientMessage {
	return &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Commit{Commit: &aetherv1.Commit{
		RoomId: "r", ClientSeq: clientSeq,
		Body: &aetherv1.EventBody{Kind: &aetherv1.EventBody_SlideSet{SlideSet: &aetherv1.SlideSet{DeckId: "d"}}},
	}}}
}

// A server started again after kill -9 knows the room, the token and the client, and can write on: it is not fenced
// off by its own earlier life.
func TestRestartKeepsRoomsTokensAndClients(t *testing.T) {
	dir := t.TempDir()
	addr, kill := node(t, dir)
	tok := token(t, addr, "tutor")
	var id string
	for life := uint64(1); life <= 3; life++ {
		ws, m := join(t, addr, tok)
		joined := m.GetJoined()
		if joined.GetCurrentSeq() != life-1 {
			t.Fatalf("life %d joined at %d (%v), want %d", life, joined.GetCurrentSeq(), m, life-1)
		}
		if life > 1 && joined.GetClientId() != id {
			t.Fatalf("life %d gave another client id", life)
		}
		id = joined.GetClientId()
		say(t, ws, slide(life))
		for {
			m := hear(t, ws)
			if n := m.GetNack(); n != nil {
				t.Fatalf("life %d refused the write: %v", life, n)
			}
			if e := m.GetEvent(); e != nil {
				if e.GetRoomSeq() != life {
					t.Fatalf("life %d wrote event %d", life, e.GetRoomSeq())
				}
				break
			}
		}
		kill()
		addr, kill = node(t, dir)
	}
}

func TestAppliesTheClassroomPolicy(t *testing.T) {
	addr, _ := node(t, t.TempDir())
	ws, _ := join(t, addr, token(t, addr, "student"))
	say(t, ws, slide(1))
	for {
		m := hear(t, ws)
		if m.GetEvent() != nil {
			t.Fatal("a student moved the slide")
		}
		if n := m.GetNack(); n != nil {
			if n.GetReason() != aetherv1.NackReason_NACK_REASON_PERMISSION_DENIED {
				t.Errorf("refused with %v", n.GetReason())
			}
			break
		}
	}
	err := authorizer{}.Authorize(context.Background(),
		gateway.Principal{ID: "s", Role: "student", Rooms: []string{"r"}}, "other", gateway.ActionJoin, nil)
	if !errors.Is(err, gateway.ErrForbidden) {
		t.Errorf("joined a room outside the token: %v", err)
	}
}
