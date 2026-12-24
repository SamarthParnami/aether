package gateway_test

import (
	"context"
	"net"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/gateway"
)

// The unary bound over a real loopback socket and the locator's DEFAULT HTTP client (the DST tests
// inject an in-memory one): an owner that accepts the TCP connection and then never answers — a
// split after the handshake — turns a Join into Error UNAVAILABLE once the bound fires, rather than
// a Join that never completes.
func TestOwnerCallTimeoutOverTCPWithDefaultClient(t *testing.T) {
	const bound = 100 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var (
		mu   sync.Mutex
		held []net.Conn
	)
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			held = append(held, c) // accepted, never read: requests vanish
			mu.Unlock()
		}
	}()
	defer func() {
		_ = ln.Close()
		mu.Lock()
		defer mu.Unlock()
		for _, c := range held {
			_ = c.Close()
		}
	}()

	co := coord.NewMemory()
	mustClaim(t, co, "room", "silent", ln.Addr().String(), time.Now(), time.Minute)
	gw := httptest.NewServer(gateway.NewServer(
		gateway.DevAuthenticator{Header: authHeader},
		gateway.NewOwnerLocator(co, gateway.WithOwnerCallTimeout(bound)),
	))
	defer gw.Close()

	ws := dial(ctx, t, gw, "user-1")
	defer func() { _ = ws.Close(websocket.StatusNormalClosure, "") }()

	start := time.Now()
	writeFrame(ctx, t, ws, &aetherv1.ClientMessage{Body: &aetherv1.ClientMessage_Join{Join: &aetherv1.Join{
		RoomId: "room", SessionNonce: "n",
	}}})
	if e := readFrame(ctx, t, ws).GetError(); e.GetCode() != "UNAVAILABLE" {
		t.Fatalf("join on a silent owner = %v, want Error UNAVAILABLE", e)
	}
	if took := time.Since(start); took < bound {
		t.Fatalf("Error after %v, before the %v bound: something other than the timeout failed the call", took, bound)
	}
}
