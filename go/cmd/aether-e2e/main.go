// Command aether-e2e is a TEST SERVER for the browser tests and the local demo. It runs the real
// gateway, owner, sign-in check and classroom policy in one process, on a log that survives kill -9,
// and it hands a token to anyone who asks. See README.md. Never deploy it.
package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"google.golang.org/protobuf/proto"

	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/fanout"
	"github.com/SamarthParnami/aether/go/internal/gateway"
	"github.com/SamarthParnami/aether/go/internal/ownerrpc"
	"github.com/SamarthParnami/aether/go/internal/policy/classroom"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

const (
	nodeID   = "e2e"
	leaseTTL = 10 * time.Second
	issuer   = "aether-e2e"
	audience = "aether"

	secretSize = 32
)

func main() {
	addr := flag.String("addr", "127.0.0.1:8080", "loopback address to listen on")
	data := flag.String("data", ".dev/e2e", "directory that holds the rooms")
	flag.Parse()
	slog.Warn("TEST SERVER — not for production")
	if err := run(*addr, *data); err != nil {
		slog.Error("aether-e2e stopped", "err", err)
		os.Exit(1)
	}
}

func run(addr, data string) error {
	public, err := listenLoopback(addr)
	if err != nil {
		return err
	}
	rpc, err := listenLoopback("127.0.0.1:0")
	if err != nil {
		return errors.Join(err, public.Close())
	}
	owner, client, err := handlers(data, rpc.Addr().String())
	if err != nil {
		return errors.Join(err, rpc.Close(), public.Close())
	}
	failed := make(chan error, 2)
	serve := func(l net.Listener, h http.Handler) {
		failed <- (&http.Server{Handler: h, ReadHeaderTimeout: 10 * time.Second}).Serve(l)
	}
	go serve(rpc, owner)
	go serve(public, client)
	slog.Info("listening", "addr", public.Addr().String(), "data", data)
	return <-failed
}

// listenLoopback refuses any address another machine could reach: this server gives tokens away.
func listenLoopback(addr string) (net.Listener, error) {
	l, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	if tcp, ok := l.Addr().(*net.TCPAddr); !ok || !tcp.IP.IsLoopback() {
		return nil, errors.Join(fmt.Errorf("%s is not a loopback address", addr), l.Close())
	}
	return l, nil
}

// handlers builds the owner's RPC handler and the clients' handler over the rooms in dir.
func handlers(dir, rpcAddr string) (owner, client http.Handler, err error) {
	store, err := openFileLog(dir)
	if err != nil {
		return nil, nil, err
	}
	secret, err := loadSecret(filepath.Join(dir, "secret"))
	if err != nil {
		return nil, nil, errors.Join(err, store.Close())
	}
	key, err := gateway.NewHS256Key(secret)
	if err != nil {
		return nil, nil, errors.Join(err, store.Close())
	}
	auth, err := gateway.NewJWTAuthenticator(gateway.JWTConfig{
		Issuer: issuer, Audience: audience, Keys: key,
		Leeway: -1, // one clock, and the tests expire tokens within seconds
	})
	if err != nil {
		return nil, nil, errors.Join(err, store.Close())
	}

	leases, err := newSoleNode(store, rpcAddr)
	if err != nil {
		return nil, nil, errors.Join(err, store.Close())
	}
	rt := roomruntime.New(store, fanout.NewMemory(),
		roomruntime.WithEphemeralFanout(fanout.NewMemoryEphemeral()),
		roomruntime.WithNodeID(nodeID), roomruntime.WithAddr(rpcAddr),
		roomruntime.WithCoordinator(leases), roomruntime.WithLeaseTTL(leaseTTL))
	rpc := http.NewServeMux()
	rpc.Handle(ownerrpc.NewHandler(rt)) // the owner's mount, request size limit included

	mux := http.NewServeMux()
	mux.Handle("/v1/ws", gateway.NewServer(auth, gateway.NewOwnerLocator(leases),
		gateway.WithClientIDSecret(secret), gateway.WithAuthorizer(authorizer{}),
		gateway.WithOriginPatterns("localhost:*", "127.0.0.1:*")))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.Handle("POST /v1/dev/mint", mint(secret))
	mux.Handle("GET /v1/dev/log", wholeLog(store))
	return rpc, mux, nil
}

// soleNode gives every unowned room to this node, the only one there is. A fresh coord.Memory counts
// from 1 again, so each start lifts its tokens above every token of the starts before it.
type soleNode struct {
	*coord.Memory
	addr string
	base uint64
}

const (
	startsRoom     = "server starts" // no client can join it: a room id has no spaces
	tokensPerStart = 1 << 32
)

func newSoleNode(store *fileLog, addr string) (*soleNode, error) {
	base := store.TopEpoch() + tokensPerStart
	// The log remembers this start, even if no room is ever written under one of its tokens.
	if err := store.Fence(context.Background(), startsRoom, base); err != nil {
		return nil, err
	}
	return &soleNode{Memory: coord.NewMemory(), addr: addr, base: base}, nil
}

func (n *soleNode) raise(l coord.Lease, ok bool, err error) (coord.Lease, bool, error) {
	if ok {
		l.Token += n.base
	}
	return l, ok, err
}

func (n *soleNode) Claim(ctx context.Context, room, owner, addr string, now time.Time, ttl time.Duration) (coord.Lease, bool, error) {
	return n.raise(n.Memory.Claim(ctx, room, owner, addr, now, ttl))
}

func (n *soleNode) Renew(ctx context.Context, room, owner string, now time.Time, ttl time.Duration) (coord.Lease, bool, error) {
	return n.raise(n.Memory.Renew(ctx, room, owner, now, ttl))
}

func (n *soleNode) Current(ctx context.Context, room string, now time.Time) (coord.Lease, bool, error) {
	if l, ok, err := n.Memory.Current(ctx, room, now); ok || err != nil {
		return n.raise(l, ok, err)
	}
	return n.Claim(ctx, room, nodeID, n.addr, now, leaseTTL)
}

// authorizer applies the classroom policy.
type authorizer struct{}

func (authorizer) Authorize(_ context.Context, p gateway.Principal, room string, a gateway.Action, body proto.Message) error {
	s := classroom.Subject{ID: p.ID, Role: p.Role, Rooms: p.Rooms}
	if d := classroom.Decide(s, room, classroom.Action(a), body); !d.Allow {
		return fmt.Errorf("%w: %s", gateway.ErrForbidden, d.Reason)
	}
	return nil
}

// mint signs a token for whoever the caller says they are.
func mint(secret []byte) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			Sub   string   `json:"sub"`
			Name  string   `json:"name"`
			Role  string   `json:"role"`
			Rooms []string `json:"rooms"`
			TTL   int64    `json:"ttl_seconds"`
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16)).Decode(&in); err != nil || in.Sub == "" {
			http.Error(w, "want {sub, name, role, rooms, ttl_seconds}", http.StatusBadRequest)
			return
		}
		for _, room := range in.Rooms { // the gateway would refuse the whole token, and a browser cannot see why
			if !gateway.ValidRoomID(room) {
				http.Error(w, fmt.Sprintf("%q is not a room id", room), http.StatusBadRequest)
				return
			}
		}
		if in.TTL <= 0 || in.TTL > 86400 {
			in.TTL = 3600
		}
		now := time.Now()
		expires := now.Add(time.Duration(in.TTL) * time.Second)
		token, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
			"iss": issuer, "aud": audience, "sub": in.Sub, "name": in.Name, "role": in.Role,
			"rooms": in.Rooms, "iat": now.Unix(), "exp": expires.Unix(),
		}).SignedString(secret)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"token": token, "expires_at": expires.Format(time.RFC3339)})
	})
}

// wholeLog answers with every event that a room was ever given, each as its Protobuf bytes in base64. A room itself
// keeps only the last few hundred; the tests hold what the apps did against all of them.
func wholeLog(store *fileLog) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		events, err := store.events(r.URL.Query().Get("room"))
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"events": events})
	})
}

// loadSecret returns the key next to the log, creating it on first use. It must outlive a restart:
// client ids derive from it, and a client that came back under another id would write twice.
func loadSecret(name string) ([]byte, error) {
	b, err := os.ReadFile(name) //nolint:gosec // our own data directory
	if err == nil {
		if len(b) != secretSize {
			return nil, fmt.Errorf("%s holds %d bytes, want %d", name, len(b), secretSize)
		}
		return b, os.Chmod(name, 0o600)
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	b = make([]byte, secretSize)
	if _, err := rand.Read(b); err != nil {
		return nil, err
	}
	// Through another name, so that a kill cannot leave half a key.
	if err := os.WriteFile(name+".new", b, 0o600); err != nil {
		return nil, err
	}
	return b, os.Rename(name+".new", name)
}
