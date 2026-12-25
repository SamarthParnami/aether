// Package scenario runs worst cases against real aether-node processes: a "class" is one node (or
// several), a room, a witness, and student/teacher drivers that reach the node only through a
// fault-injecting WebSocket proxy. After the faults, the class heals, converges and is judged by
// the history checker.
//
// The checker needs each room's log, the only truth. Where the node keeps it in DynamoDB
// (AETHER_STORE=dynamodb), the scenario reads it straight from DynamoDB Local; with the in-memory
// store it falls back to a witness: a client connected to the node directly (no proxy, no faults)
// that joins before the first commit and records every event. Against a witness, "lost" means no
// client — not even a faultless one — saw a confirmed commit; the I1/I4 log checks get their full
// meaning only against DynamoDB. [Class.TruthKind] says which one a run used.
package scenario

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/test/chaos/check"
	"github.com/SamarthParnami/aether/test/chaos/clients/goclient"
	"github.com/SamarthParnami/aether/test/chaos/faultproxy"
	"github.com/SamarthParnami/aether/test/chaos/history"
	"github.com/SamarthParnami/aether/test/chaos/nodeproc"
)

// Config shapes one class.
type Config struct {
	// Seed drives every fault decision and every client's choices. A failing run prints it.
	Seed uint64
	// Room is the room the class meets in. Default "class-<seed>".
	Room string
	// Students is how many client drivers join through the proxy. Default 4.
	Students int
	// NodeEnv is added to the node's environment.
	NodeEnv map[string]string
	// CommitRetry is how often a driver re-sends an unconfirmed commit. Default 500ms.
	CommitRetry time.Duration
	// SlowRead makes the named students slow readers (sleep after every frame).
	SlowRead map[int]time.Duration
	// JWT signs every client in with a real HS256 token, verified by the node's production
	// sign-in path, instead of dev sign-in (?principal=). It needs a node that serves
	// AETHER_AUTH_MODE=jwt; the scenario skips unless AETHER_JWT_HS256_SECRET_FILE is set (see
	// Needs). Each client mints a fresh token for its room on every dial, as an app refreshes one.
	JWT bool
	// TokenTTL is the lifetime of the token student i gets on each dial (default 10 minutes). A
	// short one expires mid-class: the node closes the connection with 4401 at exp + its leeway.
	TokenTTL map[int]time.Duration
}

// Class is one running scenario.
type Class struct {
	t    testing.TB
	cfg  Config
	ctx  context.Context
	stop context.CancelFunc

	Node *nodeproc.Node
	// Proxy carries every student's WebSocket. Each student names its fault stream (by its name),
	// so a seed replays the same faults per student however their connects interleave.
	Proxy    *faultproxy.WSProxy
	Students []*goclient.Client
	Witness  *goclient.Client
	// Auth mints the class's sign-in tokens (nil without Config.JWT).
	Auth *Issuer

	mu       sync.Mutex
	commits  map[*goclient.Client][]uint64 // client_seqs each student committed
	extra    []history.Client              // histories of drivers that left early
	watched  []func() history.Client       // other drivers' live histories, for the artifacts
	nodeLogs map[string][]byte             // output of nodes that already exited
}

// New starts a node and a class around it, every student joined (and the witness first).
func New(t testing.TB, cfg Config) *Class {
	t.Helper()
	if cfg.Room == "" {
		cfg.Room = fmt.Sprintf("class-%d", cfg.Seed)
	}
	if cfg.Students == 0 {
		cfg.Students = 4
	}
	if cfg.CommitRetry == 0 {
		cfg.CommitRetry = 500 * time.Millisecond
	}
	t.Logf("scenario seed %d, room %s", cfg.Seed, cfg.Room)
	ctx, stop := context.WithCancel(context.Background())
	c := &Class{t: t, cfg: cfg, ctx: ctx, stop: stop, commits: map[*goclient.Client][]uint64{}, nodeLogs: map[string][]byte{}}
	t.Cleanup(c.close)

	env := map[string]string{}
	if cfg.JWT {
		require(t, Needs{JWT: true})
		c.Auth = newIssuer(t)
		maps.Copy(env, c.Auth.Env(writeSecret(t, 32)))
	}
	maps.Copy(env, cfg.NodeEnv)
	node, err := nodeproc.Start(t, nodeproc.Config{Binary: nodeproc.Binary(t), Name: "n1", Env: env})
	if err != nil {
		t.Fatal(err)
	}
	c.Node = node
	p, err := faultproxy.NewWS("class", "127.0.0.1:0", "ws://"+node.HTTP, faultproxy.NewRand(cfg.Seed))
	if err != nil {
		t.Fatal(err)
	}
	c.Proxy = p

	// The witness joins first, straight to the node, so it sees every event from room_seq 1.
	c.Witness = c.client("witness", "ws://"+node.HTTP+"/v1/ws", 0, 0)
	c.Witness.Start(ctx)
	c.waitJoined(c.Witness)
	for i := range cfg.Students {
		s := c.client(fmt.Sprintf("s%d", i), p.URL()+"/v1/ws", cfg.SlowRead[i], cfg.TokenTTL[i]) // the proxy keeps the path
		c.Students = append(c.Students, s)
		s.Start(ctx)
	}
	for _, s := range c.Students {
		c.waitJoined(s)
	}
	return c
}

func (c *Class) client(name, url string, slow, tokenTTL time.Duration) *goclient.Client {
	h := http.Header{}
	h.Set(faultproxy.StreamHeader, name)
	cfg := goclient.Config{
		URLs:        []string{url + "?principal=" + name},
		Header:      h,
		Room:        c.cfg.Room,
		Name:        name,
		Rand:        rand.New(rand.NewPCG(c.cfg.Seed, hash(name))),
		CommitRetry: c.cfg.CommitRetry,
		SlowRead:    slow,
	}
	if c.Auth != nil {
		if tokenTTL == 0 {
			tokenTTL = 10 * time.Minute
		}
		cfg.URLs = []string{url}
		cfg.Header = nil
		cfg.HeaderFunc = func() http.Header { // a fresh token on every dial
			// The writers commit kv_set, which the classroom policy allows staff only.
			h := bearer(c.Auth.Tutor(name, tokenTTL, c.cfg.Room))
			h.Set(faultproxy.StreamHeader, name)
			return h
		}
	}
	return goclient.New(cfg)
}

func hash(s string) uint64 {
	var h uint64 = 14695981039346656037
	for i := range len(s) {
		h ^= uint64(s[i])
		h *= 1099511628211
	}
	return h
}

// bound is how long anything that must happen may take on a loaded machine. Reaching it fails
// the scenario; it is never a sleep.
const bound = 90 * time.Second

func (c *Class) waitJoined(cl *goclient.Client) {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), bound)
	defer cancel()
	if err := cl.Wait(ctx, func() bool { return cl.ClientID() != "" }); err != nil {
		c.t.Fatalf("%s never joined (%v); node output:\n%s", cl.History().Name, err, c.Node.Output())
	}
}

// Commit has student i commit n key/value sets (keys "<name>/<k>"), without waiting.
func (c *Class) Commit(i, n int) {
	s := c.Students[i]
	name := s.History().Name
	c.mu.Lock()
	defer c.mu.Unlock()
	for k := range n {
		key := fmt.Sprintf("%s/%d", name, len(c.commits[s])+k)
		seq := s.Commit(&aetherv1.EventBody{Kind: &aetherv1.EventBody_KvSet{KvSet: &aetherv1.KeyValueSet{
			Key: key, Value: []byte(fmt.Sprintf("v%d", c.cfg.Seed)),
		}}})
		c.commits[s] = append(c.commits[s], seq)
	}
}

// WarmUp has every student commit once and waits, without faults, until everyone holds those
// commits. Afterwards every cursor is past 0, so a reconnect is always a resume from the cursor —
// the path the faults that follow are meant to exercise. (A cold class is its own pinned case:
// see TestW06W07W08W09_FrameFaultsDuringAClass.)
func (c *Class) WarmUp() {
	c.t.Helper()
	c.CommitAll(1)
	c.Settle()
}

// Storm cuts every student's connection at the same moment and waits until each one has
// reconnected and re-joined (a new session, not the one that was cut).
func (c *Class) Storm() {
	c.t.Helper()
	before := make([]int, len(c.Students))
	for i, s := range c.Students {
		before[i] = s.Stats().Reconnects
	}
	c.Proxy.Cut()
	ctx, cancel := context.WithTimeout(context.Background(), bound)
	defer cancel()
	for i, s := range c.Students {
		back := func() bool { return s.Stats().Reconnects > before[i] && s.Connected() }
		if err := s.Wait(ctx, back); err != nil {
			c.t.Fatalf("%s never came back from the storm (%v)\n%s", s.History().Name, err, c.describe())
		}
	}
}

// CommitAll has every student commit n.
func (c *Class) CommitAll(n int) {
	for i := range c.Students {
		c.Commit(i, n)
	}
}

// Converge clears every fault and waits until every commit is confirmed and every client —
// students and witness — is at the same cursor, the room's head. It fails the test when that
// does not happen within the bound: a class that does not catch up without a reload is the
// failure this suite exists to find.
func (c *Class) Converge() {
	c.t.Helper()
	c.Proxy.Clear()
	c.Proxy.Heal()
	c.Settle()
}

// Settle waits, with whatever faults are in force, until every commit is confirmed and every
// client is at the room's head (see Converge). Under frame faults this is recovery doing its
// work: a dropped commit is re-sent, a dropped event is a gap the client resumes over.
func (c *Class) Settle() {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(c.ctx, bound)
	defer cancel()
	c.mu.Lock()
	total := 0
	type want struct {
		cl  *goclient.Client
		seq uint64
	}
	var waits []want
	for cl, seqs := range c.commits {
		total += len(seqs)
		for _, s := range seqs {
			waits = append(waits, want{cl, s})
		}
	}
	c.mu.Unlock()
	for _, w := range waits {
		if _, err := w.cl.WaitConfirmed(ctx, w.seq); err != nil {
			c.t.Fatalf("converge: %s commit %d: %v\n%s", w.cl.History().Name, w.seq, err, c.describe())
		}
	}
	// Every commit confirmed: the head is at least the number of commits (more if a duplicate
	// slipped into the log, which the checker then reports). Everyone must reach the witness's
	// head; the checker then judges what they hold.
	head := uint64(total)
	for {
		for _, cl := range c.all() {
			if err := cl.WaitCursor(ctx, head); err != nil {
				c.t.Fatalf("converge: %v\n%s", err, c.describe())
			}
		}
		if h := c.Witness.Cursor(); h > head {
			head = h // something past the commits arrived; catch everyone up to it too
			continue
		}
		return
	}
}

func (c *Class) all() []*goclient.Client {
	return append([]*goclient.Client{c.Witness}, c.Students...)
}

func (c *Class) describe() string {
	var b strings.Builder
	for _, cl := range c.all() {
		st := cl.Stats()
		h := cl.History()
		fmt.Fprintf(&b, "  %s: cursor %d, outstanding %d, connected %v, dials %d, reconnects %d\n",
			h.Name, cl.Cursor(), cl.Outstanding(), cl.Connected(), st.Dials, st.Reconnects)
		if cl.Outstanding() > 0 || cl.Cursor() != c.Witness.Cursor() {
			from := max(0, len(h.Records)-8)
			for _, r := range h.Records[from:] {
				fmt.Fprintf(&b, "      %s seq=%d head=%d cseq=%d applied=%v %s%s%s%s\n", r.Kind, r.Seq, r.Head, r.ClientSeq, r.Applied, r.Reason, r.Code, r.Msg, r.Note)
			}
		}
	}
	ps := c.Proxy.Stats()
	fmt.Fprintf(&b, "  proxy: %+v\n", ps)
	return b.String()
}

// TruthKind is "dynamodb" when the log was read from DynamoDB, "witness" otherwise.
func (c *Class) TruthKind() string {
	if c.cfg.NodeEnv["AETHER_STORE"] == "dynamodb" {
		return "dynamodb"
	}
	return "witness"
}

// Verify stops every driver, reads the truth and runs the checker. Any violation fails the test;
// the report is returned for the scenario's own "teeth" assertions (that its faults happened).
func (c *Class) Verify(opts check.Options) check.Report {
	c.t.Helper()
	witness := c.Witness.Close()
	var clients []history.Client
	for _, s := range c.Students {
		clients = append(clients, s.Close())
	}
	c.mu.Lock()
	clients = append(clients, c.extra...)
	logs := maps.Clone(c.nodeLogs)
	c.mu.Unlock()
	clients = append(clients, witness)
	logs[c.Node.Name()+"@"+fmt.Sprint(c.Node.Pid())] = []byte(c.Node.Output())
	// Every student and the witness must have got into the class: a gateway that wrongly refuses
	// a first Join must not pass as a client that simply had nothing to do.
	if opts.ExpectRooms == nil {
		opts.ExpectRooms = map[string][]string{witness.Name: {c.cfg.Room}}
		for _, s := range c.Students {
			opts.ExpectRooms[s.History().Name] = []string{c.cfg.Room}
		}
	}
	// Every client of a class is recorded (students, witness, extra drivers), so every log row
	// must be one of theirs: a row attributed to nobody is a write from nowhere.
	opts.StrictAttribution = true

	var truth map[string][]check.LogEntry
	if c.TruthKind() == "dynamodb" {
		c.t.Fatal("scenario: the DynamoDB truth reader is wired once aether-node serves AETHER_STORE=dynamodb")
	} else {
		var err error
		if truth, err = witnessLog(c.cfg.Room, witness); err != nil {
			c.t.Fatal(err)
		}
		// Events carry no fencing epoch, so a witness's log has none: I4 (one writing owner) is
		// judged only against the DynamoDB log.
		opts.AllowMissingEpoch = true
	}
	rep := check.Check(check.Input{Logs: truth, Clients: clients, NodeLogs: logs, Options: opts})
	c.t.Logf("checker (truth: %s): %d violations; stats %+v", c.TruthKind(), len(rep.Violations), rep.Stats)
	if err := rep.Err(); err != nil {
		c.t.Fatalf("seed %d: %v", c.cfg.Seed, err)
	}
	return rep
}

// witnessLog turns the witness's applied events into the room's log. The witness must have seen
// room_seq 1..N in order; anything else means it is no witness (and the checker would report the
// hole as a log gap).
func witnessLog(room string, w history.Client) (map[string][]check.LogEntry, error) {
	var entries []check.LogEntry
	for _, r := range w.Records {
		switch r.Kind {
		case history.Joined:
			if r.Snapshot && r.Seq != 0 {
				return nil, fmt.Errorf("scenario: the witness joined at seq %d, after commits: it cannot vouch for the log", r.Seq)
			}
		case history.Event:
			if !r.Applied {
				continue
			}
			body := &aetherv1.EventBody{}
			if err := proto.Unmarshal(r.Body, body); err != nil {
				return nil, fmt.Errorf("scenario: witness event %d: %w", r.Seq, err)
			}
			entries = append(entries, check.LogEntry{Room: room, Seq: r.Seq, Event: &aetherv1.Event{
				RoomId: room, RoomSeq: r.Seq, OriginClientId: r.ClientID, OriginClientSeq: r.ClientSeq, Body: body,
			}})
		}
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Seq < entries[j].Seq })
	return map[string][]check.LogEntry{room: entries}, nil
}

// dumpArtifacts writes every history (JSONL) and every node's output into
// $AETHER_CHAOS_ARTIFACTS/<test>/ when the test failed, so a failing seed can be read after the
// fact (CI uploads the directory).
func (c *Class) dumpArtifacts() {
	dir := os.Getenv("AETHER_CHAOS_ARTIFACTS")
	if dir == "" || !c.t.Failed() {
		return
	}
	dir = filepath.Join(dir, strings.NewReplacer("/", "_", " ", "_").Replace(c.t.Name()))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		c.t.Logf("artifacts: %v", err)
		return
	}
	for _, cl := range c.all() {
		if cl == nil {
			continue
		}
		h := cl.History()
		var b bytes.Buffer
		_ = history.WriteJSONL(&b, h.Records)
		_ = os.WriteFile(filepath.Join(dir, h.Name+".jsonl"), b.Bytes(), 0o644)
	}
	c.mu.Lock()
	watched := slices.Clone(c.watched)
	c.mu.Unlock()
	for _, f := range watched {
		h := f()
		var b bytes.Buffer
		_ = history.WriteJSONL(&b, h.Records)
		_ = os.WriteFile(filepath.Join(dir, h.Name+".jsonl"), b.Bytes(), 0o644)
	}
	if c.Node != nil {
		_ = os.WriteFile(filepath.Join(dir, c.Node.Name()+".log"), []byte(c.Node.Output()), 0o644)
	}
	c.t.Logf("artifacts in %s", dir)
}

// Watch adds a driver the class did not start (a TS or old-SDK client) to the failure artifacts.
func (c *Class) Watch(h func() history.Client) {
	c.mu.Lock()
	c.watched = append(c.watched, h)
	c.mu.Unlock()
}

func (c *Class) close() {
	c.dumpArtifacts()
	for _, cl := range c.all() {
		if cl != nil {
			cl.Close()
		}
	}
	if c.Proxy != nil {
		_ = c.Proxy.Close()
	}
	c.stop()
}
