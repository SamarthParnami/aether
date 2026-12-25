package scenario

import (
	"context"
	"fmt"
	"maps"
	"math/rand/v2"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/test/chaos/check"
	"github.com/SamarthParnami/aether/test/chaos/clients/goclient"
	"github.com/SamarthParnami/aether/test/chaos/faultproxy"
	"github.com/SamarthParnami/aether/test/chaos/history"
	"github.com/SamarthParnami/aether/test/chaos/nodeproc"
	"github.com/SamarthParnami/aether/test/chaos/testenv"
)

// ClusterConfig shapes a class held on several aether-node processes that share one DynamoDB
// (Local) — the production shape: every node is a gateway and an owner, the room's owner is the
// lease holder, and a student's gateway reaches the owner over the owner RPC.
type ClusterConfig struct {
	// Seed drives every fault decision and every client's choices. A failing run prints it.
	Seed uint64
	// Room is the room the class meets in. Default "class-<seed>".
	Room string
	// Nodes is how many nodes start. Default 3.
	Nodes int
	// Students is how many client drivers join. Student i dials node i%Nodes first and every
	// other node after a drop. Default 6.
	Students int
	// Needs adds Redis and JWT to the DynamoDB store every cluster needs.
	Needs Needs
	// NodeEnv is added to every node's environment (after the cluster's own).
	NodeEnv map[string]string
	// SlotEnv is added to one node slot's environment (a skewed clock on one node).
	SlotEnv map[int]map[string]string
	// CommitRetry is how often a driver re-sends an unconfirmed commit. Default 300ms.
	CommitRetry time.Duration
}

// leaseTTL is the cluster's lease lifetime: the node's floor outside -dev (renewal every TTL/3).
// A takeover after an owner dies waits out at most this.
const leaseTTL = 3 * time.Second

// Cluster is one running multi-node class.
type Cluster struct {
	t    testing.TB
	cfg  ClusterConfig
	ctx  context.Context
	stop context.CancelFunc

	// DDB is DynamoDB Local's own endpoint (the truth reader and the lease probe use it, never
	// through faults); Dynamo is the fault proxy every node reaches it through.
	DDB    string
	Dynamo *faultproxy.DynamoProxy
	db     *dynamodb.Client
	tables tables

	// Redis is the private redis-server and RedisProxy the TCP proxy every node reaches it
	// through (nil unless Needs.Redis).
	Redis      *redisServer
	RedisProxy *faultproxy.TCPProxy

	// Auth mints sign-in tokens (nil unless Needs.JWT: dev sign-in by ?principal=).
	Auth *Issuer

	baseEnv map[string]string

	mu sync.Mutex
	// Nodes[slot] is the slot's current process (a restart replaces it); Proxies[slot] carries
	// every student connection to that slot and is re-pointed when the slot restarts.
	Nodes    []*nodeproc.Node
	Proxies  []*faultproxy.WSProxy
	Students []*goclient.Client
	commits  map[*goclient.Client][]uint64
	nodeLogs map[string][]byte // output of every process that already exited
	kills    int
}

// NewCluster starts the services, the nodes and a class around them, every student joined.
func NewCluster(t testing.TB, cfg ClusterConfig) *Cluster {
	t.Helper()
	cfg.Needs.Dynamo = true // a shared store is what makes it a cluster
	require(t, cfg.Needs)
	if cfg.Room == "" {
		cfg.Room = fmt.Sprintf("class-%d", cfg.Seed)
	}
	if cfg.Nodes == 0 {
		cfg.Nodes = 3
	}
	if cfg.Students == 0 {
		cfg.Students = 6
	}
	if cfg.CommitRetry == 0 {
		cfg.CommitRetry = 300 * time.Millisecond
	}
	t.Logf("cluster seed %d, room %s, %d nodes, %d students, needs %s", cfg.Seed, cfg.Room, cfg.Nodes, cfg.Students, cfg.Needs)
	ctx, stop := context.WithCancel(context.Background())
	c := &Cluster{t: t, cfg: cfg, ctx: ctx, stop: stop, commits: map[*goclient.Client][]uint64{}, nodeLogs: map[string][]byte{}}
	t.Cleanup(c.close)

	c.DDB = testenv.DynamoDB(t)
	r, err := check.NewDynamoReader(ctx, c.DDB)
	if err != nil {
		t.Fatal(err)
	}
	c.db = r.Client()
	c.tables = newTables(uniquePrefix(t))
	tctx, tcancel := context.WithTimeout(ctx, bound)
	err = c.tables.create(tctx, c.db)
	tcancel()
	if err != nil {
		t.Fatal(err)
	}
	if c.Dynamo, err = faultproxy.NewDynamo("ddb", "127.0.0.1:0", c.DDB, faultproxy.NewRand(cfg.Seed)); err != nil {
		t.Fatal(err)
	}
	c.baseEnv = c.tables.env(c.Dynamo.URL())
	c.baseEnv["AETHER_LEASE_TTL"] = leaseTTL.String()
	c.baseEnv["AETHER_HEARTBEAT_INTERVAL"] = "500ms"
	c.baseEnv["AETHER_VIEW_REFRESH"] = "500ms"
	c.baseEnv["AETHER_DRAIN_TIMEOUT"] = "15s"
	c.baseEnv["AETHER_DRAIN_CLOSE_SPREAD"] = "1s"
	c.baseEnv["AETHER_RPC_TIMEOUT"] = "2s"
	// Every gateway must derive the same client_id for a session: one cluster secret.
	idSecret := writeSecret(t, 32)
	c.baseEnv["AETHER_CLIENT_ID_SECRET_FILE"] = idSecret

	if cfg.Needs.Redis {
		c.Redis = startRedis(t)
		if c.RedisProxy, err = faultproxy.NewTCP("redis", "127.0.0.1:0", c.Redis.Addr(), faultproxy.NewRand(cfg.Seed)); err != nil {
			t.Fatal(err)
		}
		c.baseEnv["AETHER_REDIS_ADDR"] = c.RedisProxy.Addr()
	}
	if cfg.Needs.JWT {
		c.Auth = newIssuer(t)
		maps.Copy(c.baseEnv, c.Auth.Env(idSecret))
	}
	maps.Copy(c.baseEnv, cfg.NodeEnv)

	c.Nodes = make([]*nodeproc.Node, cfg.Nodes)
	c.Proxies = make([]*faultproxy.WSProxy, cfg.Nodes)
	for slot := range cfg.Nodes {
		n := c.startNode(slot)
		p, err := faultproxy.NewWS(fmt.Sprintf("gw%d", slot), "127.0.0.1:0", "ws://"+n.HTTP, faultproxy.NewRand(cfg.Seed+uint64(slot)))
		if err != nil {
			t.Fatal(err)
		}
		c.Proxies[slot] = p
	}
	for i := range cfg.Students {
		s := c.student(fmt.Sprintf("s%d", i), i%cfg.Nodes)
		c.Students = append(c.Students, s)
		s.Start(ctx)
	}
	for _, s := range c.Students {
		c.waitJoined(s)
	}
	return c
}

func (c *Cluster) startNode(slot int) *nodeproc.Node {
	c.t.Helper()
	env := maps.Clone(c.baseEnv)
	maps.Copy(env, c.cfg.SlotEnv[slot])
	n, err := nodeproc.Start(c.t, nodeproc.Config{Binary: nodeproc.Binary(c.t), Name: fmt.Sprintf("n%d", slot), Env: env})
	if err != nil {
		c.t.Fatalf("slot %d: %v", slot, err)
	}
	c.mu.Lock()
	c.Nodes[slot] = n
	c.mu.Unlock()
	return n
}

// student is a driver that dials slot first and every other node after a drop.
func (c *Cluster) student(name string, slot int) *goclient.Client {
	urls := []string{c.Proxies[slot].URL() + "/v1/ws"}
	for i, p := range c.Proxies {
		if i != slot {
			urls = append(urls, p.URL()+"/v1/ws")
		}
	}
	cfg := goclient.Config{
		URLs:        urls,
		Room:        c.cfg.Room,
		Name:        name,
		Rand:        rand.New(rand.NewPCG(c.cfg.Seed, hash(name))),
		CommitRetry: c.cfg.CommitRetry,
	}
	stream := http.Header{faultproxy.StreamHeader: {name}}
	if c.Auth != nil {
		cfg.HeaderFunc = func() http.Header { // a fresh token on every dial, as an app refreshes it
			h := bearer(c.Auth.Student(name, 10*time.Minute, c.cfg.Room))
			h.Set(faultproxy.StreamHeader, name)
			return h
		}
	} else {
		for i := range cfg.URLs {
			cfg.URLs[i] += "?principal=" + name
		}
		cfg.Header = stream
	}
	return goclient.New(cfg)
}

func (c *Cluster) waitJoined(cl *goclient.Client) {
	c.t.Helper()
	deadline := time.Now().Add(bound)
	for cl.ClientID() == "" {
		if time.Now().After(deadline) {
			c.t.Fatalf("%s never joined\n%s", cl.History().Name, c.describe())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// Node is slot's current process.
func (c *Cluster) Node(slot int) *nodeproc.Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.Nodes[slot]
}

// Lease reads the room's lease row (owner node id, fencing token) from DynamoDB itself.
func (c *Cluster) Lease() lease {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(c.ctx, 10*time.Second)
	defer cancel()
	l, err := readLease(ctx, c.db, c.tables.Leases, c.cfg.Room)
	if err != nil {
		c.t.Fatalf("read lease: %v", err)
	}
	return l
}

// Owner returns the slot whose current process holds the room's lease and the lease, waiting
// until some live node holds it.
func (c *Cluster) Owner() (int, lease) {
	c.t.Helper()
	deadline := time.Now().Add(bound)
	for {
		l := c.Lease()
		if slot := c.slotOf(l.Owner); slot >= 0 && l.ExpiryMs > time.Now().UnixMilli() {
			return slot, l
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("no live node holds room %s (lease %+v)\n%s", c.cfg.Room, l, c.describe())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// WaitTakeover waits until a node other than the holder of token holds the lease with a higher
// token, and returns its slot and lease.
func (c *Cluster) WaitTakeover(token uint64) (int, lease) {
	c.t.Helper()
	deadline := time.Now().Add(bound)
	for {
		l := c.Lease()
		if slot := c.slotOf(l.Owner); slot >= 0 && l.Token > token {
			return slot, l
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("no takeover past token %d (lease %+v)\n%s", token, l, c.describe())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// slotOf maps a lease owner id to the slot whose CURRENT process has it (-1: none, e.g. a dead
// process's id).
func (c *Cluster) slotOf(owner string) int {
	if owner == "" {
		return -1
	}
	c.mu.Lock()
	nodes := append([]*nodeproc.Node(nil), c.Nodes...)
	c.mu.Unlock()
	for slot, n := range nodes {
		if n == nil {
			continue
		}
		select {
		case <-n.Exited():
			continue
		default:
		}
		if id, err := n.ID(); err == nil && id == owner {
			return slot
		}
	}
	return -1
}

// Kill SIGKILLs slot's process (a crash: no drain, no lease release, connections reset) and makes
// its gateway refuse new students until Restart.
func (c *Cluster) Kill(slot int) {
	c.t.Helper()
	n := c.Node(slot)
	c.Proxies[slot].RefuseNew(true)
	n.Kill()
	c.Proxies[slot].Cut()
	c.mu.Lock()
	c.kills++
	c.nodeLogs[fmt.Sprintf("%s@%d", n.Name(), n.Pid())] = []byte(n.Output())
	c.mu.Unlock()
	c.t.Logf("killed %s (slot %d)", n.Name(), slot)
}

// Restart starts a new process in slot (a new node id, new ports) and points its gateway at it.
func (c *Cluster) Restart(slot int) *nodeproc.Node {
	c.t.Helper()
	n := c.startNode(slot)
	c.Proxies[slot].SetUpstream("ws://" + n.HTTP)
	c.Proxies[slot].RefuseNew(false)
	return n
}

// Retire records the output of a process that exited on its own (a drain) for the checker.
func (c *Cluster) Retire(n *nodeproc.Node) {
	c.mu.Lock()
	c.nodeLogs[fmt.Sprintf("%s@%d", n.Name(), n.Pid())] = []byte(n.Output())
	c.mu.Unlock()
}

// Commit has student i commit n key/value sets, without waiting.
func (c *Cluster) Commit(i, n int) {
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

// CommitAll has every student commit n.
func (c *Cluster) CommitAll(n int) {
	for i := range c.Students {
		c.Commit(i, n)
	}
}

// Outstanding is the number of commits not yet confirmed, over every student.
func (c *Cluster) Outstanding() int {
	n := 0
	for _, s := range c.Students {
		n += s.Outstanding()
	}
	return n
}

// WaitConfirmedAtLeast waits until at least n of the commits made so far are confirmed: the
// point "mid-write" faults strike at, after real progress, never on a timer.
func (c *Cluster) WaitConfirmedAtLeast(n int) {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(c.ctx, bound)
	defer cancel()
	total := func() int {
		c.mu.Lock()
		defer c.mu.Unlock()
		sum := 0
		for s, seqs := range c.commits {
			sum += len(seqs) - s.Outstanding()
		}
		return sum
	}
	for total() < n {
		if ctx.Err() != nil {
			c.t.Fatalf("only %d of %d commits confirmed\n%s", total(), n, c.describe())
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// Settle waits until every commit is confirmed and every student is at the room's head (the
// DynamoDB log's last room_seq), with whatever faults are in force.
func (c *Cluster) Settle() {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(c.ctx, bound)
	defer cancel()
	c.mu.Lock()
	type want struct {
		cl  *goclient.Client
		seq uint64
	}
	var waits []want
	for cl, seqs := range c.commits {
		for _, s := range seqs {
			waits = append(waits, want{cl, s})
		}
	}
	c.mu.Unlock()
	for _, w := range waits {
		if _, err := w.cl.WaitConfirmed(ctx, w.seq); err != nil {
			c.t.Fatalf("settle: %s commit %d: %v\n%s", w.cl.History().Name, w.seq, err, c.describe())
		}
	}
	head := c.head(ctx)
	for _, s := range c.Students {
		if err := s.WaitCursor(ctx, head); err != nil {
			c.t.Fatalf("settle: %v\n%s", err, c.describe())
		}
	}
}

// Converge clears every fault and settles.
func (c *Cluster) Converge() {
	c.t.Helper()
	c.Dynamo.Clear()
	c.Dynamo.Heal()
	if c.RedisProxy != nil {
		c.RedisProxy.Clear()
	}
	for _, p := range c.Proxies {
		p.Clear()
	}
	c.Settle()
}

// head is the room's last room_seq in DynamoDB.
func (c *Cluster) head(ctx context.Context) uint64 {
	c.t.Helper()
	logs, err := dynamoTruth(ctx, c.DDB, c.tables.Log)
	if err != nil {
		c.t.Fatalf("read the log: %v", err)
	}
	var h uint64
	for _, e := range logs[c.cfg.Room] {
		h = max(h, e.Seq)
	}
	return h
}

// Verify stops every driver, reads the room's log from DynamoDB and runs the checker with every
// node's output (crashes are violations). Any violation fails the test.
func (c *Cluster) Verify(opts check.Options) check.Report {
	c.t.Helper()
	var clients []history.Client
	for _, s := range c.Students {
		clients = append(clients, s.Close())
	}
	ctx, cancel := context.WithTimeout(c.ctx, bound)
	defer cancel()
	truth, err := dynamoTruth(ctx, c.DDB, c.tables.Log)
	if err != nil {
		c.t.Fatal(err)
	}
	c.mu.Lock()
	logs := maps.Clone(c.nodeLogs)
	for _, n := range c.Nodes {
		logs[fmt.Sprintf("%s@%d", n.Name(), n.Pid())] = []byte(n.Output())
	}
	c.mu.Unlock()
	rep := check.Check(check.Input{Logs: truth, Clients: clients, NodeLogs: logs, Options: opts})
	c.t.Logf("checker (truth: dynamodb %s): %d violations; %s", c.tables.Log, len(rep.Violations), rep.String())
	if err := rep.Err(); err != nil {
		c.t.Fatalf("seed %d: %v", c.cfg.Seed, err)
	}
	return rep
}

func (c *Cluster) describe() string {
	var b strings.Builder
	for _, s := range c.Students {
		st := s.Stats()
		fmt.Fprintf(&b, "  %s: cursor %d, outstanding %d, connected %v, dials %d, reconnects %d\n",
			s.History().Name, s.Cursor(), s.Outstanding(), s.Connected(), st.Dials, st.Reconnects)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if l, err := readLease(ctx, c.db, c.tables.Leases, c.cfg.Room); err == nil {
		fmt.Fprintf(&b, "  lease: %+v (now %d)\n", l, time.Now().UnixMilli())
	}
	fmt.Fprintf(&b, "  dynamodb proxy: %+v\n", c.Dynamo.Stats())
	c.mu.Lock()
	for slot, n := range c.Nodes {
		alive := "up"
		select {
		case <-n.Exited():
			alive = "exited"
		default:
		}
		out := n.Output()
		if len(out) > 1500 {
			out = out[len(out)-1500:]
		}
		fmt.Fprintf(&b, "  slot %d %s (%s), output tail:\n%s\n", slot, n.Name(), alive, out)
	}
	c.mu.Unlock()
	return b.String()
}

func (c *Cluster) close() {
	for _, s := range c.Students {
		s.Close()
	}
	for _, p := range c.Proxies {
		if p != nil {
			_ = p.Close()
		}
	}
	if c.Dynamo != nil {
		_ = c.Dynamo.Close()
	}
	if c.RedisProxy != nil {
		_ = c.RedisProxy.Close()
	}
	if c.db != nil && !c.t.Failed() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		for _, name := range []string{c.tables.Log, c.tables.Snapshots, c.tables.Leases, c.tables.Members} {
			_, _ = c.db.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String(name)})
		}
		cancel()
	}
	c.stop()
}
