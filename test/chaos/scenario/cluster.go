package scenario

import (
	"context"
	"fmt"
	"maps"
	"math/rand/v2"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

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
	// Redis adds a redis-server of the scenario's own, which every node fans out through.
	Redis bool
	// OwnDynamo gives each node a fault proxy of its own in front of DynamoDB (Cluster.SlotDynamo), to
	// hold what one of them has on its way.
	OwnDynamo bool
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
	// SlotDynamo are the nodes' own proxies, each in front of Dynamo (nil without OwnDynamo).
	SlotDynamo []*faultproxy.DynamoProxy
	db         *dynamodb.Client
	tables     tables

	// Redis is the private redis-server and RedisProxy the TCP proxy every node reaches it
	// through (nil without ClusterConfig.Redis).
	Redis      *testenv.RedisServer
	RedisProxy *faultproxy.TCPProxy

	// Auth mints the sign-in tokens, which the nodes check as they do in production.
	Auth *Issuer

	baseEnv map[string]string

	mu sync.Mutex
	// Nodes[slot] is the slot's current process (a restart replaces it); Proxies[slot] carries
	// every student connection to that slot and is re-pointed when the slot restarts.
	Nodes    []*nodeproc.Node
	Proxies  []*faultproxy.WSProxy
	Students []*goclient.Client
	commits  map[*goclient.Client][]uint64
	nodeLogs map[string][]byte         // output of every process that already exited
	ids      map[*nodeproc.Node]string // each process's node id, read once at start
	kills    int
}

// NewCluster starts the services, the nodes and a class around them, every student joined.
func NewCluster(t testing.TB, cfg ClusterConfig) *Cluster {
	t.Helper()
	if testing.Short() {
		t.Skip("several nodes on DynamoDB Local; skipped under -short")
	}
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
	t.Logf("cluster seed %d, room %s, %d nodes, %d students", cfg.Seed, cfg.Room, cfg.Nodes, cfg.Students)
	ctx, stop := context.WithCancel(context.Background())
	c := &Cluster{t: t, cfg: cfg, ctx: ctx, stop: stop, commits: map[*goclient.Client][]uint64{}, nodeLogs: map[string][]byte{}, ids: map[*nodeproc.Node]string{}}
	c.DDB = testenv.DynamoDB(t)
	t.Cleanup(c.close) // runs before DynamoDB Local stops, and can still read the log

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
	// A cold DynamoDB Local (a JVM) on a loaded machine answers its first requests in seconds;
	// each node's startup probe allows 10 s for its reads. Warm it, through the proxy, until the
	// probe's reads are quick.
	if err := c.warmDynamo(ctx); err != nil {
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

	if cfg.Redis {
		c.Redis = testenv.OwnRedis(t)
		if c.RedisProxy, err = faultproxy.NewTCP("redis", "127.0.0.1:0", c.Redis.Addr(), faultproxy.NewRand(cfg.Seed)); err != nil {
			t.Fatal(err)
		}
		c.baseEnv["AETHER_REDIS_ADDR"] = c.RedisProxy.Addr()
	}
	c.Auth = newIssuer(t)
	maps.Copy(c.baseEnv, c.Auth.Env(idSecret))
	maps.Copy(c.baseEnv, cfg.NodeEnv)

	if cfg.OwnDynamo {
		for slot := range cfg.Nodes {
			p, err := faultproxy.NewDynamo(fmt.Sprintf("ddb%d", slot), "127.0.0.1:0", c.Dynamo.URL(), faultproxy.NewRand(cfg.Seed))
			if err != nil {
				t.Fatal(err)
			}
			c.SlotDynamo = append(c.SlotDynamo, p)
		}
	}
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
	if c.SlotDynamo != nil {
		env["AETHER_DYNAMODB_ENDPOINT"] = c.SlotDynamo[slot].URL()
	}
	maps.Copy(env, c.cfg.SlotEnv[slot])
	var n *nodeproc.Node
	var err error
	for attempt := 1; ; attempt++ {
		n, err = nodeproc.Start(c.t, nodeproc.Config{Binary: nodeproc.Binary(c.t), Name: fmt.Sprintf("n%d", slot), Env: env})
		// A node refuses to start when its startup probe of the store times out (10 s): correct,
		// and on a loaded machine DynamoDB Local can be that slow. Start it again, as a pod
		// would be restarted; anything else is a failure.
		if err != nil && attempt < 3 && strings.Contains(err.Error(), "store not reachable") {
			c.t.Logf("slot %d: start %d: the store probe timed out; starting again", slot, attempt)
			continue
		}
		break
	}
	if err != nil {
		c.t.Fatalf("slot %d: %v", slot, err)
	}
	// The id is read once, while the process surely answers: a frozen one never would.
	id, err := n.ID()
	if err != nil {
		c.t.Fatalf("slot %d: node id: %v", slot, err)
	}
	c.mu.Lock()
	c.Nodes[slot] = n
	c.ids[n] = id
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
	cfg.HeaderFunc = func() http.Header { // a fresh token on every dial, as an app refreshes it
		// Every writer commits kv_set, which the classroom policy allows staff only: sign in as
		// a tutor. (W24/W25 test student sign-in itself.)
		h := bearer(c.Auth.Tutor(name, 10*time.Minute, c.cfg.Room))
		h.Set(faultproxy.StreamHeader, name)
		return h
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
func (c *Cluster) Lease() RoomLease {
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
func (c *Cluster) Owner() (int, RoomLease) {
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
func (c *Cluster) WaitTakeover(token uint64) (int, RoomLease) {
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
	defer c.mu.Unlock()
	for slot, n := range c.Nodes {
		if n == nil || c.ids[n] != owner {
			continue
		}
		select {
		case <-n.Exited():
			return -1
		default:
			return slot
		}
	}
	return -1
}

// KillMidWrite is Kill, and checks that the class had commits on their way.
func (c *Cluster) KillMidWrite(slot int) {
	c.t.Helper()
	if c.Outstanding() == 0 {
		c.t.Errorf("nothing was on its way when slot %d was killed", slot)
	}
	c.Kill(slot)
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
	for _, p := range c.SlotDynamo {
		p.Clear()
	}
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
	var h uint64
	for _, e := range c.Log(ctx) {
		h = max(h, e.Seq)
	}
	return h
}

// WaitWrittenBy waits until the log has a row of the owner whose token this is. (A commit that is confirmed
// after a takeover may still be the owner's before.)
func (c *Cluster) WaitWrittenBy(token uint64) {
	c.t.Helper()
	for deadline := time.Now().Add(bound); ; time.Sleep(10 * time.Millisecond) {
		for _, e := range c.Log(c.ctx) {
			if e.Epoch == token {
				return
			}
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("the owner with token %d wrote nothing\n%s", token, c.describe())
		}
	}
}

// Log is the room's log as it is in DynamoDB now.
func (c *Cluster) Log(ctx context.Context) []check.LogEntry {
	c.t.Helper()
	logs, err := dynamoTruth(ctx, c.DDB, c.tables.Log)
	if err != nil {
		c.t.Fatalf("read the log: %v", err)
	}
	return logs[c.cfg.Room]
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
	// Every student must have got into the class (a wrongly refused first Join must not pass), and
	// every row must be some student's own commit.
	if opts.ExpectRooms == nil {
		opts.ExpectRooms = map[string][]string{}
		for _, s := range c.Students {
			opts.ExpectRooms[s.History().Name] = []string{c.cfg.Room}
		}
	}
	opts.StrictAttribution = true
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

func (c *Cluster) dumpArtifacts() {
	if !c.t.Failed() {
		return
	}
	clients := make([]history.Client, 0, len(c.Students))
	for _, s := range c.Students {
		clients = append(clients, s.History())
	}
	c.mu.Lock()
	outputs := maps.Clone(c.nodeLogs)
	for _, n := range c.Nodes {
		if n != nil {
			outputs[fmt.Sprintf("%s@%d", n.Name(), n.Pid())] = []byte(n.Output())
		}
	}
	c.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var log any
	if logs, err := dynamoTruth(ctx, c.DDB, c.tables.Log); err == nil {
		log = logs
	} else {
		log = err.Error()
	}
	writeArtifacts(c.t, clients, outputs, log)
}

func (c *Cluster) close() {
	c.dumpArtifacts()
	for _, s := range c.Students {
		s.Close()
	}
	for _, p := range c.Proxies {
		if p != nil {
			_ = p.Close()
		}
	}
	for _, p := range c.SlotDynamo {
		_ = p.Close()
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

// Replace is one step of a rolling deploy on slot: a new process starts, the slot's gateway
// address moves to it (new connections land there), then the old process gets SIGTERM and must
// drain cleanly — exit 0 within its drain budget — handing its rooms and students over.
func (c *Cluster) Replace(slot int) *nodeproc.Node {
	c.t.Helper()
	old := c.Node(slot)
	n := c.startNode(slot)
	c.Proxies[slot].SetUpstream("ws://" + n.HTTP)
	code, err := old.Term(30 * time.Second)
	c.Retire(old)
	if err != nil || code != 0 {
		c.t.Fatalf("slot %d: the drained %s exited %d (%v), want 0\n%s", slot, old.Name(), code, err, old.Output())
	}
	c.t.Logf("replaced slot %d: %s drained, %s serving", slot, old.Name(), n.Name())
	return n
}

// Metric reads one sample from slot's /metrics (0 when absent).
func (c *Cluster) Metric(slot int, name string) float64 {
	c.t.Helper()
	m, err := c.Node(slot).Metrics()
	if err != nil {
		c.t.Fatalf("slot %d metrics: %v", slot, err)
	}
	return m[name]
}

// OnSlot are the students whose first gateway is slot.
func (c *Cluster) OnSlot(slot int) []int {
	var out []int
	for i := range c.Students {
		if i%c.cfg.Nodes == slot {
			out = append(out, i)
		}
	}
	return out
}

// Other is a slot that is not any of not (the cluster has at least len(not)+1 nodes).
func (c *Cluster) Other(not ...int) int {
	for slot := range c.cfg.Nodes {
		if !slices.Contains(not, slot) {
			return slot
		}
	}
	c.t.Fatalf("no slot other than %v", not)
	return -1
}

// warmDynamo runs the node's startup-probe reads (a lease GetItem, a snapshot and a log Query, a
// member GetItem) through the fault proxy until one round takes under a second, or bound passes.
func (c *Cluster) warmDynamo(ctx context.Context) error {
	r, err := check.NewDynamoReader(ctx, c.Dynamo.URL(), check.WithTable(c.tables.Log))
	if err != nil {
		return err
	}
	db := r.Client()
	key := func(k, v string) map[string]types.AttributeValue {
		return map[string]types.AttributeValue{k: &types.AttributeValueMemberS{Value: v}}
	}
	query := func(rctx context.Context, table string) error {
		_, err := db.Query(rctx, &dynamodb.QueryInput{
			TableName: aws.String(table), KeyConditionExpression: aws.String("room_id = :r"),
			ExpressionAttributeValues: key(":r", "warm-up"), ConsistentRead: aws.Bool(true), Limit: aws.Int32(1),
		})
		return err
	}
	round := func(rctx context.Context) error {
		if _, err := db.GetItem(rctx, &dynamodb.GetItemInput{TableName: aws.String(c.tables.Leases), Key: key("room_id", "warm-up"), ConsistentRead: aws.Bool(true)}); err != nil {
			return err
		}
		if err := query(rctx, c.tables.Snapshots); err != nil {
			return err
		}
		if err := query(rctx, c.tables.Log); err != nil {
			return err
		}
		if _, err := db.GetItem(rctx, &dynamodb.GetItemInput{TableName: aws.String(c.tables.Members), Key: key("node_id", "warm-up"), ConsistentRead: aws.Bool(true)}); err != nil {
			return err
		}
		_, err := db.Scan(rctx, &dynamodb.ScanInput{TableName: aws.String(c.tables.Members), ConsistentRead: aws.Bool(true)})
		return err
	}
	deadline := time.Now().Add(bound)
	for i := 0; ; i++ {
		start := time.Now()
		rctx, cancel := context.WithTimeout(ctx, 20*time.Second)
		err := round(rctx)
		cancel()
		took := time.Since(start)
		if err == nil && took < time.Second {
			c.t.Logf("dynamodb local warm after %d slow rounds", i)
			return nil
		}
		if time.Now().After(deadline) {
			if err == nil {
				return fmt.Errorf("dynamodb local still slow after %s (last round %s)", bound, took)
			}
			return fmt.Errorf("dynamodb local still failing after %s (last round %s): %w", bound, took, err)
		}
	}
}
