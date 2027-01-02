package node

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	coorddynamo "github.com/SamarthParnami/aether/go/internal/coord/dynamo"
	"github.com/SamarthParnami/aether/go/internal/logstore/dynamolog"
	"github.com/SamarthParnami/aether/go/internal/membership"
	membershipdynamo "github.com/SamarthParnami/aether/go/internal/membership/dynamo"
	"github.com/SamarthParnami/aether/go/internal/testinfra"
)

// AETHER_STORE=dynamodb through the real process (the test binary re-executed as node.Main) against
// DynamoDB Local (AETHER_TEST_DYNAMODB_ENDPOINT; skipped when unset, failed under
// AETHER_REQUIRE_INTEGRATION=1). Each test makes its own four tables with `aether-node
// -create-tables`, so tests and packages sharing one DynamoDB Local never see each other's rows.

const testRegion = "us-east-1"

// ddbStore is one test's tables on DynamoDB Local and the environment that points a node at them.
type ddbStore struct {
	endpoint string
	env      map[string]string
	log      dynamolog.Tables
	leases   string
	members  string
}

func newDDBStore(t *testing.T) *ddbStore {
	t.Helper()
	ep := testinfra.DynamoDBEndpoint(t)
	b := make([]byte, 4)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	p := "node-" + hex.EncodeToString(b) + "-"
	s := &ddbStore{
		endpoint: ep,
		log:      dynamolog.Tables{Log: p + "log", Snapshots: p + "snapshots"},
		leases:   p + "leases",
		members:  p + "members",
	}
	s.env = map[string]string{
		"AETHER_STORE":                     "dynamodb",
		"AETHER_DYNAMODB_ENDPOINT":         ep,
		"AWS_REGION":                       testRegion,
		"AETHER_DYNAMODB_LOG_TABLE":        s.log.Log,
		"AETHER_DYNAMODB_SNAPSHOT_TABLE":   s.log.Snapshots,
		"AETHER_DYNAMODB_LEASE_TABLE":      s.leases,
		"AETHER_DYNAMODB_MEMBERSHIP_TABLE": s.members,
		"AETHER_ALLOW_DEV_AUTH":            "1", // -dev alone no longer allows dev auth on a durable store (#74 S5)
		// testEnv's 50ms heartbeat bounds each membership call by 50ms: fine in memory, shorter than
		// one DynamoDB Local round trip on a busy machine. These are still 2× faster than production (2s/6s).
		"AETHER_HEARTBEAT_INTERVAL": "1s", // each heartbeat call gets 1s, as in production (adapter bound)
		"AETHER_MEMBERSHIP_TTL":     "3s",
		"AETHER_VIEW_REFRESH":       "250ms",
	}
	if code, out := runToExit(t, testEnv("create-tables", s.env), "-dev", "-create-tables"); code != 0 {
		t.Fatalf("-create-tables: exit %d\n%s", code, out)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		db := s.client()
		_ = dynamolog.DeleteTables(ctx, db, s.log)
		for _, name := range []string{s.leases, s.members} {
			_, _ = db.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String(name)})
		}
	})
	return s
}

// with returns the store's environment plus extra.
func (s *ddbStore) with(extra map[string]string) map[string]string {
	env := map[string]string{}
	for k, v := range s.env {
		env[k] = v
	}
	for k, v := range extra {
		env[k] = v
	}
	return env
}

// client is a DynamoDB client signing as the nodes do (local static credentials, same region), so
// it sees the nodes' tables.
func (s *ddbStore) client() *dynamodb.Client {
	return dynamodb.New(dynamodb.Options{
		Region:       testRegion,
		BaseEndpoint: aws.String(s.endpoint),
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: localAccessKey, SecretAccessKey: localAccessKey}, nil
		}),
	})
}

// events reads the room's whole log straight from DynamoDB.
func (s *ddbStore) events(ctx context.Context, t *testing.T, room string) []*aetherv1.Event {
	t.Helper()
	evs, err := dynamolog.New(s.client(), s.log).Read(ctx, room, 0)
	if err != nil {
		t.Fatalf("read %s from DynamoDB: %v", room, err)
	}
	return evs
}

func (s *ddbStore) lease(ctx context.Context, t *testing.T, room string) (owner string, token uint64, ok bool) {
	t.Helper()
	l, ok, err := coorddynamo.New(s.client(), s.leases).Current(ctx, room, time.Now())
	if err != nil {
		t.Fatalf("lease %s: %v", room, err)
	}
	return l.Owner, l.Token, ok
}

// roomOn waits until the membership table has both nodes, and returns a room that placement puts on the first.
func (s *ddbStore) roomOn(ctx context.Context, t *testing.T, id, other string) string {
	t.Helper()
	members := membershipdynamo.New(s.client(), s.members)
	eventually(t, 10*time.Second, "both nodes in the DynamoDB membership view", func() bool {
		v, err := members.View(ctx, time.Now())
		if err != nil {
			return false
		}
		seen := map[string]bool{}
		for _, n := range v.Nodes() {
			seen[n.ID] = true
		}
		return seen[id] && seen[other]
	})
	return roomWithPrimary(t, members, id, "room")
}

// leaseRow reads the room's lease row as stored, expired or not: the last claimant and its token.
func (s *ddbStore) leaseRow(ctx context.Context, t *testing.T, room string) (owner string, token uint64) {
	t.Helper()
	out, err := s.client().GetItem(ctx, &dynamodb.GetItemInput{
		TableName:      aws.String(s.leases),
		Key:            map[string]types.AttributeValue{"room_id": &types.AttributeValueMemberS{Value: room}},
		ConsistentRead: aws.Bool(true),
	})
	if err != nil {
		t.Fatalf("lease row %s: %v", room, err)
	}
	if v, ok := out.Item["owner"].(*types.AttributeValueMemberS); ok {
		owner = v.Value
	}
	if v, ok := out.Item["token"].(*types.AttributeValueMemberN); ok {
		n, err := strconv.ParseUint(v.Value, 10, 64)
		if err != nil {
			t.Fatalf("lease row %s token %q: %v", room, v.Value, err)
		}
		token = n
	}
	return owner, token
}

// spawnDDB is spawn plus, when the test fails, the node's warnings and errors in the test log.
func spawnDDB(t *testing.T, env map[string]string, args ...string) *child {
	t.Helper()
	c := spawn(t, env, args...)
	t.Cleanup(func() {
		if !t.Failed() {
			return
		}
		for len(c.logs) > 0 {
			if rec := <-c.logs; rec["level"] != "INFO" && rec["level"] != "DEBUG" {
				t.Logf("%s: %v", env["AETHER_NODE_ID"], rec)
			}
		}
	})
	return c
}

// nodeID asks a running node for its process id (GET /node on the admin listener).
func nodeID(t *testing.T, c *child) string {
	t.Helper()
	var id Identity
	getJSON(t, "http://"+c.addrs["admin"]+PathNode, &id)
	return id.NodeID
}

func getJSON(t *testing.T, rawURL string, v any) {
	t.Helper()
	resp, err := http.Get(rawURL)
	if err != nil {
		t.Fatalf("GET %s: %v", rawURL, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET %s: %s", rawURL, resp.Status)
	}
	if err := json.NewDecoder(resp.Body).Decode(v); err != nil {
		t.Fatalf("GET %s: %v", rawURL, err)
	}
}

// commitAndConfirm commits key=val and waits for its echo (the ack), returning the event. Like the
// SDK, it re-sends the same client_seq after an UNAVAILABLE Nack (the room has no reachable owner
// yet, e.g. while a dead owner's lease runs out): dedup makes the re-send safe. Any other Nack or
// Error fails the test.
func commitAndConfirm(ctx context.Context, t *testing.T, cl *wsClient, room string, seq uint64, key, val string) *aetherv1.Event {
	t.Helper()
	cl.commit(ctx, room, seq, key, val)
	for {
		m := cl.mustRecv(ctx)
		if ev := m.GetEvent(); ev != nil && ev.GetOriginClientSeq() == seq {
			return ev
		}
		if n := m.GetNack(); n != nil && n.GetClientSeq() == seq && n.GetReason() == aetherv1.NackReason_NACK_REASON_UNAVAILABLE {
			time.Sleep(200 * time.Millisecond)
			cl.commit(ctx, room, seq, key, val)
			continue
		}
		if m.GetNack() != nil || m.GetError() != nil {
			t.Fatalf("commit %d: %v", seq, m)
		}
	}
}

// joinAndConfirm joins room from cursor and waits for Joined. Like the SDK, it re-sends the Join
// after an UNAVAILABLE Error (no reachable owner yet: a gateway whose fleet view does not hold a
// live node, a lease still running out); any other Error fails the test.
func joinAndConfirm(ctx context.Context, t *testing.T, cl *wsClient, room, nonce string, cursor uint64) *aetherv1.Joined {
	t.Helper()
	cl.join(ctx, room, nonce, cursor)
	for {
		m := cl.mustRecv(ctx)
		if j := m.GetJoined(); j != nil {
			return j
		}
		if e := m.GetError(); e != nil {
			if e.GetCode() != "UNAVAILABLE" {
				t.Fatalf("join %s: %v", room, m)
			}
			time.Sleep(200 * time.Millisecond)
			cl.join(ctx, room, nonce, cursor)
		}
	}
}

func kv(ev *aetherv1.Event) string {
	s := ev.GetBody().GetKvSet()
	return s.GetKey() + "=" + string(s.GetValue())
}

// The log is the truth, and on DynamoDB it outlives the process: commit, drain (SIGTERM, exit 0),
// start a new process on the same tables, and a fresh Join sees the room at the head, with every
// confirmed event in DynamoDB exactly once, in order. W1/W21 at REAL: nothing confirmed is lost
// across a node replacement.
func TestProcessDynamoDBStoreOutlivesTheProcess(t *testing.T) {
	s := newDDBStore(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	first := spawnDDB(t, s.with(nil), "-dev")
	cl := dialAddr(ctx, t, first.addrs["http"], "alice")
	joinAndConfirm(ctx, t, cl, "room", "nonce", 0)
	for i := uint64(1); i <= 3; i++ {
		if ev := commitAndConfirm(ctx, t, cl, "room", i, fmt.Sprint("k", i), fmt.Sprint("v", i)); ev.GetRoomSeq() != i {
			t.Fatalf("commit %d got room_seq %d", i, ev.GetRoomSeq())
		}
	}
	firstID := nodeID(t, first)
	first.signal(t, syscall.SIGTERM)
	if code := first.wait(t, 30*time.Second); code != 0 {
		t.Fatalf("drain exit %d, want 0", code)
	}
	if owner, _, ok := s.lease(ctx, t, "room"); ok {
		t.Fatalf("lease still held by %s after a clean drain (Release did not reach DynamoDB)", owner)
	}
	// The drain also deregistered it: its membership row is marked drained at once (no waiting for
	// the TTL), so no gateway places a room on it.
	v, err := membershipdynamo.New(s.client(), s.members).View(ctx, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range v.Nodes() {
		if n.ID == firstID {
			t.Fatalf("the drained node %s is still in the DynamoDB membership view", firstID)
		}
	}
	row, err := s.client().GetItem(ctx, &dynamodb.GetItemInput{
		TableName: aws.String(s.members), ConsistentRead: aws.Bool(true),
		Key: map[string]types.AttributeValue{"node_id": &types.AttributeValueMemberS{Value: firstID}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if d, ok := row.Item["drained"].(*types.AttributeValueMemberBOOL); !ok || !d.Value {
		t.Fatalf("the drained node's membership row is %v, want drained=true", row.Item)
	}

	second := spawnDDB(t, s.with(nil), "-dev")
	if id := nodeID(t, second); id == firstID {
		t.Fatalf("the restarted process reuses id %s", id)
	}
	cl2 := dialAddr(ctx, t, second.addrs["http"], "bob")
	j := joinAndConfirm(ctx, t, cl2, "room", "nonce-2", 0)
	if j.GetCurrentSeq() != 3 || j.GetSnapshot() == nil {
		t.Fatalf("fresh join on the new process: %v, want current_seq 3 with a snapshot", j)
	}
	if ev := commitAndConfirm(ctx, t, cl2, "room", 1, "k4", "v4"); ev.GetRoomSeq() != 4 {
		t.Fatalf("first commit on the new process got room_seq %d, want 4", ev.GetRoomSeq())
	}

	var got []string
	for i, ev := range s.events(ctx, t, "room") {
		if ev.GetRoomSeq() != uint64(i+1) {
			t.Fatalf("log gap: position %d holds room_seq %d", i, ev.GetRoomSeq())
		}
		got = append(got, kv(ev))
	}
	if strings.Join(got, " ") != "k1=v1 k2=v2 k3=v3 k4=v4" {
		t.Fatalf("DynamoDB log = %v", got)
	}
	if owner, _, ok := s.lease(ctx, t, "room"); !ok || owner != nodeID(t, second) {
		t.Fatalf("lease owner = %q (held %v), want the new process", owner, ok)
	}
}

// Two processes on one set of tables are one cluster: both register in the DynamoDB membership
// table, a room is owned by one of them (its lease in DynamoDB names that process and its RPC
// address), and a client on the other gateway joins, commits and sees the first client's events —
// routed through the lease directory to the owner over owner RPC.
func TestProcessDynamoDBTwoNodesShareARoom(t *testing.T) {
	s := newDDBStore(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	a := spawnDDB(t, s.with(map[string]string{"AETHER_NODE_ID": "a"}), "-dev")
	b := spawnDDB(t, s.with(map[string]string{"AETHER_NODE_ID": "b"}), "-dev")
	aID, bID := nodeID(t, a), nodeID(t, b)

	shared := s.roomOn(ctx, t, aID, bID)

	alice := dialAddr(ctx, t, a.addrs["http"], "alice")
	joinAndConfirm(ctx, t, alice, shared, "na", 0)
	commitAndConfirm(ctx, t, alice, shared, 1, "from", "alice")
	owner, _, ok := s.lease(ctx, t, shared)
	if !ok || owner != aID {
		t.Fatalf("lease owner = %q (held %v), want the room's primary %s", owner, ok, aID)
	}

	bob := dialAddr(ctx, t, b.addrs["http"], "bob")
	if j := joinAndConfirm(ctx, t, bob, shared, "nb", 0); j.GetCurrentSeq() != 1 {
		t.Fatalf("bob joined through b at %v, want current_seq 1", j)
	}
	if ev := commitAndConfirm(ctx, t, bob, shared, 1, "from", "bob"); ev.GetRoomSeq() != 2 {
		t.Fatalf("bob's commit got room_seq %d, want 2", ev.GetRoomSeq())
	}
	for { // alice, on the owner, sees bob's commit
		if ev := alice.mustRecv(ctx).GetEvent(); ev != nil && ev.GetRoomSeq() == 2 {
			if kv(ev) != "from=bob" {
				t.Fatalf("alice got %s at seq 2", kv(ev))
			}
			break
		}
	}
	if owner, _, _ := s.lease(ctx, t, shared); owner != aID {
		t.Fatalf("bob's commit moved the room to %s; the owner %s is alive", owner, aID)
	}
}

// W1 + W16 at REAL on DynamoDB: the owner is SIGKILLed (no drain, no release), and a process
// restarted under the same configured name is a NEW node — it cannot re-claim the dead process's
// live lease, so the room moves only once that lease runs out, with a higher fencing token. A
// client resuming from its cursor on another gateway keeps every confirmed event, exactly once.
func TestProcessDynamoDBOwnerKilled(t *testing.T) {
	s := newDDBStore(t)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	fast := map[string]string{"AETHER_LEASE_TTL": "2s"} // -dev floor is 300ms; 2s keeps the window visible
	owner := spawnDDB(t, s.with(map[string]string{"AETHER_NODE_ID": "owner", "AETHER_LEASE_TTL": "2s"}), "-dev")
	gw := spawnDDB(t, s.with(fast), "-dev")

	deadID := nodeID(t, owner)
	room := s.roomOn(ctx, t, deadID, nodeID(t, gw))
	alice := dialAddr(ctx, t, owner.addrs["http"], "alice")
	joinAndConfirm(ctx, t, alice, room, "nonce", 0)
	for i := uint64(1); i <= 3; i++ {
		commitAndConfirm(ctx, t, alice, room, i, fmt.Sprint("k", i), "v")
	}
	_, deadToken, _ := s.lease(ctx, t, room)
	if err := owner.cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	owner.wait(t, 10*time.Second)

	// A restart under the same configured name gets a new id; the dead process's lease still names
	// the old one until it lapses.
	restarted := spawnDDB(t, s.with(map[string]string{"AETHER_NODE_ID": "owner", "AETHER_LEASE_TTL": "2s"}), "-dev")
	if id := nodeID(t, restarted); id == deadID {
		t.Fatalf("restart reused the dead process's id %s", id)
	}

	// alice reconnects to another gateway and resumes from her cursor, re-sending nothing (all
	// three were confirmed), then commits once more.
	alice2 := dialAddr(ctx, t, gw.addrs["http"], "alice")
	if j := joinAndConfirm(ctx, t, alice2, room, "nonce", 3); j.GetCurrentSeq() != 3 {
		t.Fatalf("resume after the kill: current_seq %d, want 3", j.GetCurrentSeq())
	}
	ev := commitAndConfirm(ctx, t, alice2, room, 4, "k4", "v")
	if ev.GetRoomSeq() != 4 {
		t.Fatalf("first commit after the kill got room_seq %d, want 4", ev.GetRoomSeq())
	}
	// The row, not Current: until the renewal loop is wired (#101) a claim lapses one TTL after the
	// commit that made it, so "held" here would race the machine's speed. Who claimed it and with
	// which token stays on the row after it lapses.
	newOwner, newToken := s.leaseRow(ctx, t, room)
	if live := []string{nodeID(t, restarted), nodeID(t, gw)}; (newOwner != live[0] && newOwner != live[1]) || newToken <= deadToken {
		t.Fatalf("after the kill: lease row names %q with token %d; want one of the live processes %v (not the dead %s) with a token above %d",
			newOwner, newToken, live, deadID, deadToken)
	}

	evs := s.events(ctx, t, room)
	if len(evs) != 4 {
		t.Fatalf("DynamoDB log holds %d events, want 4", len(evs))
	}
	for i, ev := range evs {
		if ev.GetRoomSeq() != uint64(i+1) || ev.GetOriginClientSeq() != uint64(i+1) {
			t.Fatalf("log position %d: room_seq %d client_seq %d", i, ev.GetRoomSeq(), ev.GetOriginClientSeq())
		}
	}
}

// A node whose tables are missing exits 1 at start, naming them, instead of serving and failing
// every Join; -create-tables is idempotent.
func TestProcessDynamoDBMissingTablesExitOne(t *testing.T) {
	s := newDDBStore(t)
	if code, out := runToExit(t, testEnv("again", s.env), "-dev", "-create-tables"); code != 0 {
		t.Fatalf("second -create-tables: exit %d\n%s", code, out)
	}
	for name, tc := range map[string]struct {
		missing map[string]string // env var → a table name that does not exist
		present string            // a table that exists and must not be blamed
	}{
		"lease, log and snapshots": {map[string]string{
			"AETHER_DYNAMODB_LEASE_TABLE": "no-such-leases", "AETHER_DYNAMODB_LOG_TABLE": "no-such-log",
			"AETHER_DYNAMODB_SNAPSHOT_TABLE": "no-such-snapshots",
		}, s.members},
		"members": {map[string]string{"AETHER_DYNAMODB_MEMBERSHIP_TABLE": "no-such-members"}, s.leases},
	} {
		t.Run(name, func(t *testing.T) {
			proxy, asked := countingProxy(t, s.endpoint)
			env := s.with(tc.missing)
			env["AETHER_DYNAMODB_ENDPOINT"] = proxy
			code, out := runToExit(t, testEnv("missing", env), "-dev")
			if code != 1 {
				t.Fatalf("exit %d, want 1; output:\n%s", code, out)
			}
			for _, table := range tc.missing {
				if !strings.Contains(out, table) {
					t.Errorf("output does not name %q:\n%s", table, out)
				}
				// A missing table is final at once: once the node has been told the table does not
				// exist it never asks again. (Asks before that may repeat: an answer that comes after
				// the adapter's call bound is a timeout to the node, and that is retried.)
				c := asked(table)
				if c.asked == 0 || !c.missingRelayed {
					t.Errorf("table %s: asked %d times, ResourceNotFound relayed %v; want it asked and told", table, c.asked, c.missingRelayed)
				}
				if c.afterMissing != 0 {
					t.Errorf("table %s was asked %d more times after the node was told it does not exist", table, c.afterMissing)
				}
			}
			if !strings.Contains(out, "store not reachable") {
				t.Errorf("output does not say the store is not reachable:\n%s", out)
			}
			if strings.Contains(out, tc.present) {
				t.Errorf("output blames %s, which exists:\n%s", tc.present, out)
			}
		})
	}
}

// tableAsks is what countingProxy saw for one table.
type tableAsks struct {
	asked          int  // requests naming the table
	missingRelayed bool // a ResourceNotFoundException for it reached the node (not an abandoned request)
	afterMissing   int  // requests naming it that arrived after that
}

type missingKey struct{}

// countingProxy forwards to the DynamoDB endpoint and records, per TableName, the requests and
// whether the node was told the table does not exist (and asked again after that).
func countingProxy(t *testing.T, endpoint string) (string, func(table string) tableAsks) {
	t.Helper()
	target, err := url.Parse(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	asks := map[string]tableAsks{}
	rp := httputil.NewSingleHostReverseProxy(target)
	rp.ModifyResponse = func(resp *http.Response) error {
		if resp.StatusCode != http.StatusBadRequest {
			return nil
		}
		b, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil {
			return err
		}
		resp.Body = io.NopCloser(bytes.NewReader(b))
		if strings.Contains(resp.Header.Get("X-Amzn-ErrorType"), "ResourceNotFoundException") ||
			bytes.Contains(b, []byte("ResourceNotFoundException")) {
			if m, ok := resp.Request.Context().Value(missingKey{}).(*atomic.Bool); ok {
				m.Store(true)
			}
		}
		return nil
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var req struct{ TableName string }
		_ = json.Unmarshal(body, &req)
		mu.Lock()
		a := asks[req.TableName]
		a.asked++
		if a.missingRelayed {
			a.afterMissing++
		}
		asks[req.TableName] = a
		mu.Unlock()
		var missing atomic.Bool
		r = r.WithContext(context.WithValue(r.Context(), missingKey{}, &missing))
		r.Body = io.NopCloser(bytes.NewReader(body))
		rp.ServeHTTP(w, r)
		// The answer is flushed when this handler returns, so the node cannot have sent its next
		// request yet. A request the node already abandoned (its context ended) is not "told".
		if missing.Load() && r.Context().Err() == nil {
			mu.Lock()
			a := asks[req.TableName]
			a.missingRelayed = true
			asks[req.TableName] = a
			mu.Unlock()
		}
	}))
	t.Cleanup(srv.Close)
	return srv.URL, func(table string) tableAsks {
		mu.Lock()
		defer mu.Unlock()
		return asks[table]
	}
}

// probeRead retries only what may still answer: a missing table is final on the first answer, a
// timeout or a refused connection is asked again until the probe's bound ends. No store, no clock
// beyond probeRetryEvery.
func TestProbeReadRetriesOnlyWhatMayStillAnswer(t *testing.T) {
	t.Run("missing table", func(t *testing.T) {
		calls := 0
		err := probeRead(context.Background(), func(context.Context) error {
			calls++
			return fmt.Errorf("lease: %w", &types.ResourceNotFoundException{Message: aws.String("no such table")})
		})
		var missing *types.ResourceNotFoundException
		if !errors.As(err, &missing) || calls != 1 {
			t.Fatalf("missing table: err %v after %d calls, want ResourceNotFoundException after 1", err, calls)
		}
	})
	t.Run("slow store", func(t *testing.T) {
		calls := 0
		err := probeRead(context.Background(), func(context.Context) error {
			if calls++; calls < 3 {
				return fmt.Errorf("log head: %w", context.DeadlineExceeded)
			}
			return nil
		})
		if err != nil || calls != 3 {
			t.Fatalf("slow store: err %v after %d calls, want nil after 3", err, calls)
		}
	})
	t.Run("bound ends", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*probeRetryEvery+probeRetryEvery/2)
		defer cancel()
		calls := 0
		refused := errors.New("dial tcp 127.0.0.1:1: connect: connection refused")
		err := probeRead(ctx, func(context.Context) error { calls++; return refused })
		if !errors.Is(err, refused) || calls < 2 {
			t.Fatalf("bound ends: err %v after %d calls, want the read's own error after ≥ 2", err, calls)
		}
	})
}

// A store that is slow at first — DynamoDB Local's JVM warming up on a loaded machine, each of its
// first answers later than an adapter's one-second call bound — is retried within the probe's
// bound: the node starts instead of exiting 1.
func TestProcessDynamoDBSlowStoreAtStart(t *testing.T) {
	s := newDDBStore(t)
	target, err := url.Parse(s.endpoint)
	if err != nil {
		t.Fatal(err)
	}
	var slow atomic.Int32
	slow.Store(8) // the four probe reads, each slow twice
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if slow.Add(-1) >= 0 {
			time.Sleep(1500 * time.Millisecond)
		}
		httputil.NewSingleHostReverseProxy(target).ServeHTTP(w, r)
	}))
	defer proxy.Close()
	start := time.Now()
	n := spawnDDB(t, s.with(map[string]string{"AETHER_DYNAMODB_ENDPOINT": proxy.URL}), "-dev")
	if left := slow.Load(); left > 0 {
		t.Fatalf("the node started after only %d slow answers; the test did not exercise a slow store", 8-left)
	}
	t.Logf("started %v after its first store answers came 1.5s late", time.Since(start).Round(100*time.Millisecond))
	_ = nodeID(t, n)
}

// An endpoint nobody listens on: exit 1 within the probe's bound. Needs no DynamoDB.
func TestProcessDynamoDBUnreachableExitsOne(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	closed := "http://" + ln.Addr().String()
	_ = ln.Close()
	start := time.Now()
	code, out := runToExit(t, testEnv("unreachable", map[string]string{
		"AETHER_STORE": "dynamodb", "AETHER_DYNAMODB_ENDPOINT": closed, "AWS_REGION": testRegion,
		"AETHER_ALLOW_DEV_AUTH": "1",
	}), "-dev")
	if code != 1 || !strings.Contains(out, "store not reachable") {
		t.Fatalf("exit %d, want 1 naming the store; output:\n%s", code, out)
	}
	if d := time.Since(start); d > probeTimeout+10*time.Second {
		t.Fatalf("took %v to give up; the probe is bounded by %v", d, probeTimeout)
	}
}

// -create-tables never runs against real AWS: without an endpoint on this machine (none, an AWS
// one, a VPC one) or with the memory store it exits 2 before building a client.
func TestCreateTablesRefusesWithoutLocalEndpoint(t *testing.T) {
	for name, env := range map[string]map[string]string{
		"no endpoint":  {"AETHER_STORE": "dynamodb", "AWS_REGION": testRegion, "AETHER_ALLOW_DEV_AUTH": "1"},
		"memory store": {"AETHER_STORE": "memory", "AETHER_DYNAMODB_ENDPOINT": "http://127.0.0.1:1"},
		"an AWS endpoint": {
			"AETHER_STORE": "dynamodb", "AWS_REGION": testRegion, "AETHER_ALLOW_DEV_AUTH": "1",
			"AETHER_DYNAMODB_ENDPOINT": "https://dynamodb.ap-south-1.amazonaws.com",
		},
		"a VPC endpoint": {
			"AETHER_STORE": "dynamodb", "AWS_REGION": testRegion, "AETHER_ALLOW_DEV_AUTH": "1",
			"AETHER_DYNAMODB_ENDPOINT": "https://vpce-0abc.dynamodb.ap-south-1.vpce.amazonaws.com",
		},
	} {
		t.Run(name, func(t *testing.T) {
			code, out := runToExit(t, testEnv("create", env), "-dev", "-create-tables")
			if code != 2 || !strings.Contains(out, "AETHER_DYNAMODB_ENDPOINT") {
				t.Fatalf("exit %d, want 2 naming AETHER_DYNAMODB_ENDPOINT; output:\n%s", code, out)
			}
		})
	}
}

func TestLogRetention(t *testing.T) {
	cfg, err := Load(Flags{}, MapEnv(prodEnv(nil)))
	if err != nil || cfg.LogRetention != 360*time.Hour {
		t.Fatalf("default AETHER_LOG_RETENTION = %v (%v), want 360h", cfg.LogRetention, err)
	}
	if cfg, err := Load(Flags{}, MapEnv(prodEnv(map[string]string{"AETHER_LOG_RETENTION": "720h"}))); err != nil || cfg.LogRetention != 720*time.Hour {
		t.Fatalf("720h: %v, %v", cfg.LogRetention, err)
	}
	if cfg, err := Load(Flags{}, MapEnv(prodEnv(map[string]string{"AETHER_LOG_RETENTION": "0s"}))); err != nil || cfg.LogRetention != 0 {
		t.Fatalf("0s (keep forever): %v, %v", cfg.LogRetention, err)
	}
	for _, bad := range []string{"1h", "23h59m", "1ns", "-24h", "-1ns", "two weeks"} {
		if _, err := Load(Flags{}, MapEnv(prodEnv(map[string]string{"AETHER_LOG_RETENTION": bad}))); err == nil ||
			!strings.Contains(err.Error(), "AETHER_LOG_RETENTION") {
			t.Errorf("AETHER_LOG_RETENTION=%q: err = %v, want refused", bad, err)
		}
	}
}

// TestDeadMemberRowsAreDeleted: a node on DynamoDB deletes the rows of nodes that are long gone, and no others,
// until its backends are closed.
func TestDeadMemberRowsAreDeleted(t *testing.T) {
	s := newDDBStore(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	b, err := openBackends(ctx, testConfig(t, "sweeper", s.env), 20*time.Millisecond, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	register := func(id string, ago time.Duration) {
		t.Helper()
		if _, err := b.Members.Register(ctx, membership.Node{ID: id, Addr: "10.0.0.1:7070"}, time.Now().Add(-ago), 6*time.Second); err != nil {
			t.Fatal(err)
		}
	}
	rows := func() []string {
		t.Helper()
		out, err := s.client().Scan(ctx, &dynamodb.ScanInput{TableName: aws.String(s.members), ConsistentRead: aws.Bool(true)})
		if err != nil {
			t.Fatal(err)
		}
		var ids []string
		for _, it := range out.Items {
			ids = append(ids, it["node_id"].(*types.AttributeValueMemberS).Value)
		}
		slices.Sort(ids)
		return ids
	}
	register("alive", 0)
	register("left-just-now", time.Minute)
	register("long-gone", 2*time.Hour)
	eventually(t, 10*time.Second, "the row of the node that is long gone to be deleted", func() bool {
		return !slices.Contains(rows(), "long-gone")
	})
	if got := rows(); !slices.Equal(got, []string{"alive", "left-just-now"}) {
		t.Fatalf("the members table has %v, want the rows that are not past their retention", got)
	}
	if err := b.Close(ctx); err != nil {
		t.Fatal(err)
	}
	register("long-gone", 2*time.Hour)
	time.Sleep(200 * time.Millisecond) // ten sweeps
	if !slices.Contains(rows(), "long-gone") {
		t.Fatal("a row was deleted after the backends were closed")
	}
}

// AETHER_LOG_RETENTION reaches the log adapter: an event appended through the node's own backends
// expires that long after it was written, and 0 writes no expiry at all.
func TestLogRetentionReachesTheLog(t *testing.T) {
	s := newDDBStore(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	for _, retention := range []time.Duration{48 * time.Hour, 0} {
		t.Run(retention.String(), func(t *testing.T) {
			cfg, err := Load(Flags{Dev: true}, MapEnv(testEnv("retention", s.with(map[string]string{"AETHER_LOG_RETENTION": retention.String()}))))
			if err != nil {
				t.Fatal(err)
			}
			b, err := dynamoBackends(ctx, cfg, 0, slog.New(slog.DiscardHandler))
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = b.Close(ctx) }()
			room, before := "retention-"+retention.String(), time.Now()
			if err := b.Log.Append(ctx, room, 1, 1, &aetherv1.Event{RoomSeq: 1}); err != nil {
				t.Fatal(err)
			}
			row, err := s.client().GetItem(ctx, &dynamodb.GetItemInput{
				TableName: aws.String(s.log.Log), ConsistentRead: aws.Bool(true),
				Key: map[string]types.AttributeValue{
					"room_id":  &types.AttributeValueMemberS{Value: room},
					"room_seq": &types.AttributeValueMemberN{Value: "1"},
				},
			})
			if err != nil || row.Item == nil {
				t.Fatalf("event 1 of %s: %v, %v", room, row, err)
			}
			exp, stamped := row.Item["expires_at"].(*types.AttributeValueMemberN)
			if retention == 0 {
				if stamped {
					t.Fatalf("expires_at = %s with retention 0; want none", exp.Value)
				}
				return
			}
			if !stamped {
				t.Fatalf("no expires_at with retention %v", retention)
			}
			sec, err := strconv.ParseInt(exp.Value, 10, 64)
			if err != nil {
				t.Fatal(err)
			}
			// Whole seconds, rounded either way: allow one on each side.
			lo, hi := before.Add(retention-time.Second), time.Now().Add(retention+time.Second)
			if at := time.Unix(sec, 0); at.Before(lo) || at.After(hi) {
				t.Fatalf("expires_at = %v, want %v after the write (%v to %v)", at, retention, lo, hi)
			}
		})
	}
}

// Which credentials sign the node's DynamoDB requests. Nothing here sends a request: Retrieve only
// resolves the provider, and TestMain leaves the default chain empty with metadata disabled.
func TestDynamoDBCredentialSource(t *testing.T) {
	ctx := context.Background()
	retrieve := func(t *testing.T, endpoint string) (aws.Credentials, error) {
		t.Helper()
		cfg := Config{Store: StoreDynamoDB}
		cfg.AWS.Region = testRegion
		cfg.DynamoDB.Endpoint = endpoint
		db, err := newDynamoDB(ctx, cfg, slog.New(slog.DiscardHandler))
		if err != nil {
			t.Fatal(err)
		}
		return db.Options().Credentials.Retrieve(ctx)
	}
	t.Run("local endpoint, no keys: static local key", func(t *testing.T) {
		c, err := retrieve(t, "http://127.0.0.1:1")
		if err != nil || c.AccessKeyID != localAccessKey {
			t.Fatalf("got %q (%v), want the static %q", c.AccessKeyID, err, localAccessKey)
		}
	})
	t.Run("local endpoint, keys in the environment: those keys", func(t *testing.T) {
		t.Setenv("AWS_ACCESS_KEY_ID", "AKIDLOCALTEST")
		t.Setenv("AWS_SECRET_ACCESS_KEY", "not-a-secret")
		c, err := retrieve(t, "http://127.0.0.1:1")
		if err != nil || c.AccessKeyID != "AKIDLOCALTEST" {
			t.Fatalf("got %q (%v), want the environment's key", c.AccessKeyID, err)
		}
	})
	for _, ep := range []string{"", "https://vpce-0abc.dynamodb.ap-south-1.vpce.amazonaws.com", "http://10.0.0.5:8000"} {
		t.Run("endpoint "+ep+": the default chain (IRSA), never the local key", func(t *testing.T) {
			c, err := retrieve(t, ep)
			if err == nil || c.AccessKeyID == localAccessKey {
				t.Fatalf("got %q (err %v); want the default chain, which is empty here and fails", c.AccessKeyID, err)
			}
		})
	}
	for _, ep := range []string{"http://localhost:8000", "http://[::1]:8000", "http://ddb.localhost:8000"} {
		t.Run("endpoint "+ep+": local", func(t *testing.T) {
			if c, err := retrieve(t, ep); err != nil || c.AccessKeyID != localAccessKey {
				t.Fatalf("got %q (%v), want the static %q", c.AccessKeyID, err, localAccessKey)
			}
		})
	}
}
