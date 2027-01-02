package scenario

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/SamarthParnami/aether/test/chaos/check"
	"github.com/SamarthParnami/aether/test/chaos/testenv"
)

// Needs are the real services a scenario needs the node to serve. Each is switched on from the
// test environment with the variable the node itself is configured by, so a run states plainly
// what it asks of the binary under test:
//
//	AETHER_STORE=dynamodb               the node keeps its log, leases and membership in DynamoDB
//	                                    (DynamoDB Local: AETHER_TEST_DYNAMODB_ENDPOINT, or one the
//	                                    harness starts, telemetry off)
//	AETHER_REDIS_ADDR=<anything>        the node fans out through Redis; the scenario starts, wipes
//	                                    and kills its own redis-server (the value is not used: a
//	                                    shared server must not be FLUSHALLed or killed)
//	AETHER_JWT_HS256_SECRET_FILE=<path> the node verifies JWT sign-ins with this HS256 secret; the
//	                                    scenario mints every token with it
//
// Unset, the scenario is skipped: the binary under test does not serve that backend yet. Set, it
// must run: a node that refuses the configuration, a missing service (under
// AETHER_REQUIRE_INTEGRATION=1) or a violation fails it. A scenario never skips to get green.
type Needs struct {
	Dynamo, Redis, JWT bool
}

const (
	envStore     = "AETHER_STORE"
	envRedisAddr = "AETHER_REDIS_ADDR"
	envJWTSecret = "AETHER_JWT_HS256_SECRET_FILE"
)

func (n Needs) String() string {
	var s []string
	if n.Dynamo {
		s = append(s, envStore+"=dynamodb")
	}
	if n.Redis {
		s = append(s, envRedisAddr)
	}
	if n.JWT {
		s = append(s, envJWTSecret)
	}
	return strings.Join(s, " + ")
}

// require skips t unless the test environment switches on every backend in n.
func require(t testing.TB, n Needs) {
	t.Helper()
	var missing []string
	if n.Dynamo && os.Getenv(envStore) != "dynamodb" {
		missing = append(missing, envStore+"=dynamodb")
	}
	if n.Redis && os.Getenv(envRedisAddr) == "" {
		missing = append(missing, envRedisAddr)
	}
	if n.JWT && os.Getenv(envJWTSecret) == "" {
		missing = append(missing, envJWTSecret)
	}
	if len(missing) > 0 {
		t.Skipf("needs a node that serves %s; set %s to run it (see Needs)", n, strings.Join(missing, ", "))
	}
}

// ===== DynamoDB =====

// tables are one scenario's DynamoDB tables: a fresh, uniquely named set per test, so scenarios
// sharing one DynamoDB Local never see each other's rooms, leases or members.
type tables struct {
	Log, Snapshots, Leases, Members string
}

func newTables(prefix string) tables {
	return tables{Log: prefix + "-log", Snapshots: prefix + "-snapshots", Leases: prefix + "-leases", Members: prefix + "-members"}
}

// env is the node configuration naming these tables at endpoint.
func (tb tables) env(endpoint string) map[string]string {
	return map[string]string{
		"AETHER_STORE":                     "dynamodb",
		"AETHER_DYNAMODB_ENDPOINT":         endpoint,
		"AETHER_DYNAMODB_LOG_TABLE":        tb.Log,
		"AETHER_DYNAMODB_SNAPSHOT_TABLE":   tb.Snapshots,
		"AETHER_DYNAMODB_LEASE_TABLE":      tb.Leases,
		"AETHER_DYNAMODB_MEMBERSHIP_TABLE": tb.Members,
		// DynamoDB Local does not check signatures, but the SDK must have something to sign with.
		// Every client of one scenario signs with the same key and region (a DynamoDB Local
		// started without -sharedDb keeps one database per key and region).
		"AWS_REGION":                "ap-south-1",
		"AWS_ACCESS_KEY_ID":         "chaos",
		"AWS_SECRET_ACCESS_KEY":     "chaos",
		"AWS_EC2_METADATA_DISABLED": "true",
	}
}

// uniquePrefix names one test's tables: DynamoDB table names allow [A-Za-z0-9_.-], 3–255.
func uniquePrefix(t testing.TB) string {
	b := make([]byte, 4)
	_, _ = rand.Read(b)
	name := strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
			return r
		}
		return '-'
	}, t.Name())
	if len(name) > 60 {
		name = name[:60]
	}
	return "chaos-" + name + "-" + hex.EncodeToString(b)
}

// create makes the contract's four tables (NODE-CONTRACT.md) on-demand, as Terraform does in
// production, and waits until they are active.
func (tb tables) create(ctx context.Context, db *dynamodb.Client) error {
	for _, td := range []struct {
		name, hash, sort string
	}{
		{tb.Log, "room_id", "room_seq"},
		{tb.Snapshots, "room_id", "snap_seq"},
		{tb.Leases, "room_id", ""},
		{tb.Members, "node_id", ""},
	} {
		in := &dynamodb.CreateTableInput{
			TableName:   aws.String(td.name),
			BillingMode: types.BillingModePayPerRequest,
			AttributeDefinitions: []types.AttributeDefinition{
				{AttributeName: aws.String(td.hash), AttributeType: types.ScalarAttributeTypeS},
			},
			KeySchema: []types.KeySchemaElement{{AttributeName: aws.String(td.hash), KeyType: types.KeyTypeHash}},
		}
		if td.sort != "" {
			in.AttributeDefinitions = append(in.AttributeDefinitions,
				types.AttributeDefinition{AttributeName: aws.String(td.sort), AttributeType: types.ScalarAttributeTypeN})
			in.KeySchema = append(in.KeySchema, types.KeySchemaElement{AttributeName: aws.String(td.sort), KeyType: types.KeyTypeRange})
		}
		if _, err := db.CreateTable(ctx, in); err != nil {
			return fmt.Errorf("scenario: create table %s: %w", td.name, err)
		}
		if err := dynamodb.NewTableExistsWaiter(db).Wait(ctx, &dynamodb.DescribeTableInput{TableName: aws.String(td.name)}, time.Minute); err != nil {
			return fmt.Errorf("scenario: wait for table %s: %w", td.name, err)
		}
	}
	return nil
}

// RoomLease is one room's row in the lease table (NODE-CONTRACT: owner, addr, expiry_ms, token).
type RoomLease struct {
	Owner    string
	Addr     string
	ExpiryMs int64
	Token    uint64
}

// readLease reads the room's lease row straight from DynamoDB (the zero RoomLease: no row yet).
func readLease(ctx context.Context, db *dynamodb.Client, table, room string) (RoomLease, error) {
	out, err := db.GetItem(ctx, &dynamodb.GetItemInput{
		TableName:      aws.String(table),
		Key:            map[string]types.AttributeValue{"room_id": &types.AttributeValueMemberS{Value: room}},
		ConsistentRead: aws.Bool(true),
	})
	if err != nil || out.Item == nil {
		return RoomLease{}, err
	}
	var l RoomLease
	if v, ok := out.Item["owner"].(*types.AttributeValueMemberS); ok {
		l.Owner = v.Value
	}
	if v, ok := out.Item["addr"].(*types.AttributeValueMemberS); ok {
		l.Addr = v.Value
	}
	if v, ok := out.Item["expiry_ms"].(*types.AttributeValueMemberN); ok {
		l.ExpiryMs, _ = strconv.ParseInt(v.Value, 10, 64)
	}
	if v, ok := out.Item["token"].(*types.AttributeValueMemberN); ok {
		l.Token, _ = strconv.ParseUint(v.Value, 10, 64)
	}
	return l, nil
}

// dynamoTruth reads every room's log straight from DynamoDB: the only truth the checker judges by.
func dynamoTruth(ctx context.Context, endpoint, table string) (map[string][]check.LogEntry, error) {
	r, err := check.NewDynamoReader(ctx, endpoint, check.WithTable(table))
	if err != nil {
		return nil, err
	}
	return r.All(ctx)
}

// ===== Redis =====

// redisServer is a private redis-server the scenario may wipe and kill: persistence off, so a
// restart comes back empty, as a replaced cache node does.
type redisServer struct {
	tb   testing.TB
	bin  string
	dir  string
	port int
	cmd  *exec.Cmd
	done chan struct{}
}

func startRedis(tb testing.TB) *redisServer {
	tb.Helper()
	bin, err := exec.LookPath("redis-server")
	if err != nil {
		if testenv.Required() {
			tb.Fatalf("scenario: redis-server is not on PATH: %v", err)
		}
		tb.Skipf("scenario: redis-server is not on PATH: %v", err)
	}
	r := &redisServer{tb: tb, bin: bin, dir: tb.TempDir(), port: testenv.FreePort(tb)}
	tb.Cleanup(r.Kill)
	if err := r.start(); err != nil {
		tb.Fatal(err)
	}
	return r
}

// Addr is where the server listens.
func (r *redisServer) Addr() string { return net.JoinHostPort("127.0.0.1", strconv.Itoa(r.port)) }

func (r *redisServer) start() error {
	cmd := exec.Command(r.bin, "--port", strconv.Itoa(r.port), "--bind", "127.0.0.1",
		"--save", "", "--appendonly", "no", "--protected-mode", "no")
	cmd.Dir = r.dir
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("scenario: start redis-server: %w", err)
	}
	r.cmd, r.done = cmd, make(chan struct{})
	go func() { _ = cmd.Wait(); close(r.done) }()
	deadline := time.Now().Add(bound)
	for {
		if err := r.do("PING"); err == nil {
			return nil
		}
		select {
		case <-r.done:
			return errors.New("scenario: redis-server exited at start")
		default:
		}
		if time.Now().After(deadline) {
			return errors.New("scenario: redis-server did not answer PING")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// Kill SIGKILLs the server (idempotent).
func (r *redisServer) Kill() {
	if r.cmd == nil {
		return
	}
	_ = r.cmd.Process.Signal(syscall.SIGKILL)
	<-r.done
	r.cmd = nil
}

// Restart starts a fresh, empty server on the same port.
func (r *redisServer) Restart() error {
	r.Kill()
	return r.start()
}

// FlushAll wipes every key and (by design of pub/sub) every subscription survives: what FLUSHALL
// on a shared cache does to Aether.
func (r *redisServer) FlushAll() error { return r.do("FLUSHALL") }

// do sends one inline command and expects a +OK/+PONG reply.
func (r *redisServer) do(cmd string) error {
	c, err := net.DialTimeout("tcp", r.Addr(), 2*time.Second)
	if err != nil {
		return err
	}
	defer func() { _ = c.Close() }()
	_ = c.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := c.Write([]byte(cmd + "\r\n")); err != nil {
		return err
	}
	buf := make([]byte, 64)
	n, err := c.Read(buf)
	if err != nil {
		return err
	}
	if n == 0 || buf[0] != '+' {
		return fmt.Errorf("scenario: redis %s: %q", cmd, bytes.TrimSpace(buf[:n]))
	}
	return nil
}

// ===== JWT =====

// Issuer mints the HS256 sign-in tokens the node verifies (gateway/jwt.go's claims: iss, aud, sub,
// role, rooms, iat, exp), from the secret in AETHER_JWT_HS256_SECRET_FILE.
type Issuer struct {
	secret   []byte
	file     string
	Iss, Aud string
}

const (
	jwtIssuer   = "https://issuer.chaos.example.com"
	jwtAudience = "aether"
)

// newIssuer reads the secret the way the node does (the file's text, trailing newline trimmed).
func newIssuer(tb testing.TB) *Issuer {
	tb.Helper()
	path := os.Getenv(envJWTSecret)
	b, err := os.ReadFile(path) //nolint:gosec // the path is the test's own configuration
	if err != nil {
		tb.Fatalf("scenario: %s=%s: %v", envJWTSecret, path, err)
	}
	b = bytes.TrimRight(b, "\r\n")
	if len(b) < 32 {
		tb.Fatalf("scenario: %s holds %d bytes; the node needs at least 32", envJWTSecret, len(b))
	}
	abs, _ := filepath.Abs(path)
	return &Issuer{secret: b, file: abs, Iss: jwtIssuer, Aud: jwtAudience}
}

// Env is the node configuration that verifies this issuer's tokens.
func (j *Issuer) Env(clientIDSecretFile string) map[string]string {
	return map[string]string{
		"AETHER_AUTH_MODE":             "jwt",
		"AETHER_ALLOW_DEV_AUTH":        "", // unset the dev default: production sign-in only
		"AETHER_JWT_ISSUER":            j.Iss,
		"AETHER_JWT_AUDIENCE":          j.Aud,
		"AETHER_JWT_HS256_SECRET_FILE": j.file,
		"AETHER_CLIENT_ID_SECRET_FILE": clientIDSecretFile,
	}
}

// Claims is one token's payload.
type Claims struct {
	Sub, Role string
	Rooms     []string
	IssuedAt  time.Time
	Expires   time.Time
	// Iss/Aud override the issuer's (a wrong-issuer token).
	Iss, Aud string
}

// Token signs c with the issuer's secret.
func (j *Issuer) Token(c Claims) string { return signHS256(j.secret, j.claims(c)) }

// ForgedToken signs c with a secret the node does not hold.
func (j *Issuer) ForgedToken(c Claims) string {
	other := make([]byte, len(j.secret))
	_, _ = rand.Read(other)
	return signHS256([]byte(hex.EncodeToString(other)), j.claims(c))
}

// Tutor is a valid tutor token for sub scoped to rooms, minted now, valid for d. The classroom
// policy keeps kv_set staff-only, so a scenario whose writers commit kv_set signs them in as tutors.
func (j *Issuer) Tutor(sub string, d time.Duration, rooms ...string) string {
	now := time.Now()
	return j.Token(Claims{Sub: sub, Role: "tutor", Rooms: rooms, IssuedAt: now, Expires: now.Add(d)})
}

// Student is a valid student token for sub scoped to rooms, minted now, valid for d.
func (j *Issuer) Student(sub string, d time.Duration, rooms ...string) string {
	now := time.Now()
	return j.Token(Claims{Sub: sub, Role: "student", Rooms: rooms, IssuedAt: now, Expires: now.Add(d)})
}

func (j *Issuer) claims(c Claims) map[string]any {
	iss, aud := j.Iss, j.Aud
	if c.Iss != "" {
		iss = c.Iss
	}
	if c.Aud != "" {
		aud = c.Aud
	}
	m := map[string]any{"iss": iss, "aud": aud, "sub": c.Sub, "iat": c.IssuedAt.Unix(), "exp": c.Expires.Unix()}
	if c.Role != "" {
		m["role"] = c.Role
	}
	if c.Rooms != nil {
		m["rooms"] = c.Rooms
	}
	return m
}

func signHS256(secret []byte, claims map[string]any) string {
	enc := base64.RawURLEncoding
	hdr := enc.EncodeToString([]byte(`{"alg":"HS256","typ":"JWT"}`))
	body, _ := json.Marshal(claims)
	unsigned := hdr + "." + enc.EncodeToString(body)
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(unsigned))
	return unsigned + "." + enc.EncodeToString(mac.Sum(nil))
}

// unsignedToken is an alg "none" token for c: the oldest JWT forgery there is.
func (j *Issuer) unsignedToken(c Claims) string {
	enc := base64.RawURLEncoding
	body, _ := json.Marshal(j.claims(c))
	return enc.EncodeToString([]byte(`{"alg":"none","typ":"JWT"}`)) + "." + enc.EncodeToString(body) + "."
}

// bearer is the handshake header carrying tok.
func bearer(tok string) http.Header { return http.Header{"Authorization": {"Bearer " + tok}} }

// writeSecret writes n random bytes as hex text to a file under dir (a client_id HMAC key).
func writeSecret(tb testing.TB, n int) string {
	tb.Helper()
	b := make([]byte, n)
	_, _ = rand.Read(b)
	p := filepath.Join(tb.TempDir(), "client-id-secret")
	if err := os.WriteFile(p, []byte(hex.EncodeToString(b)+"\n"), 0o600); err != nil {
		tb.Fatal(err)
	}
	return p
}
