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
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/SamarthParnami/aether/test/chaos/check"
)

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

// ===== JWT =====

// Issuer mints the HS256 sign-in tokens the node verifies (gateway/jwt.go's claims: iss, aud, sub,
// role, rooms, iat, exp), with a secret of its own.
type Issuer struct {
	secret   []byte
	file     string
	Iss, Aud string
}

const (
	jwtIssuer   = "https://issuer.chaos.example.com"
	jwtAudience = "aether"
)

func newIssuer(tb testing.TB) *Issuer {
	tb.Helper()
	path := writeSecret(tb, 32)
	b, err := os.ReadFile(path)
	if err != nil {
		tb.Fatal(err)
	}
	return &Issuer{secret: bytes.TrimRight(b, "\n"), file: path, Iss: jwtIssuer, Aud: jwtAudience} // as the node reads it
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

// writeSecret writes n random bytes as hex text to a file of its own.
func writeSecret(tb testing.TB, n int) string {
	tb.Helper()
	b := make([]byte, n)
	_, _ = rand.Read(b)
	p := filepath.Join(tb.TempDir(), "secret")
	if err := os.WriteFile(p, []byte(hex.EncodeToString(b)+"\n"), 0o600); err != nil {
		tb.Fatal(err)
	}
	return p
}
