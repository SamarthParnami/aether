package node

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	coorddynamo "github.com/SamarthParnami/aether/go/internal/coord/dynamo"
	"github.com/SamarthParnami/aether/go/internal/fanout"
	"github.com/SamarthParnami/aether/go/internal/logstore/dynamolog"
	"github.com/SamarthParnami/aether/go/internal/membership"
	membershipdynamo "github.com/SamarthParnami/aether/go/internal/membership/dynamo"
)

// localAccessKey is the access key the node signs with when AETHER_DYNAMODB_ENDPOINT is set and the
// environment names no credentials. DynamoDB Local accepts any letters-and-digits key (since v2 it
// refuses others, e.g. with a hyphen) but scopes its tables by access key and region, so every node
// of a local cluster — and -create-tables — must sign with the same one.
const localAccessKey = "aetherlocal"

// newDynamoDB builds the one DynamoDB client the three adapters share (one connection pool).
//
// Credentials come from the SDK's default chain (on EKS: the pod's IRSA web identity or Pod
// Identity), except that with a LOOPBACK endpoint (DynamoDB Local on this machine) and no
// AWS_ACCESS_KEY_ID the node signs with fixed local credentials: a local cluster needs no AWS setup
// and never asks the instance metadata service. Any other endpoint override — a VPC interface or
// FIPS endpoint in a cluster — keeps the default chain, so it never silently switches IRSA off.
// (AWS_ACCESS_KEY_ID is read from the process environment, as the SDK itself reads it.) Each
// adapter bounds its own calls well under the lease TTL (coord and membership 1s, log 2s), so the
// SDK's standard retryer runs inside those bounds.
func newDynamoDB(ctx context.Context, cfg Config, log *slog.Logger) (*dynamodb.Client, error) {
	opts := []func(*awsconfig.LoadOptions) error{awsconfig.WithRegion(cfg.AWS.Region)}
	if localEndpoint(cfg.DynamoDB.Endpoint) {
		if _, set := os.LookupEnv("AWS_ACCESS_KEY_ID"); !set {
			opts = append(opts, awsconfig.WithCredentialsProvider(aws.CredentialsProviderFunc(
				func(context.Context) (aws.Credentials, error) {
					return aws.Credentials{AccessKeyID: localAccessKey, SecretAccessKey: localAccessKey, Source: localAccessKey}, nil
				})))
			log.Info("AETHER_DYNAMODB_ENDPOINT is on this machine and the environment has no AWS keys: signing with local static credentials",
				"endpoint", cfg.DynamoDB.Endpoint)
		}
	}
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		return nil, fmt.Errorf("AETHER_STORE=dynamodb: load AWS config: %w", err)
	}
	return dynamodb.NewFromConfig(awsCfg, func(o *dynamodb.Options) {
		if cfg.DynamoDB.Endpoint != "" {
			o.BaseEndpoint = aws.String(cfg.DynamoDB.Endpoint)
		}
	}), nil
}

// dynamoBackends opens the durable store on DynamoDB: the log (and snapshots), the lease table and
// the membership table, on one client. The delivery buses stay in process (direct push to this
// node's own streams; other nodes' streams catch up on their log poll) until Redis is configured.
//
// COST (docs/09-cost.md §3, Mumbai on-demand: $0.71 per M write units, $0.1425 per M read units). The
// request mix is the runtime's, not this wiring's: Append 4 WRU (TransactWriteItems), each Tail
// stream 1 RRU per wake and per idle 3s tick, 1 WRU per lease claim, membership ≈ $1.1 per
// node-month. This wiring adds the startup probe — 4 reads (≈ 4 RRU, $0.0000006) per process
// start, nothing at fleet scale — and shares one HTTP pool among the three adapters instead of
// opening three (fewer TLS handshakes to the DynamoDB endpoint, no cost difference).
func dynamoBackends(ctx context.Context, cfg Config, sweepEvery time.Duration, log *slog.Logger) (Backends, error) {
	db, err := newDynamoDB(ctx, cfg, log)
	if err != nil {
		return Backends{}, err
	}
	members := membershipdynamo.New(db, cfg.DynamoDB.MembershipTable)
	b := Backends{
		Log: dynamolog.New(db, dynamolog.Tables{Log: cfg.DynamoDB.LogTable, Snapshots: cfg.DynamoDB.SnapshotTable},
			dynamolog.WithRetention(cfg.LogRetention)),
		Coord:     coorddynamo.New(db, cfg.DynamoDB.LeaseTable),
		Members:   members,
		Fanout:    fanout.NewMemory(),
		Ephemeral: fanout.NewMemoryEphemeral(),
	}
	if err := probeStore(ctx, b, cfg); err != nil {
		return Backends{}, err
	}
	stop := startSweeper(members.Sweep, sweepEvery, log)
	b.Close = func(context.Context) error { stop(); return nil }
	return b, nil
}

// startSweeper deletes dead member rows every so often (membership.RunSweeper; 0 is its default, about
// hourly) until the returned stop is called (idempotent), which also ends a sweep that is under way.
// A sweep that fails costs nothing but time: the next one, another node's or DynamoDB's TTL gets the rows.
func startSweeper(sweep membership.SweepFunc, every time.Duration, log *slog.Logger) (stop func()) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		membership.RunSweeper(ctx, every, sweep, func(deleted int, err error) {
			switch {
			case ctx.Err() != nil: // stopped
			case err != nil:
				log.Warn("dead membership rows were not all deleted", "deleted", deleted, "err", err)
			case deleted > 0:
				log.Info("deleted dead membership rows", "deleted", deleted)
			}
		})
	}()
	return func() { cancel(); <-done }
}

// probeRoom is the room the startup probe reads. It holds spaces, which gateway.ValidRoomID refuses,
// so no client can ever name it and the probe can never touch a real room.
const probeRoom = "aether startup probe"

// probeTimeout bounds the whole startup probe.
const probeTimeout = 10 * time.Second

// errStoreUnreachable marks a startup probe failure: the machine or the account, not the
// configuration's syntax, so Main exits 1.
var errStoreUnreachable = errors.New("store not reachable")

// probeStore reads each table — the lease, log head and newest snapshot of a room nobody can
// name, and the membership view, all four at once — so a node with a wrong endpoint, a missing table or no credentials fails at
// start, naming the table, instead of serving and failing every Join. Each read is one the node is
// granted anyway (GetItem on leases and the log head, Query on snapshots, Scan on members).
func probeStore(ctx context.Context, b Backends, cfg Config) error {
	ctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	now := time.Now()
	reads := []struct {
		what string
		read func(context.Context) error
	}{
		{fmt.Sprintf("lease table %q", cfg.DynamoDB.LeaseTable), func(ctx context.Context) error {
			_, _, err := b.Coord.Current(ctx, probeRoom, now)
			return err
		}},
		{fmt.Sprintf("log table %q", cfg.DynamoDB.LogTable), func(ctx context.Context) error {
			_, err := b.Log.Head(ctx, probeRoom)
			return err
		}},
		{fmt.Sprintf("snapshot table %q", cfg.DynamoDB.SnapshotTable), func(ctx context.Context) error {
			_, _, _, err := b.Log.ReadSnapshot(ctx, probeRoom)
			return err
		}},
		{fmt.Sprintf("membership table %q", cfg.DynamoDB.MembershipTable), func(ctx context.Context) error {
			_, err := b.Members.View(ctx, now)
			if errors.Is(err, membership.ErrFleetExpired) {
				return nil // it answered: the whole fleet went down without a goodbye, and this node is the first back
			}
			return err
		}},
	}
	errs := make([]error, len(reads))
	var wg sync.WaitGroup
	for i, r := range reads {
		wg.Go(func() {
			if err := probeRead(ctx, r.read); err != nil {
				errs[i] = fmt.Errorf("%s: %w", r.what, err)
			}
		})
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		return fmt.Errorf("AETHER_STORE=dynamodb (%s): %w:\n%w", endpointName(cfg), errStoreUnreachable, err)
	}
	return nil
}

// probeRetryEvery spaces a probe read's retries.
const probeRetryEvery = 250 * time.Millisecond

// probeRead runs one probe read, retrying it until it succeeds or ctx (the probe's bound) ends.
// Each adapter bounds a call at about a second, and a cold or loaded store (DynamoDB Local's JVM
// warming up on a busy CI machine) can miss that on its first calls while being perfectly able to
// serve. A missing table is final at once: no retry makes it appear.
func probeRead(ctx context.Context, read func(context.Context) error) error {
	for {
		err := read(ctx)
		var missing *types.ResourceNotFoundException
		if err == nil || errors.As(err, &missing) {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(probeRetryEvery):
		}
	}
}

func endpointName(cfg Config) string {
	if cfg.DynamoDB.Endpoint != "" {
		return cfg.DynamoDB.Endpoint
	}
	return "region " + cfg.AWS.Region
}

// errCreateTablesNeedsLocal refuses -create-tables against real AWS: production tables come from
// Terraform (PITR, IAM, deletion protection), never from the binary.
var errCreateTablesNeedsLocal = errors.New("-create-tables needs AETHER_STORE=dynamodb and an AETHER_DYNAMODB_ENDPOINT " +
	"on this machine (localhost or a loopback address: DynamoDB Local); production tables come from Terraform")

// localEndpoint reports whether endpoint is DynamoDB on this machine: an absolute URL whose host is
// localhost (or *.localhost) or a loopback IP. Only then may the node sign with the static local
// key or create tables; every other endpoint, an AWS one included, is treated as AWS.
func localEndpoint(endpoint string) bool {
	if endpoint == "" {
		return false
	}
	u, err := url.Parse(endpoint)
	if err != nil {
		return false
	}
	host := strings.ToLower(u.Hostname())
	if host == "localhost" || strings.HasSuffix(host, ".localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// CreateTables creates the four tables NODE-CONTRACT names (log, snapshots, leases, members),
// on-demand, in the DynamoDB Local the configuration points at, and waits until they are active. A
// table that exists is left alone, so it is safe to run before every local cluster start.
//
// It issues all four creates first and then waits with a short poll: the SDK's default waiter
// sleeps 20s whenever a table is still CREATING, which made a cold DynamoDB Local take a minute.
// dynamolog.CreateTables runs last as the log adapter's own check of its two tables (already
// active, so it returns at once).
func CreateTables(ctx context.Context, cfg Config, log *slog.Logger) error {
	if cfg.Store != StoreDynamoDB || !localEndpoint(cfg.DynamoDB.Endpoint) {
		return fmt.Errorf("%w: %w", ErrInvalidConfig, errCreateTablesNeedsLocal)
	}
	db, err := newDynamoDB(ctx, cfg, log)
	if err != nil {
		return err
	}
	attr := func(name string, t types.ScalarAttributeType) types.AttributeDefinition {
		return types.AttributeDefinition{AttributeName: aws.String(name), AttributeType: t}
	}
	hash := types.KeySchemaElement{AttributeName: aws.String("room_id"), KeyType: types.KeyTypeHash}
	tables := []*dynamodb.CreateTableInput{
		{ // NODE-CONTRACT aether-log: room_id (S) + room_seq (N)
			TableName:            aws.String(cfg.DynamoDB.LogTable),
			AttributeDefinitions: []types.AttributeDefinition{attr("room_id", types.ScalarAttributeTypeS), attr("room_seq", types.ScalarAttributeTypeN)},
			KeySchema:            []types.KeySchemaElement{hash, {AttributeName: aws.String("room_seq"), KeyType: types.KeyTypeRange}},
		},
		{ // aether-snapshots: room_id (S) + snap_seq (N)
			TableName:            aws.String(cfg.DynamoDB.SnapshotTable),
			AttributeDefinitions: []types.AttributeDefinition{attr("room_id", types.ScalarAttributeTypeS), attr("snap_seq", types.ScalarAttributeTypeN)},
			KeySchema:            []types.KeySchemaElement{hash, {AttributeName: aws.String("snap_seq"), KeyType: types.KeyTypeRange}},
		},
		{ // aether-leases: room_id (S)
			TableName:            aws.String(cfg.DynamoDB.LeaseTable),
			AttributeDefinitions: []types.AttributeDefinition{attr("room_id", types.ScalarAttributeTypeS)},
			KeySchema:            []types.KeySchemaElement{hash},
		},
		{ // aether-members: node_id (S)
			TableName:            aws.String(cfg.DynamoDB.MembershipTable),
			AttributeDefinitions: []types.AttributeDefinition{attr("node_id", types.ScalarAttributeTypeS)},
			KeySchema:            []types.KeySchemaElement{{AttributeName: aws.String("node_id"), KeyType: types.KeyTypeHash}},
		},
	}
	for _, in := range tables {
		in.BillingMode = types.BillingModePayPerRequest
		_, err := db.CreateTable(ctx, in)
		var inUse *types.ResourceInUseException
		if err != nil && !errors.As(err, &inUse) {
			return fmt.Errorf("create table %q: %w", *in.TableName, err)
		}
	}
	for _, in := range tables {
		if err := dynamodb.NewTableExistsWaiter(db, func(o *dynamodb.TableExistsWaiterOptions) {
			o.MinDelay, o.MaxDelay = 100*time.Millisecond, time.Second
		}).Wait(ctx, &dynamodb.DescribeTableInput{TableName: in.TableName}, time.Minute); err != nil {
			return fmt.Errorf("wait for table %q: %w", *in.TableName, err)
		}
	}
	if err := dynamolog.CreateTables(ctx, db, dynamolog.Tables{Log: cfg.DynamoDB.LogTable, Snapshots: cfg.DynamoDB.SnapshotTable}); err != nil {
		return err
	}
	log.Info("tables ready", "endpoint", cfg.DynamoDB.Endpoint, "log", cfg.DynamoDB.LogTable,
		"snapshots", cfg.DynamoDB.SnapshotTable, "leases", cfg.DynamoDB.LeaseTable, "members", cfg.DynamoDB.MembershipTable)
	return nil
}
