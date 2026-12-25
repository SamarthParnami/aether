package check

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
)

// Attribute names of the aether-log table (NODE-CONTRACT: PK room_id S, SK room_seq N; `ev` B is
// the protobuf aether.v1.Event; `epoch` N is the writer's fencing epoch; `writer` S, optional, the
// writing node). room_seq 0 is the per-room META row, not an event.
const (
	attrRoom  = "room_id"
	attrSeq   = "room_seq"
	attrEvent = "ev"
	attrEpoch = "epoch"
	// attrWriter is optional: the node that wrote the row, when the adapter records it.
	attrWriter = "writer"

	// DefaultLogTable is the contract's default log table name.
	DefaultLogTable = "aether-log"
)

// ErrSeqExists is returned by [DynamoReader.PutEntry] when the (room_id, room_seq) row already
// exists: the conditional put lost, exactly as a stale owner's append would.
var ErrSeqExists = errors.New("check: room_seq already written")

// DynamoOption configures a [DynamoReader].
type DynamoOption func(*dynamoConfig)

type dynamoConfig struct {
	table, region, accessKey, secretKey string
}

// WithTable overrides the log table name (default [DefaultLogTable]).
func WithTable(name string) DynamoOption { return func(c *dynamoConfig) { c.table = name } }

// WithRegion overrides the signing region (default ap-south-1).
func WithRegion(region string) DynamoOption { return func(c *dynamoConfig) { c.region = region } }

// WithCredentials overrides the static credentials (default "chaos"/"chaos"). DynamoDB Local
// without -sharedDb keeps one database per access key and region, so the reader must sign exactly
// like the nodes that wrote the log.
func WithCredentials(accessKey, secretKey string) DynamoOption {
	return func(c *dynamoConfig) { c.accessKey, c.secretKey = accessKey, secretKey }
}

// DynamoReader reads (and, for test fixtures, writes) the aether-log table directly, bypassing the
// system under test: the durable log is the only truth the checker judges clients against.
type DynamoReader struct {
	db    *dynamodb.Client
	table string
	// onPage, if set, is called once per Scan/Query page read (tests assert pagination with it).
	onPage func(op string)
}

// NewDynamoReader returns a reader for the log table at endpoint (e.g. a DynamoDB Local URL).
func NewDynamoReader(_ context.Context, endpoint string, opts ...DynamoOption) (*DynamoReader, error) {
	if endpoint == "" {
		return nil, errors.New("check: empty DynamoDB endpoint")
	}
	cfg := dynamoConfig{table: DefaultLogTable, region: "ap-south-1", accessKey: "chaos", secretKey: "chaos"}
	for _, o := range opts {
		o(&cfg)
	}
	creds := aws.Credentials{AccessKeyID: cfg.accessKey, SecretAccessKey: cfg.secretKey, Source: "chaos-check"}
	db := dynamodb.New(dynamodb.Options{
		Region:       cfg.region,
		BaseEndpoint: aws.String(endpoint),
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return creds, nil
		}),
	})
	return &DynamoReader{db: db, table: cfg.table}, nil
}

// Client exposes the underlying DynamoDB client (for fixtures that need raw rows).
func (r *DynamoReader) Client() *dynamodb.Client { return r.db }

// Table is the log table name.
func (r *DynamoReader) Table() string { return r.table }

// Rooms lists every room with at least one row (META included), sorted.
func (r *DynamoReader) Rooms(ctx context.Context) ([]string, error) {
	seen := map[string]bool{}
	p := dynamodb.NewScanPaginator(r.db, &dynamodb.ScanInput{
		TableName:            aws.String(r.table),
		ProjectionExpression: aws.String(attrRoom),
		ConsistentRead:       aws.Bool(true),
	})
	for p.HasMorePages() {
		page, err := p.NextPage(ctx)
		if err != nil {
			return nil, fmt.Errorf("check: scan %s: %w", r.table, err)
		}
		r.page("scan")
		for _, it := range page.Items {
			if s, ok := it[attrRoom].(*types.AttributeValueMemberS); ok {
				seen[s.Value] = true
			}
		}
	}
	rooms := make([]string, 0, len(seen))
	for room := range seen {
		rooms = append(rooms, room)
	}
	slices.Sort(rooms)
	return rooms, nil
}

// Log reads one room's log in room_seq order, skipping the room_seq 0 META row. A row whose `ev`
// is missing or undecodable, or whose `epoch` is malformed, is returned with Problem set rather
// than failing the read: corruption is a finding, not an I/O error.
func (r *DynamoReader) Log(ctx context.Context, room string) ([]LogEntry, error) {
	var out []LogEntry
	p := dynamodb.NewQueryPaginator(r.db, &dynamodb.QueryInput{
		TableName:                 aws.String(r.table),
		KeyConditionExpression:    aws.String("#r = :r"),
		ExpressionAttributeNames:  map[string]string{"#r": attrRoom},
		ExpressionAttributeValues: map[string]types.AttributeValue{":r": &types.AttributeValueMemberS{Value: room}},
		ConsistentRead:            aws.Bool(true),
		ScanIndexForward:          aws.Bool(true),
	})
	for p.HasMorePages() {
		page, err := p.NextPage(ctx)
		if err != nil {
			return nil, fmt.Errorf("check: query %s room %q: %w", r.table, room, err)
		}
		r.page("query")
		for _, it := range page.Items {
			e, err := decodeRow(room, it)
			if err != nil {
				return nil, err
			}
			if e.Seq == 0 {
				continue // META row
			}
			out = append(out, e)
		}
	}
	return out, nil
}

func (r *DynamoReader) page(op string) {
	if r.onPage != nil {
		r.onPage(op)
	}
}

// All reads every room's log.
func (r *DynamoReader) All(ctx context.Context) (map[string][]LogEntry, error) {
	rooms, err := r.Rooms(ctx)
	if err != nil {
		return nil, err
	}
	out := make(map[string][]LogEntry, len(rooms))
	for _, room := range rooms {
		entries, err := r.Log(ctx, room)
		if err != nil {
			return nil, err
		}
		out[room] = entries
	}
	return out, nil
}

// CreateLogTable creates the log table (PAY_PER_REQUEST, the contract's key schema) and waits
// until it is ACTIVE.
func (r *DynamoReader) CreateLogTable(ctx context.Context) error {
	_, err := r.db.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName: aws.String(r.table),
		AttributeDefinitions: []types.AttributeDefinition{
			{AttributeName: aws.String(attrRoom), AttributeType: types.ScalarAttributeTypeS},
			{AttributeName: aws.String(attrSeq), AttributeType: types.ScalarAttributeTypeN},
		},
		KeySchema: []types.KeySchemaElement{
			{AttributeName: aws.String(attrRoom), KeyType: types.KeyTypeHash},
			{AttributeName: aws.String(attrSeq), KeyType: types.KeyTypeRange},
		},
		BillingMode: types.BillingModePayPerRequest,
	})
	if err != nil {
		return fmt.Errorf("check: create table %s: %w", r.table, err)
	}
	w := dynamodb.NewTableExistsWaiter(r.db)
	if err := w.Wait(ctx, &dynamodb.DescribeTableInput{TableName: aws.String(r.table)}, 30*time.Second); err != nil {
		return fmt.Errorf("check: wait for table %s: %w", r.table, err)
	}
	return nil
}

// PutEntry writes one log row with a conditional put (attribute_not_exists(room_seq)), the same
// single-writer guard a real adapter's append uses. Epoch is written only if HasEpoch. A lost
// condition returns an error wrapping [ErrSeqExists].
func (r *DynamoReader) PutEntry(ctx context.Context, e LogEntry) error {
	ev, err := proto.Marshal(e.Event)
	if err != nil {
		return fmt.Errorf("check: marshal event: %w", err)
	}
	item := map[string]types.AttributeValue{
		attrRoom:  &types.AttributeValueMemberS{Value: e.Room},
		attrSeq:   &types.AttributeValueMemberN{Value: strconv.FormatUint(e.Seq, 10)},
		attrEvent: &types.AttributeValueMemberB{Value: ev},
	}
	if e.HasEpoch {
		item[attrEpoch] = &types.AttributeValueMemberN{Value: strconv.FormatUint(e.Epoch, 10)}
	}
	if e.Writer != "" {
		item[attrWriter] = &types.AttributeValueMemberS{Value: e.Writer}
	}
	_, err = r.db.PutItem(ctx, &dynamodb.PutItemInput{
		TableName:           aws.String(r.table),
		Item:                item,
		ConditionExpression: aws.String("attribute_not_exists(#s)"),
		ExpressionAttributeNames: map[string]string{
			"#s": attrSeq,
		},
	})
	if ccf := (*types.ConditionalCheckFailedException)(nil); errors.As(err, &ccf) {
		return fmt.Errorf("check: put %s/%d: %w", e.Room, e.Seq, ErrSeqExists)
	}
	if err != nil {
		return fmt.Errorf("check: put %s/%d: %w", e.Room, e.Seq, err)
	}
	return nil
}

// decodeRow turns one item into a LogEntry. Only a missing or non-numeric room_seq is an error
// (the item could not have been written under the key schema); everything else is a Problem.
func decodeRow(room string, it map[string]types.AttributeValue) (LogEntry, error) {
	e := LogEntry{Room: room}
	sk, ok := it[attrSeq].(*types.AttributeValueMemberN)
	if !ok {
		return e, fmt.Errorf("check: room %q: row without a numeric %s", room, attrSeq)
	}
	seq, err := strconv.ParseUint(sk.Value, 10, 64)
	if err != nil {
		return e, fmt.Errorf("check: room %q: %s=%q: %w", room, attrSeq, sk.Value, err)
	}
	e.Seq = seq
	if seq == 0 {
		return e, nil
	}
	switch b := it[attrEvent].(type) {
	case *types.AttributeValueMemberB:
		var ev aetherv1.Event
		if err := proto.Unmarshal(b.Value, &ev); err != nil {
			e.Problem = "ev does not decode as aether.v1.Event: " + err.Error()
		} else {
			e.Event = &ev
		}
	case nil:
		e.Problem = "row has no ev attribute"
	default:
		e.Problem = fmt.Sprintf("ev is %T, want binary", b)
	}
	switch n := it[attrEpoch].(type) {
	case nil:
	case *types.AttributeValueMemberN:
		ep, err := strconv.ParseUint(n.Value, 10, 64)
		if err != nil {
			e.Problem = joinProblem(e.Problem, fmt.Sprintf("epoch %q is not a uint64", n.Value))
		} else {
			e.Epoch, e.HasEpoch = ep, true
		}
	default:
		e.Problem = joinProblem(e.Problem, fmt.Sprintf("epoch is %T, want number", n))
	}
	if w, ok := it[attrWriter].(*types.AttributeValueMemberS); ok {
		e.Writer = w.Value
	}
	return e, nil
}

func joinProblem(a, b string) string {
	if a == "" {
		return b
	}
	return a + "; " + b
}
