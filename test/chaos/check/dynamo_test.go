package check

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"google.golang.org/protobuf/proto"

	"github.com/SamarthParnami/aether/test/chaos/history"
	"github.com/SamarthParnami/aether/test/chaos/testenv"
)

// TestDynamoReader runs the reader against one real DynamoDB Local (started once: the JVM is slow
// to boot), each subtest on its own table.
func TestDynamoReader(t *testing.T) {
	ep := testenv.DynamoDB(t)
	t.Run("round trip", func(t *testing.T) { testRoundTrip(t, ep) })
	t.Run("corrupt rows", func(t *testing.T) { testCorruptRows(t, ep) })
}

// newTestReader returns a reader on a fresh, uniquely named log table. Its context is only a
// safety net against a wedged DynamoDB Local, never what decides the test: every step is bounded
// by the work it does (a handful of rows), so a slow, loaded machine just takes longer.
func newTestReader(t *testing.T, ep string) (*DynamoReader, context.Context) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	t.Cleanup(cancel)
	table := fmt.Sprintf("chaos-log-%s-%d", strings.NewReplacer("/", "-", " ", "-").Replace(t.Name()), time.Now().UnixNano())
	r, err := NewDynamoReader(ctx, ep, WithTable(table))
	if err != nil {
		t.Fatal(err)
	}
	if err := r.CreateLogTable(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = r.Client().DeleteTable(context.Background(), &dynamodb.DeleteTableInput{TableName: aws.String(table)})
	})
	return r, ctx
}

func putRaw(ctx context.Context, t *testing.T, r *DynamoReader, item map[string]types.AttributeValue) {
	t.Helper()
	if _, err := r.Client().PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(r.Table()), Item: item}); err != nil {
		t.Fatal(err)
	}
}

func seqAttr(n uint64) types.AttributeValue {
	return &types.AttributeValueMemberN{Value: strconv.FormatUint(n, 10)}
}

// batchPut writes fixture rows 25 at a time (unconditionally: speed, not the guard, is the point).
func batchPut(ctx context.Context, t *testing.T, r *DynamoReader, entries []LogEntry) {
	t.Helper()
	for len(entries) > 0 {
		n := min(25, len(entries))
		reqs := make([]types.WriteRequest, 0, n)
		for _, e := range entries[:n] {
			ev, err := proto.Marshal(e.Event)
			if err != nil {
				t.Fatal(err)
			}
			item := map[string]types.AttributeValue{
				attrRoom: &types.AttributeValueMemberS{Value: e.Room}, attrSeq: seqAttr(e.Seq),
				attrEvent: &types.AttributeValueMemberB{Value: ev}, attrEpoch: seqAttr(e.Epoch),
			}
			if e.Writer != "" {
				item[attrWriter] = &types.AttributeValueMemberS{Value: e.Writer}
			}
			reqs = append(reqs, types.WriteRequest{PutRequest: &types.PutRequest{Item: item}})
		}
		pending := map[string][]types.WriteRequest{r.Table(): reqs}
		for len(pending) > 0 {
			out, err := r.Client().BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{RequestItems: pending})
			if err != nil {
				t.Fatal(err)
			}
			pending = out.UnprocessedItems
		}
		entries = entries[n:]
	}
}

// Round-trip through a real DynamoDB Local: rows big enough that a room's log spans more than one
// Query page (4 × ~350 KB > the 1 MB page; the reader must follow LastEvaluatedKey), a META row
// that must be skipped, the conditional put refusing a taken seq, optional writer attributes, and
// a checker verdict over what was read back. Few rows, so the cost is bounded by work, not time.
func testRoundTrip(t *testing.T, ep string) {
	r, ctx := newTestReader(t, ep)
	pages := map[string]int{}
	r.onPage = func(op string) { pages[op]++ }
	const big, n = 4, 8 // rows 1..big are large; big+1..n small, written through PutEntry
	value := strings.Repeat("v", 350<<10)

	putRaw(ctx, t, r, map[string]types.AttributeValue{
		attrRoom: &types.AttributeValueMemberS{Value: "big"}, attrSeq: seqAttr(0),
		"floor": seqAttr(0), // META: the log floor; not an event
	})
	var written []LogEntry
	for seq := uint64(1); seq <= n; seq++ {
		v := "small" + strconv.FormatUint(seq, 10)
		if seq <= big {
			v = value + strconv.FormatUint(seq, 10)
		}
		e := entry("big", seq, 1+seq/3, fmt.Sprintf("c%d", seq%3), seq, kv(fmt.Sprintf("k%d", seq%5), v))
		if seq%2 == 0 {
			e.Event.RoomId = "big"
		}
		if seq%3 != 0 { // the writer attribute is optional: leave it off some rows
			e.Writer = fmt.Sprintf("node-%d", e.Epoch)
		}
		written = append(written, e)
	}
	batchPut(ctx, t, r, written[:big])
	for _, e := range written[big:] {
		if err := r.PutEntry(ctx, e); err != nil {
			t.Fatalf("put %d: %v", e.Seq, err)
		}
	}
	small := entry("small", 1, 3, "c1", 1, kv("a", "1"))
	small.HasEpoch, small.Epoch = false, 0
	if err := r.PutEntry(ctx, small); err != nil {
		t.Fatal(err)
	}

	// The single-writer guard: a second write at a taken seq loses, and the row is unchanged.
	err := r.PutEntry(ctx, entry("big", 7, 99, "intruder", 1, kv("k", "evil")))
	if !errors.Is(err, ErrSeqExists) {
		t.Fatalf("duplicate seq: got %v, want ErrSeqExists", err)
	}

	rooms, err := r.Rooms(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(rooms, ",") != "big,small" {
		t.Fatalf("rooms = %v", rooms)
	}
	clear(pages)
	got, err := r.Log(ctx, "big")
	if err != nil {
		t.Fatal(err)
	}
	if pages["query"] < 2 {
		t.Fatalf("read %d rows of ~%d KB in %d Query page(s): the reader's pagination went unexercised", len(got), len(value)>>10, pages["query"])
	}
	if len(got) != n {
		t.Fatalf("read %d entries, wrote %d", len(got), n)
	}
	for i, e := range got {
		w := written[i]
		if e.Seq != w.Seq || e.Epoch != w.Epoch || !e.HasEpoch || e.Writer != w.Writer || e.Problem != "" || !proto.Equal(e.Event, w.Event) {
			t.Fatalf("entry %d: got seq=%d epoch=%d writer=%q problem=%q, want seq=%d epoch=%d writer=%q", i, e.Seq, e.Epoch, e.Writer, e.Problem, w.Seq, w.Epoch, w.Writer)
		}
	}
	all, err := r.All(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(all["big"]) != n {
		t.Fatalf("All read %d big entries, want %d", len(all["big"]), n)
	}
	if s := all["small"]; len(s) != 1 || s[0].HasEpoch || !proto.Equal(s[0].Event, small.Event) {
		t.Fatalf("small room: %+v", s)
	}

	// The checker accepts what was read back (the small room's row predates epochs), and a client
	// that followed the small room.
	c := newRec("c", "small", all).dial().join(0).joinedSnap("c1", 0, 0, nil).
		commit(1, kv("a", "1")).event(1, true).confirm(1, 1).final(1, st("a", "1"))
	if err := Check(Input{Logs: all, Clients: []history.Client{c.c}, Options: Options{AllowMissingEpoch: true}}).Err(); err != nil {
		t.Fatal(err)
	}
}

// Corruption read from DynamoDB is a finding (log-corrupt), not a read error.
func testCorruptRows(t *testing.T, ep string) {
	r, ctx := newTestReader(t, ep)
	room := &types.AttributeValueMemberS{Value: "r"}
	if err := r.PutEntry(ctx, entry("r", 1, 1, "c", 1, kv("k", "1"))); err != nil {
		t.Fatal(err)
	}
	putRaw(ctx, t, r, map[string]types.AttributeValue{
		attrRoom: room, attrSeq: seqAttr(2),
		attrEvent: &types.AttributeValueMemberB{Value: []byte{0xff, 0xff, 0xff}},
	}) // not a protobuf
	putRaw(ctx, t, r, map[string]types.AttributeValue{attrRoom: room, attrSeq: seqAttr(3)}) // no ev
	putRaw(ctx, t, r, map[string]types.AttributeValue{
		attrRoom: room, attrSeq: seqAttr(4),
		attrEvent: &types.AttributeValueMemberS{Value: "text"},
	}) // wrong type
	ok := &aetherv1Event{seq: 5}
	putRaw(ctx, t, r, map[string]types.AttributeValue{
		attrRoom: room, attrSeq: seqAttr(5),
		attrEvent: &types.AttributeValueMemberB{Value: ok.bytes(t)}, attrEpoch: &types.AttributeValueMemberS{Value: "x"},
	}) // bad epoch

	logs, err := r.All(ctx)
	if err != nil {
		t.Fatal(err)
	}
	rep := Check(Input{Logs: logs})
	var seqs []uint64
	for _, v := range rep.Violations {
		if v.Kind != LogCorrupt {
			t.Fatalf("unexpected %v", v)
		}
		seqs = append(seqs, v.Seq)
	}
	if fmt.Sprint(seqs) != "[2 3 4 5]" {
		t.Fatalf("log-corrupt at %v, want [2 3 4 5]\n%v", seqs, rep.Err())
	}
}

type aetherv1Event struct{ seq uint64 }

func (e *aetherv1Event) bytes(t *testing.T) []byte {
	t.Helper()
	b, err := proto.Marshal(entry("r", e.seq, 1, "c", e.seq, kv("k", "5")).Event)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
