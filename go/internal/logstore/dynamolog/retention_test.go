package dynamolog_test

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"net/http"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/logstore/dynamolog"
	"github.com/SamarthParnami/aether/go/internal/logstore/logstoretest"
)

// Retention tests (D-RET), at the STORE layer against DynamoDB Local. DynamoDB Local does not run
// TTL deletion, so a reaper deletes every item whose expiry has passed, at the moment it passes:
// the worst case of DynamoDB's own (lazier) deletion.
//
// The reaper scans after every write and whenever the clock reaches the earliest expiry it saw
// (no write can stamp an item earlier than META's expiry, which is at least that, and every write
// is followed by a scan), which is the same as scanning every hour of fake time, minus the scans
// that find nothing. AETHER_TEST_LONG=1 scans every hour anyway and runs the long scenarios for
// longer (120 days instead of 40).

const day = 24 * time.Hour

var epoch0 = time.Date(2027, 3, 1, 9, 0, 0, 0, time.UTC)

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

func long() bool { return os.Getenv("AETHER_TEST_LONG") == "1" }

type retRig struct {
	db      *dynamodb.Client
	tables  dynamolog.Tables
	clock   *fakeClock
	nextDue uint64 // the earliest expiry the last scan left in place
}

func newRetRig(t *testing.T) *retRig {
	t.Helper()
	db := newClient(t, nil)
	return &retRig{db: db, tables: newTables(t, db), clock: &fakeClock{t: epoch0}}
}

// store returns a store on the rig's tables whose clock is the rig's, shifted by skew.
func (r *retRig) store(skew time.Duration, opts ...dynamolog.Option) *dynamolog.Store {
	base := []dynamolog.Option{
		dynamolog.WithCallTimeout(suiteTimeout),
		dynamolog.WithClock(func() time.Time { return r.clock.Now().Add(skew) }),
		dynamolog.WithFinishAfter(0), // no background work, unless a test asks for it: these clocks jump
	}
	return dynamolog.New(r.db, r.tables, append(base, opts...)...)
}

// reapIfDue reaps when an item may have expired since the last scan.
func (r *retRig) reapIfDue(t *testing.T) int {
	t.Helper()
	if !long() && unix(r.clock.Now()) < r.nextDue {
		return 0
	}
	return r.reap(t)
}

// reap deletes every item of both tables whose expires_at is at or before the true clock.
func (r *retRig) reap(t *testing.T) int {
	t.Helper()
	ctx := bg(t)
	now := unix(r.clock.Now())
	r.nextDue = math.MaxUint64
	n := 0
	for _, tb := range []struct{ name, sk string }{{r.tables.Log, "room_seq"}, {r.tables.Snapshots, "snap_seq"}} {
		in := &dynamodb.ScanInput{
			TableName:                aws.String(tb.name),
			ProjectionExpression:     aws.String("#r, #k, #x"),
			ExpressionAttributeNames: map[string]string{"#x": "expires_at", "#r": "room_id", "#k": tb.sk},
		}
		for {
			out, err := r.db.Scan(ctx, in)
			if err != nil {
				t.Fatalf("reaper scan: %v", err)
			}
			for _, it := range out.Items {
				x, ok := numAttr(t, it, "expires_at")
				if !ok {
					continue
				}
				if x > now {
					r.nextDue = min(r.nextDue, x)
					continue
				}
				k := map[string]types.AttributeValue{"room_id": it["room_id"], tb.sk: it[tb.sk]}
				if _, err := r.db.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: aws.String(tb.name), Key: k}); err != nil {
					t.Fatalf("reaper delete: %v", err)
				}
				n++
			}
			if len(out.LastEvaluatedKey) == 0 {
				break
			}
			in.ExclusiveStartKey = out.LastEvaluatedKey
		}
	}
	return n
}

// items returns every item of the room in a table, raw.
func (r *retRig) items(t *testing.T, table, room string) []map[string]types.AttributeValue {
	t.Helper()
	var all []map[string]types.AttributeValue
	in := &dynamodb.QueryInput{
		TableName:                 aws.String(table),
		KeyConditionExpression:    aws.String("#r = :r"),
		ExpressionAttributeNames:  map[string]string{"#r": "room_id"},
		ExpressionAttributeValues: map[string]types.AttributeValue{":r": &types.AttributeValueMemberS{Value: room}},
		ConsistentRead:            aws.Bool(true),
	}
	for {
		out, err := r.db.Query(bg(t), in)
		if err != nil {
			t.Fatalf("query %s: %v", table, err)
		}
		all = append(all, out.Items...)
		if len(out.LastEvaluatedKey) == 0 {
			return all
		}
		in.ExclusiveStartKey = out.LastEvaluatedKey
	}
}

func numAttr(t *testing.T, item map[string]types.AttributeValue, name string) (uint64, bool) {
	t.Helper()
	av, ok := item[name]
	if !ok {
		return 0, false
	}
	v, err := strconv.ParseUint(av.(*types.AttributeValueMemberN).Value, 10, 64)
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	return v, true
}

// metaItem returns the room's raw META item (nil if absent).
func (r *retRig) metaItem(t *testing.T, room string) map[string]types.AttributeValue {
	t.Helper()
	out, err := r.db.GetItem(bg(t), &dynamodb.GetItemInput{
		TableName: aws.String(r.tables.Log), ConsistentRead: aws.Bool(true),
		Key: map[string]types.AttributeValue{
			"room_id": &types.AttributeValueMemberS{Value: room}, "room_seq": &types.AttributeValueMemberN{Value: "0"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return out.Item
}

func ev(room string, seq uint64) *aetherv1.Event { return logstoretest.Event(room, seq, "w") }

// wantLog asserts Read(from) returns exactly events from+1..head as appended.
func wantLog(t *testing.T, s logstore.LogStore, room string, from, head uint64) {
	t.Helper()
	got, err := s.Read(bg(t), room, from)
	if err != nil {
		t.Fatalf("Read(%q, %d): %v", room, from, err)
	}
	if uint64(len(got)) != head-min(from, head) {
		t.Fatalf("Read(%q, %d) returned %d events, want %d", room, from, len(got), head-min(from, head))
	}
	for i, e := range got {
		if want := ev(room, from+1+uint64(i)); !proto.Equal(e, want) {
			t.Fatalf("Read(%q, %d)[%d] = seq %d, want seq %d as appended", room, from, i, e.GetRoomSeq(), want.GetRoomSeq())
		}
	}
}

// notShort asserts Read(from) is either ErrTooOld or exactly from+1..head.
func notShort(t *testing.T, s logstore.LogStore, room string, from, head uint64) {
	t.Helper()
	got, err := s.Read(bg(t), room, from)
	if errors.Is(err, logstore.ErrTooOld) {
		return
	}
	if errors.Is(err, logstore.ErrCursorAhead) {
		if h, err := s.Head(bg(t), room); err != nil || h >= from {
			t.Fatalf("Read(%q, %d) says the cursor is past the head, which is %d (%v)", room, from, h, err)
		}
		return // the room is gone (META expired), or has started over
	}
	if err != nil {
		t.Fatalf("Read(%q, %d): %v", room, from, err)
	}
	if len(got) == 0 {
		if h, err := s.Head(bg(t), room); err == nil && h == 0 {
			return // the room is gone (META expired): an empty read is the truth
		}
	}
	if uint64(len(got)) != head-min(from, head) {
		t.Fatalf("SHORT READ: Read(%q, %d) returned %d events, head %d", room, from, len(got), head)
	}
	for i, e := range got {
		if e.GetRoomSeq() != from+1+uint64(i) {
			t.Fatalf("Read(%q, %d)[%d] = seq %d: not contiguous", room, from, i, e.GetRoomSeq())
		}
	}
}

func appendN(t *testing.T, s logstore.LogStore, room string, from, to, epoch uint64) {
	t.Helper()
	for seq := from; seq <= to; seq++ {
		if err := s.Append(bg(t), room, seq, epoch, ev(room, seq)); err != nil {
			t.Fatalf("Append(%q, %d, epoch %d): %v", room, seq, epoch, err)
		}
	}
}

func unix(t time.Time) uint64 { return uint64(t.Unix()) }

// ---- (a) a class running for 40 days loses nothing -----------------------------------------

func TestRetentionLongRunningClassLosesNothing(t *testing.T) {
	t.Parallel()
	r := newRetRig(t)
	// Refresh chunks of 20 (4 per write): once the log passes 80 events, a pass spans several
	// writes and runs while the reaper does.
	s := r.store(0, dynamolog.WithRefreshChunk(20))
	const room = "long"
	if err := s.Fence(bg(t), room, 1); err != nil {
		t.Fatal(err)
	}
	days := 40
	if long() {
		days = 120
	}
	var head, snap uint64
	for hour := 1; hour <= days*24; hour++ {
		r.clock.Advance(time.Hour)
		r.reapIfDue(t)   // deletion at the moment of expiry
		if hour%4 == 0 { // a write every 4 hours
			head++
			appendN(t, s, room, head, head, 1)
			if head%25 == 0 {
				if err := s.WriteSnapshot(bg(t), room, head, 1, []byte(fmt.Sprintf("snap@%d", head))); err != nil {
					t.Fatalf("WriteSnapshot @%d: %v", head, err)
				}
				snap = head
			}
			r.reap(t)
		}
		if hour%24 == 0 {
			items := r.items(t, r.tables.Log, room)
			if uint64(len(items)) != head+1 {
				t.Fatalf("day %d: %d log items, want %d events + META", hour/24, len(items), head)
			}
			metaExp, _ := numAttr(t, r.metaItem(t, room), "expires_at")
			for _, it := range append(items, r.items(t, r.tables.Snapshots, room)...) {
				if x, _ := numAttr(t, it, "expires_at"); x > metaExp {
					t.Fatalf("day %d: an item expires at %d, after META (%d)", hour/24, x, metaExp)
				}
			}
			wantLog(t, s, room, 0, head)
			if _, seq, ok, err := s.ReadSnapshot(bg(t), room); err != nil || (snap > 0 && (!ok || seq != snap)) {
				t.Fatalf("day %d: ReadSnapshot = seq %d ok %v err %v, want the newest @%d", hour/24, seq, ok, err, snap)
			}
		}
	}
	if head != uint64(days*6) {
		t.Fatalf("head %d", head)
	}
	if h, err := s.Head(bg(t), room); err != nil || h != head {
		t.Fatalf("Head = %d, %v; want %d", h, err, head)
	}
	wantLog(t, s, room, 0, head)
	wantLog(t, s, room, snap, head)
	wantLog(t, s, room, 1, head)
}

// ---- (b) a silent class kept alive by KeepAlive --------------------------------------------

func TestRetentionKeepAliveCarriesASilentClass(t *testing.T) {
	t.Parallel()
	r := newRetRig(t)
	s := r.store(0, dynamolog.WithRefreshChunk(7))
	const room = "silent"
	if err := s.Fence(bg(t), room, 3); err != nil {
		t.Fatal(err)
	}
	appendN(t, s, room, 1, 30, 3)
	if err := s.WriteSnapshot(bg(t), room, 30, 3, []byte("s30")); err != nil {
		t.Fatal(err)
	}
	for hour := 1; hour <= 20*24; hour++ {
		r.clock.Advance(time.Hour)
		r.reapIfDue(t)
		if hour%24 == 0 {
			if err := s.KeepAlive(bg(t), room); err != nil {
				t.Fatalf("day %d: KeepAlive: %v", hour/24, err)
			}
			r.reap(t)
		}
	}
	wantLog(t, s, room, 0, 30)
	if _, seq, ok, err := s.ReadSnapshot(bg(t), room); err != nil || !ok || seq != 30 {
		t.Fatalf("ReadSnapshot = @%d %v %v, want @30", seq, ok, err)
	}
	// And the class carries on writing.
	appendN(t, s, room, 31, 31, 3)
	wantLog(t, s, room, 0, 31)
}

// KeepAlive on a room with nothing due changes nothing.
func TestRetentionKeepAliveIsANoOpWhenNotDue(t *testing.T) {
	t.Parallel()
	r := newRetRig(t)
	s := r.store(0)
	appendN(t, s, "k", 1, 3, 0)
	before := r.metaItem(t, "k")
	r.clock.Advance(day)
	if err := s.KeepAlive(bg(t), "k"); err != nil {
		t.Fatal(err)
	}
	if err := s.KeepAlive(bg(t), "nobody"); err != nil {
		t.Fatalf("KeepAlive of an unknown room: %v", err)
	}
	after := r.metaItem(t, "k")
	for _, a := range []string{"expires_at", "live_exp"} {
		b, _ := numAttr(t, before, a)
		c, _ := numAttr(t, after, a)
		if b != c {
			t.Fatalf("%s moved from %d to %d on a KeepAlive with nothing due", a, b, c)
		}
	}
}

// ---- (c) an ended class is fully deletable 15 days after its last write --------------------

func TestRetentionEndedClassExpires(t *testing.T) {
	t.Parallel()
	r := newRetRig(t)
	s := r.store(0)
	const room = "ended"
	if err := s.Fence(bg(t), room, 2); err != nil {
		t.Fatal(err)
	}
	appendN(t, s, room, 1, 20, 2)
	if err := s.WriteSnapshot(bg(t), room, 10, 2, []byte("s10")); err != nil {
		t.Fatal(err)
	}
	r.clock.Advance(3 * time.Hour)
	appendN(t, s, room, 21, 21, 2) // the last write
	last := r.clock.Now()

	// Every item expires 15 days after the last write at the latest (META exactly then), and no
	// item later than META.
	metaExp, _ := numAttr(t, r.metaItem(t, room), "expires_at")
	if want := unix(last.Add(dynamolog.DefaultRetention)); metaExp != want {
		t.Fatalf("META expires_at = %d, want last write + 15 d = %d", metaExp, want)
	}
	for _, tb := range []string{r.tables.Log, r.tables.Snapshots} {
		for _, it := range r.items(t, tb, room) {
			x, ok := numAttr(t, it, "expires_at")
			if !ok || x > metaExp || x < unix(epoch0.Add(dynamolog.DefaultRetention)) {
				t.Fatalf("item %v: expires_at %d (present %v), want within [first write + 15 d, META's %d]", it["room_seq"], x, ok, metaExp)
			}
		}
	}

	// A day before, the class is all there.
	r.clock.Advance(dynamolog.DefaultRetention - day)
	r.reap(t)
	wantLog(t, s, room, 0, 21)

	// One second after, it is gone — before DynamoDB deletes anything...
	r.clock.Advance(day + time.Second)
	if h, err := s.Head(bg(t), room); err != nil || h != 0 {
		t.Fatalf("Head of an expired room = %d, %v; want 0", h, err)
	}
	if got, err := s.Read(bg(t), room, 0); err != nil || len(got) != 0 {
		t.Fatalf("Read of an expired room = %d events, %v; want none", len(got), err)
	}
	if _, _, ok, err := s.ReadSnapshot(bg(t), room); err != nil || ok {
		t.Fatalf("ReadSnapshot of an expired room = %v, %v; want none", ok, err)
	}
	// ...and after the reaper nothing is left.
	r.reap(t)
	if n := len(r.items(t, r.tables.Log, room)) + len(r.items(t, r.tables.Snapshots, room)); n != 0 {
		t.Fatalf("%d items left 15 d after the last write", n)
	}
}

// A room that went quiet without KeepAlive until its oldest events expired, while its META (raised
// by a later write) has not: reads and writes are ErrTooOld, never short; once META expires the
// id can be used again.
func TestRetentionBrokenRoomIsTooOldUntilItExpires(t *testing.T) {
	t.Parallel()
	r := newRetRig(t)
	s := r.store(0)
	const room = "broken"
	appendN(t, s, room, 1, 5, 1)
	r.clock.Advance(day)
	appendN(t, s, room, 6, 6, 2)                                       // raises META's expiry a day past the first events'
	r.clock.Advance(dynamolog.DefaultRetention - day - 30*time.Minute) // within the skew of the events' expiry
	for _, try := range []func() error{
		func() error { return s.Append(bg(t), room, 7, 2, ev(room, 7)) },
		func() error { return s.Fence(bg(t), room, 3) },
		func() error { return s.WriteSnapshot(bg(t), room, 6, 2, []byte("x")) },
		func() error { return s.KeepAlive(bg(t), room) },
		func() error { _, err := s.Read(bg(t), room, 0); return err },
	} {
		if err := try(); !errors.Is(err, logstore.ErrTooOld) {
			t.Fatalf("on a broken room: %v, want ErrTooOld", err)
		}
	}
	notShort(t, s, room, 2, 6)
	r.clock.Advance(time.Hour)
	r.reap(t)
	notShort(t, s, room, 0, 6)
	notShort(t, s, room, 3, 6)
	r.clock.Advance(day)
	if err := s.Fence(bg(t), room, 1); err != nil {
		t.Fatalf("Fence after META expired: %v", err)
	}
	appendN(t, s, room, 1, 2, 1)
	wantLog(t, s, room, 0, 2)
}

// ---- (d) a skewed owner never shortens an expiry -------------------------------------------

func TestRetentionSkewedOwnersNeverShortenExpiry(t *testing.T) {
	t.Parallel()
	for _, order := range [][2]time.Duration{{time.Hour, -time.Hour}, {-time.Hour, time.Hour}, {0, -3 * day}} {
		t.Run(fmt.Sprintf("%v_then_%v", order[0], order[1]), func(t *testing.T) {
			t.Parallel()
			r := newRetRig(t)
			a, b := r.store(order[0]), r.store(order[1])
			const room = "skew"
			var head, lastMeta, lastEv uint64
			check := func(what string) {
				t.Helper()
				m := r.metaItem(t, room)
				x, _ := numAttr(t, m, "expires_at")
				if x < lastMeta {
					t.Fatalf("%s: META expires_at fell from %d to %d", what, lastMeta, x)
				}
				lastMeta = x
				for _, it := range r.items(t, r.tables.Log, room) {
					if e, _ := numAttr(t, it, "expires_at"); e > x {
						t.Fatalf("%s: item %v expires at %d, after META (%d)", what, it["room_seq"], e, x)
					}
				}
				if head > 0 {
					for _, it := range r.items(t, r.tables.Log, room) {
						if s, _ := numAttr(t, it, "room_seq"); s == head {
							e, _ := numAttr(t, it, "expires_at")
							if e < lastEv {
								t.Fatalf("%s: event %d expires at %d, before the previous event (%d)", what, head, e, lastEv)
							}
							lastEv = e
						}
					}
				}
			}
			epoch := uint64(1)
			for round := 0; round < 6; round++ {
				w := a
				if round%2 == 1 {
					w = b
				}
				epoch++
				if err := w.Fence(bg(t), room, epoch); err != nil {
					t.Fatalf("round %d Fence: %v", round, err)
				}
				check("Fence")
				for i := 0; i < 3; i++ {
					head++
					appendN(t, w, room, head, head, epoch)
					check("Append")
					r.clock.Advance(10 * time.Minute)
				}
				if err := w.WriteSnapshot(bg(t), room, head, epoch, []byte("s")); err != nil {
					t.Fatal(err)
				}
				check("WriteSnapshot")
			}
			wantLog(t, a, room, 0, head)
		})
	}
}

// ---- (e) a room id is reused after expiry --------------------------------------------------

func TestRetentionRoomIDReuse(t *testing.T) {
	t.Parallel()
	r := newRetRig(t)
	s := r.store(0)
	const room = "reused"
	if err := s.Fence(bg(t), room, 7); err != nil {
		t.Fatal(err)
	}
	appendN(t, s, room, 1, 50, 7)
	if err := s.WriteSnapshot(bg(t), room, 40, 7, []byte("old@40")); err != nil {
		t.Fatal(err)
	}
	// Within the lifetime the fence never goes backwards.
	r.clock.Advance(dynamolog.DefaultRetention - time.Minute)
	if err := s.Fence(bg(t), room, 2); !errors.Is(err, logstore.ErrFenced) {
		t.Fatalf("a lower epoch within the lifetime: Fence = %v, want ErrFenced", err)
	}
	if err := s.Append(bg(t), room, 1, 2, ev(room, 1)); !errors.Is(err, logstore.ErrFenced) {
		t.Fatalf("a lower epoch within the lifetime: Append(1) = %v, want ErrFenced", err)
	}
	// Expire, but leave every item in place: DynamoDB has not got round to deleting them.
	r.clock.Advance(2 * time.Minute)
	if err := s.Append(bg(t), room, 51, 7, ev(room, 51)); !errors.Is(err, logstore.ErrConflict) {
		t.Fatalf("Append(head+1) to an expired room = %v, want ErrConflict (head 0)", err)
	}
	if err := s.WriteSnapshot(bg(t), room, 50, 7, []byte("stale")); !errors.Is(err, logstore.ErrInvalidArgument) {
		t.Fatalf("WriteSnapshot(50) to an expired room = %v, want ErrInvalidArgument (above head 0)", err)
	}
	// A new owner with a LOWER epoch than the expired one is not wedged.
	if err := s.Fence(bg(t), room, 2); err != nil {
		t.Fatalf("Fence of a reused room at a lower epoch: %v", err)
	}
	if h, err := s.Head(bg(t), room); err != nil || h != 0 {
		t.Fatalf("Head after reuse = %d, %v; want 0", h, err)
	}
	if _, _, ok, err := s.ReadSnapshot(bg(t), room); err != nil || ok {
		t.Fatalf("ReadSnapshot after reuse = %v, %v; the old lifetime's @40 must be invisible", ok, err)
	}
	appendN(t, s, room, 1, 5, 2)
	wantLog(t, s, room, 0, 5)
	wantLog(t, s, room, 3, 5) // not the old lifetime's 6..50
	wantLog(t, s, room, 5, 5)
	// Read from 0 stops at META's head, so even a reader whose clock lags by more than the skew
	// allowance (to it, the old lifetime's 6..50 still look live) reads only the new log.
	wantLog(t, r.store(-2*time.Hour), room, 0, 5)
	// A reader that still holds a cursor of the old lifetime is told, not left waiting.
	if got, err := s.Read(bg(t), room, 30); !errors.Is(err, logstore.ErrCursorAhead) {
		t.Fatalf("Read(30) past the new head = %d events, %v; want ErrCursorAhead", len(got), err)
	}
	if err := s.WriteSnapshot(bg(t), room, 5, 2, []byte("new@5")); err != nil {
		t.Fatal(err)
	}
	if data, seq, ok, err := s.ReadSnapshot(bg(t), room); err != nil || !ok || seq != 5 || string(data) != "new@5" {
		t.Fatalf("ReadSnapshot = %q @%d %v %v, want new@5", data, seq, ok, err)
	}
	// The old lifetime's items go as DynamoDB reaps them; the new one is untouched.
	r.reap(t)
	wantLog(t, s, room, 0, 5)
	appendN(t, s, room, 6, 8, 2)
	wantLog(t, s, room, 0, 8)
	if err := s.Fence(bg(t), room, 1); !errors.Is(err, logstore.ErrFenced) {
		t.Fatalf("a lower epoch within the new lifetime: Fence = %v, want ErrFenced", err)
	}
}

// A reused room started by Append(seq 1) alone, and a snapshot at seq 0, also start a lifetime.
func TestRetentionReuseByAppendOrSnapshot(t *testing.T) {
	t.Parallel()
	r := newRetRig(t)
	s := r.store(0)
	for _, room := range []string{"by-append", "by-snapshot"} {
		appendN(t, s, room, 1, 9, 4)
	}
	r.clock.Advance(dynamolog.DefaultRetention + time.Second)
	appendN(t, s, "by-append", 1, 2, 1)
	wantLog(t, s, "by-append", 0, 2)
	wantLog(t, s, "by-append", 1, 2)
	if err := s.WriteSnapshot(bg(t), "by-snapshot", 0, 1, nil); err != nil {
		t.Fatalf("WriteSnapshot(0) of an expired room: %v", err)
	}
	if h, err := s.Head(bg(t), "by-snapshot"); err != nil || h != 0 {
		t.Fatalf("Head = %d, %v", h, err)
	}
	appendN(t, s, "by-snapshot", 1, 1, 1)
	wantLog(t, s, "by-snapshot", 0, 1)
}

// ---- (f) retention 0 writes no expiry ------------------------------------------------------

func TestRetentionZeroWritesNoExpiry(t *testing.T) {
	t.Parallel()
	r := newRetRig(t)
	s := r.store(0, dynamolog.WithRetention(0))
	const room = "forever"
	if err := s.Fence(bg(t), room, 1); err != nil {
		t.Fatal(err)
	}
	appendN(t, s, room, 1, 5, 1)
	if err := s.WriteSnapshot(bg(t), room, 5, 1, []byte("s")); err != nil {
		t.Fatal(err)
	}
	if err := s.KeepAlive(bg(t), room); err != nil {
		t.Fatal(err)
	}
	for _, tb := range []string{r.tables.Log, r.tables.Snapshots} {
		for _, it := range r.items(t, tb, room) {
			for _, a := range []string{"expires_at", "ret_s", "live_exp", "ref_to", "ref_next"} {
				if _, ok := it[a]; ok {
					t.Fatalf("retention 0 wrote %s on %v", a, it)
				}
			}
		}
	}
	r.clock.Advance(400 * day)
	r.reap(t)
	wantLog(t, s, room, 0, 5)
	// A store with retention keeps a permanent room permanent.
	s15 := r.store(0)
	appendN(t, s15, room, 6, 6, 1)
	for _, it := range r.items(t, r.tables.Log, room) {
		if _, ok := it["expires_at"]; ok {
			t.Fatalf("a permanent room got an expiry: %v", it)
		}
	}
}

// A store set to retention 0 keeps stamping a room that already has an expiry, with the room's
// own retention: it must not let a room in use run out.
func TestRetentionZeroKeepsAStampedRoomAlive(t *testing.T) {
	t.Parallel()
	r := newRetRig(t)
	s15, s0 := r.store(0), r.store(0, dynamolog.WithRetention(0))
	const room = "stamped"
	appendN(t, s15, room, 1, 3, 1)
	for d := 1; d <= 30; d++ {
		r.clock.Advance(day)
		r.reapIfDue(t)
		appendN(t, s0, room, uint64(3+d), uint64(3+d), 1)
		r.reap(t)
	}
	wantLog(t, s0, room, 0, 33)
}

// ---- the setting is honoured, in seconds ---------------------------------------------------

func TestRetentionSettingIsStampedInSeconds(t *testing.T) {
	t.Parallel()
	r := newRetRig(t)
	s := r.store(0, dynamolog.WithRetention(72*time.Hour))
	appendN(t, s, "r", 1, 1, 0)
	if err := s.WriteSnapshot(bg(t), "r", 1, 0, []byte("s")); err != nil {
		t.Fatal(err)
	}
	want := unix(epoch0.Add(72 * time.Hour))
	for _, tb := range []string{r.tables.Log, r.tables.Snapshots} {
		for _, it := range r.items(t, tb, "r") {
			if x, ok := numAttr(t, it, "expires_at"); !ok || x != want {
				t.Fatalf("expires_at = %d (present %v), want now + 72h = %d epoch seconds", x, ok, want)
			}
		}
	}
	if ret, _ := numAttr(t, r.metaItem(t, "r"), "ret_s"); ret != 72*3600 {
		t.Fatalf("ret_s = %d", ret)
	}
}

// ---- the refresh boundary ------------------------------------------------------------------

// An owner write re-stamps the room exactly when its oldest live expiry falls more than the
// refresh lag behind a fresh stamp, not a second earlier.
func TestRetentionRefreshBoundary(t *testing.T) {
	t.Parallel()
	r := newRetRig(t)
	s := r.store(0)
	const room = "edge"
	appendN(t, s, room, 1, 1, 0)
	first := func() uint64 {
		for _, it := range r.items(t, r.tables.Log, room) {
			if seq, _ := numAttr(t, it, "room_seq"); seq == 1 {
				x, _ := numAttr(t, it, "expires_at")
				return x
			}
		}
		t.Fatal("event 1 missing")
		return 0
	}
	stamped := first()
	r.clock.Advance(dynamolog.DefaultRefreshLag) // exactly the lag: not due
	appendN(t, s, room, 2, 2, 0)
	if got := first(); got != stamped {
		t.Fatalf("event 1 re-stamped at exactly the lag: %d -> %d", stamped, got)
	}
	r.clock.Advance(time.Second) // one second past: due
	appendN(t, s, room, 3, 3, 0)
	if got, want := first(), unix(r.clock.Now().Add(dynamolog.DefaultRetention)); got != want {
		t.Fatalf("event 1 expires_at = %d after a due write, want %d", got, want)
	}
}

// ---- a dying room never reads short --------------------------------------------------------

// A room dies in the middle of a refresh pass (chunks of 3, 4 per write: the pass needs 9
// writes). Then the reaper deletes it hour by hour; at every step every Read is ErrTooOld or
// contiguous to the head.
func TestRetentionDyingRoomNeverReadsShort(t *testing.T) {
	t.Parallel()
	r := newRetRig(t)
	s := r.store(0, dynamolog.WithRefreshChunk(3))
	const room = "dying"
	appendN(t, s, room, 1, 100, 1)
	r.clock.Advance(dynamolog.DefaultRefreshLag + time.Hour)
	appendN(t, s, room, 101, 102, 1) // two writes: 24 of the 100 old events re-stamped
	if _, ok := r.metaItem(t, room)["ref_next"]; !ok {
		t.Fatal("expected a refresh pass in progress")
	}
	// Reads change when the reaper deletes and when the clock passes an expiry less the skew
	// allowance: read in the hours around each distinct expiry, and after each reap.
	var exps []uint64
	for _, it := range r.items(t, r.tables.Log, room) {
		if x, ok := numAttr(t, it, "expires_at"); ok {
			exps = append(exps, x)
		}
	}
	near := func() bool {
		now := unix(r.clock.Now())
		for _, x := range exps {
			if now+3*3600 >= x && now <= x+3*3600 {
				return true
			}
		}
		return false
	}
	for hour := 0; hour < 20*24; hour++ {
		r.clock.Advance(time.Hour)
		if r.reapIfDue(t) == 0 && !near() && !long() {
			continue
		}
		for _, from := range []uint64{0, 1, 50, 76, 77, 78, 99, 100, 101, 102} {
			notShort(t, s, room, from, 102)
		}
	}
}

// ---- the weekly class that skips a week ----------------------------------------------------

// A weekly class that skips one session must still be readable and writable when it comes back
// 9 days later. Under a "refresh only within 2 days of expiry" rule, session 1's events expire on
// day 15 while session 2's META lives to day 22, and the room is locked out until then.
func TestRetentionWeeklyClassThatSkipsAWeek(t *testing.T) {
	t.Parallel()
	r := newRetRig(t)
	s := r.store(0)
	const room = "weekly"
	var head uint64
	session := func(epoch uint64) {
		t.Helper()
		if err := s.Fence(bg(t), room, epoch); err != nil {
			t.Fatalf("session at epoch %d: Fence: %v", epoch, err)
		}
		r.reap(t)
		wantLog(t, s, room, 0, head)
		for i := 0; i < 20; i++ {
			head++
			appendN(t, s, room, head, head, epoch)
			r.clock.Advance(3 * time.Minute) // an hour-long class
		}
		if err := s.WriteSnapshot(bg(t), room, head, epoch, []byte("release")); err != nil {
			t.Fatal(err)
		}
		r.reap(t)
	}
	idle := func(d time.Duration) {
		for end := r.clock.Now().Add(d); r.clock.Now().Before(end); {
			r.clock.Advance(time.Hour)
			r.reapIfDue(t)
		}
	}
	session(1) // day 0
	idle(7 * day)
	session(2) // day 7
	idle(9 * day)
	session(3) // day 16: the week in between was skipped
	wantLog(t, s, room, 0, 60)
	if _, seq, ok, err := s.ReadSnapshot(bg(t), room); err != nil || !ok || seq != 60 {
		t.Fatalf("ReadSnapshot = @%d %v %v", seq, ok, err)
	}
}

// ---- an interrupted refresh pass (#149 review B1) ------------------------------------------

// A big room comes back near the end of its life and writes once: a refresh pass starts and stops
// part way, its oldest events still at their old expiry while META's is raised. The runtime then
// releases the room with a snapshot, which finishes the pass, so the class finds everything when
// it comes back 2 days later, and 12 days later. Without that snapshot (the owner crashed or was
// evicted mid-pass) the room is broken until META expires: never a short read.
func TestRetentionReleaseSnapshotFinishesAnInterruptedPass(t *testing.T) {
	t.Parallel()
	for _, release := range []bool{true, false} {
		t.Run(fmt.Sprintf("release_snapshot_%v", release), func(t *testing.T) {
			t.Parallel()
			r := newRetRig(t)
			s := r.store(0, dynamolog.WithRefreshChunk(3))
			const room = "late-pass"
			appendN(t, s, room, 1, 100, 1)
			if err := s.WriteSnapshot(bg(t), room, 100, 1, []byte("s100")); err != nil {
				t.Fatal(err)
			}
			r.clock.Advance(14*day - 2*time.Hour) // the oldest expiry is 26 h away: live, not broken, due
			r.reap(t)
			appendN(t, s, room, 101, 101, 1) // the pass starts: 12 of the 100 old events re-stamped
			if _, ok := r.metaItem(t, room)["ref_next"]; !ok {
				t.Fatal("expected a refresh pass in progress after one Append")
			}
			if release {
				if err := s.WriteSnapshot(bg(t), room, 101, 1, []byte("s101")); err != nil {
					t.Fatalf("release WriteSnapshot: %v", err)
				}
				m := r.metaItem(t, room)
				if _, ok := m["ref_next"]; ok {
					t.Fatal("the release snapshot left the refresh pass unfinished")
				}
				metaExp, _ := numAttr(t, m, "expires_at")
				lag := uint64(dynamolog.DefaultRefreshLag / time.Second)
				for _, tb := range []string{r.tables.Log, r.tables.Snapshots} {
					for _, it := range r.items(t, tb, room) {
						if x, _ := numAttr(t, it, "expires_at"); x+lag < metaExp {
							t.Fatalf("after the release snapshot an item expires at %d, more than the lag before META (%d): %v", x, metaExp, it)
						}
					}
				}
			}
			for _, back := range []time.Duration{2 * day, 10 * day} { // T + 2 d, then T + 12 d
				r.clock.Advance(back)
				r.reap(t)
				if release {
					wantLog(t, s, room, 0, 101)
					if _, seq, ok, err := s.ReadSnapshot(bg(t), room); err != nil || !ok || seq != 101 {
						t.Fatalf("ReadSnapshot = @%d %v %v, want @101", seq, ok, err)
					}
				} else {
					notShort(t, s, room, 0, 101)
					notShort(t, s, room, 50, 101)
				}
			}
			if release {
				appendN(t, s, room, 102, 102, 1)
				wantLog(t, s, room, 0, 102)
			}
		})
	}
}

// ---- writing keeps a room, opening it does not ---------------------------------------------

// expiries is every expiry the room has: META's, each event's and each snapshot's.
func (r *retRig) expiries(t *testing.T, room string) map[string]uint64 {
	t.Helper()
	got := map[string]uint64{}
	for _, tb := range []struct{ name, sk string }{{r.tables.Log, "room_seq"}, {r.tables.Snapshots, "snap_seq"}} {
		for _, it := range r.items(t, tb.name, room) {
			seq, _ := numAttr(t, it, tb.sk)
			x, ok := numAttr(t, it, "expires_at")
			if !ok {
				t.Fatalf("%s %d has no expiry", tb.sk, seq)
			}
			got[fmt.Sprintf("%s %d", tb.sk, seq)] = x
		}
	}
	return got
}

// finished waits until the store has no background work left.
func finished(t *testing.T, s *dynamolog.Store) {
	t.Helper()
	for deadline := time.Now().Add(time.Minute); s.Finishing() > 0; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the background work never ended")
		}
	}
}

// People open an old class to look at it, on several days, and write nothing. Each opening takes the
// room (a Fence at a new epoch). It moves no expiry, whether the room is due for a refresh or not, and
// it is one request: nobody waits for the log to be re-stamped. The class goes 15 days after its last
// write, all of it together, and its id is usable again at once.
func TestRetentionOpeningARoomDoesNotKeepIt(t *testing.T) {
	t.Parallel()
	r := newRetRig(t)
	count := &countHTTP{}
	s := dynamolog.New(newClient(t, count), r.tables, dynamolog.WithCallTimeout(suiteTimeout),
		dynamolog.WithClock(r.clock.Now), dynamolog.WithRefreshChunk(3), dynamolog.WithFinishAfter(time.Millisecond))
	const room = "looked-at"
	appendN(t, s, room, 1, 100, 1)
	if err := s.WriteSnapshot(bg(t), room, 100, 1, []byte("s100")); err != nil {
		t.Fatal(err)
	}
	want := r.expiries(t, room)
	epoch := uint64(1)
	for _, wait := range []time.Duration{day, 4 * day, 7 * day, 2 * day} { // days 1, 5, 12 and 14
		r.clock.Advance(wait)
		r.reap(t)
		epoch++
		before := count.n.Load()
		if err := s.Fence(bg(t), room, epoch); err != nil {
			t.Fatal(err)
		}
		if n := count.n.Load() - before; n != 1 {
			t.Fatalf("opening the room took %d requests, want 1", n)
		}
		finished(t, s)
		if got := r.expiries(t, room); !maps.Equal(got, want) {
			t.Fatalf("opening the room at epoch %d moved an expiry:\n got %v\nwant %v", epoch, got, want)
		}
		wantLog(t, s, room, 0, 100)
		if err := s.Append(bg(t), room, 101, epoch-1, ev(room, 101)); !errors.Is(err, logstore.ErrFenced) {
			t.Fatalf("the previous owner's write = %v, want ErrFenced", err)
		}
	}

	r.clock.Advance(day + time.Second) // 15 days after the last write
	if h, err := s.Head(bg(t), room); err != nil || h != 0 {
		t.Fatalf("Head = %d, %v after the retention period, want an empty room", h, err)
	}
	if err := s.Fence(bg(t), room, epoch+1); err != nil {
		t.Fatalf("taking the expired room: %v", err)
	}
	appendN(t, s, room, 1, 2, epoch+1)
	wantLog(t, s, room, 0, 2)
}

// countHTTP counts the requests it passes on.
type countHTTP struct{ n atomic.Int64 }

func (c *countHTTP) Do(req *http.Request) (*http.Response, error) {
	c.n.Add(1)
	return http.DefaultClient.Do(req)
}

// One message in an old class keeps all of it for 15 more days. The write itself re-stamps only part
// of the log (4 chunks), and the store does the rest in the background. Without that the oldest events
// would go on day 15, and the class would be unreadable until day 27.
func TestRetentionOneWriteKeepsTheWholeRoom(t *testing.T) {
	t.Parallel()
	r := newRetRig(t)
	s := r.store(0, dynamolog.WithRefreshChunk(3), dynamolog.WithFinishAfter(50*time.Millisecond))
	const room = "one-message"
	appendN(t, s, room, 1, 100, 1)
	if err := s.WriteSnapshot(bg(t), room, 100, 1, []byte("s100")); err != nil {
		t.Fatal(err)
	}
	r.clock.Advance(12 * day)
	r.reap(t)
	if err := s.Fence(bg(t), room, 2); err != nil {
		t.Fatal(err)
	}
	appendN(t, s, room, 101, 101, 2)
	finished(t, s)
	want := unix(r.clock.Now().Add(dynamolog.DefaultRetention))
	for item, x := range r.expiries(t, room) {
		if x != want {
			t.Fatalf("%s expires at %d, want 15 days after the write, %d", item, x, want)
		}
	}
	if m := r.metaItem(t, room); m["ref_next"] != nil || m["ref_to"] != nil {
		t.Fatalf("META still names a pass: %v", m)
	}
	r.clock.Advance(14 * day)
	r.reap(t)
	wantLog(t, s, room, 0, 101)
	if _, seq, ok, err := s.ReadSnapshot(bg(t), room); err != nil || !ok || seq != 100 {
		t.Fatalf("ReadSnapshot = @%d %v %v, want @100", seq, ok, err)
	}
	r.clock.Advance(day + time.Second)
	if h, err := s.Head(bg(t), room); err != nil || h != 0 {
		t.Fatalf("Head = %d, %v 15 days after the last write, want an empty room", h, err)
	}
}

// The process that took the write stops before its background work is done. Whoever opens the room next
// does not wait for it either: the Fence is one request, and the store finishes the pass behind it.
// The class is kept from the write, not from the opening.
func TestRetentionTheNextOpeningFinishesAPassLeftBehind(t *testing.T) {
	t.Parallel()
	r := newRetRig(t)
	stopped := r.store(0, dynamolog.WithRefreshChunk(3)) // no background work: it never gets that far
	const room = "left-behind"
	appendN(t, stopped, room, 1, 100, 1)
	r.clock.Advance(12 * day)
	appendN(t, stopped, room, 101, 101, 1)
	want := unix(r.clock.Now().Add(dynamolog.DefaultRetention))
	if _, ok := r.metaItem(t, room)["ref_next"]; !ok {
		t.Fatal("expected a refresh pass in progress after one Append")
	}

	// Longer than the refresh lag: the room is due for a pass of its own again, which nobody asked for.
	r.clock.Advance(dynamolog.DefaultRefreshLag + 12*time.Hour)
	count := &countHTTP{}
	s := dynamolog.New(newClient(t, count), r.tables, dynamolog.WithCallTimeout(suiteTimeout),
		dynamolog.WithClock(r.clock.Now), dynamolog.WithRefreshChunk(3), dynamolog.WithFinishAfter(2*time.Second))
	if err := s.Fence(bg(t), room, 2); err != nil {
		t.Fatal(err)
	}
	if n := count.n.Load(); n != 1 {
		t.Fatalf("opening the room took %d requests, want 1", n)
	}
	finished(t, s)
	for item, x := range r.expiries(t, room) {
		if x != want {
			t.Fatalf("%s expires at %d, want 15 days after the write, %d", item, x, want)
		}
	}
	r.clock.Advance(12 * day)
	r.reap(t)
	wantLog(t, s, room, 0, 101)
}

// The write that starts the pass is not confirmed: the chunk that raised META's expiry landed and its
// answer was lost. Nobody sends the write again. The pass is under way all the same, so it is finished.
func TestRetentionAPassBegunByAFailedWriteIsFinished(t *testing.T) {
	t.Parallel()
	r := newRetRig(t)
	old := r.store(0, dynamolog.WithRefreshChunk(3))
	const room = "lost-answer"
	appendN(t, old, room, 1, 40, 1)
	r.clock.Advance(12 * day)
	lose := &loseAnswer{nth: 2} // 1: the Append's first try, which finds the room due; 2: the chunk
	s := dynamolog.New(newClient(t, lose, func(o *dynamodb.Options) { o.RetryMaxAttempts = 1 }), r.tables,
		dynamolog.WithCallTimeout(suiteTimeout), dynamolog.WithClock(r.clock.Now),
		dynamolog.WithRefreshChunk(3), dynamolog.WithFinishAfter(50*time.Millisecond))
	if err := s.Append(bg(t), room, 41, 1, ev(room, 41)); !errors.Is(err, logstore.ErrUnavailable) {
		t.Fatalf("the Append whose chunk went unanswered = %v, want ErrUnavailable", err)
	}
	finished(t, s)
	want := unix(r.clock.Now().Add(dynamolog.DefaultRetention))
	for item, x := range r.expiries(t, room) {
		if x != want {
			t.Fatalf("%s expires at %d, want %d like the rest", item, x, want)
		}
	}
}

// The write does its share of the pass, every chunk answered, and then its own transaction fails, or a
// newer owner has fenced in between. The pass is under way all the same, and META already says 15 days
// from now, so it is finished: else the oldest events would go first, and the room with them.
func TestRetentionAPassIsFinishedWhateverBecomesOfTheWrite(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		flt  func(r *retRig, room string) fault
		want error
	}{
		{"the store fails it", func(*retRig, string) fault { return fault{respond: unavailable} }, logstore.ErrUnavailable},
		{"a newer owner has fenced", func(r *retRig, room string) fault {
			if err := r.store(0).Fence(bg(t), room, 9); err != nil {
				t.Error(err)
			}
			return fault{}
		}, logstore.ErrFenced},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRetRig(t)
			const room = "failed-write"
			appendN(t, r.store(0), room, 1, 40, 1)
			r.clock.Advance(12 * day)
			f := newFaultHTTP(func(op string, n int, _ []byte) fault {
				if op == "TransactWriteItems" && n == 6 { // 1: the first try; 2 to 5: four chunks; 6: the write
					return tc.flt(r, room)
				}
				return fault{}
			})
			s := dynamolog.New(newClient(t, f, func(o *dynamodb.Options) { o.RetryMaxAttempts = 1 }), r.tables,
				dynamolog.WithCallTimeout(suiteTimeout), dynamolog.WithClock(r.clock.Now),
				dynamolog.WithRefreshChunk(3), dynamolog.WithFinishAfter(50*time.Millisecond))
			if err := s.Append(bg(t), room, 41, 1, ev(room, 41)); !errors.Is(err, tc.want) {
				t.Fatalf("Append = %v, want %v", err, tc.want)
			}
			finished(t, s)
			want := unix(r.clock.Now().Add(dynamolog.DefaultRetention))
			for item, x := range r.expiries(t, room) {
				if x != want {
					t.Fatalf("%s expires at %d, want %d like the rest", item, x, want)
				}
			}
		})
	}
}

// loseAnswer passes every request on, and loses the answer to the nth.
type loseAnswer struct {
	n   atomic.Int64
	nth int64
}

func (l *loseAnswer) Do(req *http.Request) (*http.Response, error) {
	resp, err := http.DefaultClient.Do(req)
	if l.n.Add(1) == l.nth && err == nil {
		_ = resp.Body.Close()
		return nil, errors.New("connection reset")
	}
	return resp, err
}

// Opening a room leaves the retention it was stamped with alone too, whatever the store's own is.
func TestRetentionOpeningKeepsTheRoomsOwnRetention(t *testing.T) {
	t.Parallel()
	r := newRetRig(t)
	const room = "own-retention"
	appendN(t, r.store(0, dynamolog.WithRetention(30*day)), room, 1, 3, 1)
	want := r.metaItem(t, room)
	if err := r.store(0).Fence(bg(t), room, 2); err != nil {
		t.Fatal(err)
	}
	got := r.metaItem(t, room)
	for _, a := range []string{"ret_s", "expires_at", "live_exp"} {
		x, _ := numAttr(t, want, a)
		if y, ok := numAttr(t, got, a); !ok || x != y {
			t.Errorf("opening the room moved %s from %d to %d (present %v)", a, x, y, ok)
		}
	}
}

// A class that meets every week never expires, but what is below its floor does, 15 days after it was written:
// so its table does not grow. Nothing above the floor is lost, and a pass that has begun before the floor was
// raised ends where the floor is now.
func TestRetentionWhatIsBelowTheFloorIsLetGo(t *testing.T) {
	t.Parallel()
	r := newRetRig(t)
	s := r.store(0, dynamolog.WithRefreshChunk(3))
	const room, each = "weekly", 20
	for week := uint64(1); week <= 6; week++ {
		from, to := (week-1)*each+1, week*each
		appendN(t, s, room, from, to, 1)
		snap := to - 5
		if err := s.WriteSnapshot(bg(t), room, snap, 1, []byte(fmt.Sprint("week ", week))); err != nil {
			t.Fatal(err)
		}
		if err := s.Compact(bg(t), room, snap, 1); err != nil {
			t.Fatal(err)
		}
		r.clock.Advance(7 * day)
		r.reap(t)
		wantLog(t, s, room, snap, to)
		notShort(t, s, room, 0, to)
		if blob, seq, ok, err := s.ReadSnapshot(bg(t), room); err != nil || !ok || seq != snap || string(blob) != fmt.Sprint("week ", week) {
			t.Fatalf("week %d: the snapshot is %q at %d, %v, %v", week, blob, seq, ok, err)
		}
		// Three sessions at most are within 15 days, or 5 above the floor, and META.
		if n := len(r.items(t, r.tables.Log, room)); n > 3*each+1 {
			t.Fatalf("week %d: %d items are stored", week, n)
		}
		if _, err := s.Read(bg(t), room, 0); week > 3 && !errors.Is(err, logstore.ErrTooOld) {
			t.Fatalf("week %d: a Read of the whole log = %v, want ErrTooOld", week, err)
		}
	}
}

// The floor passes what a pass has still to stamp, or is at the head when one begins: then META and the snapshot
// are all there is to stamp.
func TestRetentionAPassWhoseRestIsBelowTheFloor(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		floor uint64
		early bool // the floor is there before the pass begins
		kept  uint64
	}{{"raised during the pass", 30, false, 29}, {"at the head", 40, true, 41}, {"within the first chunk", 39, true, 40}} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRetRig(t)
			s := r.store(0, dynamolog.WithRefreshChunk(3), dynamolog.WithFinishAfter(200*time.Millisecond))
			const room = "overtaken"
			compact := func() {
				t.Helper()
				if err := s.Compact(bg(t), room, tc.floor, 1); err != nil {
					t.Fatal(err)
				}
			}
			appendN(t, s, room, 1, 40, 1)
			if err := s.WriteSnapshot(bg(t), room, tc.floor, 1, []byte("s")); err != nil {
				t.Fatal(err)
			}
			if tc.early {
				compact()
			}
			old := unix(r.clock.Now().Add(dynamolog.DefaultRetention))
			r.clock.Advance(5 * day)
			appendN(t, s, room, 41, 41, 1) // it stamps 12 events itself, 29 to 40, and leaves the rest to the background
			next, under := numAttr(t, r.metaItem(t, room), "ref_next")
			if under == tc.early || under && next != 28 {
				t.Fatalf("a pass is under way: %v, with %d the next to stamp", under, next)
			}
			if !tc.early {
				compact()
			}
			finished(t, s)

			want := unix(r.clock.Now().Add(dynamolog.DefaultRetention))
			m := r.metaItem(t, room)
			if live, _ := numAttr(t, m, "live_exp"); m["ref_next"] != nil || live != want {
				t.Fatalf("the pass is not over: %v", m)
			}
			for _, it := range r.items(t, r.tables.Log, room) {
				seq, _ := numAttr(t, it, "room_seq")
				x, _ := numAttr(t, it, "expires_at")
				if kept := seq == 0 || seq >= tc.kept; kept && x != want || !kept && x != old {
					t.Errorf("item %d expires at %d; kept: %v (%d or %d)", seq, x, kept, want, old)
				}
			}
			r.clock.Advance(12 * day)
			r.reap(t)
			wantLog(t, s, room, tc.floor, 41)
			appendN(t, s, room, 42, 42, 1)
			wantLog(t, s, room, tc.floor, 42)
			if _, seq, ok, err := s.ReadSnapshot(bg(t), room); err != nil || !ok || seq != tc.floor {
				t.Fatalf("the snapshot is at %d, %v, %v", seq, ok, err)
			}
			finished(t, s)
		})
	}
}
