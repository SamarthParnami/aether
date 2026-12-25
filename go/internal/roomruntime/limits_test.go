package roomruntime_test

import (
	"context"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/fanout"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/protocol"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

// kvOfSize returns a key/value EventBody whose encoding (proto.Size) is exactly n bytes.
func kvOfSize(t *testing.T, n int) *aetherv1.EventBody {
	t.Helper()
	buf := make([]byte, n)
	for l := n; l >= 0; l-- {
		b := &aetherv1.EventBody{Kind: &aetherv1.EventBody_KvSet{KvSet: &aetherv1.KeyValueSet{Key: "k", Value: buf[:l]}}}
		if s := proto.Size(b); s == n {
			return b
		} else if s < n {
			break
		}
	}
	t.Fatalf("no body of exactly %d bytes", n)
	return nil
}

// The owner's own line (W27), for a caller that bypasses the gateway: a body one byte over
// protocol.MaxEventBodyBytes is refused with the definite ErrEventBodyTooLarge before anything is
// touched — no coord claim (no lease write: the refusal is free), no append, no fan-out, and the
// room's in-memory state is not advanced, so the next commit lands at the next room_seq. A body of
// exactly the cap is an ordinary commit. With a dead ctx the same oversized commit returns the ctx
// error instead (dead ctx first, then the size refusal), also touching nothing.
func TestCommitRefusesAnOversizedBodyBeforeTouchingAnything(t *testing.T) {
	ctx := context.Background()
	log := logstore.NewMemory()
	fo := fanout.NewMemory()
	co := coord.NewMemory()
	rt := roomruntime.New(log, fo, roomruntime.WithCoordinator(co))
	fanned := 0
	fo.Subscribe("room", func(*aetherv1.Event) { fanned++ })

	// Precedence: a dead ctx wins over the size check. The caller gets its own ctx error, not a
	// refusal of the commit (which the RPC layer would turn into Nack{INVALID}), and still nothing
	// is touched.
	dead, cancelDead := context.WithCancel(ctx)
	cancelDead()
	ev, applied, err := rt.Commit(dead, "room", "A", 1, kvOfSize(t, protocol.MaxEventBodyBytes+1))
	if !errors.Is(err, context.Canceled) || errors.Is(err, roomruntime.ErrEventBodyTooLarge) || applied || ev != nil {
		t.Fatalf("dead ctx + oversized commit: ev=%v applied=%v err=%v, want context.Canceled", ev, applied, err)
	}

	ev, applied, err = rt.Commit(ctx, "room", "A", 1, kvOfSize(t, protocol.MaxEventBodyBytes+1))
	if !errors.Is(err, roomruntime.ErrEventBodyTooLarge) || applied || ev != nil {
		t.Fatalf("oversized commit: ev=%v applied=%v err=%v, want ErrEventBodyTooLarge", ev, applied, err)
	}
	if _, held, err := co.Current(ctx, "room", time.Now()); err != nil || held {
		t.Fatalf("the refusal claimed the room (held=%v err=%v): it must cost no coord write", held, err)
	}
	if head, _ := log.Head(ctx, "room"); head != 0 || fanned != 0 {
		t.Fatalf("after the refusal: log head %d, fanned %d; want 0, 0", head, fanned)
	}

	// Same client_seq, at the cap: committed at room_seq 1. Had the refusal advanced the dedup mark
	// this would be a duplicate; had it advanced room_seq, the append would not be at 1.
	ev, applied, err = rt.Commit(ctx, "room", "A", 1, kvOfSize(t, protocol.MaxEventBodyBytes))
	if err != nil || !applied || ev.GetRoomSeq() != 1 {
		t.Fatalf("commit at the cap: ev=%v applied=%v err=%v, want applied at room_seq 1", ev, applied, err)
	}
	if head, _ := log.Head(ctx, "room"); head != 1 || fanned != 1 {
		t.Fatalf("after the at-cap commit: log head %d, fanned %d; want 1, 1", head, fanned)
	}
}

// A commit at the body cap, stored with every other Event field at its worst case, fits under the
// durable log's per-event cap (DynamoDB's 400 KB item minus overhead). This is the measured side of
// the compile-time check in protocol/limits.go, whose envelope assumes ids ≤ 128 bytes.
// TODO(#108): compare against logstore.MaxEventBytes once it is on main.
func TestWorstCaseStoredEventFitsTheLog(t *testing.T) {
	const logMaxEventBytes = 384 << 10
	ctx := context.Background()
	log := logstore.NewMemory()
	rt := roomruntime.New(log, fanout.NewMemory())

	room, client := strings.Repeat("r", 128), strings.Repeat("c", 128)
	if _, applied, err := rt.Commit(ctx, room, client, math.MaxUint64, kvOfSize(t, protocol.MaxEventBodyBytes)); err != nil || !applied {
		t.Fatalf("commit: applied=%v err=%v", applied, err)
	}
	events, err := log.Read(ctx, room, 0)
	if err != nil || len(events) != 1 {
		t.Fatalf("read: %d events, err %v", len(events), err)
	}
	stored := proto.Clone(events[0]).(*aetherv1.Event)
	// Whatever server_time the owner stamps later, the longest varints are negative ones.
	stored.ServerTime = &timestamppb.Timestamp{Seconds: math.MinInt64, Nanos: math.MinInt32}
	stored.RoomSeq = math.MaxUint64

	size := proto.Size(stored)
	if envelope := size - protocol.MaxEventBodyBytes; envelope > 128+128+64 {
		t.Fatalf("worst-case envelope is %d bytes, over the %d protocol/limits.go assumes", envelope, 128+128+64)
	}
	if size > logMaxEventBytes {
		t.Fatalf("worst-case stored event is %d bytes, over the log's %d", size, logMaxEventBytes)
	}
}
