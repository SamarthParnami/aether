package dynamolog_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/fanout"
	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/logstore/dynamolog"
	"github.com/SamarthParnami/aether/go/internal/roomcore"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

func kv(key, val string) *aetherv1.EventBody {
	return &aetherv1.EventBody{Kind: &aetherv1.EventBody_KvSet{KvSet: &aetherv1.KeyValueSet{Key: key, Value: []byte(val)}}}
}

// commitLog is what a set of clients saw: which (client, client_seq) were acked, and for the
// applied ones the room_seq the owner reported.
type commitLog struct {
	mu      sync.Mutex
	acked   map[string]map[uint64]uint64 // client → client_seq → room_seq (0 for a duplicate ack)
	errs    int
	byError map[string]int
}

func newCommitLog() *commitLog {
	return &commitLog{acked: map[string]map[uint64]uint64{}, byError: map[string]int{}}
}

func (c *commitLog) errorCount(kind string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.byError[kind]
}

// commitUntilAcked is a client's outbound buffer: it resends the same client_seq until the owner
// acks it (applied or duplicate), exactly as the SDK does across reconnects.
func (c *commitLog) commitUntilAcked(rt *roomruntime.Runtime, room, client string, seq uint64, deadline time.Time) error {
	for {
		if time.Now().After(deadline) {
			return fmt.Errorf("client %s seq %d: never acked", client, seq)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		ev, applied, err := rt.Commit(ctx, room, client, seq, kv(client, strconv.FormatUint(seq, 10)))
		cancel()
		c.mu.Lock()
		if err != nil {
			c.errs++
			switch {
			case errors.Is(err, logstore.ErrConflict):
				c.byError["conflict"]++
			case errors.Is(err, logstore.ErrFenced):
				c.byError["fenced"]++
			case errors.Is(err, roomruntime.ErrNotOwner):
				c.byError["not-owner"]++
			default:
				c.byError["other"]++
			}
			c.mu.Unlock()
			continue
		}
		if c.acked[client] == nil {
			c.acked[client] = map[uint64]uint64{}
		}
		rs := uint64(0)
		if applied {
			rs = ev.GetRoomSeq()
		}
		c.acked[client][seq] = rs
		c.mu.Unlock()
		return nil
	}
}

// checkLog verifies the invariants on the durable log after a run, through a clean store:
// gap-free; every acked commit present (I1); nothing applied twice (I2); each client's commits in
// its own order; applied acks at the room_seq reported; and a fresh owner rebuilt from the log
// reaches the same state (I5: a client joining now catches up without a reload).
func checkLog(t *testing.T, clean logstore.LogStore, room string, cl *commitLog, perClient uint64) {
	t.Helper()
	ctx := bg(t)
	evs, err := clean.Read(ctx, room, 0)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	type key struct {
		client string
		seq    uint64
	}
	at := map[key]uint64{}
	last := map[string]uint64{}
	for i, e := range evs {
		if e.GetRoomSeq() != uint64(i)+1 {
			t.Fatalf("log[%d].room_seq = %d: gap", i, e.GetRoomSeq())
		}
		k := key{e.GetOriginClientId(), e.GetOriginClientSeq()}
		if prev, dup := at[k]; dup {
			t.Fatalf("I2: %s/%d applied twice, at room_seq %d and %d", k.client, k.seq, prev, e.GetRoomSeq())
		}
		at[k] = e.GetRoomSeq()
		if k.seq <= last[k.client] {
			t.Fatalf("client %s: seq %d logged after seq %d", k.client, k.seq, last[k.client])
		}
		last[k.client] = k.seq
	}
	for client, acks := range cl.acked {
		if uint64(len(acks)) != perClient {
			t.Fatalf("client %s: %d acks, want %d", client, len(acks), perClient)
		}
		for seq, rs := range acks {
			got, ok := at[key{client, seq}]
			if !ok {
				t.Fatalf("I1: %s/%d was acked but is not in the log", client, seq)
			}
			if rs != 0 && rs != got {
				t.Fatalf("%s/%d acked at room_seq %d but logged at %d", client, seq, rs, got)
			}
		}
	}
	if uint64(len(evs)) != perClient*uint64(len(cl.acked)) {
		t.Fatalf("log holds %d events, want %d", len(evs), perClient*uint64(len(cl.acked)))
	}
	// A fresh owner rebuilding from the log sees exactly the replayed state.
	fresh := roomruntime.New(clean, fanout.NewMemory())
	joined, err := fresh.Join(ctx, room)
	if err != nil {
		t.Fatalf("fresh Join: %v", err)
	}
	want := roomcore.Replay(&aetherv1.RoomState{Entries: map[string][]byte{}}, evs)
	if joined.GetCurrentSeq() != uint64(len(evs)) {
		t.Fatalf("fresh Join at room_seq %d, want %d", joined.GetCurrentSeq(), len(evs))
	}
	for k, v := range want.GetEntries() {
		if string(joined.GetSnapshot().GetState().GetEntries()[k]) != string(v) {
			t.Fatalf("fresh Join state[%s] = %q, want %q", k, joined.GetSnapshot().GetState().GetEntries()[k], v)
		}
	}
	for client := range cl.acked {
		if got := string(want.GetEntries()[client]); got != strconv.FormatUint(perClient, 10) {
			t.Fatalf("state[%s] = %q, want the last commit %d", client, got, perClient)
		}
	}
}

func seedCount(def int) int {
	if v, err := strconv.Atoi(os.Getenv("AETHER_DYNAMO_SEEDS")); err == nil && v > 0 {
		return v
	}
	return def
}

// seeds is 1..seedCount(def) plus the permanent seeds: any seed that ever found a bug is kept and
// always runs.
func seeds(def int, permanent ...int) []int {
	n := seedCount(def)
	out := make([]int, 0, n+len(permanent))
	for i := 1; i <= n; i++ {
		out = append(out, i)
	}
	for _, p := range permanent {
		if p > n {
			out = append(out, p)
		}
	}
	return out
}

// faultKinds are the write faults every ambiguous-outcome run must inject at least once.
var faultKinds = []string{"lost", "lost-late", "refused", "throttled", "conflict"}

func writeFault(kind string) fault {
	switch kind {
	case "lost":
		return fault{lost: true}
	case "lost-late":
		return fault{lost: true, lostDelay: time.Hour}
	case "refused":
		return fault{respond: internalError}
	case "throttled":
		return fault{respond: throughputExceeded}
	default: // "conflict"
		return fault{respond: cancelled("TransactionConflict", "None")}
	}
}

// Ambiguous and failed writes under a real owner. For each seed DynamoDB randomly loses the
// answer to a write that landed (connection reset, or an answer later than the call timeout),
// refuses writes and reads (500, 503, throttled — with the SDK's retries off, so every fault
// reaches the owner) and cancels transactions for contention. Two clients keep resending until
// acked. Afterwards no acked event is lost, none is applied twice, and a fresh owner converges.
// AETHER_DYNAMO_SEEDS raises the seed count (the nightly run uses many).
//
// Every write fault kind is forced once, in a seed-chosen order on every third write from the
// third, so no seed can pass without exercising each kind; the rest are random. Seeds 13, 21 and
// 199 are permanent: before the forcing, they injected no refused write and failed the guard below
// (the invariants held), found by a 200-seed sweep.
func TestAmbiguousOutcomesExactlyOnce(t *testing.T) {
	t.Parallel()
	const perClient = 25
	noRetry := []func(*dynamodb.Options){func(o *dynamodb.Options) { o.Retryer = aws.NopRetryer{} }}
	for _, seed := range seeds(12, 13, 21, 199) {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			t.Parallel()
			rig := newFaultRig(t, noRetry, dynamolog.WithCallTimeout(time.Second))
			var mu sync.Mutex
			rng := rand.New(rand.NewPCG(uint64(seed), 0x5eed))
			forced := map[int]string{} // write number -> the fault kind forced there
			for i, k := range rng.Perm(len(faultKinds)) {
				forced[3*(i+1)] = faultKinds[k]
			}
			faults := map[string]int{}
			writes := 0
			rig.fh.setPlan(func(op string, _ int, _ []byte) fault {
				mu.Lock()
				defer mu.Unlock()
				if op == "TransactWriteItems" {
					writes++
					if k, ok := forced[writes]; ok {
						faults[k]++
						return writeFault(k)
					}
				}
				p := rng.IntN(100)
				switch {
				case op == "TransactWriteItems" && p < 12:
					faults["lost"]++
					return writeFault("lost")
				case op == "TransactWriteItems" && p < 18:
					faults["lost-late"]++
					return writeFault("lost-late")
				case op == "TransactWriteItems" && p < 26:
					faults["refused"]++
					return writeFault("refused")
				case op == "TransactWriteItems" && p < 32:
					faults["throttled"]++
					return writeFault("throttled")
				case op == "TransactWriteItems" && p < 38:
					faults["conflict"]++
					return writeFault("conflict")
				case op == "Query" && p < 10:
					faults["read-refused"]++
					return fault{respond: unavailable}
				}
				return fault{}
			})
			rt := roomruntime.New(rig.store, fanout.NewMemory())
			cl := newCommitLog()
			deadline := time.Now().Add(3 * time.Minute)
			order := rand.New(rand.NewPCG(uint64(seed), 2))
			next := map[string]uint64{"alice": 1, "bob": 1}
			for next["alice"] <= perClient || next["bob"] <= perClient {
				client := []string{"alice", "bob"}[order.IntN(2)]
				if next[client] > perClient {
					continue
				}
				if err := cl.commitUntilAcked(rt, "room", client, next[client], deadline); err != nil {
					t.Fatal(err)
				}
				next[client]++
			}
			rig.fh.setPlan(nil)
			checkLog(t, rig.clean, "room", cl, perClient)
			mu.Lock()
			defer mu.Unlock()
			t.Logf("seed %d: faults %v; commit errors seen by clients %d %v", seed, faults, cl.errs, cl.byError)
			for _, k := range faultKinds {
				if faults[k] == 0 {
					t.Fatalf("seed %d injected no %q write fault (%v): the run proves nothing", seed, k, faults)
				}
			}
		})
	}
}

// W14, split brain: two owners that BOTH believe they hold the room (each with its own private
// lease coordinator) write through one DynamoDB log. In lock-step every commit after the first
// meets a stale head, so the conditional TransactWriteItems refuses it; the owner rebuilds from
// the log and retries. The log stays one history.
func TestSplitBrainOwnersLockStep(t *testing.T) {
	t.Parallel()
	const perClient = 15
	raw := newClient(t, nil)
	store := dynamolog.New(raw, newTables(t, raw), dynamolog.WithCallTimeout(suiteTimeout))
	a := roomruntime.New(store, fanout.NewMemory(), roomruntime.WithNodeID("A"))
	b := roomruntime.New(store, fanout.NewMemory(), roomruntime.WithNodeID("B"))
	cl := newCommitLog()
	deadline := time.Now().Add(3 * time.Minute)
	for seq := uint64(1); seq <= perClient; seq++ {
		if err := cl.commitUntilAcked(a, "room", "via-A", seq, deadline); err != nil {
			t.Fatal(err)
		}
		if err := cl.commitUntilAcked(b, "room", "via-B", seq, deadline); err != nil {
			t.Fatal(err)
		}
	}
	checkLog(t, store, "room", cl, perClient)
	if got := cl.errorCount("conflict"); got < 2*perClient-2 {
		t.Fatalf("only %d conflicts in lock-step: the stale owner's writes were not refused (%v)", got, cl.byError)
	}
}

// The same, concurrently (and under -race): three owners hammer the room at once.
func TestSplitBrainOwnersConcurrent(t *testing.T) {
	t.Parallel()
	const perClient = 20
	raw := newClient(t, nil)
	store := dynamolog.New(raw, newTables(t, raw), dynamolog.WithCallTimeout(suiteTimeout))
	cl := newCommitLog()
	deadline := time.Now().Add(3 * time.Minute)
	errs := make([]error, 3)
	var wg sync.WaitGroup
	for i := range errs {
		rt := roomruntime.New(store, fanout.NewMemory(), roomruntime.WithNodeID(fmt.Sprintf("N%d", i)))
		wg.Add(1)
		go func() {
			defer wg.Done()
			for seq := uint64(1); seq <= perClient; seq++ {
				if err := cl.commitUntilAcked(rt, "room", fmt.Sprintf("via-%d", i), seq, deadline); err != nil {
					errs[i] = err
					return
				}
			}
		}()
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		t.Fatal(err)
	}
	checkLog(t, store, "room", cl, perClient)
	t.Logf("commit errors: %v", cl.byError)
}

// W14, deposed owner: once a new owner fences the room with its lease token, the old owner's
// next commit — exactly head+1, which the room_seq condition alone would accept — is refused by
// the TransactWriteItems epoch condition, and the log is untouched.
func TestDeposedOwnerIsFencedByTheLog(t *testing.T) {
	t.Parallel()
	raw := newClient(t, nil)
	store := dynamolog.New(raw, newTables(t, raw), dynamolog.WithCallTimeout(suiteTimeout))
	old := roomruntime.New(store, fanout.NewMemory(), roomruntime.WithNodeID("old"))
	ctx := bg(t)
	for seq := uint64(1); seq <= 3; seq++ {
		if _, _, err := old.Commit(ctx, "room", "c", seq, kv("k", strconv.FormatUint(seq, 10))); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.Fence(ctx, "room", 7); err != nil { // the new owner's lease token
		t.Fatal(err)
	}
	_, _, err := old.Commit(ctx, "room", "c", 4, kv("k", "4"))
	if !errors.Is(err, logstore.ErrFenced) {
		t.Fatalf("deposed owner's commit = %v, want ErrFenced", err)
	}
	if h, err := store.Head(ctx, "room"); err != nil || h != 3 {
		t.Fatalf("head after the fenced commit = %d, %v; want 3", h, err)
	}
	// The new owner continues the log.
	next := &aetherv1.Event{RoomId: "room", RoomSeq: 4, OriginClientId: "c", OriginClientSeq: 4, Body: kv("k", "4")}
	if err := store.Append(ctx, "room", 4, 7, next); err != nil {
		t.Fatalf("new owner's append: %v", err)
	}
	// The old owner wrote under its own lease token: the runtime fences the log at the token it
	// holds before its first write of a term (coord.Memory's first grant is token 1), so its three
	// events carry epoch 1 and the new owner's carries 7.
	got, err := store.ReadWithEpochs(ctx, "room", 0)
	if err != nil || len(got) != 4 || got[0].Epoch != 1 || got[1].Epoch != 1 || got[2].Epoch != 1 || got[3].Epoch != 7 {
		t.Fatalf("ReadWithEpochs = %v, %v; want epochs 1,1,1,7", got, err)
	}
}
