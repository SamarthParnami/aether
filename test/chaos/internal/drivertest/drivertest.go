// Package drivertest holds assertions shared by the client-driver tests: a minimal judge of one
// driver's history against the fake gateway's log, so a driver bug (or a fake-gateway mutation)
// shows up in the driver's own tests. The full cross-client checker is the check package; this is
// deliberately small and local.
package drivertest

import (
	"bytes"
	"fmt"
	"maps"
	"runtime"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/test/chaos/check"
	"github.com/SamarthParnami/aether/test/chaos/history"
	"github.com/SamarthParnami/aether/test/chaos/reducer"
)

// fold is the harness reducer's fold of a log's entries.
func fold(log []*aetherv1.Event) map[string][]byte {
	st := reducer.Empty()
	for _, e := range log {
		_ = reducer.Fold(st, e.GetBody()) // an unfoldable body is check.Check's to report
	}
	return st.GetEntries()
}

// LogEntries turns a fake-gateway log into the checker's input rows (no epochs: the fake gateway
// has one owner, so judge it with Options.AllowMissingEpoch).
func LogEntries(roomID string, log []*aetherv1.Event) []check.LogEntry {
	out := make([]check.LogEntry, len(log))
	for i, e := range log {
		out[i] = check.LogEntry{Room: roomID, Seq: e.GetRoomSeq(), Event: e}
	}
	return out
}

// Judge runs the full cross-client checker (check.Check) over driver histories against one
// fake-gateway room's log. opts.AllowMissingEpoch is forced on (see LogEntries).
func Judge(roomID string, log []*aetherv1.Event, opts check.Options, hs ...history.Client) check.Report {
	opts.AllowMissingEpoch = true
	return check.Check(check.Input{Logs: map[string][]check.LogEntry{roomID: LogEntries(roomID, log)}, Clients: hs, Options: opts})
}

// Clean fails t unless Judge finds no violation.
func Clean(t testing.TB, roomID string, log []*aetherv1.Event, hs ...history.Client) check.Report {
	t.Helper()
	rep := Judge(roomID, log, check.Options{}, hs...)
	if err := rep.Err(); err != nil {
		t.Fatalf("%v\n%s", err, rep.String())
	}
	return rep
}

// KV builds a KeyValueSet EventBody.
func KV(key, value string) *aetherv1.EventBody {
	return &aetherv1.EventBody{Kind: &aetherv1.EventBody_KvSet{KvSet: &aetherv1.KeyValueSet{Key: key, Value: []byte(value)}}}
}

// Problems judges one client history against the durable log and returns every problem found:
// applied events must extend the cursor by exactly one (from the last adopted snapshot), every
// received event must equal the log entry at its room_seq, every Join after progress must resume
// from the cursor, every confirmed commit must be in the log, and the Final record must sit at the
// log head with the log's folded state.
func Problems(h history.Client, log []*aetherv1.Event) []string {
	var out []string
	add := func(f string, a ...any) { out = append(out, fmt.Sprintf(h.Name+": "+f, a...)) }
	var cursor uint64
	var cid string
	joinedOnce := false
	final := false
	for i, r := range h.Records {
		switch r.Kind {
		case history.Join:
			if joinedOnce && r.Seq != cursor {
				add("record %d: Join from_seq=%d but cursor=%d", i, r.Seq, cursor)
			}
		case history.Joined:
			joinedOnce = true
			cid = r.ClientID
			if r.Snapshot {
				if r.Seq < cursor {
					add("record %d: snapshot at %d rewinds cursor %d", i, r.Seq, cursor)
				}
				if r.Seq > uint64(len(log)) {
					add("record %d: snapshot at %d beyond log head %d", i, r.Seq, len(log))
				} else if !SameState(r.State, fold(log[:r.Seq])) {
					add("record %d: snapshot state != fold(log[:%d])", i, r.Seq)
				}
				cursor = r.Seq
			}
		case history.Event:
			if r.Seq == 0 || r.Seq > uint64(len(log)) {
				add("record %d: event room_seq %d not in log (head %d)", i, r.Seq, len(log))
				continue
			}
			want := log[r.Seq-1]
			var body aetherv1.EventBody
			_ = proto.Unmarshal(r.Body, &body)
			if r.ClientID != want.GetOriginClientId() || r.ClientSeq != want.GetOriginClientSeq() || !proto.Equal(&body, want.GetBody()) {
				add("record %d: event at %d differs from the log", i, r.Seq)
			}
			if r.Applied {
				if r.Seq != cursor+1 {
					add("record %d: applied %d with cursor %d", i, r.Seq, cursor)
				}
				cursor = r.Seq
			} else if r.Seq == cursor+1 {
				add("record %d: next event %d received but not applied", i, r.Seq)
			}
		case history.Confirm:
			found := false
			for _, e := range log {
				if e.GetOriginClientId() == cid && e.GetOriginClientSeq() == r.ClientSeq {
					found = true
					break
				}
			}
			if !found {
				add("record %d: confirmed commit %d is not in the log", i, r.ClientSeq)
			}
		case history.Final:
			final = true
			if r.Seq != cursor {
				add("final seq %d != replayed cursor %d", r.Seq, cursor)
			}
			if r.Seq != uint64(len(log)) {
				add("final seq %d != log head %d", r.Seq, len(log))
			}
			if !SameState(r.State, fold(log)) {
				add("final state != fold(log)")
			}
		}
	}
	if !final {
		add("no final record")
	}
	return out
}

// Check fails t with every problem Problems finds.
func Check(t testing.TB, h history.Client, log []*aetherv1.Event) {
	t.Helper()
	if p := Problems(h, log); len(p) > 0 {
		t.Fatalf("history problems:\n%s", strings.Join(p, "\n"))
	}
}

// ExactlyOnce reports log entries that repeat a (client_id, client_seq).
func ExactlyOnce(log []*aetherv1.Event) []string {
	seen := map[string]uint64{}
	var out []string
	for _, e := range log {
		k := fmt.Sprintf("%s/%d", e.GetOriginClientId(), e.GetOriginClientSeq())
		if first, dup := seen[k]; dup {
			out = append(out, fmt.Sprintf("%s at room_seq %d and %d", k, first, e.GetRoomSeq()))
			continue
		}
		seen[k] = e.GetRoomSeq()
	}
	return out
}

// SameState compares materialized states by key presence and byte value (nil == empty).
func SameState(a, b map[string][]byte) bool {
	return maps.EqualFunc(a, b, bytes.Equal)
}

// Dump renders a history one record per line (bodies elided), for failure messages.
func Dump(h history.Client) string {
	var b strings.Builder
	for _, r := range h.Records {
		r.Body = nil
		fmt.Fprintf(&b, "%s %+v\n", h.Name, r)
	}
	return b.String()
}

// Count returns how many records of kind k the history has.
func Count(h history.Client, k history.Kind) int {
	n := 0
	for _, r := range h.Records {
		if r.Kind == k {
			n++
		}
	}
	return n
}

// NoLeak fails t if, after the test's own cleanups, the goroutine count does not settle back to
// what it was when NoLeak was called. Register it first so it runs last.
func NoLeak(t testing.TB) {
	t.Helper()
	before := runtime.NumGoroutine()
	t.Cleanup(func() {
		deadline := time.Now().Add(5 * time.Second)
		for {
			n := runtime.NumGoroutine()
			if n <= before {
				return
			}
			if time.Now().After(deadline) {
				buf := make([]byte, 1<<20)
				buf = buf[:runtime.Stack(buf, true)]
				t.Errorf("goroutine leak: %d running, %d before the test\n%s", n, before, buf)
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
	})
}
