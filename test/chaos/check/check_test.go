package check

import (
	"bytes"
	"maps"
	"math/rand/v2"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/test/chaos/history"
)

// ===== builders =====

func kv(k, v string) *aetherv1.EventBody {
	return &aetherv1.EventBody{Kind: &aetherv1.EventBody_KvSet{KvSet: &aetherv1.KeyValueSet{Key: k, Value: []byte(v)}}}
}

func enc(b *aetherv1.EventBody) []byte {
	out, err := proto.Marshal(b)
	if err != nil {
		panic(err)
	}
	return out
}

func entry(room string, seq uint64, epoch uint64, cid string, cseq uint64, body *aetherv1.EventBody) LogEntry {
	return LogEntry{
		Room: room, Seq: seq, Epoch: epoch, HasEpoch: true,
		Event: &aetherv1.Event{RoomSeq: seq, OriginClientId: cid, OriginClientSeq: cseq, Body: body},
	}
}

func st(pairs ...string) map[string][]byte {
	m := map[string][]byte{}
	for i := 0; i+1 < len(pairs); i += 2 {
		m[pairs[i]] = []byte(pairs[i+1])
	}
	return m
}

// recorder appends records for one client, filling the room and the event bodies from a log.
type recorder struct {
	c    history.Client
	room string
	logs map[string][]LogEntry
}

func newRec(name, room string, logs map[string][]LogEntry) *recorder {
	return &recorder{c: history.Client{Name: name}, room: room, logs: logs}
}

func (r *recorder) in(room string) *recorder { r.room = room; return r }

func (r *recorder) add(rec history.Record) *recorder {
	if rec.Room == "" && rec.Kind != history.Dial {
		rec.Room = r.room
	}
	r.c.Records = append(r.c.Records, rec)
	return r
}

func (r *recorder) dial() *recorder { return r.add(history.Record{Kind: history.Dial, Note: "gw"}) }
func (r *recorder) drop() *recorder { return r.add(history.Record{Kind: history.Drop}) }
func (r *recorder) join(from uint64) *recorder {
	return r.add(history.Record{Kind: history.Join, Seq: from})
}

func (r *recorder) joined(cid string, head uint64) *recorder {
	return r.add(history.Record{Kind: history.Joined, ClientID: cid, Head: head})
}

func (r *recorder) joinedSnap(cid string, head, snap uint64, state map[string][]byte) *recorder {
	return r.add(history.Record{Kind: history.Joined, ClientID: cid, Head: head, Snapshot: true, Seq: snap, State: state})
}

// event records receiving the log's event at seq.
func (r *recorder) event(seq uint64, applied bool) *recorder {
	for _, e := range r.logs[r.room] {
		if e.Seq == seq {
			return r.add(history.Record{
				Kind: history.Event, Seq: seq, Applied: applied,
				ClientID: e.Event.GetOriginClientId(), ClientSeq: e.Event.GetOriginClientSeq(),
				Body: enc(e.Event.GetBody()),
			})
		}
	}
	panic("no log entry at seq")
}

func (r *recorder) commit(cseq uint64, b *aetherv1.EventBody) *recorder {
	return r.add(history.Record{Kind: history.Commit, ClientSeq: cseq, Body: enc(b)})
}

func (r *recorder) confirm(cseq, seq uint64) *recorder {
	return r.add(history.Record{Kind: history.Confirm, ClientSeq: cseq, Seq: seq})
}

func (r *recorder) final(seq uint64, state map[string][]byte) *recorder {
	return r.add(history.Record{Kind: history.Final, Seq: seq, State: state})
}

// ===== the valid baseline =====

// baseline is a realistic, fully valid scenario: two rooms, an ownership takeover in r1 (epoch
// 1→2), a client that drops and resumes from its cursor and receives a duplicate replay, a client
// riding out a FROZEN/Nack(UNAVAILABLE)/LIVE re-home, a late joiner adopting a snapshot and later
// deep-resuming onto a second one, a client in two rooms, an unconfirmed commit that never became
// and a killed client excused as abandoned.
func baseline() Input {
	logs := map[string][]LogEntry{
		"r1": {
			entry("r1", 1, 1, "A", 1, kv("x", "1")),
			entry("r1", 2, 1, "B", 1, kv("y", "1")),
			entry("r1", 3, 2, "A", 2, kv("x", "2")),
			entry("r1", 4, 2, "B", 2, kv("z", "1")),
			entry("r1", 5, 2, "A", 3, kv("y", "3")),
		},
		"r2": {
			entry("r2", 1, 7, "D", 1, kv("a", "1")),
			entry("r2", 2, 7, "A", 1, kv("b", "2")),
		},
	}
	a := newRec("go-a", "r1", logs).
		dial().join(0).joinedSnap("A", 0, 0, nil).
		commit(1, kv("x", "1")).event(1, true).confirm(1, 1).
		event(2, true).
		commit(2, kv("x", "2")).drop().
		dial().join(2).joined("A", 2).
		add(history.Record{Kind: history.Resend, ClientSeq: 2}).
		event(3, true).confirm(2, 3).
		event(3, false). // duplicate replay after resume: received, not applied
		event(4, true).
		commit(3, kv("y", "3")).event(5, true).confirm(3, 5).
		final(5, st("x", "2", "y", "3", "z", "1")).
		in("r2").join(0).joinedSnap("A", 1, 1, st("a", "1")).
		commit(1, kv("b", "2")).event(2, true).confirm(1, 0).
		final(2, st("a", "1", "b", "2"))
	b := newRec("ts-b", "r1", logs).
		dial().join(0).joinedSnap("B", 0, 0, nil).
		event(1, true).
		commit(1, kv("y", "1")).event(2, true).confirm(1, 2).
		event(3, true).
		commit(2, kv("z", "1")).
		add(history.Record{Kind: history.Status, Live: false}).
		add(history.Record{Kind: history.Nack, ClientSeq: 2, Reason: "NACK_REASON_UNAVAILABLE"}).
		add(history.Record{Kind: history.Status, Live: true}).
		add(history.Record{Kind: history.Resend, ClientSeq: 2}).
		event(4, true).confirm(2, 4).
		event(5, true).
		final(5, st("x", "2", "y", "3", "z", "1"))
	c := newRec("old-c", "r1", logs).
		dial().join(0).joinedSnap("C", 3, 3, st("x", "2", "y", "1")).
		event(3, false).
		event(5, false).add(history.Record{Kind: history.Gap, Seq: 5, Head: 4}).drop(). // 4 went missing
		dial().join(3).joined("C", 5).event(4, true).event(5, true).
		final(5, st("x", "2", "y", "3", "z", "1"))
	d := newRec("go-d", "r2", logs).
		dial().join(0).joinedSnap("D", 0, 0, nil).
		commit(1, kv("a", "1")).event(1, true).confirm(1, 1).
		event(2, true).
		final(2, st("a", "1", "b", "2"))
	e := newRec("ts-e", "r2", logs).
		dial().join(0).joinedSnap("E", 0, 0, nil).event(1, true) // killed: never finishes
	return Input{
		Logs:    logs,
		Clients: []history.Client{a.c, b.c, c.c, d.c, e.c},
		NodeLogs: map[string][]byte{
			"n1": []byte("{\"level\":\"INFO\",\"msg\":\"claimed\",\"room\":\"r1\"}\n{\"level\":\"WARN\",\"msg\":\"lease lost\"}\n"),
			"n2": []byte("{\"level\":\"INFO\",\"msg\":\"claimed\",\"room\":\"r1\"}\n"),
		},
		Options: Options{Abandoned: map[string]bool{"ts-e": true}},
	}
}

func TestBaselineIsClean(t *testing.T) {
	in := baseline()
	rep := Check(in)
	if err := rep.Err(); err != nil {
		t.Fatalf("valid history reported violations:\n%v", err)
	}
	s := rep.Stats
	want := Stats{
		Rooms: 2, LogEntries: 7, Clients: 5,
		Applied: 16, Replays: 3, Confirms: 7, Unconfirmed: 0,
		Resumes: 2, FreshJoins: 6, Snapshots: 6,
		Dials: 7, Reconnects: 2, Gaps: 1,
		Nacks:  map[string]int{"NACK_REASON_UNAVAILABLE": 1},
		Epochs: 3, Takeovers: 1,
	}
	if !reflect.DeepEqual(s, want) {
		t.Fatalf("stats\n got %+v\nwant %+v", s, want)
	}
	if !strings.Contains(rep.String(), "ok: no violations") {
		t.Fatalf("String() of a clean report: %q", rep.String())
	}
}

// The report must be a pure function of the input: neither client order nor map iteration may
// reorder it, so a failing seed's report is byte-identical across re-runs.
func TestReportOrderIsStable(t *testing.T) {
	in := baseline()
	// Break several things at once so there is an order to get wrong.
	in.Logs["r1"][4].Epoch = 1
	in.Logs["r2"] = in.Logs["r2"][:1]
	in.NodeLogs["n2"] = []byte("panic: boom\n")
	want := Check(in).Err().Error()
	r := rand.New(rand.NewPCG(1, 2))
	for i := 0; i < 50; i++ {
		cl := slices.Clone(in.Clients)
		r.Shuffle(len(cl), func(i, j int) { cl[i], cl[j] = cl[j], cl[i] })
		in2 := in
		in2.Clients = cl
		if got := Check(in2).Err().Error(); got != want {
			t.Fatalf("report changed with client order:\n got %s\nwant %s", got, want)
		}
	}
}

// ===== negative tests: one per kind, each must report EXACTLY that kind =====

func single(room string, entries ...LogEntry) map[string][]LogEntry {
	return map[string][]LogEntry{room: entries}
}

func negativeCases() map[ViolationKind]func() Input {
	r := "r"
	two := func() map[string][]LogEntry {
		return single(r, entry(r, 1, 1, "A", 1, kv("k", "1")), entry(r, 2, 1, "A", 2, kv("k", "2")))
	}
	// clean2 is a single client that committed and fully observed the two-entry log.
	clean2 := func(logs map[string][]LogEntry) *recorder {
		return newRec("c", r, logs).dial().join(0).joinedSnap("A", 0, 0, nil).
			commit(1, kv("k", "1")).event(1, true).confirm(1, 1).
			commit(2, kv("k", "2")).event(2, true).confirm(2, 2)
	}
	return map[ViolationKind]func() Input{
		LogGap: func() Input {
			return Input{Logs: single(r, entry(r, 1, 1, "", 0, kv("k", "1")), entry(r, 3, 1, "", 0, kv("k", "3")))}
		},
		LogCorrupt: func() Input {
			logs := single(r, entry(r, 1, 1, "", 0, kv("k", "1")))
			logs[r][0].Event.RoomSeq = 9 // ev claims a different seq than its sort key
			return Input{Logs: logs}
		},
		DuplicateCommit: func() Input {
			// The same (client_id, client_seq) persisted twice — exactly-once broken. No client
			// history: the duplicate is visible in the log alone.
			return Input{Logs: single(r, entry(r, 1, 1, "X", 1, kv("k", "1")), entry(r, 2, 1, "X", 1, kv("k", "1")))}
		},
		UnsubmittedCommit: func() Input {
			logs := two()
			c := clean2(logs).final(2, st("k", "2"))
			// The client submitted client_seq 2 with a different body than the log holds.
			for i := range c.c.Records {
				if c.c.Records[i].Kind == history.Commit && c.c.Records[i].ClientSeq == 2 {
					c.c.Records[i].Body = enc(kv("k", "other"))
				}
			}
			return Input{Logs: logs, Clients: []history.Client{c.c}}
		},
		LostConfirmed: func() Input {
			logs := two()
			c := clean2(logs).confirm(3, 0).final(2, st("k", "2")) // confirmed a commit the log lacks
			return Input{Logs: logs, Clients: []history.Client{c.c}}
		},
		PhantomEvent: func() Input {
			logs := two()
			c := clean2(logs)
			c.add(history.Record{Kind: history.Event, Seq: 3, ClientID: "Z", ClientSeq: 1, Body: enc(kv("k", "3"))})
			c.final(2, st("k", "2"))
			return Input{Logs: logs, Clients: []history.Client{c.c}}
		},
		DivergentEvent: func() Input {
			logs := two()
			c := clean2(logs)
			// A not-applied replay of seq 1 whose body differs from the log: the server told this
			// client a different history than the log holds.
			c.add(history.Record{Kind: history.Event, Seq: 1, ClientID: "A", ClientSeq: 1, Body: enc(kv("k", "evil"))})
			c.final(2, st("k", "2"))
			return Input{Logs: logs, Clients: []history.Client{c.c}}
		},
		ReApplied: func() Input {
			logs := single(r, entry(r, 1, 1, "B", 1, kv("k", "1")), entry(r, 2, 1, "B", 2, kv("k", "1")))
			c := newRec("c", r, logs).dial().join(0).joinedSnap("A", 0, 0, nil).
				event(1, true).event(2, true).event(2, true). // applied seq 2 twice
				final(2, st("k", "1"))
			return Input{Logs: logs, Clients: []history.Client{c.c}}
		},
		OutOfOrder: func() Input {
			logs := single(r, entry(r, 1, 1, "B", 1, kv("k", "1")), entry(r, 2, 1, "B", 2, kv("j", "2")))
			c := newRec("c", r, logs).dial().join(0).joinedSnap("A", 0, 0, nil).
				event(2, true). // applied past a gap
				event(1, false).
				final(2, st("k", "1", "j", "2"))
			return Input{Logs: logs, Clients: []history.Client{c.c}}
		},
		NotCaughtUp: func() Input {
			logs := two()
			c := newRec("c", r, logs).dial().join(0).joinedSnap("B", 0, 0, nil).
				event(1, true).final(1, st("k", "1")) // quiet, but stopped at 1 of 2
			return Input{Logs: logs, Clients: []history.Client{c.c}}
		},
		Reload: func() Input {
			logs := two()
			c := newRec("c", r, logs).dial().join(0).joinedSnap("B", 0, 0, nil).
				event(1, true).drop().
				dial().join(0).joinedSnap("B", 2, 2, st("k", "2")). // from zero again: a reload
				final(2, st("k", "2"))
			return Input{Logs: logs, Clients: []history.Client{c.c}}
		},
		ClientIDChanged: func() Input {
			logs := two()
			c := newRec("c", r, logs).dial().join(0).joinedSnap("B", 0, 0, nil).
				event(1, true).drop().
				dial().join(1).joined("B2", 2). // the gateway re-derived a different id
				event(2, true).final(2, st("k", "2"))
			return Input{Logs: logs, Clients: []history.Client{c.c}}
		},
		EpochRegression: func() Input {
			return Input{Logs: single(r,
				entry(r, 1, 5, "", 0, kv("k", "1")),
				entry(r, 2, 6, "", 0, kv("k", "2")),
				entry(r, 3, 5, "", 0, kv("k", "3")), // the deposed owner (epoch 5) wrote after epoch 6
			)}
		},
		StateDivergence: func() Input {
			logs := two()
			c := clean2(logs).final(2, st("k", "1")) // claims head but holds the wrong value
			return Input{Logs: logs, Clients: []history.Client{c.c}}
		},
		SnapshotMismatch: func() Input {
			logs := two()
			c := newRec("c", r, logs).dial().join(0).joinedSnap("B", 2, 1, st("k", "wrong")).
				event(2, true).final(2, st("k", "2"))
			return Input{Logs: logs, Clients: []history.Client{c.c}}
		},
		NodeCrash: func() Input {
			return Input{NodeLogs: map[string][]byte{
				"n1": []byte("ok\n"),
				"n2": []byte("serving\nfatal error: concurrent map writes\n\ngoroutine 7 [running]:\n"),
			}}
		},
		MissingFinal: func() Input {
			logs := two()
			c := clean2(logs) // never reports its final state, and is not abandoned
			return Input{Logs: logs, Clients: []history.Client{c.c}}
		},
		NackedDurable: func() Input {
			logs := two()
			// client_seq 2 was refused on the merits (a refusal the scenario expects), yet the owner
			// persisted it anyway.
			c := newRec("c", r, logs).dial().join(0).joinedSnap("A", 0, 0, nil).
				commit(1, kv("k", "1")).event(1, true).confirm(1, 1).
				commit(2, kv("k", "2")).
				add(history.Record{Kind: history.Nack, ClientSeq: 2, Reason: "NACK_REASON_PERMISSION_DENIED"}).
				event(2, true).final(2, st("k", "2"))
			return Input{Logs: logs, Clients: []history.Client{c.c}, Options: Options{AllowNack: map[string]bool{"PERMISSION_DENIED": true}}}
		},
		DuplicateSeq: func() Input {
			// Two writers both won the append at room_seq 2.
			return Input{Logs: single(r, entry(r, 1, 1, "", 0, kv("k", "1")), entry(r, 2, 1, "", 0, kv("k", "2")), entry(r, 2, 1, "", 0, kv("k", "evil")))}
		},
		NeverJoined: func() Input {
			logs := two()
			logs["other"] = nil
			// The scenario put the client in r; it joined only "other" and finished cleanly there.
			c := newRec("c", "other", logs).dial().join(0).joinedSnap("A", 0, 0, nil).final(0, nil)
			return Input{Logs: logs, Clients: []history.Client{c.c}, Options: Options{ExpectRooms: map[string][]string{"c": {r}}}}
		},
		HarnessError: func() Input {
			logs := two()
			// A misspelt kind: skipping it would hide a terminal failure.
			c := clean2(logs).add(history.Record{Kind: "fatl", Code: "INTERNAL"}).final(2, st("k", "2"))
			return Input{Logs: logs, Clients: []history.Client{c.c}}
		},
		EpochShared: func() Input {
			a := entry(r, 1, 4, "", 0, kv("k", "1"))
			b := entry(r, 2, 4, "", 0, kv("k", "2"))
			a.Writer, b.Writer = "n1", "n2" // the same fencing epoch in two writers' hands
			return Input{Logs: single(r, a, b)}
		},
		TerminalError: func() Input {
			logs := two()
			c := clean2(logs).add(history.Record{Kind: history.Fatal, Code: "INVALID", Msg: "join rejected"}).final(2, st("k", "2"))
			return Input{Logs: logs, Clients: []history.Client{c.c}}
		},
		UnresolvedCommit: func() Input {
			logs := two()
			c := clean2(logs).commit(3, kv("k", "3")).final(2, st("k", "2")) // never answered
			return Input{Logs: logs, Clients: []history.Client{c.c}}
		},
		UnauthorizedDelivery: func() Input {
			logs := single("secret", entry("secret", 1, 1, "T", 1, kv("answer", "42")))
			c := newRec("c", "secret", logs).dial().join(0).
				add(history.Record{Kind: history.Error, Code: "PERMISSION_DENIED", Msg: "room not in token"}).
				event(1, false) // …and the room's data reached it anyway
			return Input{Logs: logs, Clients: []history.Client{c.c}}
		},
	}
}

func TestEachViolationKindIsDetectedAlone(t *testing.T) {
	cases := negativeCases()
	for _, k := range AllKinds {
		if cases[k] == nil {
			t.Errorf("no negative test for violation kind %q", k)
		}
	}
	for k, mk := range cases {
		t.Run(string(k), func(t *testing.T) {
			rep := Check(mk())
			if got := rep.Kinds(); !slices.Equal(got, []ViolationKind{k}) {
				t.Fatalf("got kinds %v, want exactly [%s]\n%v", got, k, rep.Err())
			}
			if rep.Err() == nil || !strings.Contains(rep.Err().Error(), string(k)) {
				t.Fatalf("Err() does not name %s: %v", k, rep.Err())
			}
		})
	}
}

// A commit both confirmed and terminally refused is a lie in one direction or the other, whether or
// not it is in the log; transient refusals (UNAVAILABLE, NOT_JOINED) are not refusals at all.
func TestNackVariants(t *testing.T) {
	logs := single("r", entry("r", 1, 1, "A", 1, kv("k", "1")))
	mk := func(reason string) Input {
		c := newRec("c", "r", logs).dial().join(0).joinedSnap("A", 0, 0, nil).
			commit(1, kv("k", "1")).
			add(history.Record{Kind: history.Nack, ClientSeq: 1, Reason: reason}).
			event(1, true).confirm(1, 1).final(1, st("k", "1"))
		return Input{Logs: logs, Clients: []history.Client{c.c}}
	}
	for _, reason := range []string{"NACK_REASON_UNAVAILABLE", "NOT_JOINED", "6", "5", ""} {
		if err := Check(mk(reason)).Err(); err != nil {
			t.Errorf("transient/unknown reason %q flagged: %v", reason, err)
		}
	}
	for _, reason := range []string{"NACK_REASON_INVALID", "PERMISSION_DENIED", "4", "OVERRIDDEN"} {
		in := mk(reason)
		in.AllowNack = map[string]bool{reason: true} // expected by the scenario: judged on durability alone
		rep := Check(in)
		if got := rep.Kinds(); !slices.Equal(got, []ViolationKind{NackedDurable}) {
			t.Errorf("terminal reason %q: got %v, want [nacked-durable]", reason, got)
		}
		if len(rep.Violations) != 2 { // durable AND confirmed
			t.Errorf("terminal reason %q: %d violations, want 2 (durable + confirmed)\n%v", reason, len(rep.Violations), rep.Err())
		}
	}
}

// A refused Join of a room never joined is fine when nothing leaks, and so is a refusal the
// scenario asks for (Options.Denied) that a later admission (fresh token) lifts.
func TestDeniedRoomIsNotAViolationByItself(t *testing.T) {
	logs := single("r", entry("r", 1, 1, "T", 1, kv("k", "1")), entry("r", 2, 1, "T", 2, kv("k", "2")))
	denied := newRec("denied", "r", logs).dial().join(0).
		add(history.Record{Kind: history.Error, Code: "PERMISSION_DENIED"}).
		final(0, nil) // its driver still reports a final; it is not a member, so not "behind"
	readmitted := newRec("readmitted", "r", logs).dial().join(0).joinedSnap("B", 0, 0, nil).event(1, true).
		add(history.Record{Kind: history.Drop, Note: "4401 token expired"}).
		dial().join(1).add(history.Record{Kind: history.Error, Code: "PERMISSION_DENIED"}).
		dial().join(1).joined("B", 2).event(2, true).final(2, st("k", "2"))
	in := Input{
		Logs: logs, Clients: []history.Client{denied.c, readmitted.c},
		Options: Options{Denied: map[ClientRoom]bool{{"readmitted", "r"}: true}},
	}
	if err := Check(in).Err(); err != nil {
		t.Fatal(err)
	}
}

// The five guarantees of WORST-CASES.md, each broken by one hand-built history: the checker must
// flag exactly that invariant and no other. If any of these ever passes clean, the chaos suite
// could be green while the system loses, doubles, reorders, splits or strands state.
func TestEachInvariantCanFail(t *testing.T) {
	r := "r"
	cases := map[string]func() Input{
		"I1 a lost ack": func() Input {
			// The client saw its commit confirmed; the durable log never got it.
			c := newRec("c", r, nil).dial().join(0).joinedSnap("A", 0, 0, nil).
				commit(1, kv("k", "1")).confirm(1, 0).final(0, nil)
			return Input{Clients: []history.Client{c.c}}
		},
		"I2 a double apply": func() Input {
			logs := single(r, entry(r, 1, 1, "B", 1, kv("n", "1")))
			c := newRec("c", r, logs).dial().join(0).joinedSnap("A", 0, 0, nil).
				event(1, true).drop().dial().join(1).joined("A", 1).
				event(1, true). // the resume replay folded in a second time
				final(1, st("n", "1"))
			return Input{Logs: logs, Clients: []history.Client{c.c}}
		},
		"I3 a swapped order": func() Input {
			logs := single(r, entry(r, 1, 1, "B", 1, kv("a", "1")), entry(r, 2, 1, "B", 2, kv("b", "2")))
			ok := newRec("ok", r, logs).dial().join(0).joinedSnap("A", 0, 0, nil).
				event(1, true).event(2, true).final(2, st("a", "1", "b", "2"))
			// This client was told seq 1 and seq 2 the other way round.
			swapped := newRec("swapped", r, logs).dial().join(0).joinedSnap("C", 0, 0, nil)
			swapped.add(history.Record{Kind: history.Event, Seq: 1, Applied: true, ClientID: "B", ClientSeq: 2, Body: enc(kv("b", "2"))})
			swapped.add(history.Record{Kind: history.Event, Seq: 2, Applied: true, ClientID: "B", ClientSeq: 1, Body: enc(kv("a", "1"))})
			swapped.final(2, st("a", "1", "b", "2"))
			return Input{Logs: logs, Clients: []history.Client{ok.c, swapped.c}}
		},
		"I4 two epochs interleaved": func() Input {
			return Input{Logs: single(r,
				entry(r, 1, 1, "", 0, kv("k", "1")),
				entry(r, 2, 2, "", 0, kv("k", "2")), // the new owner…
				entry(r, 3, 1, "", 0, kv("k", "3")), // …and the deposed one, still writing
				entry(r, 4, 2, "", 0, kv("k", "4")),
			)}
		},
		"I5 a client stuck behind": func() Input {
			logs := single(r, entry(r, 1, 1, "B", 1, kv("k", "1")), entry(r, 2, 1, "B", 2, kv("k", "2")))
			c := newRec("c", r, logs).dial().join(0).joinedSnap("A", 0, 0, nil).
				event(1, true).final(1, st("k", "1"))
			return Input{Logs: logs, Clients: []history.Client{c.c}}
		},
	}
	for name, mk := range cases {
		t.Run(name, func(t *testing.T) {
			want := strings.Fields(name)[0]
			rep := Check(mk())
			if got := rep.Invariants(); !slices.Equal(got, []string{want}) {
				t.Fatalf("broke %v, want exactly [%s]\n%v", got, want, rep.Err())
			}
		})
	}
}

func TestEveryKindMapsToAnInvariant(t *testing.T) {
	for _, k := range AllKinds {
		if k.Invariant() == "?" {
			t.Errorf("%s maps to no invariant", k)
		}
	}
}

// An owner writes its token on every row, and tokens start at 1 (#118): a row without one, or with 0, is a
// violation unless the scenario runs a build that predates that.
func TestMissingEpochIsAViolationByDefault(t *testing.T) {
	e := entry("r", 1, 0, "", 0, kv("k", "1"))
	e.HasEpoch = false
	in := Input{Logs: single("r", e)}
	if got := Check(in).Kinds(); !slices.Equal(got, []ViolationKind{EpochRegression}) {
		t.Fatalf("got %v, want [epoch-regression]", got)
	}
	in.AllowMissingEpoch = true
	if err := Check(in).Err(); err != nil {
		t.Fatalf("AllowMissingEpoch: %v", err)
	}
	in = Input{Logs: single("r", entry("r", 1, 0, "", 0, kv("k", "1")))}
	if got := Check(in).Kinds(); !slices.Equal(got, []ViolationKind{EpochRegression}) {
		t.Fatalf("epoch 0: got %v, want [epoch-regression]", got)
	}
	in.AllowMissingEpoch = true
	if err := Check(in).Err(); err != nil {
		t.Fatalf("epoch 0 with AllowMissingEpoch: %v", err)
	}
}

// The flavours of reload: resuming below the cursor, claiming a cursor never reached, and being sent back to
// a snapshot, older than the cursor or not.
func TestReloadVariants(t *testing.T) {
	logs := single("r", entry("r", 1, 1, "B", 1, kv("k", "1")), entry("r", 2, 1, "B", 2, kv("k", "2")))
	base := func() *recorder {
		return newRec("c", "r", logs).dial().join(0).joinedSnap("A", 0, 0, nil).event(1, true).event(2, true).drop().dial()
	}
	for name, c := range map[string]*recorder{
		"resume below cursor": base().join(1).joined("A", 2).event(2, false).final(2, st("k", "2")),
		"cursor ahead":        base().join(5).joined("A", 2).final(2, st("k", "2")),
		"snapshot, no events": base().join(2).joinedSnap("A", 2, 2, st("k", "2")).final(2, st("k", "2")),
		"snapshot rewind":     base().join(2).joinedSnap("A", 2, 1, st("k", "1")).event(2, true).final(2, st("k", "2")),
	} {
		t.Run(name, func(t *testing.T) {
			rep := Check(Input{Logs: logs, Clients: []history.Client{c.c}})
			if !slices.Contains(rep.Kinds(), Reload) {
				t.Fatalf("got %v, want reload\n%v", rep.Kinds(), rep.Err())
			}
		})
	}
}

// ===== mutation tests: one corruption of the valid baseline → the matching violation =====

func cloneInput(in Input) Input {
	out := in
	out.Logs = map[string][]LogEntry{}
	for room, es := range in.Logs {
		cp := make([]LogEntry, len(es))
		for i, e := range es {
			cp[i] = e
			if e.Event != nil {
				cp[i].Event = proto.Clone(e.Event).(*aetherv1.Event)
			}
		}
		out.Logs[room] = cp
	}
	out.Clients = make([]history.Client, len(in.Clients))
	for i, c := range in.Clients {
		recs := make([]history.Record, len(c.Records))
		for j, r := range c.Records {
			r.Body = bytes.Clone(r.Body)
			if r.State != nil {
				r.State = maps.Clone(r.State)
			}
			r.RoomState = bytes.Clone(r.RoomState)
			recs[j] = r
		}
		out.Clients[i] = history.Client{Name: c.Name, Records: recs}
	}
	out.NodeLogs = maps.Clone(in.NodeLogs)
	out.Abandoned = maps.Clone(in.Abandoned)
	return out
}

func clientNamed(in *Input, name string) *history.Client {
	for i := range in.Clients {
		if in.Clients[i].Name == name {
			return &in.Clients[i]
		}
	}
	panic("no client " + name)
}

// findRec returns the index of the n-th (0-based) record matching pred.
func findRec(c *history.Client, n int, pred func(history.Record) bool) int {
	for i, r := range c.Records {
		if pred(r) {
			if n == 0 {
				return i
			}
			n--
		}
	}
	panic("no matching record")
}

func isEvent(seq uint64) func(history.Record) bool {
	return func(r history.Record) bool { return r.Kind == history.Event && r.Seq == seq && r.Room == "r1" }
}

func TestMutationsAreCaught(t *testing.T) {
	cases := []struct {
		name   string
		want   ViolationKind
		mutate func(in *Input)
	}{
		{"drop a log entry", LogGap, func(in *Input) {
			in.Logs["r1"] = slices.Delete(in.Logs["r1"], 2, 3)
		}},
		{"corrupt a log row", LogCorrupt, func(in *Input) {
			in.Logs["r1"][1].Event, in.Logs["r1"][1].Problem = nil, "ev does not decode"
		}},
		{"persist a commit twice", DuplicateCommit, func(in *Input) {
			dup := entry("r1", 6, 2, "B", 1, kv("y", "1"))
			in.Logs["r1"] = append(in.Logs["r1"], dup)
		}},
		{"misattribute a commit", UnsubmittedCommit, func(in *Input) {
			in.Logs["r2"][1].Event.OriginClientSeq = 7
		}},
		{"confirm a commit the log lacks", LostConfirmed, func(in *Input) {
			d := clientNamed(in, "go-d")
			d.Records = slices.Insert(d.Records, len(d.Records)-1, history.Record{Kind: history.Confirm, Room: "r2", ClientSeq: 9})
		}},
		{"confirm at the wrong seq", LostConfirmed, func(in *Input) {
			a := clientNamed(in, "go-a")
			i := findRec(a, 0, func(r history.Record) bool { return r.Kind == history.Confirm && r.ClientSeq == 2 })
			a.Records[i].Seq = 4
		}},
		{"lose a confirmed write", LostConfirmed, func(in *Input) {
			in.Logs["r2"] = in.Logs["r2"][:1] // A's confirmed r2 commit never reached the log
		}},
		{"receive an event beyond head", PhantomEvent, func(in *Input) {
			a := clientNamed(in, "go-a")
			i := findRec(a, 0, isEvent(5))
			ph := a.Records[i]
			ph.Seq, ph.Applied = 6, false
			a.Records = slices.Insert(a.Records, i+1, ph)
		}},
		{"flip a body byte in the log", DivergentEvent, func(in *Input) {
			in.Logs["r1"][3].Event.Body = kv("z", "X")
		}},
		{"receive a different origin", DivergentEvent, func(in *Input) {
			b := clientNamed(in, "ts-b")
			b.Records[findRec(b, 0, isEvent(2))].ClientSeq = 5
		}},
		{"swap two applied events", OutOfOrder, func(in *Input) {
			a := clientNamed(in, "go-a")
			i, j := findRec(a, 0, isEvent(4)), findRec(a, 0, isEvent(5))
			a.Records[i], a.Records[j] = a.Records[j], a.Records[i]
		}},
		{"apply a duplicate replay", ReApplied, func(in *Input) {
			a := clientNamed(in, "go-a")
			a.Records[findRec(a, 1, isEvent(3))].Applied = true
		}},
		{"stop short of head", NotCaughtUp, func(in *Input) {
			c := clientNamed(in, "old-c")
			i := findRec(c, 1, isEvent(5)) // the applied one, after the deep resume
			c.Records = slices.Delete(c.Records, i, i+1)
			f := &c.Records[len(c.Records)-1]
			f.Seq, f.State = 4, st("x", "2", "y", "1", "z", "1")
		}},
		{"rejoin from zero", Reload, func(in *Input) {
			a := clientNamed(in, "go-a")
			i := findRec(a, 0, func(r history.Record) bool { return r.Kind == history.Join && r.Seq == 2 })
			a.Records[i].Seq = 0
		}},
		{"rewind via snapshot", Reload, func(in *Input) {
			c := clientNamed(in, "old-c")
			i := findRec(c, 1, func(r history.Record) bool { return r.Kind == history.Joined })
			c.Records[i].Snapshot, c.Records[i].Seq, c.Records[i].State = true, 2, st("x", "1", "y", "1")
		}},
		{"change client_id on reconnect", ClientIDChanged, func(in *Input) {
			c := clientNamed(in, "old-c")
			c.Records[findRec(c, 1, func(r history.Record) bool { return r.Kind == history.Joined })].ClientID = "C2"
		}},
		{"two owners interleave", EpochRegression, func(in *Input) {
			in.Logs["r1"][4].Epoch = 1
		}},
		{"write a row around the fence", EpochRegression, func(in *Input) {
			in.Logs["r2"][0].HasEpoch = false
		}},
		{"two writers win one seq", DuplicateSeq, func(in *Input) {
			in.Logs["r1"] = slices.Insert(in.Logs["r1"], 2, entry("r1", 2, 1, "B", 1, kv("y", "1")))
		}},
		{"a client never gets into its room", NeverJoined, func(in *Input) {
			in.ExpectRooms = map[string][]string{"go-d": {"r2", "r1"}}
		}},
		{"a driver writes a kind the checker does not know", HarnessError, func(in *Input) {
			d := clientNamed(in, "go-d")
			d.Records = slices.Insert(d.Records, 1, history.Record{Kind: "rejoin", Room: "r2"})
		}},
		{"a member is locked out of a resume", TerminalError, func(in *Input) {
			a := clientNamed(in, "go-a")
			i := findRec(a, 0, func(r history.Record) bool { return r.Kind == history.Join && r.Seq == 2 })
			a.Records = slices.Insert(a.Records, i+1, history.Record{Kind: history.Error, Room: "r1", Code: "PERMISSION_DENIED"})
		}},
		{"a write is refused unexpectedly", TerminalError, func(in *Input) {
			d := clientNamed(in, "go-d")
			d.Records = slices.Insert(d.Records, len(d.Records)-1,
				history.Record{Kind: history.Commit, Room: "r2", ClientSeq: 2, Body: enc(kv("a", "9"))},
				history.Record{Kind: history.Nack, Room: "r2", ClientSeq: 2, Reason: "NACK_REASON_RATE_LIMITED"})
		}},
		{"end in a different state", StateDivergence, func(in *Input) {
			d := clientNamed(in, "go-d")
			d.Records[len(d.Records)-1].State = st("a", "9", "b", "2")
		}},
		{"adopt a wrong snapshot", SnapshotMismatch, func(in *Input) {
			c := clientNamed(in, "old-c")
			c.Records[findRec(c, 0, func(r history.Record) bool { return r.Kind == history.Joined })].State = st("x", "1")
		}},
		{"a node panics", NodeCrash, func(in *Input) {
			in.NodeLogs["n2"] = append(in.NodeLogs["n2"], "panic: runtime error: index out of range\n"...)
		}},
		{"a node races", NodeCrash, func(in *Input) {
			in.NodeLogs["n1"] = append(in.NodeLogs["n1"], "==================\nWARNING: DATA RACE\n"...)
		}},
		{"two writers share an epoch", EpochShared, func(in *Input) {
			for i, w := range []string{"n1", "n1", "n2", "n2", "n3"} {
				in.Logs["r1"][i].Writer = w
			}
		}},
		{"a client gives up on a commit", TerminalError, func(in *Input) {
			d := clientNamed(in, "go-d")
			d.Records = slices.Insert(d.Records, len(d.Records)-1,
				history.Record{Kind: history.Commit, Room: "r2", ClientSeq: 2, Body: enc(kv("a", "9"))},
				history.Record{Kind: history.Unconfirmed, Room: "r2", ClientSeq: 2})
		}},
		{"a client stops recovering", TerminalError, func(in *Input) {
			b := clientNamed(in, "ts-b")
			b.Records = slices.Insert(b.Records, len(b.Records)-1, history.Record{Kind: history.Fatal, Room: "r1", Code: "INVALID"})
		}},
		{"a commit is swallowed", UnresolvedCommit, func(in *Input) {
			d := clientNamed(in, "go-d")
			d.Records = slices.Insert(d.Records, len(d.Records)-1,
				history.Record{Kind: history.Commit, Room: "r2", ClientSeq: 2, Body: enc(kv("a", "9"))})
		}},
		{"persist a refused commit", NackedDurable, func(in *Input) {
			b := clientNamed(in, "ts-b")
			b.Records[findRec(b, 0, func(r history.Record) bool { return r.Kind == history.Nack })].Reason = "NACK_REASON_RATE_LIMITED"
		}},
		{"leak a denied room", UnauthorizedDelivery, func(in *Input) {
			e := clientNamed(in, "ts-e")
			i := findRec(e, 0, func(r history.Record) bool { return r.Kind == history.Joined })
			e.Records[i] = history.Record{Kind: history.Error, Room: "r2", Code: "PERMISSION_DENIED"}
		}},
		{"a driver vanishes", MissingFinal, func(in *Input) {
			b := clientNamed(in, "ts-b")
			b.Records = b.Records[:len(b.Records)-1]
		}},
		{"an abandoned client is no longer excused", MissingFinal, func(in *Input) {
			in.Abandoned = nil
		}},
	}
	covered := map[ViolationKind]bool{}
	for _, tc := range cases {
		covered[tc.want] = true
		t.Run(tc.name, func(t *testing.T) {
			in := cloneInput(baseline())
			if err := Check(in).Err(); err != nil {
				t.Fatalf("baseline clone not clean: %v", err)
			}
			tc.mutate(&in)
			rep := Check(in)
			if !slices.Contains(rep.Kinds(), tc.want) {
				t.Fatalf("mutation %q not caught as %s; got %v\n%v", tc.name, tc.want, rep.Kinds(), rep.Err())
			}
			t.Logf("caught as %v", rep.Kinds())
		})
	}
	for _, k := range AllKinds {
		if !covered[k] {
			t.Errorf("no mutation exercises %q", k)
		}
	}
}

func TestFoldIsLastWriteWins(t *testing.T) {
	entries := []LogEntry{
		entry("r", 2, 1, "", 0, kv("k", "2")),
		entry("r", 1, 1, "", 0, kv("k", "1")),
		entry("r", 3, 1, "", 0, kv("j", "")),
		{Room: "r", Seq: 0},                            // META: ignored
		entry("r", 4, 1, "", 0, &aetherv1.EventBody{}), // a body of another (future) kind: ignored
	}
	if d := stateDiff(FoldLog(entries, 99).GetEntries(), st("k", "2", "j", "")); d != "" {
		t.Fatal(d)
	}
	if d := stateDiff(FoldLog(entries, 1).GetEntries(), st("k", "1")); d != "" {
		t.Fatal(d)
	}
	// An empty value is present; an absent key is not.
	if stateDiff(st("j", ""), map[string][]byte{}) == "" {
		t.Fatal("empty-valued key must differ from an absent key")
	}
	if stateDiff(map[string][]byte{"j": nil}, st("j", "")) != "" {
		t.Fatal("nil and empty values must be equal")
	}
}

// Several detection sites report the same kind. Each one gets its own case here, recognized by its
// detail text, so that deleting any single site fails a test. A sweep that disabled every `c.add`
// one at a time found these sites had no test of their own.
func TestEveryDetectionSiteFires(t *testing.T) {
	r := "r"
	ok := func(seq uint64) LogEntry { return entry(r, seq, 1, "", 0, kv("k", strconv.FormatUint(seq, 10))) }
	abandoned := Options{Abandoned: map[string]bool{"c": true}}
	cases := []struct {
		name   string
		in     func() Input
		want   []ViolationKind // the exact set reported
		kind   ViolationKind   // the site under test…
		detail string          // …recognized by its detail
	}{
		{"a room_seq stored twice", func() Input {
			return Input{Logs: single(r, ok(1), ok(2), ok(2))}
		}, []ViolationKind{DuplicateSeq}, DuplicateSeq, "written twice"},
		{"a room_seq stored twice with different events", func() Input {
			dup := ok(2)
			dup.Event.Body = kv("k", "evil")
			return Input{Logs: single(r, ok(1), ok(2), dup)}
		}, []ViolationKind{DuplicateSeq}, DuplicateSeq, "different events"},
		{"final claims head, last event received but not applied", func() Input {
			logs := single(r, ok(1), ok(2), ok(3))
			c := newRec("c", r, logs).dial().join(0).joinedSnap("A", 0, 0, nil).
				event(1, true).event(2, true).event(3, false). // seq 3 never applied…
				final(3, st("k", "3"))                         // …yet the final claims head and its state
			return Input{Logs: logs, Clients: []history.Client{c.c}}
		}, []ViolationKind{NotCaughtUp}, NotCaughtUp, "applied up to 2"},
		{"a second, stale final", func() Input {
			logs := single(r, ok(1), ok(2))
			c := newRec("c", r, logs).dial().join(0).joinedSnap("A", 0, 0, nil).
				event(1, true).event(2, true).final(2, st("k", "2")).final(1, st("k", "1"))
			return Input{Logs: logs, Clients: []history.Client{c.c}}
		}, []ViolationKind{NotCaughtUp}, NotCaughtUp, "final reports cursor 1"},
		{"an earlier final with the wrong state", func() Input {
			logs := single(r, ok(1), ok(2))
			c := newRec("c", r, logs).dial().join(0).joinedSnap("A", 0, 0, nil).
				event(1, true).final(1, st("k", "9")).event(2, true).final(2, st("k", "2"))
			return Input{Logs: logs, Clients: []history.Client{c.c}}
		}, []ViolationKind{StateDivergence}, StateDivergence, "folded to 1"},
		{"a log body the harness reducer cannot fold", func() Input {
			e := ok(1)
			if err := proto.Unmarshal([]byte{0x9a, 0x06, 0x02, 0x08, 0x01}, e.Event.Body); err != nil { // field 99
				panic(err)
			}
			return Input{Logs: single(r, e)}
		}, []ViolationKind{HarnessError}, HarnessError, "cannot fold"},
		{"a room-scoped record without its room", func() Input {
			logs := single(r, ok(1))
			c := newRec("c", r, logs).dial().join(0).joinedSnap("A", 0, 0, nil).event(1, true).final(1, st("k", "1"))
			c.c.Records = append(c.c.Records, history.Record{Kind: history.Unconfirmed, ClientSeq: 9})
			return Input{Logs: logs, Clients: []history.Client{c.c}}
		}, []ViolationKind{HarnessError}, HarnessError, "has no room"},
		{"a room-less fatal", func() Input {
			logs := single(r, ok(1))
			c := newRec("c", r, logs).dial().join(0).joinedSnap("A", 0, 0, nil).event(1, true).final(1, st("k", "1"))
			c.c.Records = append(c.c.Records, history.Record{Kind: history.Fatal, Code: "INTERNAL", Msg: "sdk closed"})
			return Input{Logs: logs, Clients: []history.Client{c.c}}
		}, []ViolationKind{TerminalError}, TerminalError, "sdk closed"},
		{"an ephemeral of a refused room", func() Input {
			c := newRec("c", r, nil).dial().join(0).
				add(history.Record{Kind: history.Error, Code: "PERMISSION_DENIED"}).
				add(history.Record{Kind: history.Ephemeral, ClientID: "T"})
			return Input{Clients: []history.Client{c.c}}
		}, []ViolationKind{UnauthorizedDelivery}, UnauthorizedDelivery, "ephemeral"},
		{"a row filed under another room", func() Input {
			e := ok(1)
			e.Room = "elsewhere"
			return Input{Logs: single(r, e)}
		}, []ViolationKind{LogCorrupt}, LogCorrupt, "row room_id"},
		{"a row with no ev and no reader problem", func() Input {
			return Input{Logs: single(r, LogEntry{Room: r, Seq: 1, Epoch: 1, HasEpoch: true})}
		}, []ViolationKind{LogCorrupt}, LogCorrupt, "ev missing"},
		{"ev names another room", func() Input {
			e := ok(1)
			e.Event.RoomId = "elsewhere"
			return Input{Logs: single(r, e)}
		}, []ViolationKind{LogCorrupt}, LogCorrupt, "ev.room_id"},
		{"a history with no room records", func() Input {
			c := newRec("c", r, nil).dial().dial()
			return Input{Clients: []history.Client{c.c}}
		}, []ViolationKind{MissingFinal}, MissingFinal, "no room records"},
		{"Joined advertises a head the log lacks", func() Input {
			logs := single(r, ok(1), ok(2))
			c := newRec("c", r, logs).dial().join(0).joinedSnap("A", 0, 0, nil).event(1, true).drop().
				dial().join(1).joined("A", 7).event(2, true).final(2, st("k", "2"))
			return Input{Logs: logs, Clients: []history.Client{c.c}}
		}, []ViolationKind{PhantomEvent}, PhantomEvent, "current_seq 7"},
		{"a snapshot beyond the durable head", func() Input {
			logs := single(r, ok(1), ok(2))
			c := newRec("c", r, logs).dial().join(0).joinedSnap("A", 2, 3, st("k", "2"))
			return Input{Logs: logs, Clients: []history.Client{c.c}, Options: abandoned}
		}, []ViolationKind{SnapshotMismatch}, SnapshotMismatch, "beyond the durable head"},
		{"an event in a room with no log", func() Input {
			c := newRec("c", "ghost", nil).dial().join(0).joinedSnap("A", 0, 0, nil).
				add(history.Record{Kind: history.Event, Seq: 1, ClientID: "Z", ClientSeq: 1, Body: enc(kv("k", "1"))})
			return Input{Clients: []history.Client{c.c}, Options: abandoned}
		}, []ViolationKind{PhantomEvent}, PhantomEvent, "no durable log"},
		{"an event at a corrupt row", func() Input {
			logs := single(r, LogEntry{Room: r, Seq: 1, Epoch: 1, HasEpoch: true, Problem: "ev does not decode"}, ok(2))
			c := newRec("c", r, logs).dial().join(0).joinedSnap("A", 0, 0, nil).
				add(history.Record{Kind: history.Event, Seq: 1, ClientID: "Z", ClientSeq: 1, Body: enc(kv("k", "1"))})
			return Input{Logs: logs, Clients: []history.Client{c.c}, Options: abandoned}
		}, []ViolationKind{LogCorrupt, PhantomEvent}, PhantomEvent, "does not have"},
		{"a write routed to a room its client never wrote in", func() Input {
			// A commits (A,1) in r1; the gateway also appends it to r2, where A is a member and
			// submitted nothing.
			logs := map[string][]LogEntry{
				"r1": {entry("r1", 1, 1, "A", 1, kv("k", "1"))},
				"r2": {entry("r2", 1, 1, "A", 1, kv("k", "1"))},
			}
			c := newRec("c", "r1", logs).dial().join(0).joinedSnap("A", 0, 0, nil).
				commit(1, kv("k", "1")).event(1, true).confirm(1, 1).final(1, st("k", "1")).
				in("r2").join(0).joinedSnap("A", 0, 0, nil).event(1, true).final(1, st("k", "1"))
			return Input{Logs: logs, Clients: []history.Client{c.c}}
		}, []ViolationKind{UnsubmittedCommit}, UnsubmittedCommit, "never submitted"},
		{"Joined advertises a head one past the log", func() Input {
			logs := single(r, ok(1), ok(2))
			c := newRec("c", r, logs).dial().join(0).joinedSnap("A", 0, 0, nil).event(1, true).drop().
				dial().join(1).joined("A", 3).event(2, true).final(2, st("k", "2"))
			return Input{Logs: logs, Clients: []history.Client{c.c}}
		}, []ViolationKind{PhantomEvent}, PhantomEvent, "current_seq 3"},
		{"a duplicate room_seq is one violation, not a divergent fold", func() Input {
			logs := single(r, entry(r, 1, 1, "X", 1, kv("x", "1")), entry(r, 1, 1, "Y", 1, kv("y", "1")))
			c := newRec("c", r, logs).dial().join(0).joinedSnap("C", 0, 0, nil).event(1, true).final(1, st("x", "1"))
			return Input{Logs: logs, Clients: []history.Client{c.c}}
		}, []ViolationKind{DuplicateSeq}, DuplicateSeq, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rep := Check(tc.in())
			if !slices.Equal(rep.Kinds(), tc.want) {
				t.Fatalf("got kinds %v, want exactly %v\n%v", rep.Kinds(), tc.want, rep.Err())
			}
			for _, v := range rep.Violations {
				if v.Kind == tc.kind && strings.Contains(v.Detail, tc.detail) {
					return
				}
			}
			t.Fatalf("no %s violation mentions %q:\n%v", tc.kind, tc.detail, rep.Err())
		})
	}
}
