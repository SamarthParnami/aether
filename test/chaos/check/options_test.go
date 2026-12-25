package check

import (
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/SamarthParnami/aether/test/chaos/history"
)

// kindsOf returns the violation kinds of a check, for compact assertions.
func kindsOf(in Input) ([]ViolationKind, Report) {
	rep := Check(in)
	return rep.Kinds(), rep
}

// A gateway that refuses a member's resume must not pass: the client was admitted, dropped, and
// its resume was refused PERMISSION_DENIED (the review's repro). Excused only if the scenario
// refuses it on purpose (Denied), the client is Abandoned, or it was never admitted.
func TestLockedOutMemberIsATerminalError(t *testing.T) {
	logs := single("r", entry("r", 1, 1, "A", 1, kv("a", "1")), entry("r", 2, 1, "A", 2, kv("b", "2")))
	lockedOut := func() history.Client {
		return newRec("Q", "r", logs).dial().join(0).joinedSnap("Q", 0, 0, nil).event(1, true).
			commit(1, kv("zz", "1")).drop().dial().join(1).
			add(history.Record{Kind: history.Error, Code: "PERMISSION_DENIED", Msg: "gateway bug"}).c
	}
	got, rep := kindsOf(Input{Logs: logs, Clients: []history.Client{lockedOut()}})
	if !slices.Contains(got, TerminalError) {
		t.Fatalf("a member locked out of its resume passed: %v\n%v", got, rep.Err())
	}
	// Still a member: what it failed to finish is reported too, not swept under the refusal.
	for _, k := range []ViolationKind{MissingFinal} {
		if !slices.Contains(got, k) {
			t.Errorf("locked-out member not judged as a member: no %s in %v", k, got)
		}
	}
	for name, opts := range map[string]Options{
		"refused on purpose": {Denied: map[ClientRoom]bool{{"Q", "r"}: true}},
		"abandoned":          {Abandoned: map[string]bool{"Q": true}},
	} {
		if err := Check(Input{Logs: logs, Clients: []history.Client{lockedOut()}, Options: opts}).Err(); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	// Denied names one room: the same refusal in another room is still a lock-out.
	opts := Options{Denied: map[ClientRoom]bool{{"Q", "elsewhere"}: true}}
	if got, rep := kindsOf(Input{Logs: logs, Clients: []history.Client{lockedOut()}, Options: opts}); !slices.Contains(got, TerminalError) {
		t.Errorf("Denied for another room excused this one: %v\n%v", got, rep.Err())
	}
	// Never admitted: the authorization check doing its job.
	never := newRec("N", "r", logs).dial().join(0).add(history.Record{Kind: history.Error, Code: "PERMISSION_DENIED"})
	if err := Check(Input{Logs: logs, Clients: []history.Client{never.c}}).Err(); err != nil {
		t.Errorf("a refusal of a room never joined: %v", err)
	}
	// Admitted after all (the grant arrived): from its Joined on it is a member like any other and
	// is judged to the end — here it stopped at 0 of 2.
	late := newRec("L", "r", logs).dial().join(0).add(history.Record{Kind: history.Error, Code: "PERMISSION_DENIED"}).
		drop().dial().join(0).joinedSnap("L", 0, 0, nil).final(0, nil)
	if got, rep := kindsOf(Input{Logs: logs, Clients: []history.Client{late.c}}); !slices.Equal(got, []ViolationKind{NotCaughtUp}) {
		t.Errorf("a client admitted after a refusal was not judged as a member: %v\n%v", got, rep.Err())
	}
}

// A system that refuses every write must not pass because each refusal "resolves" its commit
// (the review's repro: RATE_LIMITED and UNSPECIFIED). Expected reasons are allowed by name.
func TestUnexpectedTerminalNackIsATerminalError(t *testing.T) {
	mk := func(reasons ...string) Input {
		c := newRec("B", "r", nil).dial().join(0).joinedSnap("B", 0, 0, nil)
		for i, reason := range reasons {
			c.commit(uint64(i+1), kv("k", "v")).add(history.Record{Kind: history.Nack, ClientSeq: uint64(i + 1), Reason: reason})
		}
		c.final(0, nil)
		return Input{Logs: map[string][]LogEntry{"r": nil}, Clients: []history.Client{c.c}}
	}
	for _, reason := range []string{"NACK_REASON_RATE_LIMITED", "0", "NACK_REASON_UNSPECIFIED", "RATE_LIMITED", "4", "SOMETHING_NEW"} {
		if got, rep := kindsOf(mk(reason)); !slices.Equal(got, []ViolationKind{TerminalError}) {
			t.Errorf("Nack %q: got %v, want [terminal-error]\n%v", reason, got, rep.Err())
		}
	}
	// Transient Nacks (UNAVAILABLE, unrecorded) leave their commits unresolved, terminal ones do not.
	rep := Check(mk("NACK_REASON_RATE_LIMITED", "0", "NACK_REASON_UNAVAILABLE", "NACK_REASON_RATE_LIMITED", ""))
	count := map[ViolationKind]int{}
	for _, v := range rep.Violations {
		count[v.Kind]++
	}
	if !maps.Equal(count, map[ViolationKind]int{TerminalError: 3, UnresolvedCommit: 2}) {
		t.Errorf("violations %v, want 3 terminal-error (one per terminal Nack) and 2 unresolved-commit\n%v", count, rep.Err())
	}
	want := map[string]int{"NACK_REASON_RATE_LIMITED": 2, "NACK_REASON_UNSPECIFIED": 1, "NACK_REASON_UNAVAILABLE": 1, "": 1}
	if !maps.Equal(rep.Stats.Nacks, want) {
		t.Errorf("Stats.Nacks = %v, want %v", rep.Stats.Nacks, want)
	}
	if !strings.Contains(rep.String(), "nack[NACK_REASON_RATE_LIMITED]=2") {
		t.Errorf("String() does not show the Nack counts: %s", rep.String())
	}
	// A rate-limit scenario expects RATE_LIMITED: allowed under any spelling, and nothing else is.
	for _, spelling := range []string{"RATE_LIMITED", "NACK_REASON_RATE_LIMITED", "4"} {
		in := mk("NACK_REASON_RATE_LIMITED", "4")
		in.AllowNack = map[string]bool{spelling: true}
		if err := Check(in).Err(); err != nil {
			t.Errorf("AllowNack %q: %v", spelling, err)
		}
		in = mk("NACK_REASON_RATE_LIMITED", "0")
		in.AllowNack = map[string]bool{spelling: true}
		if got := Check(in).Kinds(); !slices.Equal(got, []ViolationKind{TerminalError}) {
			t.Errorf("AllowNack %q also excused UNSPECIFIED: %v", spelling, got)
		}
	}
	// The same history from an Abandoned client is excused.
	in := mk("NACK_REASON_RATE_LIMITED")
	in.Abandoned = map[string]bool{"B": true}
	if err := Check(in).Err(); err != nil {
		t.Errorf("abandoned: %v", err)
	}
}

// W25: a member of r sends a commit for a room its token does not permit and is refused. The
// refused room is not one it belongs to (nothing to finish there), and the refusal needs no
// AllowNack; but if the write leaked into that room's log, it is still caught.
func TestCommitToAForbiddenRoom(t *testing.T) {
	mk := func(leak bool) Input {
		logs := single("r", entry("r", 1, 1, "A", 1, kv("k", "1")))
		if leak {
			logs["forbidden"] = []LogEntry{entry("forbidden", 1, 1, "A", 1, kv("k", "v"))}
		}
		c := newRec("go-a", "r", logs).dial().join(0).joinedSnap("A", 0, 0, nil).
			in("forbidden").commit(1, kv("k", "v")).
			add(history.Record{Kind: history.Nack, ClientSeq: 1, Reason: "NACK_REASON_PERMISSION_DENIED"}).
			in("r").commit(1, kv("k", "1")).event(1, true).confirm(1, 1).final(1, st("k", "1"))
		return Input{Logs: logs, Clients: []history.Client{c.c}}
	}
	if err := Check(mk(false)).Err(); err != nil {
		t.Fatalf("W25 history rejected: %v", err)
	}
	if got, rep := kindsOf(mk(true)); !slices.Contains(got, NackedDurable) {
		t.Fatalf("a refused write in the forbidden room's log passed: %v\n%v", got, rep.Err())
	}
	// A PERMISSION_DENIED Nack in a room it WAS admitted to is a refusal the scenario must expect.
	logs := single("r", entry("r", 1, 1, "A", 1, kv("k", "1")))
	c := newRec("go-a", "r", logs).dial().join(0).joinedSnap("A", 0, 0, nil).
		commit(1, kv("k", "1")).event(1, true).confirm(1, 1).
		commit(2, kv("slide", "x")).add(history.Record{Kind: history.Nack, ClientSeq: 2, Reason: "PERMISSION_DENIED"}).
		final(1, st("k", "1"))
	if got := Check(Input{Logs: logs, Clients: []history.Client{c.c}}).Kinds(); !slices.Equal(got, []ViolationKind{TerminalError}) {
		t.Fatalf("an unexpected policy refusal in a joined room: got %v, want [terminal-error]", got)
	}
}

// A crash printed after a line longer than any scanner buffer is still found, and so is one on a
// last line without a newline.
func TestNodeLogsHaveNoLineLimit(t *testing.T) {
	big := strings.Repeat("x", 17<<20)
	for name, log := range map[string]string{
		"after a 17 MiB line": "start\n" + big + "\npanic: boom\ngoroutine 1 [running]:\n",
		"in a 17 MiB line":    "start\n" + big + "panic: boom" + big + "\n",
		"no final newline":    "start\nfatal error: concurrent map writes",
	} {
		rep := Check(Input{NodeLogs: map[string][]byte{"n1": []byte(log)}})
		if !slices.Equal(rep.Kinds(), []ViolationKind{NodeCrash}) {
			t.Errorf("%s: got %v, want [node-crash]", name, rep.Kinds())
			continue
		}
		if d := rep.Violations[0].Detail; len(d) > 1024 {
			t.Errorf("%s: violation quotes %d bytes of log", name, len(d))
		}
	}
}

// I4 as the log can show it: epochs never decrease along the log. Two writers holding the SAME
// epoch leave a log indistinguishable from one writer's unless rows carry the optional `writer`
// attribute, which the log store does not write — so without it this is NOT detectable, and a
// scenario that relies on epoch-shared must assert Stats.WriterRows > 0.
func TestEpochSharedNeedsTheWriterAttribute(t *testing.T) {
	rows := func(writers ...string) []LogEntry {
		var out []LogEntry
		for i, w := range writers {
			e := entry("r", uint64(i+1), 3, "", 0, kv("a", "1"))
			e.Writer = w
			out = append(out, e)
		}
		return out
	}
	rep := Check(Input{Logs: single("r", rows("", "", "")...)})
	if rep.Err() != nil || rep.Stats.WriterRows != 0 {
		t.Fatalf("without writers: %v, writer rows %d", rep.Err(), rep.Stats.WriterRows)
	}
	rep = Check(Input{Logs: single("r", rows("n1", "n2", "n1")...)})
	if !slices.Equal(rep.Kinds(), []ViolationKind{EpochShared}) || rep.Stats.WriterRows != 3 {
		t.Fatalf("with writers: %v, writer rows %d", rep.Kinds(), rep.Stats.WriterRows)
	}
}

// Takeovers counts new owners' first writes: rows whose epoch is above every earlier row's.
func TestTakeoversCountNewOwners(t *testing.T) {
	for _, tc := range []struct {
		epochs          []uint64
		nEpochs, takes  int
		wantRegressions bool
	}{
		{[]uint64{1, 1, 2, 2, 3}, 3, 2, false},
		{[]uint64{1, 2, 1, 2}, 2, 1, true},
		{[]uint64{5, 5}, 1, 0, false},
		{[]uint64{0, 4}, 2, 1, false},
		// A row of an epoch lower than an earlier one is a regression, never a new owner.
		{[]uint64{2, 1}, 2, 0, true},
		{[]uint64{1, 3, 2}, 3, 1, true},
	} {
		var log []LogEntry
		for i, ep := range tc.epochs {
			log = append(log, entry("r", uint64(i+1), ep, "", 0, kv("a", "1")))
		}
		rep := Check(Input{Logs: single("r", log...)})
		if rep.Stats.Epochs != tc.nEpochs || rep.Stats.Takeovers != tc.takes {
			t.Errorf("%v: epochs=%d takeovers=%d, want %d/%d", tc.epochs, rep.Stats.Epochs, rep.Stats.Takeovers, tc.nEpochs, tc.takes)
		}
		if got := slices.Contains(rep.Kinds(), EpochRegression); got != tc.wantRegressions {
			t.Errorf("%v: epoch-regression=%v", tc.epochs, got)
		}
	}
}

// Options and inputs the checker cannot honour are reported, never silently ignored.
func TestHarnessInputIsChecked(t *testing.T) {
	logs := single("r", entry("r", 1, 1, "A", 1, kv("k", "1")))
	ok := func(name string) history.Client {
		return newRec(name, "r", logs).dial().join(0).joinedSnap("A", 0, 0, nil).
			commit(1, kv("k", "1")).event(1, true).confirm(1, 1).final(1, st("k", "1")).c
	}
	for name, in := range map[string]Input{
		"two histories, one name": {Clients: []history.Client{ok("c"), ok("c")}},
		"Abandoned typo":          {Clients: []history.Client{ok("c")}, Options: Options{Abandoned: map[string]bool{"cc": true}}},
		"ExpectRooms typo":        {Clients: []history.Client{ok("c")}, Options: Options{ExpectRooms: map[string][]string{"cc": {"r"}}}},
		"Denied typo":             {Clients: []history.Client{ok("c")}, Options: Options{Denied: map[ClientRoom]bool{{"cc", "r"}: true}}},
		"AllowNack not a reason":  {Clients: []history.Client{ok("c")}, Options: Options{AllowNack: map[string]bool{"RATE_LIMTED": true}}},
		"AllowNack transient":     {Clients: []history.Client{ok("c")}, Options: Options{AllowNack: map[string]bool{"UNAVAILABLE": true}}},
	} {
		in.Logs = logs
		if got := Check(in).Kinds(); !slices.Equal(got, []ViolationKind{HarnessError}) {
			t.Errorf("%s: got %v, want [harness]", name, got)
		}
	}
	if err := Check(Input{Logs: logs, Clients: []history.Client{ok("c")}, Options: Options{
		Abandoned: map[string]bool{"c": false}, ExpectRooms: map[string][]string{"c": {"r"}}, AllowNack: map[string]bool{"INVALID": true},
	}}).Err(); err != nil {
		t.Errorf("well-formed options: %v", err)
	}
}

// StrictAttribution: every row's writer must be a recorded client, including rows with no origin.
func TestStrictAttribution(t *testing.T) {
	logs := single("r", entry("r", 1, 1, "A", 1, kv("k", "1")), entry("r", 2, 1, "", 0, kv("k", "2")), entry("r", 3, 1, "ZZ", 1, kv("k", "3")))
	c := newRec("c", "r", logs).dial().join(0).joinedSnap("A", 0, 0, nil).
		commit(1, kv("k", "1")).event(1, true).confirm(1, 1).event(2, true).event(3, true).final(3, st("k", "3"))
	in := Input{Logs: logs, Clients: []history.Client{c.c}}
	if err := Check(in).Err(); err != nil {
		t.Fatalf("lenient: %v", err)
	}
	in.StrictAttribution = true
	rep := Check(in)
	var seqs []uint64
	for _, v := range rep.Violations {
		if v.Kind != UnsubmittedCommit {
			t.Fatalf("unexpected %v", v)
		}
		seqs = append(seqs, v.Seq)
	}
	if !slices.Equal(seqs, []uint64{2, 3}) {
		t.Fatalf("strict attribution flagged %v, want [2 3]\n%v", seqs, rep.Err())
	}
}
