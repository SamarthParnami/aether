// Package check judges a chaos scenario after the fact: it compares every client's recorded
// history against the room logs read straight out of DynamoDB (the only truth), and scans the node
// logs for crashes and races.
//
// The guarantees it asserts are the backbone's load-bearing invariants, phrased as observations:
//
//   - the log is room_seq 1..N with no gaps, every seq written once and every row decodes
//     (log-gap, duplicate-seq, log-corrupt). So it has to be whole: an owner shortens the log of a room
//     once it has three snapshots, which is after some 300 events, and a longer scenario than that is
//     reported as a log-gap;
//   - each (client_id, client_seq) is in a room's log at most once (duplicate-commit), and a client
//     never finds in the log a commit attributed to it that it did not submit (unsubmitted-commit);
//   - every commit a client saw confirmed is in the log (lost-confirmed), and none it saw refused
//     with a terminal Nack is (nacked-durable); a terminal Nack the scenario did not expect is itself
//     a terminal error the app sees (terminal-error);
//   - every event a client received is the log's event at that room_seq (phantom-event,
//     divergent-event), so everyone sees the same order;
//   - each client applies room_seq strictly cursor+1 — never twice, never past a gap (re-applied,
//     out-of-order) — and ends at the log head with the log's folded state (not-caught-up,
//     state-divergence);
//   - a client recovers by resuming from its cursor, never by reloading from zero, rewinding, or being
//     sent back to a snapshot (reload), keeps one client_id across reconnects (client-id-changed), and any snapshot it
//     adopts is the log's state at that seq (snapshot-mismatch);
//   - every row carries its writer's fencing epoch, and epochs never go backwards along a room's
//     log (epoch-regression). That is all of I4 the log alone can show: two writers holding the SAME
//     epoch leave a log indistinguishable from one writer's, so epoch-shared is detectable only
//     when rows carry the optional `writer` attribute (which the log store does not write today);
//     a deposed same-epoch owner that fans out an unpersisted event still shows up as
//     divergent-event at the clients;
//   - a client refused a room (Error PERMISSION_DENIED to its Join) receives none of that room's
//     events until it is admitted by a Joined (unauthorized-delivery); a client refused a room it
//     had already been admitted to is a legitimate member locked out (terminal-error) unless the
//     scenario refuses it on purpose ([Options.Denied]);
//   - no node panicked, hit a fatal runtime error or a data race (node-crash), and every client
//     joined the rooms it was meant to (never-joined) and finished its run (missing-final);
//   - nobody is judged on a removal: that a person whom a RemovalSet removes commits and receives nothing
//     after it is for the scenario that removes somebody to check. There is none yet;
//   - the input itself is well-formed (harness): no unknown record kind, no options naming a
//     client that does not exist, no log body the harness reducer cannot fold. A checker that
//     skipped what it cannot read would pass what it never judged.
//
// Every violation kind has a negative test that feeds a crafted broken history and expects exactly
// that kind: a checker that cannot fail proves nothing.
package check

import (
	"bytes"
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/test/chaos/history"
	"github.com/SamarthParnami/aether/test/chaos/reducer"
)

// LogEntry is one durable log row.
type LogEntry struct {
	Room string
	// Seq is the row's sort key, room_seq.
	Seq uint64
	// Epoch is the writer's fencing epoch (the `epoch` attribute); meaningful only if HasEpoch.
	Epoch    uint64
	HasEpoch bool
	// Writer names the node that wrote the row (the optional `writer` attribute; "" = unknown).
	// When known, one epoch must belong to one writer.
	Writer string
	// Event is the decoded `ev`; nil when it is missing or undecodable (see Problem).
	Event *aetherv1.Event
	// Problem says why the row is corrupt, as found by the reader ("" = fine).
	Problem string
}

// ViolationKind classifies a [Violation].
type ViolationKind string

// Violation kinds.
const (
	LogGap               ViolationKind = "log-gap"
	LogCorrupt           ViolationKind = "log-corrupt"
	DuplicateSeq         ViolationKind = "duplicate-seq"
	DuplicateCommit      ViolationKind = "duplicate-commit"
	UnsubmittedCommit    ViolationKind = "unsubmitted-commit"
	LostConfirmed        ViolationKind = "lost-confirmed"
	NackedDurable        ViolationKind = "nacked-durable"
	PhantomEvent         ViolationKind = "phantom-event"
	DivergentEvent       ViolationKind = "divergent-event"
	ReApplied            ViolationKind = "re-applied"
	OutOfOrder           ViolationKind = "out-of-order"
	NotCaughtUp          ViolationKind = "not-caught-up"
	Reload               ViolationKind = "reload"
	ClientIDChanged      ViolationKind = "client-id-changed"
	EpochRegression      ViolationKind = "epoch-regression"
	EpochShared          ViolationKind = "epoch-shared"
	TerminalError        ViolationKind = "terminal-error"
	UnresolvedCommit     ViolationKind = "unresolved-commit"
	StateDivergence      ViolationKind = "state-divergence"
	SnapshotMismatch     ViolationKind = "snapshot-mismatch"
	NodeCrash            ViolationKind = "node-crash"
	MissingFinal         ViolationKind = "missing-final"
	UnauthorizedDelivery ViolationKind = "unauthorized-delivery"
	NeverJoined          ViolationKind = "never-joined"
	HarnessError         ViolationKind = "harness"
)

// AllKinds lists every violation kind (for coverage checks in tests and the scenario table).
var AllKinds = []ViolationKind{
	LogGap, LogCorrupt, DuplicateSeq, DuplicateCommit, UnsubmittedCommit, LostConfirmed, NackedDurable,
	PhantomEvent, DivergentEvent, ReApplied, OutOfOrder, NotCaughtUp, Reload, ClientIDChanged,
	EpochRegression, EpochShared, StateDivergence, SnapshotMismatch, TerminalError, UnresolvedCommit,
	NodeCrash, MissingFinal, UnauthorizedDelivery, NeverJoined, HarnessError,
}

// Invariant names the guarantee (WORST-CASES.md) a violation kind breaks: I1 no confirmed event
// lost · I2 nothing applied twice · I3 the same order for everyone · I4 no two owners writing ·
// I5 every client catches up without a reload or terminal error. AUTH and NODE are outside the five:
// a room's data reaching a principal refused it, and a node crashing or racing. HARNESS is the
// checker refusing to judge input it cannot read.
func (k ViolationKind) Invariant() string {
	switch k {
	case LostConfirmed, LogGap, LogCorrupt:
		return "I1"
	case DuplicateCommit, ReApplied, NackedDurable, UnsubmittedCommit:
		return "I2"
	case DivergentEvent, OutOfOrder, PhantomEvent:
		return "I3"
	case EpochRegression, EpochShared, DuplicateSeq:
		return "I4"
	case NotCaughtUp, StateDivergence, SnapshotMismatch, Reload, ClientIDChanged, MissingFinal, TerminalError,
		UnresolvedCommit, NeverJoined:
		return "I5"
	case UnauthorizedDelivery:
		return "AUTH"
	case NodeCrash:
		return "NODE"
	case HarnessError:
		return "HARNESS"
	}
	return "?"
}

// Violation is one broken guarantee.
type Violation struct {
	Kind   ViolationKind
	Room   string
	Client string
	Node   string
	Seq    uint64
	Detail string
}

func (v Violation) String() string {
	var b strings.Builder
	b.WriteString(v.Kind.Invariant() + " " + string(v.Kind))
	for _, f := range [][2]string{{"room", v.Room}, {"client", v.Client}, {"node", v.Node}} {
		if f[1] != "" {
			fmt.Fprintf(&b, " %s=%s", f[0], f[1])
		}
	}
	if v.Seq != 0 {
		fmt.Fprintf(&b, " seq=%d", v.Seq)
	}
	if v.Detail != "" {
		b.WriteString(": " + v.Detail)
	}
	return b.String()
}

// Options tune what the checker demands. The zero value is the strictest setting except for
// StrictAttribution; every excuse must be spelled out by the scenario.
type Options struct {
	// AllowMissingEpoch accepts log rows without an `epoch` attribute, or with epoch 0. By default such
	// a row is a violation (epoch-regression): an owner writes with the token of its lease (#118), which
	// starts at 1, so a row without one was written around the fence. Set it only for a build that
	// predates #118. There epoch-regression cannot fire and Takeovers stays 0, and I4 shows only as
	// duplicate-seq or as divergent/phantom events.
	AllowMissingEpoch bool
	// Abandoned names clients expected not to finish normally — deliberately killed and never
	// brought back, or refused on purpose (a forged sign-in): they are excused from finishing
	// (missing-final), catching up, joining (never-joined) and terminal errors, but everything they
	// observed is checked.
	Abandoned map[string]bool
	// Denied names the (client, room) pairs the scenario refuses on purpose AFTER admitting them —
	// access revoked mid-session, a deliberately stale token on a resume. Otherwise a client that
	// was admitted to a room and is later refused it (Error PERMISSION_DENIED) is a terminal error:
	// a gateway that wrongly refuses every resume must not pass. A refusal of a room the client was
	// never admitted to needs no entry: that is the authorization check working.
	Denied map[ClientRoom]bool
	// AllowNack lists the terminal Nack reasons the scenario expects (e.g. "RATE_LIMITED" in a
	// rate-limit scenario, "PERMISSION_DENIED" in a role-policy one), by enum name with or without
	// the NACK_REASON_ prefix, or by number. Any other terminal Nack is a terminal error: a write the
	// app saw fail. A PERMISSION_DENIED to a commit for a room the client was never admitted to
	// needs no entry.
	AllowNack map[string]bool
	// ExpectRooms names, per client, the rooms it must have been admitted to (received a Joined).
	// A client that never got into one is a violation (never-joined), so a driver pointed at the
	// wrong room cannot pass by finishing cleanly somewhere else. A REAL scenario should set it for
	// every client: without it, a gateway that wrongly refuses a member's FIRST Join (Error
	// PERMISSION_DENIED, no Final) is judged clean unless the driver also records a room Fatal.
	ExpectRooms map[string][]string
	// StrictAttribution makes every log row's origin_client_id one that a recorded client was
	// given in a Joined: a row from an unknown writer is a violation (unsubmitted-commit). Use it
	// when every client of the scenario is recorded.
	StrictAttribution bool
}

// ClientRoom is one client (by history name) in one room.
type ClientRoom struct{ Client, Room string }

// Input is everything a scenario produced.
type Input struct {
	// Logs is each room's durable log (the META row excluded), as read by [DynamoReader.All].
	Logs map[string][]LogEntry
	// Clients is every client driver's history.
	Clients []history.Client
	// NodeLogs is each node's captured stdout+stderr, keyed by node name.
	NodeLogs map[string][]byte
	Options
}

// Stats counts what a scenario exercised. Scenarios assert on these ("teeth") so that a run which
// accidentally injected no faults, resumed nobody and confirmed nothing cannot pass as green.
type Stats struct {
	Rooms, LogEntries, Clients int
	// Applied counts events clients applied; Replays events they received but did not apply.
	Applied, Replays      int
	Confirms, Unconfirmed int
	// Resumes counts Joins with from_seq > 0; FreshJoins Joins from zero.
	Resumes, FreshJoins int
	// Snapshots counts snapshots clients adopted.
	Snapshots int
	// Dials counts transport connect attempts; Reconnects those after each client's first.
	Dials, Reconnects int
	// Gaps counts room_seq gaps clients detected.
	Gaps int
	// Nacks counts the Nacks clients received, by canonical reason (the NackReason enum name; an
	// unrecognized reason under itself, an unrecorded one under ""), transient ones included.
	Nacks map[string]int
	// Epochs is the number of distinct writer epochs summed over rooms. Takeovers counts the rows
	// whose epoch is higher than every earlier row's in the room: each is a new owner's first write
	// (a regression back to an old epoch is epoch-regression, not a takeover).
	Epochs, Takeovers int
	// WriterRows counts rows carrying the optional `writer` attribute: epoch-shared can fire only
	// when this is > 0.
	WriterRows int
}

// Report is the checker's verdict.
type Report struct {
	Violations []Violation
	Stats      Stats
}

// maxListed bounds how many violations Err spells out.
const maxListed = 20

// Err is nil iff there are no violations.
func (r Report) Err() error {
	if len(r.Violations) == 0 {
		return nil
	}
	var b strings.Builder
	fmt.Fprintf(&b, "check: %d violation(s):", len(r.Violations))
	for i, v := range r.Violations {
		if i == maxListed {
			fmt.Fprintf(&b, "\n  … and %d more", len(r.Violations)-maxListed)
			break
		}
		b.WriteString("\n  - " + v.String())
	}
	return fmt.Errorf("%s", b.String())
}

// Invariants returns the distinct invariants broken (see [ViolationKind.Invariant]), sorted.
func (r Report) Invariants() []string {
	var out []string
	for _, v := range r.Violations {
		if inv := v.Kind.Invariant(); !slices.Contains(out, inv) {
			out = append(out, inv)
		}
	}
	slices.Sort(out)
	return out
}

// Kinds returns the distinct violation kinds found, sorted.
func (r Report) Kinds() []ViolationKind {
	var ks []ViolationKind
	for _, v := range r.Violations {
		if !slices.Contains(ks, v.Kind) {
			ks = append(ks, v.Kind)
		}
	}
	slices.Sort(ks)
	return ks
}

func (r Report) String() string {
	s := r.Stats
	head := fmt.Sprintf("rooms=%d entries=%d clients=%d applied=%d replays=%d confirms=%d unconfirmed=%d "+
		"resumes=%d fresh=%d snapshots=%d dials=%d reconnects=%d gaps=%d epochs=%d takeovers=%d writer-rows=%d",
		s.Rooms, s.LogEntries, s.Clients, s.Applied, s.Replays, s.Confirms, s.Unconfirmed,
		s.Resumes, s.FreshJoins, s.Snapshots, s.Dials, s.Reconnects, s.Gaps, s.Epochs, s.Takeovers, s.WriterRows)
	for _, r := range slices.Sorted(maps.Keys(s.Nacks)) {
		head += fmt.Sprintf(" nack[%s]=%d", cmp.Or(r, "?"), s.Nacks[r])
	}
	if err := r.Err(); err != nil {
		return head + "\n" + err.Error()
	}
	return head + "\nok: no violations"
}

// Check judges a scenario. It never stops at the first violation: the full list (sorted by room,
// client, seq, kind) is what makes a failing seed diagnosable, and its order is stable per seed.
func Check(in Input) Report {
	c := &checker{rooms: map[string]*roomLog{}, opts: in.Options, allowNack: map[string]bool{}}
	c.stats.Clients = len(in.Clients)
	c.stats.Nacks = map[string]int{}
	c.checkInput(in)
	for room, entries := range in.Logs {
		c.rooms[room] = c.indexLog(room, entries)
	}
	c.stats.Rooms = len(c.rooms)

	submitted := submittedCommits(in.Clients)
	known := map[string]bool{}
	for _, cl := range in.Clients {
		for _, r := range cl.Records {
			if r.Kind == history.Joined && r.ClientID != "" {
				known[r.ClientID] = true
			}
		}
	}
	for _, rl := range c.rooms {
		c.checkAttribution(rl, submitted, known)
	}
	for _, cl := range in.Clients {
		c.checkClient(cl)
	}
	c.checkNodes(in.NodeLogs)

	slices.SortStableFunc(c.out, func(a, b Violation) int {
		return cmp.Or(cmp.Compare(a.Room, b.Room), cmp.Compare(a.Client, b.Client),
			cmp.Compare(a.Node, b.Node), cmp.Compare(a.Seq, b.Seq), cmp.Compare(a.Kind, b.Kind),
			cmp.Compare(a.Detail, b.Detail))
	})
	return Report{Violations: c.out, Stats: c.stats}
}

type commitKey struct {
	clientID  string
	clientSeq uint64
}

// roomLog is one room's log, indexed.
type roomLog struct {
	room    string
	entries []LogEntry                     // sorted by Seq, valid or not
	bySeq   map[uint64]*aetherv1.Event     // decodable rows only
	head    uint64                         // highest room_seq present (0 = empty)
	commits map[commitKey][]uint64         // (origin_client_id, origin_client_seq) → seqs
	folds   map[uint64]*aetherv1.RoomState // memoized fold(upTo)
}

type checker struct {
	rooms     map[string]*roomLog
	opts      Options
	allowNack map[string]bool // canonical NackReason names the scenario expects
	out       []Violation
	stats     Stats
}

func (c *checker) add(v Violation) { c.out = append(c.out, v) }

// checkInput flags input the checker cannot judge as given: two clients under one name (their
// records would be judged as one client's), and options naming clients or reasons that do not
// exist (a typo in Abandoned would silently excuse nobody — or, worse, the wrong client).
func (c *checker) checkInput(in Input) {
	names := map[string]bool{}
	for _, cl := range in.Clients {
		if names[cl.Name] {
			c.add(Violation{Kind: HarnessError, Client: cl.Name, Detail: "two client histories share this name"})
		}
		names[cl.Name] = true
	}
	unknown := func(opt, name string) {
		if !names[name] {
			c.add(Violation{Kind: HarnessError, Client: name, Detail: opt + " names a client with no history"})
		}
	}
	for _, n := range slices.Sorted(maps.Keys(in.Abandoned)) {
		unknown("Abandoned", n)
	}
	for _, n := range slices.Sorted(maps.Keys(in.ExpectRooms)) {
		unknown("ExpectRooms", n)
	}
	for _, cr := range slices.SortedFunc(maps.Keys(in.Denied), func(a, b ClientRoom) int {
		return cmp.Or(cmp.Compare(a.Client, b.Client), cmp.Compare(a.Room, b.Room))
	}) {
		unknown("Denied", cr.Client)
	}
	for _, r := range slices.Sorted(maps.Keys(in.AllowNack)) {
		canon, terminal := terminalNack(r)
		if _, known := aetherv1.NackReason_value[canon]; !known || !terminal {
			c.add(Violation{Kind: HarnessError, Detail: fmt.Sprintf("AllowNack %q is not a terminal NackReason", r)})
			continue
		}
		c.allowNack[canon] = in.AllowNack[r]
	}
}

func (c *checker) indexLog(room string, entries []LogEntry) *roomLog {
	rl := &roomLog{
		room:    room,
		bySeq:   map[uint64]*aetherv1.Event{},
		commits: map[commitKey][]uint64{},
		folds:   map[uint64]*aetherv1.RoomState{},
	}
	for _, e := range entries {
		if e.Seq != 0 { // room_seq 0 is the META row, never an event
			rl.entries = append(rl.entries, e)
		}
	}
	slices.SortStableFunc(rl.entries, func(a, b LogEntry) int { return cmp.Compare(a.Seq, b.Seq) })
	c.stats.LogEntries += len(rl.entries)

	next := uint64(1)
	var lastEpoch uint64
	hadEpoch := false
	epochs := map[uint64]bool{}
	epochWriter := map[uint64]string{} // epoch → its first writer
	reported := map[string]bool{}      // "epoch/writer" intrusions already flagged
	scratch := reducer.Empty()         // the running fold, to find bodies the reducer cannot fold
	for i, e := range rl.entries {
		v := Violation{Room: room, Seq: e.Seq}
		switch {
		case e.Seq < next: // only possible as a repeated seq: rows are sorted
			// Two rows at one room_seq: two writers both won the conditional append (I4). Only the
			// first is indexed and folded, so the rest of the log is still judged once.
			detail := "room_seq written twice"
			if prev := rl.entries[i-1]; !proto.Equal(prev.Event, e.Event) {
				detail += ", with different events"
			}
			c.add(withKind(v, DuplicateSeq, detail))
			continue
		case e.Seq > next:
			c.add(withKind(Violation{Room: room, Seq: next}, LogGap,
				fmt.Sprintf("room_seq %d..%d missing (next present is %d)", next, e.Seq-1, e.Seq)))
		}
		next = e.Seq + 1
		rl.head = e.Seq

		if e.Room != "" && e.Room != room {
			c.add(withKind(v, LogCorrupt, fmt.Sprintf("row room_id %q under room %q", e.Room, room)))
		}
		switch {
		case e.Problem != "":
			c.add(withKind(v, LogCorrupt, e.Problem))
		case e.Event == nil:
			c.add(withKind(v, LogCorrupt, "ev missing or undecodable"))
		}
		if ev := e.Event; ev != nil {
			if ev.GetRoomSeq() != e.Seq {
				c.add(withKind(v, LogCorrupt, fmt.Sprintf("ev.room_seq=%d stored at room_seq %d", ev.GetRoomSeq(), e.Seq)))
			}
			// The owner's reducer leaves room_id empty in stored events; only a contradiction counts.
			if ev.GetRoomId() != "" && ev.GetRoomId() != room {
				c.add(withKind(v, LogCorrupt, fmt.Sprintf("ev.room_id=%q stored under room %q", ev.GetRoomId(), room)))
			}
			rl.bySeq[e.Seq] = ev
			if err := reducer.Fold(scratch, ev.GetBody()); err != nil {
				c.add(withKind(v, HarnessError, "the harness reducer cannot fold this event: "+err.Error()))
			}
			if cid := ev.GetOriginClientId(); cid != "" {
				k := commitKey{cid, ev.GetOriginClientSeq()}
				if prev := rl.commits[k]; len(prev) > 0 {
					c.add(withKind(v, DuplicateCommit, fmt.Sprintf("(client_id=%s, client_seq=%d) already at room_seq %d",
						cid, k.clientSeq, prev[0])))
				}
				rl.commits[k] = append(rl.commits[k], e.Seq)
			}
		}

		switch {
		case e.HasEpoch && (e.Epoch != 0 || c.opts.AllowMissingEpoch):
			if hadEpoch && e.Epoch < lastEpoch {
				c.add(withKind(v, EpochRegression, fmt.Sprintf("epoch %d written after epoch %d: two owners interleaved writes",
					e.Epoch, lastEpoch)))
			}
			if hadEpoch && e.Epoch > lastEpoch {
				c.stats.Takeovers++
			}
			if !hadEpoch || e.Epoch > lastEpoch {
				lastEpoch = e.Epoch
			}
			hadEpoch = true
			epochs[e.Epoch] = true
			if e.Writer != "" {
				c.stats.WriterRows++
				first, ok := epochWriter[e.Epoch]
				key := fmt.Sprintf("%d/%s", e.Epoch, e.Writer)
				switch {
				case !ok:
					epochWriter[e.Epoch] = e.Writer
				case first != e.Writer && !reported[key]:
					reported[key] = true
					c.add(withKind(v, EpochShared, fmt.Sprintf("epoch %d written by %s here and by %s before: two writers hold one fencing epoch",
						e.Epoch, e.Writer, first)))
				}
			}
		case !c.opts.AllowMissingEpoch && e.Problem == "": // a corrupt row is already reported
			c.add(withKind(v, EpochRegression, "row has no epoch: written around the fence (set AllowMissingEpoch only for a pre-#118 build)"))
		}
	}
	c.stats.Epochs += len(epochs)
	return rl
}

func withKind(v Violation, k ViolationKind, detail string) Violation {
	v.Kind, v.Detail = k, detail
	return v
}

// fold returns the log's materialized state after applying room_seq 1..upTo. Results are
// memoized and built from the nearest lower memoized state, so many clients ending at the same
// head (or snapshots at nearby seqs) cost one pass over the log. Callers must not mutate it.
func (rl *roomLog) fold(upTo uint64) *aetherv1.RoomState {
	if s, ok := rl.folds[upTo]; ok {
		return s
	}
	var base *aetherv1.RoomState
	var from uint64
	for seq, s := range rl.folds {
		if seq < upTo && (base == nil || seq > from) {
			base, from = s, seq
		}
	}
	state := reducer.Clone(base)
	prev := from
	for _, e := range rl.entries {
		// ≤ from is already in base; == prev is a second row at the seq just folded (duplicate-seq,
		// reported by indexLog): only the first row at a seq is folded, as only it is indexed.
		if e.Seq <= prev {
			continue
		}
		if e.Seq > upTo {
			break
		}
		prev = e.Seq
		if e.Event != nil {
			_ = reducer.Fold(state, e.Event.GetBody()) // an unfoldable body is reported by indexLog
		}
	}
	rl.folds[upTo] = state
	return state
}

// FoldLog returns the state after applying entries with room_seq ≤ upTo, in room_seq order, with
// the harness's copy of the room reducer (package reducer, pinned to the golden vectors).
func FoldLog(entries []LogEntry, upTo uint64) *aetherv1.RoomState {
	rl := &roomLog{folds: map[uint64]*aetherv1.RoomState{}}
	for _, e := range entries {
		if e.Seq != 0 {
			rl.entries = append(rl.entries, e)
		}
	}
	slices.SortStableFunc(rl.entries, func(a, b LogEntry) int { return cmp.Compare(a.Seq, b.Seq) })
	return rl.fold(upTo)
}

// clientStateDiff compares what a driver recorded (its entries, and its whole RoomState when it
// recorded one) with the log's state ("" = equal). Every driver records entries; the classroom
// fields are judged only for drivers that can produce them.
func clientStateDiff(r *history.Record, want *aetherv1.RoomState) string {
	if want == nil {
		want = reducer.Empty()
	}
	if d := stateDiff(r.State, want.GetEntries()); d != "" {
		return d
	}
	if r.RoomState == nil {
		return ""
	}
	got := &aetherv1.RoomState{}
	if err := proto.Unmarshal(r.RoomState, got); err != nil {
		return "recorded room state does not decode: " + err.Error()
	}
	return roomStateDiff(got, want)
}

// roomStateDiff names the first field where two room states differ ("" = the same state).
func roomStateDiff(got, want *aetherv1.RoomState) string {
	if reducer.Equal(got, want) {
		return ""
	}
	g, w := reducer.Clone(got), reducer.Clone(want)
	if d := stateDiff(g.GetEntries(), w.GetEntries()); d != "" {
		return "entries: " + d
	}
	field := func(name string, a, b proto.Message) string {
		return fmt.Sprintf("%s = %s, log has %s", name, compactJSON(a), compactJSON(b))
	}
	switch {
	case !proto.Equal(g.GetSlide(), w.GetSlide()):
		return field("slide", g.GetSlide(), w.GetSlide())
	case !proto.Equal(&aetherv1.RoomState{Mutes: g.GetMutes()}, &aetherv1.RoomState{Mutes: w.GetMutes()}):
		return field("mutes", &aetherv1.RoomState{Mutes: g.GetMutes()}, &aetherv1.RoomState{Mutes: w.GetMutes()})
	case !slices.Equal(g.GetRaisedHands(), w.GetRaisedHands()):
		return fmt.Sprintf("raised_hands = %q, log has %q", g.GetRaisedHands(), w.GetRaisedHands())
	case !slices.Equal(g.GetRemoved(), w.GetRemoved()):
		return fmt.Sprintf("removed = %q, log has %q", g.GetRemoved(), w.GetRemoved())
	case !proto.Equal(&aetherv1.RoomState{Overrides: g.GetOverrides()}, &aetherv1.RoomState{Overrides: w.GetOverrides()}):
		return field("overrides", g.GetOverrides(), w.GetOverrides())
	default:
		return fmt.Sprintf("the states differ: %s, log has %s", compactJSON(g), compactJSON(w))
	}
}

func compactJSON(m proto.Message) string {
	b, err := protojson.MarshalOptions{EmitUnpopulated: false}.Marshal(m)
	if err != nil {
		return fmt.Sprintf("<%v>", err)
	}
	if len(b) == 0 || string(b) == "{}" {
		return "(none)"
	}
	return string(b)
}

// stateDiff describes the first difference between two states ("" = equal). A key present with an
// empty value differs from an absent key; nil and empty values are equal.
func stateDiff(got, want map[string][]byte) string {
	keys := make([]string, 0, len(got)+len(want))
	for k := range got {
		keys = append(keys, k)
	}
	for k := range want {
		if _, ok := got[k]; !ok {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	for _, k := range keys {
		g, gok := got[k]
		w, wok := want[k]
		switch {
		case !gok:
			return fmt.Sprintf("key %q missing (want %q)", k, w)
		case !wok:
			return fmt.Sprintf("key %q=%q not in the log's state", k, g)
		case !bytes.Equal(g, w):
			return fmt.Sprintf("key %q=%q, log has %q", k, g, w)
		}
	}
	return ""
}

func decodeBody(b []byte) (*aetherv1.EventBody, error) {
	body := &aetherv1.EventBody{}
	if err := proto.Unmarshal(b, body); err != nil {
		return nil, err
	}
	return body, nil
}

func bodyOrEmpty(b *aetherv1.EventBody) *aetherv1.EventBody {
	if b == nil {
		return &aetherv1.EventBody{}
	}
	return b
}

type roomCommit struct {
	room string
	commitKey
}

// submitted is every commit any client recorded submitting, keyed by (room, client_id,
// client_seq). The value is the encoded body, nil when the driver recorded none.
type submitted struct {
	byKey map[roomCommit][]byte
	// clients holds the (room, client_id) pairs we have submission records for: a client is only
	// judged in a room it submitted in.
	clients map[roomCommit]bool
}

// submittedCommits gathers Commit records. A Commit is recorded before the client knows its
// client_id, so it is attributed to the client_id of that client's Joined in the same room.
//
// A commit to a room the client never got a Joined in (e.g. one it is not permitted in) is
// attributed to its client_id from any room: the gateway derives the id from the principal and the
// session nonce, not the room, so a write of it that leaked into that room's log is still judged.
func submittedCommits(clients []history.Client) submitted {
	s := submitted{byKey: map[roomCommit][]byte{}, clients: map[roomCommit]bool{}}
	for _, cl := range clients {
		ids := map[string]string{}
		for _, r := range cl.Records {
			if r.Kind == history.Joined && r.ClientID != "" && ids[r.Room] == "" {
				ids[r.Room] = r.ClientID
			}
		}
		// A recorded client is judged in every room it was admitted to, not only where it committed:
		// a row attributed to it in a room where it submitted nothing (a write routed to the wrong
		// room) is unsubmitted.
		for room, cid := range ids {
			s.clients[roomCommit{room: room, commitKey: commitKey{clientID: cid}}] = true
		}
		anyID := firstClientID(cl)
		for _, r := range cl.Records {
			if r.Kind != history.Commit {
				continue
			}
			cid := cmp.Or(r.ClientID, ids[r.Room], anyID)
			if cid == "" {
				continue
			}
			s.clients[roomCommit{room: r.Room, commitKey: commitKey{clientID: cid}}] = true
			s.byKey[roomCommit{r.Room, commitKey{cid, r.ClientSeq}}] = r.Body
		}
	}
	return s
}

// firstClientID is the first client_id the client was given in any room ("" if none).
func firstClientID(cl history.Client) string {
	for _, r := range cl.Records {
		if r.Kind == history.Joined && r.ClientID != "" {
			return r.ClientID
		}
	}
	return ""
}

// checkAttribution flags log entries attributed to a recorded client that it never submitted, or
// whose body differs from what it submitted; with StrictAttribution, also entries attributed to a
// client_id no recorded client was given.
func (c *checker) checkAttribution(rl *roomLog, s submitted, known map[string]bool) {
	for _, e := range rl.entries {
		ev := e.Event
		if ev != nil && c.opts.StrictAttribution && !known[ev.GetOriginClientId()] {
			c.add(Violation{Kind: UnsubmittedCommit, Room: rl.room, Seq: e.Seq, Detail: fmt.Sprintf(
				"log attributes (client_id=%q, client_seq=%d) to a writer no recorded client is (StrictAttribution)",
				ev.GetOriginClientId(), ev.GetOriginClientSeq())})
			continue
		}
		if ev == nil || !s.clients[roomCommit{room: rl.room, commitKey: commitKey{clientID: ev.GetOriginClientId()}}] {
			continue
		}
		body, ok := s.byKey[roomCommit{rl.room, commitKey{ev.GetOriginClientId(), ev.GetOriginClientSeq()}}]
		v := Violation{Room: rl.room, Seq: e.Seq}
		if !ok {
			c.add(withKind(v, UnsubmittedCommit, fmt.Sprintf("log attributes (client_id=%s, client_seq=%d) to a client that never submitted it",
				ev.GetOriginClientId(), ev.GetOriginClientSeq())))
			continue
		}
		if len(body) == 0 {
			continue // the driver did not record the body
		}
		want, err := decodeBody(body)
		if err != nil || !proto.Equal(want, bodyOrEmpty(ev.GetBody())) {
			c.add(withKind(v, UnsubmittedCommit, fmt.Sprintf("(client_id=%s, client_seq=%d) body in the log differs from the submitted one",
				ev.GetOriginClientId(), ev.GetOriginClientSeq())))
		}
	}
}

// clientRoom is one client's progress in one room, replayed from its records.
type clientRoom struct {
	joined   bool // admitted: a Joined for this room was ever received
	clientID string
	cursor   uint64
	finals   []final

	joinSent bool // a Join for this room was ever sent
	// refused: the gateway refused the room (Error PERMISSION_DENIED to a Join, or a
	// PERMISSION_DENIED Nack in a room never joined) and has not admitted the client since. Anything
	// of the room it receives meanwhile is unauthorized-delivery.
	refused bool
	// nonMember: refused, and the refusal is excused (never admitted, Abandoned or Options.Denied).
	// A non-member has nothing to finish or catch up with in the room.
	nonMember bool
	confirmed map[commitKey]bool
	nacked    map[commitKey]string // terminal Nacks: commit → reason
	pending   map[uint64]bool      // client_seqs submitted and not yet resolved
}

// final is a Final record and the cursor the driver had actually applied up to when it wrote it.
type final struct {
	rec     *history.Record
	applied uint64
}

func (c *checker) checkClient(cl history.Client) {
	abandoned := c.opts.Abandoned[cl.Name]
	rooms := map[string]*clientRoom{}
	var order []string
	get := func(room string) *clientRoom {
		st := rooms[room]
		if st == nil {
			st = &clientRoom{confirmed: map[commitKey]bool{}, nacked: map[commitKey]string{}, pending: map[uint64]bool{}}
			rooms[room] = st
			order = append(order, room)
		}
		return st
	}
	dials := 0
	for i := range cl.Records {
		r := &cl.Records[i]
		if err := r.Validate(); err != nil {
			c.add(Violation{Kind: HarnessError, Room: r.Room, Client: cl.Name, Seq: r.Seq, Detail: fmt.Sprintf("record %d: %v", i, err)})
			continue
		}
		v := Violation{Room: r.Room, Client: cl.Name, Seq: r.Seq}
		switch {
		case r.Kind == history.Dial:
			dials++
			continue
		case r.Kind == history.Fatal && r.Room == "":
			if !abandoned {
				c.add(withKind(v, TerminalError, fmt.Sprintf("stopped recovering: %s %s", r.Code, r.Msg)))
			}
			continue
		case r.Room == "": // Drop, Note, a connection-level Error: informational
			continue
		}
		st := get(r.Room)
		switch r.Kind {
		case history.Join:
			c.checkJoin(st, r, v)
		case history.Joined:
			c.checkJoined(st, r, v)
		case history.Event:
			c.checkEvent(st, r, v)
		case history.Commit:
			st.pending[r.ClientSeq] = true
		case history.Confirm:
			delete(st.pending, r.ClientSeq)
			c.checkConfirm(st, r, v)
		case history.Nack:
			c.checkNack(st, r, v, abandoned)
		case history.Error:
			if r.Code == "PERMISSION_DENIED" && st.joinSent {
				c.refuse(cl.Name, st, r, v, abandoned)
			}
		case history.Unconfirmed:
			delete(st.pending, r.ClientSeq)
			c.stats.Unconfirmed++
			if !abandoned {
				c.add(withKind(v, TerminalError, fmt.Sprintf("gave up on commit client_seq=%d unconfirmed (its durability is unknown to the app)", r.ClientSeq)))
			}
		case history.Fatal:
			if !abandoned {
				c.add(withKind(v, TerminalError, fmt.Sprintf("stopped recovering: %s %s", r.Code, r.Msg)))
			}
		case history.Gap:
			c.stats.Gaps++
		case history.Ephemeral:
			if st.refused {
				c.add(withKind(v, UnauthorizedDelivery, "received an ephemeral of a room it was refused (PERMISSION_DENIED) and not since admitted to"))
			}
		case history.Final:
			st.finals = append(st.finals, final{rec: r, applied: st.cursor})
		case history.Drop, history.Note, history.Resend, history.Status:
			// informational
		default:
			c.add(withKind(v, HarnessError, fmt.Sprintf("record %d: kind %q has no check", i, r.Kind)))
		}
	}
	c.stats.Dials += dials
	if dials > 1 {
		c.stats.Reconnects += dials - 1
	}

	if !abandoned {
		for _, room := range c.opts.ExpectRooms[cl.Name] {
			if st := rooms[room]; st == nil || !st.joined {
				c.add(Violation{Kind: NeverJoined, Room: room, Client: cl.Name, Detail: "the scenario put it in this room, but it was never admitted (no Joined)"})
			}
		}
	}
	if len(order) == 0 && !abandoned {
		c.add(Violation{Kind: MissingFinal, Client: cl.Name, Detail: "history has no room records at all"})
	}
	anyID := firstClientID(cl)
	for _, room := range order {
		c.checkNacks(cl.Name, room, rooms[room], anyID)
		c.checkEnd(cl.Name, room, rooms[room], abandoned)
	}
}

// refuse handles a PERMISSION_DENIED to a Join. A refusal of a room the client was never admitted
// to is the authorization check doing its job, and so is one the scenario asked for (Abandoned,
// Options.Denied): the client is then not a member there. A refusal of a room it had been admitted
// to is a legitimate member locked out — exactly what a gateway that wrongly refuses every resume
// looks like — and it stays a member, judged at the end like any other.
func (c *checker) refuse(client string, st *clientRoom, r *history.Record, v Violation, abandoned bool) {
	st.refused = true
	if !st.joined || abandoned || c.opts.Denied[ClientRoom{client, r.Room}] {
		st.nonMember = true
		return
	}
	c.add(withKind(v, TerminalError, "refused PERMISSION_DENIED after it had been admitted to the room "+
		"(a member locked out; list the pair in Options.Denied if the scenario refuses it on purpose)"))
}

// checkNack counts a Nack and, if it is terminal, resolves the commit as refused. A terminal Nack
// is a write the app saw fail: a terminal error unless the scenario expects that reason
// (Options.AllowNack), the client is Abandoned, or it is a PERMISSION_DENIED to a commit for a room
// the client was never admitted to (the authorization check working, e.g. W25).
func (c *checker) checkNack(st *clientRoom, r *history.Record, v Violation, abandoned bool) {
	reason, terminal := terminalNack(r.Reason)
	c.stats.Nacks[reason]++
	if !terminal {
		return
	}
	delete(st.pending, r.ClientSeq)
	st.nacked[commitKey{cmp.Or(r.ClientID, st.clientID), r.ClientSeq}] = reason
	switch {
	case reason == aetherv1.NackReason_NACK_REASON_PERMISSION_DENIED.String() && !st.joined:
		st.refused, st.nonMember = true, true
	case abandoned || c.allowNack[reason]:
	default:
		c.add(withKind(v, TerminalError, fmt.Sprintf("commit client_seq=%d refused with %s, which the scenario does not expect (Options.AllowNack)",
			r.ClientSeq, reason)))
	}
}

// terminalNack canonicalizes a recorded NackReason (the Go enum name "NACK_REASON_X", the
// TypeScript enum name "X", or its number) and reports whether it is terminal. UNAVAILABLE and
// NOT_JOINED are transient — the commit stays buffered and is re-driven — so they say nothing about
// durability; neither does an unrecorded reason (""). A reason that is none of these is returned
// as recorded and treated as terminal: a refusal the checker cannot name is still a refusal.
func terminalNack(reason string) (string, bool) {
	canon := reason
	if n, err := strconv.ParseInt(reason, 10, 32); err == nil {
		canon = aetherv1.NackReason(n).String()
	} else if _, ok := aetherv1.NackReason_value[reason]; ok {
		canon = reason
	} else if _, ok := aetherv1.NackReason_value["NACK_REASON_"+reason]; ok {
		canon = "NACK_REASON_" + reason
	}
	switch canon {
	case "", aetherv1.NackReason_NACK_REASON_UNAVAILABLE.String(), aetherv1.NackReason_NACK_REASON_NOT_JOINED.String():
		return canon, false
	}
	return canon, true
}

// checkNacks flags a commit the client saw refused with a terminal Nack that is nevertheless in
// the log, or that the client also saw confirmed: a refusal must mean "never applied".
//
// A Nack in a room the client never got a Joined in carries no client_id of its own; it is judged
// under the client's id from any other room (see submittedCommits).
func (c *checker) checkNacks(client, room string, st *clientRoom, anyID string) {
	keys := slices.SortedFunc(maps.Keys(st.nacked), func(a, b commitKey) int {
		return cmp.Or(cmp.Compare(a.clientID, b.clientID), cmp.Compare(a.clientSeq, b.clientSeq))
	})
	rl := c.rooms[room]
	for _, k := range keys {
		reason := st.nacked[k]
		if k.clientID == "" {
			k.clientID = anyID
		}
		v := Violation{Kind: NackedDurable, Room: room, Client: client}
		if rl != nil {
			if seqs := rl.commits[k]; len(seqs) > 0 {
				v.Seq = seqs[0]
				v.Detail = fmt.Sprintf("(client_id=%s, client_seq=%d) was refused with %s, yet it is durable at room_seq %d",
					k.clientID, k.clientSeq, reason, seqs[0])
				c.add(v)
			}
		}
		if st.confirmed[k] {
			v.Detail = fmt.Sprintf("(client_id=%s, client_seq=%d) was both confirmed and refused with %s",
				k.clientID, k.clientSeq, reason)
			c.add(v)
		}
	}
}

func (c *checker) checkJoin(st *clientRoom, r *history.Record, v Violation) {
	st.joinSent = true
	if r.Seq > 0 {
		c.stats.Resumes++
	} else {
		c.stats.FreshJoins++
	}
	switch {
	case r.Seq == 0 && st.joined && st.cursor > 0:
		c.add(withKind(v, Reload, fmt.Sprintf("re-joined from zero after reaching room_seq %d (a reload, not a resume)", st.cursor)))
	case r.Seq < st.cursor:
		c.add(withKind(v, Reload, fmt.Sprintf("resumed from %d, below its applied cursor %d (rewind)", r.Seq, st.cursor)))
	case r.Seq > st.cursor:
		c.add(withKind(v, Reload, fmt.Sprintf("cursor-ahead: resumed from %d but only applied up to %d", r.Seq, st.cursor)))
	}
}

func (c *checker) checkJoined(st *clientRoom, r *history.Record, v Violation) {
	if r.ClientID != "" {
		if st.clientID != "" && st.clientID != r.ClientID {
			c.add(withKind(v, ClientIDChanged, fmt.Sprintf("client_id %s after %s: dedup identity lost across reconnect",
				r.ClientID, st.clientID)))
		}
		st.clientID = r.ClientID
	}
	st.joined = true
	st.refused, st.nonMember = false, false
	rl := c.rooms[r.Room]
	head := uint64(0)
	if rl != nil {
		head = rl.head
	}
	if r.Head > head {
		c.add(withKind(Violation{Room: r.Room, Client: v.Client, Seq: r.Head}, PhantomEvent,
			fmt.Sprintf("Joined advertised current_seq %d beyond the durable head %d", r.Head, head)))
	}
	if !r.Snapshot {
		return
	}
	c.stats.Snapshots++
	switch {
	case r.Seq < st.cursor:
		c.add(withKind(v, Reload, fmt.Sprintf("adopted a snapshot at %d, below its applied cursor %d (rewind)", r.Seq, st.cursor)))
	case st.cursor > 0:
		// The log is whole, so the owner could have gone on from the cursor. What is between the two never
		// reaches the client as events.
		c.add(withKind(v, Reload, fmt.Sprintf("was sent back to a snapshot at %d after room_seq %d", r.Seq, st.cursor)))
	}
	switch {
	case r.Seq > head:
		c.add(withKind(v, SnapshotMismatch, fmt.Sprintf("snapshot at room_seq %d beyond the durable head %d", r.Seq, head)))
	case rl != nil || len(r.State) > 0 || len(r.RoomState) > 0:
		var want *aetherv1.RoomState
		if rl != nil {
			want = rl.fold(r.Seq)
		}
		if d := clientStateDiff(r, want); d != "" {
			c.add(withKind(v, SnapshotMismatch, "snapshot state is not the log folded to its seq: "+d))
		}
	}
	st.cursor = r.Seq
}

func (c *checker) checkEvent(st *clientRoom, r *history.Record, v Violation) {
	if r.Applied {
		c.stats.Applied++
	} else {
		c.stats.Replays++
	}
	rl := c.rooms[r.Room]
	var logEv *aetherv1.Event
	if rl != nil {
		logEv = rl.bySeq[r.Seq]
	}
	if st.refused {
		c.add(withKind(v, UnauthorizedDelivery, "received an event for a room its Join was refused (PERMISSION_DENIED) and not since admitted to"))
	}
	switch {
	case rl == nil:
		c.add(withKind(v, PhantomEvent, "received an event in a room with no durable log"))
	case logEv == nil && r.Seq > rl.head:
		c.add(withKind(v, PhantomEvent, fmt.Sprintf("received room_seq %d beyond the durable head %d", r.Seq, rl.head)))
	case logEv == nil:
		c.add(withKind(v, PhantomEvent, "received an event the log does not have (missing or corrupt row)"))
	default:
		if d := eventDiff(r, logEv); d != "" {
			c.add(withKind(v, DivergentEvent, d))
		}
	}
	if !r.Applied {
		return
	}
	switch {
	case r.Seq <= st.cursor:
		c.add(withKind(v, ReApplied, fmt.Sprintf("applied room_seq %d again (cursor already %d)", r.Seq, st.cursor)))
	case r.Seq > st.cursor+1:
		c.add(withKind(v, OutOfOrder, fmt.Sprintf("applied room_seq %d with cursor %d: skipped %d..%d",
			r.Seq, st.cursor, st.cursor+1, r.Seq-1)))
	}
	st.cursor = r.Seq // follow the driver: one violation per incident, not a cascade
}

// eventDiff compares a received event with the log's event at that seq ("" = same).
func eventDiff(r *history.Record, logEv *aetherv1.Event) string {
	if r.ClientID != logEv.GetOriginClientId() || r.ClientSeq != logEv.GetOriginClientSeq() {
		return fmt.Sprintf("received (client_id=%s, client_seq=%d), log has (client_id=%s, client_seq=%d)",
			r.ClientID, r.ClientSeq, logEv.GetOriginClientId(), logEv.GetOriginClientSeq())
	}
	got, err := decodeBody(r.Body)
	if err != nil {
		return "received body does not decode: " + err.Error()
	}
	if !proto.Equal(got, bodyOrEmpty(logEv.GetBody())) {
		return "received body differs from the log's"
	}
	return ""
}

func (c *checker) checkConfirm(st *clientRoom, r *history.Record, v Violation) {
	c.stats.Confirms++
	cid := cmp.Or(r.ClientID, st.clientID)
	st.confirmed[commitKey{cid, r.ClientSeq}] = true
	rl := c.rooms[r.Room]
	var seqs []uint64
	if rl != nil {
		seqs = rl.commits[commitKey{cid, r.ClientSeq}]
	}
	v.Seq = r.Seq
	switch {
	case len(seqs) == 0:
		c.add(withKind(v, LostConfirmed, fmt.Sprintf("confirmed (client_id=%s, client_seq=%d) is not in the durable log", cid, r.ClientSeq)))
	case r.Seq != 0 && !slices.Contains(seqs, r.Seq):
		c.add(withKind(v, LostConfirmed, fmt.Sprintf("confirmed (client_id=%s, client_seq=%d) at room_seq %d, but the log has it at %v",
			cid, r.ClientSeq, r.Seq, seqs)))
	}
}

func (c *checker) checkEnd(client, room string, st *clientRoom, abandoned bool) {
	// A client that is not a member of the room has nothing to finish or catch up with there (what
	// it must NOT have seen is unauthorized-delivery's business).
	if abandoned || st.nonMember {
		return
	}
	v := Violation{Room: room, Client: client}
	if len(st.finals) == 0 {
		c.add(withKind(v, MissingFinal, "no final record: the driver never reported quiescent state"))
		return
	}
	var head uint64
	rl := c.rooms[room]
	if rl != nil {
		head = rl.head
	}
	// Quiet means every write got an answer: a commit neither confirmed nor refused by the end is
	// one the system swallowed (e.g. deduped with its ack lost) or a client that stopped re-driving.
	for _, cseq := range slices.Sorted(maps.Keys(st.pending)) {
		c.add(withKind(v, UnresolvedCommit, fmt.Sprintf("commit client_seq=%d still unanswered (no confirm, refusal or give-up) at the end", cseq)))
	}
	// Every Final is judged: each must report the cursor the driver had actually applied up to and
	// the log's state there, and the last one must be at the durable head. Trusting the first (or
	// only the reported cursor) would pass a driver that claims a head it never applied.
	for i, f := range st.finals {
		v.Seq = f.rec.Seq
		last := i == len(st.finals)-1
		switch {
		case f.rec.Seq != f.applied:
			c.add(withKind(v, NotCaughtUp, fmt.Sprintf("final reports cursor %d but the driver had applied up to %d (durable head %d)",
				f.rec.Seq, f.applied, head)))
		case last && f.rec.Seq != head:
			c.add(withKind(v, NotCaughtUp, fmt.Sprintf("final cursor %d (applied up to %d), durable head %d", f.rec.Seq, f.applied, head)))
		}
		var want *aetherv1.RoomState
		if rl != nil {
			want = rl.fold(min(f.rec.Seq, head))
		}
		if d := clientStateDiff(f.rec, want); d != "" {
			c.add(withKind(v, StateDivergence, fmt.Sprintf("final state is not the log folded to %d: %s", min(f.rec.Seq, head), d)))
		}
	}
}

// crashMarkers are what a healthy Go process never prints: a runtime panic or fatal error (which
// covers "concurrent map writes"), a race-detector report, or a handler panic net/http recovered.
var crashMarkers = []string{"panic:", "fatal error:", "WARNING: DATA RACE", "concurrent map", "http: panic serving"}

func (c *checker) checkNodes(logs map[string][]byte) {
	for _, n := range slices.Sorted(maps.Keys(logs)) {
		seen := map[string]bool{}
		// Split in memory: there is no line-length limit to stop at (a bufio.Scanner gives up on a
		// line over its buffer, and every crash after it would go unread) and nothing to fail reading.
		rest := logs[n]
		for line := 1; len(rest) > 0; line++ {
			text, after, _ := bytes.Cut(rest, []byte("\n"))
			rest = after
			for _, m := range crashMarkers {
				if !bytes.Contains(text, []byte(m)) {
					continue
				}
				// One violation per marker per node (a crash prints many matching lines) and per
				// line (a "fatal error: concurrent map writes" is one crash, not two).
				if !seen[m] {
					seen[m] = true
					c.add(Violation{Kind: NodeCrash, Node: n, Detail: fmt.Sprintf("line %d: %s", line, clip(bytes.TrimSpace(text)))})
				}
				break
			}
		}
	}
}

// clip bounds a log line quoted in a violation.
func clip(b []byte) string {
	const maxQuoted = 512
	if len(b) > maxQuoted {
		return string(b[:maxQuoted]) + fmt.Sprintf("… (%d bytes)", len(b))
	}
	return string(b)
}
