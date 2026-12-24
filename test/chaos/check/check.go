// Package check judges a chaos scenario after the fact: it compares every client's recorded
// history against the room logs read straight out of DynamoDB (the only truth), and scans the node
// logs for crashes and races.
//
// The guarantees it asserts are the backbone's load-bearing invariants, phrased as observations:
//
//   - the log is room_seq 1..N with no gaps and every row decodes (log-gap, log-corrupt);
//   - each (client_id, client_seq) is in a room's log at most once (duplicate-commit), and a client
//     never finds in the log a commit attributed to it that it did not submit (unsubmitted-commit);
//   - every commit a client saw confirmed is in the log (lost-confirmed), and none it saw refused
//     with a terminal Nack is (nacked-durable);
//   - every event a client received is the log's event at that room_seq (phantom-event,
//     divergent-event), so everyone sees the same order;
//   - each client applies room_seq strictly cursor+1 — never twice, never past a gap (re-applied,
//     out-of-order) — and ends at the log head with the log's folded state (not-caught-up,
//     state-divergence);
//   - a client recovers by resuming from its cursor, never by reloading from zero or rewinding
//     (reload), keeps one client_id across reconnects (client-id-changed), and any snapshot it
//     adopts is the log's state at that seq (snapshot-mismatch);
//   - writer epochs never go backwards along a room's log — no two owners interleaving writes
//     (epoch-regression);
//   - a client refused a room (Error PERMISSION_DENIED to its Join) receives none of that room's
//     events until it is admitted by a Joined (unauthorized-delivery);
//   - no node panicked, hit a fatal runtime error or a data race (node-crash), and every client
//     finished its run (missing-final).
//
// Every violation kind has a negative test that feeds a crafted broken history and expects exactly
// that kind: a checker that cannot fail proves nothing.
package check

import (
	"bufio"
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
)

// AllKinds lists every violation kind (for coverage checks in tests and the scenario table).
var AllKinds = []ViolationKind{
	LogGap, LogCorrupt, DuplicateCommit, UnsubmittedCommit, LostConfirmed, NackedDurable,
	PhantomEvent, DivergentEvent, ReApplied, OutOfOrder, NotCaughtUp, Reload, ClientIDChanged,
	EpochRegression, EpochShared, StateDivergence, SnapshotMismatch, TerminalError, UnresolvedCommit,
	NodeCrash, MissingFinal, UnauthorizedDelivery,
}

// Invariant names the guarantee (WORST-CASES.md) a violation kind breaks: I1 no confirmed event
// lost · I2 nothing applied twice · I3 the same order for everyone · I4 no two owners writing ·
// I5 every client catches up without a reload or terminal error. AUTH and NODE are outside the five:
// a room's data reaching a principal refused it, and a node crashing or racing.
func (k ViolationKind) Invariant() string {
	switch k {
	case LostConfirmed, LogGap, LogCorrupt:
		return "I1"
	case DuplicateCommit, ReApplied, NackedDurable, UnsubmittedCommit:
		return "I2"
	case DivergentEvent, OutOfOrder, PhantomEvent:
		return "I3"
	case EpochRegression, EpochShared:
		return "I4"
	case NotCaughtUp, StateDivergence, SnapshotMismatch, Reload, ClientIDChanged, MissingFinal, TerminalError,
		UnresolvedCommit:
		return "I5"
	case UnauthorizedDelivery:
		return "AUTH"
	case NodeCrash:
		return "NODE"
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

// Options tune what the checker demands.
type Options struct {
	// RequireEpoch makes a log row without an `epoch` attribute a violation (epoch-regression),
	// for scenarios against a build known to write it.
	RequireEpoch bool
	// Abandoned names clients expected not to finish normally — deliberately killed and never
	// brought back, or refused on purpose (a forged sign-in): they are excused from finishing
	// (missing-final), catching up and terminal errors, but everything they observed is checked.
	Abandoned map[string]bool
}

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
	// Epochs is the number of distinct writer epochs summed over rooms; Takeovers the number of
	// epoch changes along the logs (each one an ownership hand-over that wrote).
	Epochs, Takeovers int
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
		"resumes=%d fresh=%d snapshots=%d dials=%d reconnects=%d gaps=%d epochs=%d takeovers=%d",
		s.Rooms, s.LogEntries, s.Clients, s.Applied, s.Replays, s.Confirms, s.Unconfirmed,
		s.Resumes, s.FreshJoins, s.Snapshots, s.Dials, s.Reconnects, s.Gaps, s.Epochs, s.Takeovers)
	if err := r.Err(); err != nil {
		return head + "\n" + err.Error()
	}
	return head + "\nok: no violations"
}

// Check judges a scenario. It never stops at the first violation: the full list (sorted by room,
// client, seq, kind) is what makes a failing seed diagnosable, and its order is stable per seed.
func Check(in Input) Report {
	c := &checker{rooms: map[string]*roomLog{}}
	c.stats.Clients = len(in.Clients)
	for room, entries := range in.Logs {
		c.rooms[room] = c.indexLog(room, entries, in.RequireEpoch)
	}
	c.stats.Rooms = len(c.rooms)

	submitted := submittedCommits(in.Clients)
	for _, rl := range c.rooms {
		c.checkAttribution(rl, submitted)
	}
	for _, cl := range in.Clients {
		c.checkClient(cl, in.Abandoned[cl.Name])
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
	rooms map[string]*roomLog
	out   []Violation
	stats Stats
}

func (c *checker) add(v Violation) { c.out = append(c.out, v) }

func (c *checker) indexLog(room string, entries []LogEntry, requireEpoch bool) *roomLog {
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
	for _, e := range rl.entries {
		v := Violation{Room: room, Seq: e.Seq}
		switch {
		case e.Seq < next: // only possible as a repeated seq: rows are sorted
			c.add(withKind(v, LogCorrupt, "room_seq appears more than once"))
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
		case e.HasEpoch:
			if hadEpoch && e.Epoch < lastEpoch {
				c.add(withKind(v, EpochRegression, fmt.Sprintf("epoch %d written after epoch %d: two owners interleaved writes",
					e.Epoch, lastEpoch)))
			}
			if !hadEpoch || e.Epoch > lastEpoch {
				lastEpoch = e.Epoch
			}
			hadEpoch = true
			epochs[e.Epoch] = true
			if e.Writer != "" {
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
		case requireEpoch:
			c.add(withKind(v, EpochRegression, "row has no epoch (RequireEpoch)"))
		}
	}
	c.stats.Epochs += len(epochs)
	if len(epochs) > 1 {
		c.stats.Takeovers += len(epochs) - 1
	}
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
	for _, e := range rl.entries {
		if e.Seq <= from {
			continue
		}
		if e.Seq > upTo {
			break
		}
		if e.Event != nil {
			reducer.Fold(state, e.Event.GetBody())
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
	if len(r.RoomState) == 0 {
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
	default:
		return field("overrides", g.GetOverrides(), w.GetOverrides())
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
func submittedCommits(clients []history.Client) submitted {
	s := submitted{byKey: map[roomCommit][]byte{}, clients: map[roomCommit]bool{}}
	for _, cl := range clients {
		ids := map[string]string{}
		for _, r := range cl.Records {
			if r.Kind == history.Joined && r.ClientID != "" && ids[r.Room] == "" {
				ids[r.Room] = r.ClientID
			}
		}
		for _, r := range cl.Records {
			if r.Kind != history.Commit {
				continue
			}
			cid := cmp.Or(r.ClientID, ids[r.Room])
			if cid == "" {
				continue
			}
			s.clients[roomCommit{room: r.Room, commitKey: commitKey{clientID: cid}}] = true
			s.byKey[roomCommit{r.Room, commitKey{cid, r.ClientSeq}}] = r.Body
		}
	}
	return s
}

// checkAttribution flags log entries attributed to a recorded client that it never submitted, or
// whose body differs from what it submitted.
func (c *checker) checkAttribution(rl *roomLog, s submitted) {
	for _, e := range rl.entries {
		ev := e.Event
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
	joined   bool
	clientID string
	cursor   uint64
	final    *history.Record

	joinSent  bool // a Join for this room was ever sent
	denied    bool // refused (Error PERMISSION_DENIED) and not admitted by a Joined since
	confirmed map[commitKey]bool
	nacked    map[commitKey]string // terminal Nacks: commit → reason
	pending   map[uint64]bool      // client_seqs submitted and not yet resolved
}

func (c *checker) checkClient(cl history.Client, abandoned bool) {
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
		if r.Kind == history.Dial {
			dials++
			continue
		}
		if r.Room == "" {
			continue
		}
		st := get(r.Room)
		v := Violation{Room: r.Room, Client: cl.Name, Seq: r.Seq}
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
			if reason, terminal := terminalNack(r.Reason); terminal {
				delete(st.pending, r.ClientSeq)
				st.nacked[commitKey{cmp.Or(r.ClientID, st.clientID), r.ClientSeq}] = reason
			}
		case history.Error:
			if r.Code == "PERMISSION_DENIED" && st.joinSent {
				st.denied = true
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
		case history.Final:
			if st.final == nil {
				st.final = r
			}
		}
	}
	c.stats.Dials += dials
	if dials > 1 {
		c.stats.Reconnects += dials - 1
	}

	if len(order) == 0 && !abandoned {
		c.add(Violation{Kind: MissingFinal, Client: cl.Name, Detail: "history has no room records at all"})
	}
	for _, room := range order {
		c.checkNacks(cl.Name, room, rooms[room])
		c.checkEnd(cl.Name, room, rooms[room], abandoned)
	}
}

// terminalNack canonicalizes a recorded NackReason (the Go enum name "NACK_REASON_X", the
// TypeScript enum name "X", or its number) and reports whether it is terminal. UNAVAILABLE and
// NOT_JOINED are transient — the commit stays buffered and is re-driven — so they say nothing about
// durability; neither does an unrecorded reason.
func terminalNack(reason string) (string, bool) {
	canon := ""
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
func (c *checker) checkNacks(client, room string, st *clientRoom) {
	keys := slices.SortedFunc(maps.Keys(st.nacked), func(a, b commitKey) int {
		return cmp.Or(cmp.Compare(a.clientID, b.clientID), cmp.Compare(a.clientSeq, b.clientSeq))
	})
	rl := c.rooms[room]
	for _, k := range keys {
		v := Violation{Kind: NackedDurable, Room: room, Client: client}
		if rl != nil {
			if seqs := rl.commits[k]; len(seqs) > 0 {
				v.Seq = seqs[0]
				v.Detail = fmt.Sprintf("(client_id=%s, client_seq=%d) was refused with %s, yet it is durable at room_seq %d",
					k.clientID, k.clientSeq, st.nacked[k], seqs[0])
				c.add(v)
			}
		}
		if st.confirmed[k] {
			v.Detail = fmt.Sprintf("(client_id=%s, client_seq=%d) was both confirmed and refused with %s",
				k.clientID, k.clientSeq, st.nacked[k])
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
	st.denied = false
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
	if r.Seq < st.cursor {
		c.add(withKind(v, Reload, fmt.Sprintf("adopted a snapshot at %d, below its applied cursor %d (rewind)", r.Seq, st.cursor)))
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
	if st.denied {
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
	// A client refused the room is not a member: nothing to finish or catch up with there (what it
	// must NOT have seen is unauthorized-delivery's business).
	if abandoned || st.denied {
		return
	}
	v := Violation{Room: room, Client: client}
	if st.final == nil {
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
	f := st.final
	v.Seq = f.Seq
	if f.Seq != head || st.cursor != head {
		c.add(withKind(v, NotCaughtUp, fmt.Sprintf("final cursor %d (applied up to %d), durable head %d", f.Seq, st.cursor, head)))
	}
	var want *aetherv1.RoomState
	if rl != nil {
		want = rl.fold(min(f.Seq, head))
	}
	if d := clientStateDiff(f, want); d != "" {
		c.add(withKind(v, StateDivergence, fmt.Sprintf("final state is not the log folded to %d: %s", min(f.Seq, head), d)))
	}
}

// crashMarkers are what a healthy Go process never prints: a runtime panic or fatal error (which
// covers "concurrent map writes"), a race-detector report, or a handler panic net/http recovered.
var crashMarkers = []string{"panic:", "fatal error:", "WARNING: DATA RACE", "concurrent map", "http: panic serving"}

func (c *checker) checkNodes(logs map[string][]byte) {
	nodes := make([]string, 0, len(logs))
	for n := range logs {
		nodes = append(nodes, n)
	}
	slices.Sort(nodes)
	for _, n := range nodes {
		seen := map[string]bool{}
		sc := bufio.NewScanner(bytes.NewReader(logs[n]))
		sc.Buffer(make([]byte, 0, 64<<10), 16<<20)
		for line := 1; sc.Scan(); line++ {
			text := sc.Text()
			for _, m := range crashMarkers {
				if !strings.Contains(text, m) {
					continue
				}
				// One violation per marker per node (a crash prints many matching lines) and per
				// line (a "fatal error: concurrent map writes" is one crash, not two).
				if !seen[m] {
					seen[m] = true
					c.add(Violation{Kind: NodeCrash, Node: n, Detail: fmt.Sprintf("line %d: %s", line, strings.TrimSpace(text))})
				}
				break
			}
		}
	}
}
