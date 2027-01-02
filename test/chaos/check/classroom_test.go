package check

import (
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/test/chaos/history"
	"github.com/SamarthParnami/aether/test/chaos/reducer"
)

// The classroom fields (slide, mutes, raised hands, admin pins) are judged on the whole RoomState
// a driver records in `rs`; a driver that records only entries (an SDK that predates the
// classroom reducer) is judged on entries alone.

func slide(deck string, i uint32) *aetherv1.EventBody {
	return &aetherv1.EventBody{Kind: &aetherv1.EventBody_SlideSet{SlideSet: &aetherv1.SlideSet{DeckId: deck, SlideIndex: i}}}
}

func mute(p string, on bool) *aetherv1.EventBody {
	return &aetherv1.EventBody{Kind: &aetherv1.EventBody_MuteSet{MuteSet: &aetherv1.MuteSet{ParticipantId: p, Muted: on}}}
}

func hand(p string, up bool) *aetherv1.EventBody {
	return &aetherv1.EventBody{Kind: &aetherv1.EventBody_HandRaise{HandRaise: &aetherv1.HandRaise{ParticipantId: p, Raised: up}}}
}

func pinSlide(deck string, i uint32) *aetherv1.EventBody {
	return &aetherv1.EventBody{Kind: &aetherv1.EventBody_AdminOverride{AdminOverride: &aetherv1.AdminOverride{
		Reason: "focus", Action: &aetherv1.AdminOverride_Slide{Slide: &aetherv1.SlideSet{DeckId: deck, SlideIndex: i}},
	}}}
}

func encState(s *aetherv1.RoomState) []byte {
	out, err := proto.Marshal(s)
	if err != nil {
		panic(err)
	}
	return out
}

// classroomBaseline: a teacher drives slides, pins one, mutes a student; students raise hands. A
// new-SDK client records the whole state, an old-SDK client only entries, and a late joiner adopts
// a snapshot carrying the classroom fields.
func classroomBaseline() Input {
	bodies := []*aetherv1.EventBody{
		slide("deck", 0),     // 1
		hand("s1", true),     // 2
		kv("topic", "fract"), // 3
		mute("s2", true),     // 4
		pinSlide("deck", 3),  // 5
		hand("s2", true),     // 6
		slide("deck", 1),     // 7: the pin keeps slide 3 in force; the teacher's slide is still recorded
		hand("s1", false),    // 8
	}
	var log []LogEntry
	for i, b := range bodies {
		log = append(log, entry("c1", uint64(i+1), 1, "T", uint64(i+1), b))
	}
	logs := map[string][]LogEntry{"c1": log}
	at := func(seq int) *aetherv1.RoomState { return replay(nil, bodies[:seq]...) }
	final := at(len(bodies))

	t := newRec("ts-teacher", "c1", logs).dial().join(0).joinedSnap("T", 0, 0, nil)
	for i, b := range bodies {
		t.commit(uint64(i+1), b).event(uint64(i+1), true).confirm(uint64(i+1), uint64(i+1))
	}
	t.add(history.Record{Kind: history.Final, Seq: 8, State: final.GetEntries(), RoomState: encState(final)})

	old := newRec("old-s", "c1", logs).dial().join(0).joinedSnap("S", 0, 0, nil)
	for i := range bodies {
		old.event(uint64(i+1), true)
	}
	old.final(8, final.GetEntries()) // no rs: judged on entries only

	snap := at(5)
	late := newRec("ts-late", "c1", logs).dial().join(0).
		add(history.Record{
			Kind: history.Joined, ClientID: "L", Head: 5, Snapshot: true, Seq: 5,
			State: snap.GetEntries(), RoomState: encState(snap),
		}).
		event(6, true).event(7, true).event(8, true).
		add(history.Record{Kind: history.Final, Seq: 8, State: final.GetEntries(), RoomState: encState(final)})

	return Input{Logs: logs, Clients: []history.Client{t.c, old.c, late.c}}
}

func TestClassroomBaselineIsClean(t *testing.T) {
	rep := Check(classroomBaseline())
	if err := rep.Err(); err != nil {
		t.Fatalf("valid classroom history reported violations:\n%v", err)
	}
	// The fold really carries the classroom fields: the pin outranks the teacher's later slide.
	got := FoldLog(classroomBaseline().Logs["c1"], 8)
	if got.GetOverrides().GetSlide().GetSlide().GetSlideIndex() != 3 || got.GetSlide().GetSlideIndex() != 1 {
		t.Fatalf("fold lost the pin or the slide: %v", got)
	}
	if !slices.Equal(got.GetRaisedHands(), []string{"s2"}) || !got.GetMutes()["s2"] {
		t.Fatalf("fold lost hands or mutes: %v", got)
	}
}

func lastFinal(c *history.Client) *history.Record {
	return &c.Records[findRec(c, 0, func(r history.Record) bool { return r.Kind == history.Final })]
}

func TestClassroomMutationsAreCaught(t *testing.T) {
	cases := []struct {
		name   string
		want   ViolationKind
		detail string
		mutate func(in *Input)
	}{
		{"end on the wrong slide", StateDivergence, "slide", func(in *Input) {
			f := lastFinal(clientNamed(in, "ts-teacher"))
			s := replay(nil, slide("deck", 2))
			wrong := FoldLog(in.Logs["c1"], 8)
			wrong.Slide = s.GetSlide()
			f.RoomState = encState(wrong)
		}},
		{"lose a raised hand's order", StateDivergence, "raised_hands", func(in *Input) {
			// Applying 6 before 2 would put s2's hand first.
			f := lastFinal(clientNamed(in, "ts-late"))
			wrong := FoldLog(in.Logs["c1"], 8)
			wrong.RaisedHands = []string{"s2", "s1"}
			f.RoomState = encState(wrong)
		}},
		{"forget a mute", StateDivergence, "mutes", func(in *Input) {
			f := lastFinal(clientNamed(in, "ts-teacher"))
			wrong := FoldLog(in.Logs["c1"], 8)
			wrong.Mutes = nil
			f.RoomState = encState(wrong)
		}},
		{"drop the admin pin", StateDivergence, "overrides", func(in *Input) {
			f := lastFinal(clientNamed(in, "ts-teacher"))
			wrong := FoldLog(in.Logs["c1"], 8)
			wrong.Overrides = nil
			f.RoomState = encState(wrong)
		}},
		{"fold nothing, and say so", StateDivergence, "removed", func(in *Input) {
			nobody := entry("c1", 9, 1, "T", 9, &aetherv1.EventBody{Kind: &aetherv1.EventBody_RemovalSet{
				RemovalSet: &aetherv1.RemovalSet{ParticipantId: "s3", Removed: true},
			}})
			onlyRemoved := map[string][]LogEntry{"c1": {nobody}}
			onlyRemoved["c1"][0].Seq, onlyRemoved["c1"][0].Event.RoomSeq = 1, 1
			c := newRec("ts-empty", "c1", onlyRemoved).dial().join(0).joinedSnap("E", 0, 0, nil).event(1, true).
				add(history.Record{Kind: history.Final, Seq: 1, RoomState: encState(&aetherv1.RoomState{})})
			*in = Input{Logs: onlyRemoved, Clients: []history.Client{c.c}}
		}},
		{"record undecodable state", StateDivergence, "does not decode", func(in *Input) {
			lastFinal(clientNamed(in, "ts-teacher")).RoomState = []byte{0xff, 0xff}
		}},
		{"entries agree but rs entries do not", StateDivergence, "entries", func(in *Input) {
			f := lastFinal(clientNamed(in, "ts-teacher"))
			wrong := FoldLog(in.Logs["c1"], 8)
			wrong.Entries = map[string][]byte{"topic": []byte("other")}
			f.RoomState = encState(wrong)
		}},
		{"adopt a snapshot without the pin", SnapshotMismatch, "overrides", func(in *Input) {
			late := clientNamed(in, "ts-late")
			i := findRec(late, 0, func(r history.Record) bool { return r.Kind == history.Joined })
			wrong := FoldLog(in.Logs["c1"], 5)
			wrong.Overrides = nil
			late.Records[i].RoomState = encState(wrong)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := cloneInput(classroomBaseline())
			tc.mutate(&in)
			rep := Check(in)
			if !slices.Equal(rep.Kinds(), []ViolationKind{tc.want}) {
				t.Fatalf("got %v, want exactly [%s]\n%v", rep.Kinds(), tc.want, rep.Err())
			}
			if !strings.Contains(rep.Violations[0].Detail, tc.detail) {
				t.Fatalf("detail %q does not name %q", rep.Violations[0].Detail, tc.detail)
			}
		})
	}
}

// A memoized fold must never leak a later state into an earlier one (or the other way round):
// fold the same log at every seq, in a scrambled order, and compare each with a fresh replay.
func TestFoldMemoIsOrderIndependent(t *testing.T) {
	in := classroomBaseline()
	c := &checker{rooms: map[string]*roomLog{}}
	rl := c.indexLog("c1", in.Logs["c1"])
	var bodies []*aetherv1.EventBody
	for _, e := range in.Logs["c1"] {
		bodies = append(bodies, e.Event.GetBody())
	}
	for _, upTo := range []uint64{8, 3, 5, 0, 7, 1, 6, 2, 4, 8, 0} {
		want := replay(nil, bodies[:upTo]...)
		if d := roomStateDiff(rl.fold(upTo), want); d != "" {
			t.Fatalf("fold(%d): %s", upTo, d)
		}
	}
}

// replay folds bodies with the harness reducer; the fixtures here only use kinds it handles.
func replay(snapshot *aetherv1.RoomState, bodies ...*aetherv1.EventBody) *aetherv1.RoomState {
	st, err := reducer.Replay(snapshot, bodies...)
	if err != nil {
		panic(err)
	}
	return st
}
