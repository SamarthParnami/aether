package check

import (
	"slices"
	"testing"

	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/test/chaos/history"
)

// Adversarial histories from review: each is a broken system (or a broken harness) that must not
// pass, or a valid run that must. A case passes when the checker reports at least one of the
// wanted kinds (want == nil: no violation at all).

type advCase struct {
	name string
	in   func() Input
	want []ViolationKind
}

func advSlide(deck string, i uint32) *aetherv1.EventBody {
	return &aetherv1.EventBody{Kind: &aetherv1.EventBody_SlideSet{SlideSet: &aetherv1.SlideSet{DeckId: deck, SlideIndex: i}}}
}

func rsBytes(s *aetherv1.RoomState) []byte {
	b, err := proto.Marshal(s)
	if err != nil {
		panic(err)
	}
	return b
}

func advCases() []advCase {
	r := "r"
	three := func() map[string][]LogEntry {
		return single(r,
			entry(r, 1, 1, "A", 1, kv("a", "1")),
			entry(r, 2, 1, "A", 2, kv("b", "2")),
			entry(r, 3, 1, "B", 1, kv("c", "3")),
		)
	}
	// writerA committed and saw everything.
	writerA := func(logs map[string][]LogEntry) *recorder {
		return newRec("A", r, logs).dial().join(0).joinedSnap("A", 0, 0, nil).
			commit(1, kv("a", "1")).event(1, true).confirm(1, 1).
			commit(2, kv("b", "2")).event(2, true).confirm(2, 2).
			event(3, true).final(3, st("a", "1", "b", "2", "c", "3"))
	}
	writerB := func(logs map[string][]LogEntry) *recorder {
		return newRec("B", r, logs).dial().join(0).joinedSnap("B", 0, 0, nil).
			event(1, true).event(2, true).
			commit(1, kv("c", "3")).event(3, true).confirm(1, 3).
			final(3, st("a", "1", "b", "2", "c", "3"))
	}
	return []advCase{
		{name: "control: three clean clients", in: func() Input {
			logs := three()
			l := newRec("L", r, logs).dial().join(0).joinedSnap("L", 3, 3, st("a", "1", "b", "2", "c", "3")).
				final(3, st("a", "1", "b", "2", "c", "3"))
			return Input{Logs: logs, Clients: []history.Client{writerA(logs).c, writerB(logs).c, l.c}}
		}},
		// ---- I1: an acked event missing only for one late joiner ----
		{name: "I1 late joiner: snapshot at head lacks acked a=1", want: []ViolationKind{SnapshotMismatch}, in: func() Input {
			logs := three()
			l := newRec("L", r, logs).dial().join(0).joinedSnap("L", 3, 3, st("b", "2", "c", "3")).
				final(3, st("b", "2", "c", "3"))
			return Input{Logs: logs, Clients: []history.Client{writerA(logs).c, writerB(logs).c, l.c}}
		}},
		{name: "I1 late joiner: snapshot at 1 lacks a=1, final has it (healed by later event? no)", want: []ViolationKind{SnapshotMismatch}, in: func() Input {
			logs := three()
			l := newRec("L", r, logs).dial().join(0).joinedSnap("L", 3, 1, st()).
				event(2, true).event(3, true).final(3, st("a", "1", "b", "2", "c", "3"))
			return Input{Logs: logs, Clients: []history.Client{writerA(logs).c, writerB(logs).c, l.c}}
		}},
		{name: "I1 late joiner: no snapshot, event 1 dropped (recorded not-applied), 2,3 applied", want: []ViolationKind{OutOfOrder, StateDivergence}, in: func() Input {
			logs := three()
			l := newRec("L", r, logs).dial().join(0).joined("L", 3).
				event(1, false).event(2, true).event(3, true).final(3, st("b", "2", "c", "3"))
			return Input{Logs: logs, Clients: []history.Client{writerA(logs).c, writerB(logs).c, l.c}}
		}},
		{name: "I1 late joiner: never sees event 1 at all, final claims head with full state", want: []ViolationKind{OutOfOrder, NotCaughtUp}, in: func() Input {
			logs := three()
			l := newRec("L", r, logs).dial().join(0).joined("L", 3).
				event(2, true).event(3, true).final(3, st("a", "1", "b", "2", "c", "3"))
			return Input{Logs: logs, Clients: []history.Client{writerA(logs).c, writerB(logs).c, l.c}}
		}},
		{name: "I1 late joiner: joined only, final at head with full state, applied nothing", want: []ViolationKind{NotCaughtUp}, in: func() Input {
			logs := three()
			l := newRec("L", r, logs).dial().join(0).joined("L", 3).final(3, st("a", "1", "b", "2", "c", "3"))
			return Input{Logs: logs, Clients: []history.Client{writerA(logs).c, writerB(logs).c, l.c}}
		}},
		{name: "I1 late joiner (classroom): rs-capable client's final rs lacks acked slide", want: []ViolationKind{StateDivergence}, in: func() Input {
			logs := single(r, entry(r, 1, 1, "A", 1, advSlide("d", 4)), entry(r, 2, 1, "A", 2, kv("k", "v")))
			a := newRec("A", r, logs).dial().join(0).joinedSnap("A", 0, 0, nil).
				commit(1, advSlide("d", 4)).event(1, true).confirm(1, 1).
				commit(2, kv("k", "v")).event(2, true).confirm(2, 2).final(2, st("k", "v"))
			l := newRec("L", r, logs).dial().join(0).joinedSnap("L", 2, 2, st("k", "v"))
			l.add(history.Record{
				Kind: history.Final, Seq: 2, State: st("k", "v"),
				RoomState: rsBytes(&aetherv1.RoomState{Entries: st("k", "v")}),
			})
			return Input{Logs: logs, Clients: []history.Client{a.c, l.c}}
		}},
		{name: "I1 late joiner (classroom): snapshot rs lacks acked slide", want: []ViolationKind{SnapshotMismatch}, in: func() Input {
			logs := single(r, entry(r, 1, 1, "A", 1, advSlide("d", 4)), entry(r, 2, 1, "A", 2, kv("k", "v")))
			a := newRec("A", r, logs).dial().join(0).joinedSnap("A", 0, 0, nil).
				commit(1, advSlide("d", 4)).event(1, true).confirm(1, 1).
				commit(2, kv("k", "v")).event(2, true).confirm(2, 2).final(2, st("k", "v"))
			l := newRec("L", r, logs).dial().join(0)
			l.add(history.Record{
				Kind: history.Joined, ClientID: "L", Head: 2, Snapshot: true, Seq: 2, State: st("k", "v"),
				RoomState: rsBytes(&aetherv1.RoomState{Entries: st("k", "v")}),
			})
			l.add(history.Record{
				Kind: history.Final, Seq: 2, State: st("k", "v"),
				RoomState: rsBytes(&aetherv1.RoomState{Entries: st("k", "v"), Slide: &aetherv1.SlideSet{DeckId: "d", SlideIndex: 4}}),
			})
			return Input{Logs: logs, Clients: []history.Client{a.c, l.c}}
		}},
		// ---- I2: a duplicate applied after a reconnect ----
		{name: "I2 duplicate applied after reconnect (resume from cursor, replay applied again)", want: []ViolationKind{ReApplied}, in: func() Input {
			logs := three()
			b := newRec("B", r, logs).dial().join(0).joinedSnap("B", 0, 0, nil).
				event(1, true).event(2, true).drop().
				dial().join(2).joined("B", 3).event(2, true).event(3, true).
				final(3, st("a", "1", "b", "2", "c", "3"))
			return Input{Logs: logs, Clients: []history.Client{writerA(logs).c, b.c}}
		}},
		{name: "I2 duplicate applied after reconnect via rewind Join(1)", want: []ViolationKind{Reload, ReApplied}, in: func() Input {
			logs := three()
			b := newRec("B", r, logs).dial().join(0).joinedSnap("B", 0, 0, nil).
				event(1, true).event(2, true).drop().
				dial().join(1).joined("B", 3).event(2, true).event(3, true).
				final(3, st("a", "1", "b", "2", "c", "3"))
			return Input{Logs: logs, Clients: []history.Client{writerA(logs).c, b.c}}
		}},
		{name: "I2 duplicate persisted after reconnect: resend went out with a NEW client_seq", want: []ViolationKind{UnsubmittedCommit, DuplicateCommit}, in: func() Input {
			// A's commit 2 (b=2) was persisted at 2, the ack lost, and the resend went out as cseq 3
			// and was persisted again at 3. The driver recorded only Commit(2) + Resend(2).
			logs := single(r,
				entry(r, 1, 1, "A", 1, kv("a", "1")),
				entry(r, 2, 1, "A", 2, kv("b", "2")),
				entry(r, 3, 1, "A", 3, kv("b", "2")),
			)
			a := newRec("A", r, logs).dial().join(0).joinedSnap("A", 0, 0, nil).
				commit(1, kv("a", "1")).event(1, true).confirm(1, 1).
				commit(2, kv("b", "2")).drop().dial().join(1).joined("A", 3).
				add(history.Record{Kind: history.Resend, ClientSeq: 2}).
				event(2, true).confirm(2, 2).event(3, true).
				final(3, st("a", "1", "b", "2"))
			return Input{Logs: logs, Clients: []history.Client{a.c}}
		}},
		// ---- I3: same final state, different order ----
		{name: "I3 two clients agree on final state but one saw seq1/seq2 swapped (bodies)", want: []ViolationKind{DivergentEvent}, in: func() Input {
			logs := single(r, entry(r, 1, 1, "A", 1, kv("a", "1")), entry(r, 2, 1, "A", 2, kv("b", "2")))
			a := newRec("A", r, logs).dial().join(0).joinedSnap("A", 0, 0, nil).
				commit(1, kv("a", "1")).event(1, true).confirm(1, 1).
				commit(2, kv("b", "2")).event(2, true).confirm(2, 2).final(2, st("a", "1", "b", "2"))
			y := newRec("Y", r, logs).dial().join(0).joinedSnap("Y", 0, 0, nil)
			y.add(history.Record{Kind: history.Event, Seq: 1, Applied: true, ClientID: "A", ClientSeq: 2, Body: enc(kv("b", "2"))})
			y.add(history.Record{Kind: history.Event, Seq: 2, Applied: true, ClientID: "A", ClientSeq: 1, Body: enc(kv("a", "1"))})
			y.final(2, st("a", "1", "b", "2"))
			return Input{Logs: logs, Clients: []history.Client{a.c, y.c}}
		}},
		{name: "I3 same final state, one client applied seq 2 before seq 1 (labels correct)", want: []ViolationKind{OutOfOrder, ReApplied}, in: func() Input {
			logs := single(r, entry(r, 1, 1, "A", 1, kv("a", "1")), entry(r, 2, 1, "A", 2, kv("b", "2")))
			y := newRec("Y", r, logs).dial().join(0).joinedSnap("Y", 0, 0, nil).
				event(2, true).event(1, true).final(2, st("a", "1", "b", "2"))
			return Input{Logs: logs, Clients: []history.Client{y.c}}
		}},
		{name: "I3 same key overwritten: Y saw x=2 then x=1 but final agrees (claims x=2)", want: []ViolationKind{DivergentEvent}, in: func() Input {
			logs := single(r, entry(r, 1, 1, "A", 1, kv("x", "1")), entry(r, 2, 1, "A", 2, kv("x", "2")), entry(r, 3, 1, "A", 3, kv("x", "2")))
			y := newRec("Y", r, logs).dial().join(0).joinedSnap("Y", 0, 0, nil)
			y.add(history.Record{Kind: history.Event, Seq: 1, Applied: true, ClientID: "A", ClientSeq: 2, Body: enc(kv("x", "2"))})
			y.add(history.Record{Kind: history.Event, Seq: 2, Applied: true, ClientID: "A", ClientSeq: 1, Body: enc(kv("x", "1"))})
			y.event(3, true).final(3, st("x", "2"))
			return Input{Logs: logs, Clients: []history.Client{y.c}}
		}},
		// ---- I4 ----
		{name: "I4 two log rows at the same room_seq with different bodies", want: []ViolationKind{DuplicateSeq}, in: func() Input {
			return Input{Logs: single(r,
				entry(r, 1, 1, "A", 1, kv("a", "1")),
				entry(r, 2, 1, "A", 2, kv("b", "2")),
				entry(r, 2, 2, "B", 1, kv("b", "evil")),
			)}
		}},
		{name: "I4 two clients received different bodies at the same room_seq (deposed owner fanned out)", want: []ViolationKind{DivergentEvent}, in: func() Input {
			logs := single(r, entry(r, 1, 1, "A", 1, kv("a", "1")), entry(r, 2, 2, "B", 1, kv("b", "2")))
			x := newRec("X", r, logs).dial().join(0).joinedSnap("X", 0, 0, nil).event(1, true)
			x.add(history.Record{Kind: history.Event, Seq: 2, Applied: true, ClientID: "A", ClientSeq: 2, Body: enc(kv("b", "stale-owner"))})
			x.final(2, st("a", "1", "b", "2"))
			return Input{Logs: logs, Clients: []history.Client{x.c}}
		}},
		{name: "I4 epoch goes down 1,2,1", want: []ViolationKind{EpochRegression}, in: func() Input {
			return Input{Logs: single(r, entry(r, 1, 1, "", 0, kv("a", "1")), entry(r, 2, 2, "", 0, kv("a", "2")), entry(r, 3, 1, "", 0, kv("a", "3")))}
		}},
		{name: "I4 epoch goes down across a row with no epoch attribute (5, -, 3)", want: []ViolationKind{EpochRegression}, in: func() Input {
			m := entry(r, 2, 0, "", 0, kv("a", "2"))
			m.HasEpoch = false
			return Input{Logs: single(r, entry(r, 1, 5, "", 0, kv("a", "1")), m, entry(r, 3, 3, "", 0, kv("a", "3")))}
		}},
		{name: "I4 epoch goes down only via a row with no epoch (5, -) [lenient unless RequireEpoch]", want: []ViolationKind{EpochRegression}, in: func() Input {
			m := entry(r, 2, 0, "", 0, kv("a", "2"))
			m.HasEpoch = false
			return Input{Logs: single(r, entry(r, 1, 5, "", 0, kv("a", "1")), m)}
		}},
		// ---- I5 ----
		{name: "I5 stale final cursor, no error", want: []ViolationKind{NotCaughtUp}, in: func() Input {
			logs := three()
			b := newRec("B", r, logs).dial().join(0).joinedSnap("B", 0, 0, nil).event(1, true).event(2, true).
				final(2, st("a", "1", "b", "2"))
			return Input{Logs: logs, Clients: []history.Client{writerA(logs).c, b.c}}
		}},
		{name: "I5 final claims head, applied 3, but state stale", want: []ViolationKind{StateDivergence}, in: func() Input {
			logs := three()
			b := newRec("B", r, logs).dial().join(0).joinedSnap("B", 0, 0, nil).event(1, true).event(2, true).event(3, true).
				final(3, st("a", "1", "b", "2"))
			return Input{Logs: logs, Clients: []history.Client{writerA(logs).c, b.c}}
		}},
		{name: "I5 last event received but not applied; final claims head", want: []ViolationKind{NotCaughtUp}, in: func() Input {
			logs := three()
			b := newRec("B", r, logs).dial().join(0).joinedSnap("B", 0, 0, nil).event(1, true).event(2, true).event(3, false).
				final(3, st("a", "1", "b", "2", "c", "3"))
			return Input{Logs: logs, Clients: []history.Client{writerA(logs).c, b.c}}
		}},
		{name: "I5 two Finals: first correct, second stale", want: []ViolationKind{NotCaughtUp}, in: func() Input {
			logs := three()
			b := newRec("B", r, logs).dial().join(0).joinedSnap("B", 0, 0, nil).event(1, true).event(2, true).event(3, true).
				final(3, st("a", "1", "b", "2", "c", "3")).final(1, st("a", "1"))
			return Input{Logs: logs, Clients: []history.Client{writerA(logs).c, b.c}}
		}},
		{name: "I5 spurious PERMISSION_DENIED on a resume, client stuck forever (not Abandoned)", want: []ViolationKind{TerminalError}, in: func() Input {
			logs := three()
			b := newRec("Q", r, logs).dial().join(0).joinedSnap("Q", 0, 0, nil).event(1, true).
				commit(1, kv("zz", "1")).drop().dial().join(1).
				add(history.Record{Kind: history.Error, Code: "PERMISSION_DENIED", Msg: "gateway bug"})
			return Input{Logs: logs, Clients: []history.Client{writerA(logs).c, b.c}}
		}},
		{name: "I5 every commit refused with a terminal Nack (system refuses all writes)", want: []ViolationKind{TerminalError}, in: func() Input {
			logs := single(r)
			b := newRec("B", r, logs).dial().join(0).joinedSnap("B", 0, 0, nil).
				commit(1, kv("k", "1")).add(history.Record{Kind: history.Nack, ClientSeq: 1, Reason: "NACK_REASON_RATE_LIMITED"}).
				commit(2, kv("k", "2")).add(history.Record{Kind: history.Nack, ClientSeq: 2, Reason: "0"}).
				final(0, nil)
			return Input{Logs: logs, Clients: []history.Client{b.c}}
		}},
		{name: "I5 fatal recorded with no room", want: []ViolationKind{TerminalError}, in: func() Input {
			logs := three()
			b := writerB(logs)
			b.c.Records = append(b.c.Records, history.Record{Kind: history.Fatal, Code: "INTERNAL", Msg: "sdk closed"})
			return Input{Logs: logs, Clients: []history.Client{writerA(logs).c, b.c}}
		}},
		{name: "I5 unconfirmed recorded with no room", want: []ViolationKind{HarnessError}, in: func() Input {
			logs := three()
			b := writerB(logs)
			b.c.Records = append(b.c.Records, history.Record{Kind: history.Unconfirmed, ClientSeq: 9})
			return Input{Logs: logs, Clients: []history.Client{writerA(logs).c, b.c}}
		}},
		// ---- fail-closed ----
		{name: "FC unknown record kind 'fatl' (typo of fatal)", want: []ViolationKind{HarnessError}, in: func() Input {
			logs := three()
			b := writerB(logs).add(history.Record{Kind: "fatl", Code: "INTERNAL"})
			return Input{Logs: logs, Clients: []history.Client{writerA(logs).c, b.c}}
		}},
		{name: "FC unknown record kind 'rejoin' hiding a reload", want: []ViolationKind{HarnessError}, in: func() Input {
			logs := three()
			b := newRec("B", r, logs).dial().join(0).joinedSnap("B", 0, 0, nil).event(1, true).event(2, true).drop().
				dial().add(history.Record{Kind: "rejoin", Seq: 0}).joined("B", 3).event(3, true).
				final(3, st("a", "1", "b", "2", "c", "3"))
			return Input{Logs: logs, Clients: []history.Client{writerA(logs).c, b.c}}
		}},
		{name: "FC empty client history (not abandoned)", want: []ViolationKind{MissingFinal}, in: func() Input {
			logs := three()
			return Input{Logs: logs, Clients: []history.Client{writerA(logs).c, writerB(logs).c, {Name: "ghost"}}}
		}},
		{name: "FC history with only dials (truncated before join)", want: []ViolationKind{MissingFinal}, in: func() Input {
			logs := three()
			g := newRec("ghost", r, logs).dial().dial()
			return Input{Logs: logs, Clients: []history.Client{writerA(logs).c, writerB(logs).c, g.c}}
		}},
		{name: "FC truncated history (killed mid-run, no final, not abandoned)", want: []ViolationKind{MissingFinal}, in: func() Input {
			logs := three()
			b := writerB(logs)
			b.c.Records = b.c.Records[:len(b.c.Records)-3]
			return Input{Logs: logs, Clients: []history.Client{writerA(logs).c, b.c}}
		}},
		{name: "FC clock skew: At timestamps run backwards (must stay clean)", in: func() Input {
			logs := three()
			a, b := writerA(logs), writerB(logs)
			for i := range a.c.Records {
				a.c.Records[i].At = int64(1000 - i)
			}
			for i := range b.c.Records {
				b.c.Records[i].At = int64(-i * 1e9)
			}
			return Input{Logs: logs, Clients: []history.Client{a.c, b.c}}
		}},
		{name: "FC client never joins the room the scenario put it in, only another room", want: []ViolationKind{NeverJoined}, in: func() Input {
			logs := three()
			logs["other"] = nil
			o := newRec("O", "other", logs).dial().join(0).joinedSnap("O", 0, 0, nil).final(0, nil)
			return Input{
				Logs: logs, Clients: []history.Client{writerA(logs).c, writerB(logs).c, o.c},
				Options: Options{ExpectRooms: map[string][]string{"O": {r}}},
			}
		}},
		{name: "FC event with empty body recorded (driver forgot body)", want: []ViolationKind{DivergentEvent}, in: func() Input {
			logs := three()
			b := newRec("B", r, logs).dial().join(0).joinedSnap("B", 0, 0, nil).event(1, true).event(2, true)
			b.add(history.Record{Kind: history.Event, Seq: 3, Applied: true, ClientID: "B", ClientSeq: 1})
			b.final(3, st("a", "1", "b", "2", "c", "3"))
			return Input{Logs: logs, Clients: []history.Client{writerA(logs).c, b.c}}
		}},
		{name: "FC log entry from an unknown client_id nobody recorded", want: []ViolationKind{UnsubmittedCommit}, in: func() Input {
			logs := three()
			logs[r] = append(logs[r], entry(r, 4, 1, "ZZZ", 1, kv("evil", "1")))
			a := newRec("A", r, logs).dial().join(0).joinedSnap("A", 0, 0, nil).
				commit(1, kv("a", "1")).event(1, true).confirm(1, 1).
				commit(2, kv("b", "2")).event(2, true).confirm(2, 2).
				event(3, true).event(4, true).final(4, st("a", "1", "b", "2", "c", "3", "evil", "1"))
			b := newRec("B", r, logs).dial().join(0).joinedSnap("B", 0, 0, nil).
				event(1, true).event(2, true).
				commit(1, kv("c", "3")).event(3, true).confirm(1, 3).event(4, true).
				final(4, st("a", "1", "b", "2", "c", "3", "evil", "1"))
			return Input{Logs: logs, Clients: []history.Client{a.c, b.c}, Options: Options{StrictAttribution: true}}
		}},
		{name: "FC Abandoned names a client that does not exist", want: []ViolationKind{HarnessError}, in: func() Input {
			logs := three()
			return Input{
				Logs: logs, Clients: []history.Client{writerA(logs).c, writerB(logs).c},
				Options: Options{Abandoned: map[string]bool{"typo": true}},
			}
		}},
	}
}

func TestAdversarialHistories(t *testing.T) {
	for _, tc := range advCases() {
		t.Run(tc.name, func(t *testing.T) {
			rep := Check(tc.in())
			kinds := rep.Kinds()
			switch {
			case tc.want == nil && len(kinds) > 0:
				t.Errorf("false positive: %v\n%v", kinds, rep.Err())
			case tc.want != nil && !slices.ContainsFunc(tc.want, func(k ViolationKind) bool { return slices.Contains(kinds, k) }):
				t.Errorf("missed: want any of %v, got %v\n%v", tc.want, kinds, rep.Err())
			}
		})
	}
}
