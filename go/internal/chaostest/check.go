package chaostest

import (
	"bytes"
	"fmt"
	"maps"
	"sort"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/roomcore"
)

// Minted is one commit a client created: its client_seq and the unique tag carried in its body, so
// a commit is identifiable in the log independently of the client_id it travelled under (a
// per-connection id would make (client_id, client_seq) unique while the same intent landed twice).
type Minted struct {
	Seq uint64
	Tag string
}

// ClientReport is everything one client observed, for CheckRoom.
type ClientReport struct {
	Name     string
	ClientID string // the client_id it SHOULD commit under (derived, stable across reconnects)
	// Join point: the snapshot adopted on the first Join, and the room_seq it stood at.
	BaseSeq   uint64
	BaseState map[string][]byte
	Applied   []*aetherv1.Event // events applied, in apply order
	State     map[string][]byte // final materialised state (BaseState + Applied)
	Acked     map[uint64]uint64 // client_seq -> room_seq of its own event that came back
	Minted    []Minted          // every commit this client created
	Reloads   int               // Joined frames that carried a snapshot after the first one
	Gaps      int               // events that arrived ahead of the cursor
	Cursor    uint64
}

// CheckInput is the final state of one room of one run.
type CheckInput struct {
	Room      string
	Log       []*aetherv1.Event
	Appends   []AppendRecord // the room's landed appends
	Committed []Committed    // the room's "committed" replies
	Clients   []ClientReport
	// TagOf extracts a commit's unique tag from an event body.
	TagOf func(*aetherv1.Event) (string, bool)
	// RequireFencing makes a superseded (zombie) write a violation. Off until the log is fenced.
	RequireFencing bool
}

func sameEvent(a, b *aetherv1.Event) bool {
	return a.GetRoomSeq() == b.GetRoomSeq() &&
		a.GetOriginClientId() == b.GetOriginClientId() &&
		a.GetOriginClientSeq() == b.GetOriginClientSeq() &&
		a.GetBody().GetKvSet().GetKey() == b.GetBody().GetKvSet().GetKey() &&
		bytes.Equal(a.GetBody().GetKvSet().GetValue(), b.GetBody().GetKvSet().GetValue())
}

func equalState(a, b map[string][]byte) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		w, ok := b[k]
		if !ok || !bytes.Equal(v, w) {
			return false
		}
	}
	return true
}

// Fold applies events on top of base and returns the resulting state (a copy).
func Fold(base map[string][]byte, events []*aetherv1.Event) map[string][]byte {
	st := &aetherv1.RoomState{Entries: map[string][]byte{}}
	maps.Copy(st.Entries, base)
	return roomcore.Replay(st, events).GetEntries()
}

// CheckRoom asserts every end-of-run guarantee for one room and returns each violation found (empty
// = the run upheld all of them):
//
//   - the log is contiguous: room_seq 1..N, no gap, no overwrite;
//   - nothing is applied twice: one entry per (client_id, client_seq) AND one entry per commit tag;
//   - every commit travelled under its client's stable, derived client_id;
//   - no confirmed commit is lost: every "committed" reply and every ack a client saw is in the log at
//     that room_seq, and every commit a client minted is in the log and was acked;
//   - everyone sees the same order: each client applied exactly log[BaseSeq+1 .. head], event for
//     event, reached head, and holds the same state as a replay of the log (and its join snapshot
//     equals the log's prefix);
//   - catch-up without reload: no snapshot after the first join, no gap ever surfaced;
//   - at most one effective owner: every landed append was by a node holding a granted lease, the
//     fencing tokens never go backwards along the log, and one token means one node.
func CheckRoom(in CheckInput) []string {
	var v []string
	add := func(format string, args ...any) {
		v = append(v, fmt.Sprintf("room %s: ", in.Room)+fmt.Sprintf(format, args...))
	}
	head := uint64(len(in.Log))

	// Log shape + exactly-once.
	ids := map[string]uint64{}
	tags := map[string]uint64{}
	for i, ev := range in.Log {
		if ev.GetRoomSeq() != uint64(i+1) {
			add("log index %d holds room_seq %d (gap or overwrite)", i, ev.GetRoomSeq())
		}
		key := fmt.Sprintf("%s/%d", ev.GetOriginClientId(), ev.GetOriginClientSeq())
		if prev, dup := ids[key]; dup {
			add("(client_id, client_seq) %s applied twice: room_seq %d and %d", key, prev, ev.GetRoomSeq())
		}
		ids[key] = ev.GetRoomSeq()
		if in.TagOf != nil {
			if tag, ok := in.TagOf(ev); ok {
				if prev, dup := tags[tag]; dup {
					add("commit %s applied twice: room_seq %d and %d", tag, prev, ev.GetRoomSeq())
				}
				tags[tag] = ev.GetRoomSeq()
			}
		}
	}
	at := func(seq uint64) *aetherv1.Event {
		if seq == 0 || seq > head {
			return nil
		}
		return in.Log[seq-1]
	}

	// Ack-after-persist: every committed reply is durable, at the seq it named.
	for _, c := range in.Committed {
		ev := at(c.RoomSeq)
		if ev == nil || ev.GetOriginClientId() != c.ClientID || ev.GetOriginClientSeq() != c.ClientSeq {
			add("owner %s replied committed %s/%d @%d to %s, but the log holds %v there",
				c.Host, short(c.ClientID), c.ClientSeq, c.RoomSeq, c.From, brief(ev))
		}
	}

	finalState := Fold(nil, in.Log)
	for _, cl := range in.Clients {
		// Identity.
		for _, m := range cl.Minted {
			seq, ok := tags[m.Tag]
			if !ok {
				add("client %s commit %d (%s) is not in the log (lost)", cl.Name, m.Seq, m.Tag)
				continue
			}
			ev := at(seq)
			if ev.GetOriginClientId() != cl.ClientID {
				add("client %s commit %s landed under client_id %s, want its derived id %s",
					cl.Name, m.Tag, short(ev.GetOriginClientId()), short(cl.ClientID))
			}
			if ev.GetOriginClientSeq() != m.Seq {
				add("client %s commit %s landed as client_seq %d, want %d", cl.Name, m.Tag, ev.GetOriginClientSeq(), m.Seq)
			}
			if _, acked := cl.Acked[m.Seq]; !acked {
				add("client %s commit %d (%s) is durable @%d but was never acked", cl.Name, m.Seq, m.Tag, seq)
			}
		}
		for cseq, rseq := range cl.Acked {
			ev := at(rseq)
			if ev == nil || ev.GetOriginClientId() != cl.ClientID || ev.GetOriginClientSeq() != cseq {
				add("client %s saw commit %d acked @%d, but the log holds %v there", cl.Name, cseq, rseq, brief(ev))
			}
		}

		// Same order for everyone, caught up, no reload.
		if cl.Reloads != 0 {
			add("client %s reloaded from a snapshot %d time(s) after its first join", cl.Name, cl.Reloads)
		}
		if cl.Gaps != 0 {
			add("client %s was handed %d event(s) ahead of its cursor (out of order / gap)", cl.Name, cl.Gaps)
		}
		if cl.Cursor != head {
			add("client %s ended at room_seq %d, head is %d (did not catch up)", cl.Name, cl.Cursor, head)
		}
		if cl.BaseSeq > head {
			add("client %s joined at room_seq %d, beyond the log head %d", cl.Name, cl.BaseSeq, head)
			continue
		}
		if want := Fold(nil, in.Log[:cl.BaseSeq]); !equalState(cl.BaseState, want) {
			add("client %s join snapshot @%d differs from the log's prefix", cl.Name, cl.BaseSeq)
		}
		want := in.Log[cl.BaseSeq:]
		if len(cl.Applied) != len(want) {
			add("client %s applied %d events after its join @%d, the log has %d", cl.Name, len(cl.Applied), cl.BaseSeq, len(want))
		}
		for i := 0; i < len(cl.Applied) && i < len(want); i++ {
			if !sameEvent(cl.Applied[i], want[i]) {
				add("client %s applied %v as its %dth event, the log holds %v", cl.Name, brief(cl.Applied[i]), i+1, brief(want[i]))
				break
			}
		}
		if !equalState(cl.State, finalState) {
			add("client %s final state differs from a replay of the log", cl.Name)
		}
	}

	// At most one effective owner.
	recs := append([]AppendRecord(nil), in.Appends...)
	sort.Slice(recs, func(i, j int) bool { return recs[i].Seq < recs[j].Seq })
	bySeq := map[uint64]int{}
	tokenNode := map[uint64]string{}
	var lastTok uint64
	for _, r := range recs {
		bySeq[r.Seq]++
		if r.Token == 0 {
			add("room_seq %d was written by %s, which was never granted the room", r.Seq, r.Node)
		}
		if r.Token < lastTok {
			add("room_seq %d was written by %s under token %d after token %d had written (two owners writing)",
				r.Seq, r.Node, r.Token, lastTok)
		}
		if r.Token > lastTok {
			lastTok = r.Token
		}
		if n, ok := tokenNode[r.Token]; ok && n != r.Node && r.Token != 0 {
			add("token %d wrote from two nodes: %s and %s", r.Token, n, r.Node)
		}
		tokenNode[r.Token] = r.Node
		if in.RequireFencing && r.Superseded {
			add("room_seq %d was written by %s under superseded token %d (zombie write)", r.Seq, r.Node, r.Token)
		}
	}
	for seq, n := range bySeq {
		if n > 1 {
			add("room_seq %d landed %d times (overwrite)", seq, n)
		}
	}
	if uint64(len(bySeq)) != head && len(recs) > 0 {
		add("%d appends landed for %d log entries", len(bySeq), head)
	}
	return v
}

func short(id string) string {
	if len(id) > 8 {
		return id[:8]
	}
	return id
}

func brief(ev *aetherv1.Event) string {
	if ev == nil {
		return "nothing"
	}
	return fmt.Sprintf("{@%d %s/%d %s=%q}", ev.GetRoomSeq(), short(ev.GetOriginClientId()), ev.GetOriginClientSeq(),
		ev.GetBody().GetKvSet().GetKey(), ev.GetBody().GetKvSet().GetValue())
}
