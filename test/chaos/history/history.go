// Package history is the record format shared by the chaos harness's client drivers (which write
// it) and the history checker (which judges it).
//
// A client history is the ordered list of what one client driver did and observed on the wire:
// every transport (re)connect, every Join it sent and Joined it received, every durable Event it
// received (and whether it applied it), every commit it submitted and saw confirmed, and its final
// materialized state once the scenario is quiet. Drivers in any language emit the same records as
// JSON lines (one [Record] per line), so the Go driver, the TypeScript driver over the real
// @aether-rt/client, and an old-revision client are all checked by the same code.
//
// Bodies travel as protobuf-encoded aether.v1.EventBody bytes (base64 in JSON). The checker compares
// them by decoding and proto.Equal, never byte-for-byte, so Go and TypeScript serializers may
// differ in field order without tripping it.
package history

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
)

// Kind classifies a [Record].
type Kind string

// Record kinds. The checker reads only what it needs; drivers may emit the informational kinds
// (Dial, Drop, Status, Nack, Error, Gap, Ephemeral, Note) to make a failing seed's story legible.
const (
	// Dial is a transport (re)connect attempt. Note names the target (gateway URL / proxy).
	Dial Kind = "dial"
	// Drop is a transport closed by the peer or the network (not by the driver). Note says why.
	Drop Kind = "drop"
	// Join is a Join frame sent. Seq is from_seq (0 = fresh join, >0 = resume from that cursor).
	Join Kind = "join"
	// Joined is a Joined frame received. ClientID is the server-assigned client_id, Head is
	// current_seq. If the frame carried a snapshot, Snapshot is true, Seq is the snapshot's
	// room_seq, State its entries and RoomState (when the driver can produce it) the whole
	// snapshot; the driver adopted it as its new base.
	Joined Kind = "joined"
	// Event is a durable Event received. Seq is room_seq, ClientID/ClientSeq are
	// origin_client_id/origin_client_seq, Body the encoded EventBody. Applied reports whether the
	// driver folded it into its state (false = an idempotent replay at or below its cursor, or a
	// gap it refused to apply).
	Event Kind = "event"
	// Commit is a commit submitted for the first time: ClientSeq, Body.
	Commit Kind = "commit"
	// Resend is a re-send of an outstanding (unconfirmed) commit: ClientSeq.
	Resend Kind = "resend"
	// Confirm is an own commit confirmed by its Event fanning back ("fan-out is the ack"):
	// ClientSeq, and Seq = the room_seq it was confirmed at when the driver knows it (0 if not).
	Confirm Kind = "confirm"
	// Unconfirmed is a commit the driver gave up on without a confirmation (e.g. the SDK's
	// CommitUnconfirmedError). Its durability is unknown: it may or may not be in the log, but if
	// it is, it must be there exactly once. Giving up is itself a terminal error the app sees.
	Unconfirmed Kind = "unconfirmed"
	// Fatal is a terminal failure the client stopped recovering from — e.g. the SDK rejected
	// connect() with a terminal join error, or closed the room itself: Code, Msg. Unless the
	// scenario expects it, the checker treats it as a broken "never a terminal error" guarantee.
	Fatal Kind = "fatal"
	// Nack is a Nack frame received: ClientSeq, Reason (the NackReason enum name).
	Nack Kind = "nack"
	// Status is a RoomStatus frame received: Live.
	Status Kind = "status"
	// Error is an Error frame received: Code, Msg.
	Error Kind = "error"
	// Gap is a room_seq gap the driver detected: Seq = the room_seq received, Head = the one it
	// expected (cursor+1).
	Gap Kind = "gap"
	// Ephemeral is an Ephemeral frame received: ClientID = origin_client_id.
	Ephemeral Kind = "eph"
	// Final is the driver's end-of-run summary, emitted once the scenario is quiet: Seq = its
	// cursor (highest applied room_seq), State = its materialized entries, RoomState = its whole
	// materialized state when the driver can produce it.
	Final Kind = "final"
	// Note is free-form driver commentary (Note).
	Note Kind = "note"
)

// Kinds lists every record kind. A kind is matched exactly: "Event" is not "event".
var Kinds = []Kind{
	Dial, Drop, Join, Joined, Event, Commit, Resend, Confirm, Unconfirmed, Fatal, Nack, Status, Error,
	Gap, Ephemeral, Final, Note,
}

// Valid reports whether k is one of [Kinds].
func (k Kind) Valid() bool { return slices.Contains(Kinds, k) }

// RoomScoped reports whether a record of kind k must name its room. Transport records (Dial,
// Drop), Note, Error (a server Error frame carries no room) and Fatal (a client may stop as a
// whole) may omit it; everything else happens in one room.
func (k Kind) RoomScoped() bool {
	switch k {
	case Dial, Drop, Note, Error, Fatal:
		return false
	}
	return k.Valid()
}

// Validate reports why r is not a well-formed record, or nil. The checker judges only valid
// records: a misspelt kind or a room-scoped record without its room is a harness bug that would
// otherwise be skipped silently (a "fatl" would hide a terminal failure, a "rejoin" a reload).
func (r *Record) Validate() error {
	switch {
	case r.Kind == "":
		return errors.New(`record has no "k" (kind)`)
	case !r.Kind.Valid():
		return fmt.Errorf("unknown record kind %q", r.Kind)
	case r.Room == "" && r.Kind.RoomScoped():
		return fmt.Errorf("%s record has no room", r.Kind)
	}
	return nil
}

// Record is one entry of a client history.
type Record struct {
	Kind Kind   `json:"k"`
	Room string `json:"room,omitempty"`
	// At is the driver's monotonic clock, nanoseconds since it started. Informational only: the
	// checker never orders records by it (records are already in observation order).
	At        int64             `json:"at,omitempty"`
	Seq       uint64            `json:"seq,omitempty"`
	Head      uint64            `json:"head,omitempty"`
	ClientID  string            `json:"cid,omitempty"`
	ClientSeq uint64            `json:"cseq,omitempty"`
	Body      []byte            `json:"body,omitempty"`
	Applied   bool              `json:"applied,omitempty"`
	Snapshot  bool              `json:"snap,omitempty"`
	State     map[string][]byte `json:"state,omitempty"`
	// RoomState is the protobuf-encoded aether.v1.RoomState of the driver's full materialized state
	// (entries plus the classroom fields), on Final and snapshot Joined records. Nil when the
	// driver cannot produce it (e.g. an SDK that predates the classroom reducer); the state of an
	// empty room is zero bytes long, and not nil.
	RoomState []byte `json:"rs,omitzero"`
	Live      bool   `json:"live,omitempty"`
	Reason    string `json:"reason,omitempty"`
	Code      string `json:"code,omitempty"`
	Msg       string `json:"msg,omitempty"`
	Note      string `json:"note,omitempty"`
}

// Client is one client driver's full history.
type Client struct {
	// Name identifies the driver in reports (e.g. "go-3", "ts-1", "old-ts-0"). Unique per scenario.
	Name    string
	Records []Record
}

// Append adds a record.
func (c *Client) Append(r Record) { c.Records = append(c.Records, r) }

// WriteJSONL writes records as JSON lines.
func WriteJSONL(w io.Writer, recs []Record) error {
	enc := json.NewEncoder(w)
	for i := range recs {
		if err := enc.Encode(&recs[i]); err != nil {
			return err
		}
	}
	return nil
}

// ReadJSONL parses JSON-line records. Blank lines are skipped; any other unparsable line is an
// error naming its line number (a driver that prints garbage is a harness bug, not noise).
func ReadJSONL(r io.Reader) ([]Record, error) {
	var out []Record
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64<<10), 64<<20)
	for n := 1; sc.Scan(); n++ {
		line := sc.Bytes()
		if len(line) == 0 {
			continue
		}
		rec, err := ParseRecord(line)
		if err != nil {
			return out, fmt.Errorf("history: line %d: %w", n, err)
		}
		out = append(out, rec)
	}
	return out, sc.Err()
}

// ParseRecord decodes one JSON record strictly: an unknown field, trailing data after the object
// or a record [Record.Validate] rejects (no kind, an unknown or capitalised kind, a room-scoped
// kind without a room) is an error. A driver that writes a field the checker does not read has
// drifted from this format, and drift must fail loudly rather than be judged as something else.
func ParseRecord(line []byte) (Record, error) {
	var rec Record
	dec := json.NewDecoder(bytes.NewReader(line))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&rec); err != nil {
		return Record{}, err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return Record{}, errors.New("trailing data after the record")
	}
	if err := rec.Validate(); err != nil {
		return Record{}, err
	}
	return rec, nil
}
