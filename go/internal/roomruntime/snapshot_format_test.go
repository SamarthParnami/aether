package roomruntime

import (
	"encoding/hex"
	"reflect"
	"testing"

	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/roomcore"
)

func sampleSnapshot() roomcore.Snapshot {
	return roomcore.Snapshot{
		RoomSeq: 300,
		State: &aetherv1.RoomState{
			Entries: map[string][]byte{"k": []byte("v")}, Mutes: map[string]bool{"ann": true},
			RaisedHands: []string{"bo"}, Removed: []string{"cy"},
			Slide: &aetherv1.SlideSet{DeckId: "deck", SlideIndex: 3},
		},
		Dedup: map[string]uint64{"ann": 7, "call_1": 1, "call_2": 1},
		Calls: []string{"call_2", "call_1"},
	}
}

func TestASnapshotIsReadAsItWasWritten(t *testing.T) {
	want := sampleSnapshot()
	blob, err := encodeSnapshot(want)
	if err != nil {
		t.Fatal(err)
	}
	got, err := decodeSnapshot(blob, 300)
	if err != nil {
		t.Fatal(err)
	}
	if got.RoomSeq != 300 || !proto.Equal(got.State, want.State) || !reflect.DeepEqual(got.Dedup, want.Dedup) ||
		!reflect.DeepEqual(got.Calls, want.Calls) || got.Partial {
		t.Fatalf("read %+v, wrote %+v", got, want)
	}
}

// Rooms live longer than versions of this code: a snapshot that the first version wrote has to be read by every
// later one. If this fails, the format changed, and needs a version of its own next to this one.
func TestTheFirstFormatIsStillRead(t *testing.T) {
	const stored = "41530100006480dcc508ac0212230a060a016b12017612080a046465636b10031a070a03616e6e10012202626f320263791a070a03616e6e10071a0a0a0663616c6c5f3110011a0a0a0663616c6c5f321001220663616c6c5f32220663616c6c5f31"
	blob, err := hex.DecodeString(stored)
	if err != nil {
		t.Fatal(err)
	}
	got, err := decodeSnapshot(blob, 300)
	if err != nil {
		t.Fatal(err)
	}
	want := sampleSnapshot()
	if !proto.Equal(got.State, want.State) || !reflect.DeepEqual(got.Dedup, want.Dedup) || !reflect.DeepEqual(got.Calls, want.Calls) {
		t.Fatalf("read %+v, want %+v", got, want)
	}
}

// Whatever happens to a stored snapshot, it is not served.
func TestADamagedSnapshotIsRefused(t *testing.T) {
	blob, err := encodeSnapshot(sampleSnapshot())
	if err != nil {
		t.Fatal(err)
	}
	for i := range len(blob) * 8 {
		bad := append([]byte{}, blob...)
		bad[i/8] ^= 1 << (i % 8)
		if _, err := decodeSnapshot(bad, 300); err == nil {
			t.Fatalf("with bit %d turned over it was read", i)
		}
	}
	for n := range len(blob) {
		if _, err := decodeSnapshot(blob[:n], 300); err == nil {
			t.Fatalf("cut to %d of %d bytes it was read", n, len(blob))
		}
	}
	if _, err := decodeSnapshot(blob, 299); err == nil {
		t.Fatal("it was read as the snapshot of another room_seq")
	}
}
