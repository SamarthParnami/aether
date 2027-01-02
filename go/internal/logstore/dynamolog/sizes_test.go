package dynamolog_test

import (
	"bytes"
	"context"
	"math"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/SamarthParnami/aether/go/internal/logstore"
	"github.com/SamarthParnami/aether/go/internal/logstore/dynamolog"
	"github.com/SamarthParnami/aether/go/internal/logstore/logstoretest"
)

// logstore.MaxEventBytes leaves room for an item's key and attributes. An event and a snapshot of
// exactly that size, and the parts of a larger snapshot, are stored under DynamoDB's own item
// accounting even in a room whose id is as long as DynamoDB allows a partition key (2048 bytes),
// written at the largest epoch. Had MaxEventBytes been set too close to the 400 KB item limit,
// DynamoDB would refuse these with a validation error: an unknown outcome the owner would retry.
func TestSizeLimitFitsTheLongestItem(t *testing.T) {
	t.Parallel()
	db := newClient(t, nil)
	s := dynamolog.New(db, newTables(t, db), dynamolog.WithCallTimeout(suiteTimeout))
	ctx, cancel := context.WithTimeout(context.Background(), 2*suiteTimeout)
	defer cancel()
	room := strings.Repeat("r", 2048)

	ev := logstoretest.EventOfSize(t, room, 1, logstore.MaxEventBytes)
	if err := s.Append(ctx, room, 1, math.MaxUint64, ev); err != nil {
		t.Fatalf("Append(an event of MaxEventBytes in a 2048-byte room): %v", err)
	}
	got, err := s.Read(ctx, room, 0)
	if err != nil || len(got) != 1 || !proto.Equal(got[0], ev) {
		t.Fatalf("Read = %d events, %v; want the event back", len(got), err)
	}

	data := bytes.Repeat([]byte{0xa5}, logstore.MaxEventBytes)
	if err := s.WriteSnapshot(ctx, room, 1, math.MaxUint64, data); err != nil {
		t.Fatalf("WriteSnapshot(a blob of MaxEventBytes in a 2048-byte room): %v", err)
	}
	snap, seq, ok, err := s.ReadSnapshot(ctx, room)
	if err != nil || !ok || seq != 1 || !bytes.Equal(snap, data) {
		t.Fatalf("ReadSnapshot = %d bytes at seq %d, ok %v, %v; want the blob back", len(snap), seq, ok, err)
	}

	// A larger blob goes in parts: each part is up to MaxEventBytes of data under the same longest
	// partition key, a part key of up to 26 digits and the largest epoch. Each must fit an item.
	big := bytes.Repeat([]byte{0x5a}, 2*logstore.MaxEventBytes+1)
	if err := s.WriteSnapshot(ctx, room, 1, math.MaxUint64, big); err != nil {
		t.Fatalf("WriteSnapshot(a blob of 2·MaxEventBytes+1 in a 2048-byte room): %v", err)
	}
	snap, seq, ok, err = s.ReadSnapshot(ctx, room)
	if err != nil || !ok || seq != 1 || !bytes.Equal(snap, big) {
		t.Fatalf("ReadSnapshot = %d bytes at seq %d, ok %v, %v; want the %d-byte blob back", len(snap), seq, ok, err, len(big))
	}
	if kept, err := s.PruneSnapshots(ctx, room, 1, math.MaxUint64); err != nil || len(kept) != 1 || kept[0] != 1 {
		t.Fatalf("PruneSnapshots(keep 1) in a 2048-byte room = %v, %v; want [1]", kept, err)
	}
	if err := s.Compact(ctx, room, 1, math.MaxUint64); err != nil {
		t.Fatalf("Compact(1) in a 2048-byte room: %v", err)
	}
}
