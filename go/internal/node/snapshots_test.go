package node

import (
	"context"
	"testing"
	"time"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
)

// The node keeps its rooms' logs short with what the runtime does by itself, and says how that goes.
func TestTheNodeCountsSnapshots(t *testing.T) {
	n := startNode(t, testConfig(t, "node-1", nil))
	body := &aetherv1.EventBody{Kind: &aetherv1.EventBody_KvSet{KvSet: &aetherv1.KeyValueSet{Key: "k", Value: []byte("v")}}}
	for seq := range uint64(100) {
		if _, _, err := n.rt.Commit(context.Background(), "room", "x", seq+1, body); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, 5*time.Second, "the snapshot to be written", func() bool {
		return scrape(t, n)[`aether_room_snapshots_total{outcome="written"}`] == 1
	})
	for _, outcome := range []string{"failed", "withheld", "untidied"} {
		if got, ok := scrape(t, n)[`aether_room_snapshots_total{outcome="`+outcome+`"}`]; !ok || got != 0 {
			t.Errorf("%s = %v, %v; want 0", outcome, got, ok)
		}
	}
}
