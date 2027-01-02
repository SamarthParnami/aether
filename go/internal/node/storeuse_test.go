package node

import (
	"context"
	"testing"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
)

// The node says how often its rooms were read from the log, and how often they waited for a store that did not
// answer: never, here.
func TestTheNodeCountsWhatItAsksOfItsStores(t *testing.T) {
	n := startNode(t, testConfig(t, "node-1", nil))
	body := &aetherv1.EventBody{Kind: &aetherv1.EventBody_KvSet{KvSet: &aetherv1.KeyValueSet{Key: "k", Value: []byte("v")}}}
	for _, room := range []string{"room-1", "room-2"} {
		if _, _, err := n.rt.Commit(context.Background(), room, "x", 1, body); err != nil {
			t.Fatal(err)
		}
	}
	got := scrape(t, n)
	for name, want := range map[string]float64{
		"aether_room_rebuilds_total":                         2,
		"aether_room_catch_ups_total":                        0,
		"aether_room_requests_spared_total":                  0,
		`aether_room_store_pauses_total{call="lease_claim"}`: 0,
		`aether_room_store_pauses_total{call="log_read"}`:    0,
		`aether_room_store_pauses_total{call="log_write"}`:   0,
	} {
		if v, ok := got[name]; !ok || v != want {
			t.Errorf("%s = %v, %v; want %v", name, v, ok, want)
		}
	}
}
