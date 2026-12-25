package membership_test

import (
	"errors"
	"testing"
	"time"

	"github.com/SamarthParnami/aether/go/internal/membership"
)

// TestLiveViewMalformedLiveRowDoesNotHideFleetExpired — the decision "nothing live" is taken on
// the View NewView builds, not on a count of rows. A live row with no address (only a corrupt or
// hand-written store row can hold one: Register refuses it) is dropped from the View, so it must
// not also suppress ErrFleetExpired and make a fleet with nothing to place on look merely empty.
func TestLiveViewMalformedLiveRowDoesNotHideFleetExpired(t *testing.T) {
	now := time.Unix(1000, 0)
	rows := []membership.Registration{
		{Node: membership.Node{ID: "a", Addr: ""}, Epoch: 1, Expiry: now.Add(time.Minute)},
		{Node: membership.Node{ID: "", Addr: "10.0.0.2:7001"}, Epoch: 1, Expiry: now.Add(time.Minute)},
		{Node: membership.Node{ID: "b", Addr: "10.0.0.3:7001"}, Epoch: 1, Expiry: now.Add(-time.Second)},
	}
	v, err := membership.LiveView(rows, now)
	if !errors.Is(err, membership.ErrFleetExpired) || v.Len() != 0 {
		t.Fatalf("LiveView = (%d nodes, %v), want (0, ErrFleetExpired)", v.Len(), err)
	}

	// With a routable live row alongside, it is an ordinary view holding just that row.
	rows = append(rows, membership.Registration{Node: membership.Node{ID: "c", Addr: "10.0.0.4:7001"}, Epoch: 1, Expiry: now.Add(time.Minute)})
	v, err = membership.LiveView(rows, now)
	if err != nil || v.Len() != 1 || v.Nodes()[0].ID != "c" {
		t.Fatalf("LiveView with one routable live row = (%+v, %v), want only c", v.Nodes(), err)
	}
}
