package node

import (
	"strings"
	"testing"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
)

// The names go by position. A refusal without one would stop the node.
func TestEveryRefreshRefusalHasItsName(t *testing.T) {
	if len(refreshResults) != len(aetherv1.RefreshRefusal_name) {
		t.Fatalf("%d names for %d refusals", len(refreshResults), len(aetherv1.RefreshRefusal_name))
	}
	for i, name := range refreshResults {
		want := strings.TrimPrefix(aetherv1.RefreshRefusal_name[int32(i)], "REFRESH_REFUSAL_") //nolint:gosec // a handful
		if i == 0 {
			want = "OK"
		}
		if name != want {
			t.Errorf("refusal %d is counted as %s, want %s", i, name, want)
		}
	}
}
