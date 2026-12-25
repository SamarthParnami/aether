package buildinfo

import (
	"math/rand/v2"
	"testing"
)

// TEMPORARY, reverted in the next commit: fails about one run in four, to show that the flaky
// workflow turns red and names the test.
func TestTemporaryFlake(t *testing.T) {
	if rand.IntN(4) == 0 {
		t.Fatal("temporary flake")
	}
}
