package coord_test

import (
	"testing"

	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/coord/coordtest"
)

// TestMemoryConformance holds the in-memory coordinator to the same contract suite the durable
// adapter runs, so the default coordinator every other package's tests use cannot drift from the
// behaviour production gets.
func TestMemoryConformance(t *testing.T) {
	coordtest.Run(t, func(*testing.T) coord.Coordinator { return coord.NewMemory() })
}

// sharedStore is one coordinator for every case of every -count iteration: what a single shared
// table looks like to the suite.
var sharedStore = coord.NewMemory()

// TestMemoryConformanceSharedStore pins coordtest.Run's promise that one shared store is safe,
// because every case's rooms carry their own prefix. It also catches bugs that only show when
// rooms share a store, such as a key truncated so two rooms alias, or one clock for the whole
// store rather than per room.
func TestMemoryConformanceSharedStore(t *testing.T) {
	coordtest.Run(t, func(*testing.T) coord.Coordinator { return sharedStore })
}
