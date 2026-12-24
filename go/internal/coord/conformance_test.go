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
