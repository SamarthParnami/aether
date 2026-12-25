package coordtest_test

import (
	"testing"

	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/coord/coordtest"
)

// TestFaultyWithNoFaultsArmedIsConformant — an unarmed Faulty must be indistinguishable from what
// it wraps, or every test that wraps a coordinator "just in case" is testing a different contract.
func TestFaultyWithNoFaultsArmedIsConformant(t *testing.T) {
	coordtest.Run(t, func(*testing.T) coord.Coordinator { return coordtest.New(coord.NewMemory()) })
}
