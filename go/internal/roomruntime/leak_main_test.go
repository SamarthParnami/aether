package roomruntime_test

import (
	"testing"

	"go.uber.org/goleak"
)

// TestMain fails the package when any of its tests leaves a goroutine running after it returns: a
// relay, a Tail, a ticker or a server that outlives its test is a leak in the code under test (or a
// test that does not shut down what it started), and over a long class it is memory that never
// comes back. goleak retries for a short while, so goroutines that are already exiting do not
// count.
func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}
