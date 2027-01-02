package gateway_test

import (
	"fmt"
	"os"
	"testing"
	"time"

	"go.uber.org/goleak"
)

// TestMain fails the package when any of its tests leaves a goroutine running after it returns: a
// relay, a Tail, a ticker or a server that outlives its test is a leak in the code under test (or a
// test that does not shut down what it started), and over a long class it is memory that never
// comes back. The gateway's side of a connection ends a moment after its client's, so this waits for
// what is on its way out; what really leaked is still there after that.
func TestMain(m *testing.M) {
	code := m.Run()
	if code == 0 {
		err := goleak.Find()
		for deadline := time.Now().Add(10 * time.Second); err != nil && time.Now().Before(deadline); {
			err = goleak.Find()
		}
		if err != nil {
			fmt.Fprintf(os.Stderr, "the tests passed and left goroutines behind: %v\n", err)
			code = 1
		}
	}
	os.Exit(code)
}
