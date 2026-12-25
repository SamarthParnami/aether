package roomruntime_test

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/roomruntime"
)

// lockedBuffer is a log sink safe to write from the runtime's goroutines and read from the test's.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// A binary that forgets Start keeps working for one lease TTL and then quietly loses every room only
// readers hold. That mistake must be loud: the first stream opened without the loop is reported at
// ERROR, once per runtime, naming the fix, and so is one opened after the loop was stopped. A runtime
// whose loop runs, or whose caller drives RenewOwned itself (WithManualRenewal), reports nothing.
func TestAStreamOpenedWithoutTheRenewalLoopIsReportedAtError(t *testing.T) {
	for _, tc := range []struct {
		name  string
		opts  []roomruntime.Option
		start bool
		stop  bool
		want  int
	}{
		{name: "never started", want: 1},
		{name: "started", start: true},
		{name: "started then stopped", start: true, stop: true, want: 1},
		{name: "manual renewal", opts: []roomruntime.Option{roomruntime.WithManualRenewal()}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var sink lockedBuffer
			c := newCluster(coord.NewMemory())
			opts := append([]roomruntime.Option{
				roomruntime.WithLogger(slog.New(slog.NewTextHandler(&sink, nil))),
				newTickers().option(),
			}, tc.opts...)
			a := c.node("A", opts...)
			if tc.start {
				a.Start()
			}
			if tc.stop {
				a.Stop()
			}
			defer a.Stop()
			for i, room := range []string{"r1", "r1", "r2"} {
				mustCommit(t, a, room, "x", uint64(i+1))
				startReader(ctx, t, a, room)
			}
			out := sink.String()
			if got := strings.Count(out, "level=ERROR"); got != tc.want {
				t.Fatalf("ERROR records = %d, want %d:\n%s", got, tc.want, out)
			}
			if tc.want > 0 && !strings.Contains(out, "call Start") {
				t.Fatalf("the report does not name the fix:\n%s", out)
			}
		})
	}
}
