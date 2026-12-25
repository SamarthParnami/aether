package node

import (
	"context"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/coord"
	"github.com/SamarthParnami/aether/go/internal/logstore"
)

// Run is bounded by AETHER_DRAIN_TIMEOUT even when the code under the drain ignores its context —
// the stores are clients over a network, and one that wedges must not keep the process up until
// the kubelet's SIGKILL. (#74 review S1; these are its probes, kept as regression tests.)

// wedgedReleaseCoord is a lease store whose Release ignores its context until unwedged.
type wedgedReleaseCoord struct {
	coord.Coordinator
	wedge <-chan struct{}
}

func (c wedgedReleaseCoord) Release(context.Context, string, string) error {
	<-c.wedge
	return nil
}

// wedgedAppendLog is a log whose Append, once armed, ignores its context until unwedged. The
// runtime holds its lock across Append, so Runtime.Shutdown (the drain's lease release) waits too.
type wedgedAppendLog struct {
	logstore.LogStore
	wedge <-chan struct{}
	armed *atomic.Bool
}

func (l wedgedAppendLog) Append(ctx context.Context, room string, seq, epoch uint64, ev *aetherv1.Event) error {
	if l.armed.Load() {
		<-l.wedge
	}
	return l.LogStore.Append(ctx, room, seq, epoch, ev)
}

// drainBoundBudget is the AETHER_DRAIN_TIMEOUT these tests run with; runBoundedBy is how long
// past SIGTERM a bounded Run may take: the budget, the hard slack, and a margin for a loaded box.
const (
	drainBoundBudget = 2 * time.Second
	runBoundedBy     = drainBoundBudget + drainHardSlack + 4*time.Second
)

// runAfterSIGTERM starts a node on b with a 2s drain budget, joins a client to room-1, calls
// prepare, sends SIGTERM and returns Run's exit code, failing the test if Run outlives
// runBoundedBy. Afterwards it unwedges and waits for the drain to finish, so no goroutine of the
// node outlives the test.
func runAfterSIGTERM(t *testing.T, b Backends, unwedge func(), prepare func(context.Context, *wsClient)) int {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	n := startNode(t, testConfig(t, "node-1", map[string]string{"AETHER_DRAIN_TIMEOUT": drainBoundBudget.String()}),
		WithBackends(b))
	c := dialNode(ctx, t, n, "alice")
	c.join(ctx, "room-1", "n", 0)
	c.mustRecv(ctx)
	if prepare != nil {
		prepare(ctx, c)
	}

	sigs := make(chan os.Signal, 1)
	sigs <- syscall.SIGTERM
	exited := make(chan int, 1)
	start := time.Now()
	go func() { exited <- Run(n, sigs) }()
	var code int
	select {
	case code = <-exited:
		t.Logf("Run exited %d %v after SIGTERM (budget %v)", code, time.Since(start).Round(time.Millisecond), drainBoundBudget)
	case <-time.After(runBoundedBy):
		unwedge()
		t.Fatalf("Run still running %v after SIGTERM with AETHER_DRAIN_TIMEOUT=%v", runBoundedBy, drainBoundBudget)
	}

	unwedge()
	drained := make(chan struct{})
	go func() { _ = n.Drain(ctx); close(drained) }() // waits for the first drain to finish
	select {
	case <-drained:
	case <-time.After(10 * time.Second):
		t.Fatal("the abandoned drain did not finish once unwedged")
	}
	return code
}

func wedge() (<-chan struct{}, func()) {
	ch := make(chan struct{})
	var once sync.Once
	return ch, func() { once.Do(func() { close(ch) }) }
}

// A lease Release that ignores its context: the drain abandons it at the deadline, and Run exits 1.
func TestRunIsBoundedByAWedgedLeaseRelease(t *testing.T) {
	ch, unwedge := wedge()
	t.Cleanup(unwedge)
	b := MemoryBackends()
	b.Coord = wedgedReleaseCoord{Coordinator: b.Coord, wedge: ch}
	if code := runAfterSIGTERM(t, b, unwedge, nil); code != 1 {
		t.Fatalf("exit %d, want 1 (the leases were not released)", code)
	}
}

// A log Append that ignores its context while the runtime holds its lock: Shutdown waits on that
// lock, the drain abandons it at the deadline, and Run exits 1.
func TestRunIsBoundedByAWedgedAppend(t *testing.T) {
	ch, unwedge := wedge()
	t.Cleanup(unwedge)
	var armed atomic.Bool
	b := MemoryBackends()
	b.Log = wedgedAppendLog{LogStore: b.Log, wedge: ch, armed: &armed}
	code := runAfterSIGTERM(t, b, unwedge, func(ctx context.Context, c *wsClient) {
		armed.Store(true)
		c.commit(ctx, "room-1", 1, "k", "v")
		// The commit reaches Append (and wedges there, holding the runtime lock) well within this.
		time.Sleep(300 * time.Millisecond)
	})
	if code != 1 {
		t.Fatalf("exit %d, want 1 (the drain could not release the leases)", code)
	}
}

// A backend Close that ignores its context: every drain step is done, but finish() never returns,
// so Drain never does. Run gives up drainHardSlack after the budget and exits 1.
func TestRunIsBoundedByAWedgedBackendClose(t *testing.T) {
	ch, unwedge := wedge()
	t.Cleanup(unwedge)
	b := MemoryBackends()
	b.Close = func(context.Context) error { <-ch; return nil }
	if code := runAfterSIGTERM(t, b, unwedge, nil); code != 1 {
		t.Fatalf("exit %d, want 1 (the drain never finished)", code)
	}
}
