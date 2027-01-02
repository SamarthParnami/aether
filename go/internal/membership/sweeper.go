package membership

import (
	"context"
	"math/rand/v2"
	"time"
)

// DefaultSweepInterval is the mean interval between one node's sweeps (see RunSweeper). An hour
// keeps the tail of dead rows that every View Scan reads to about an hour's worth, for about 730
// sweeps per node-month. COST: each is one eventually consistent Scan of the members table (a few
// RRU at most), well under $0.01 per node-month; see "Why a sweeper as well as TTL" in the dynamo
// package for what it saves.
const DefaultSweepInterval = time.Hour

// SweepFunc deletes the rows past their retention at now and reports how many it deleted:
// (*dynamo.Registry).Sweep, or a closure over (*Memory).Reap.
type SweepFunc func(ctx context.Context, now time.Time) (int, error)

// RunSweeper calls sweep with the process's real clock, time.Now, until ctx is done, and passes
// each result to report (which may be nil, and runs on RunSweeper's goroutine). It returns when
// ctx is done.
//
// Every node runs one. Sweeps need no election, because each delete is conditional and so
// idempotent across nodes; the jitter is what keeps them from arriving together. Each wait is
// drawn uniformly from [every/2, 3·every/2), and the first sweep also waits one, so a fleet that
// a deploy restarted at once spreads its sweeps over the interval instead of scanning together.
// A failed sweep is reported and the loop carries on: the next one starts over. A non-positive
// every means DefaultSweepInterval.
//
// The clock is time.Now on purpose. A sweeper deletes rows, so it must judge expiry on a real
// clock (see "Reaping" on Registry), never on a caller's or a test's. A real clock can still be
// wrong: dynamo's Sweep never judges later than DynamoDB's own clock, and reports a lead of more
// than a minute as an error, which is what report is for.
func RunSweeper(ctx context.Context, every time.Duration, sweep SweepFunc, report func(deleted int, err error)) {
	if every <= 0 {
		every = DefaultSweepInterval
	}
	for {
		wait := time.NewTimer(sweepDelay(every, rand.N[time.Duration]))
		select {
		case <-ctx.Done():
			wait.Stop()
			return
		case <-wait.C:
		}
		n, err := sweep(ctx, time.Now())
		if report != nil {
			report(n, err)
		}
	}
}

// sweepDelay is every/2 plus a draw from [0, every): uniform over [every/2, 3·every/2).
func sweepDelay(every time.Duration, draw func(time.Duration) time.Duration) time.Duration {
	return every/2 + draw(every)
}
