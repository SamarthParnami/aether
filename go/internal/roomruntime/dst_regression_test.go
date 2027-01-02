package roomruntime_test

import "testing"

// Failover seeds that once found a bug, run on their own so they stay pinned whatever range the
// TestDST_FailoverConvergence sweep covers.
//
//   - 1: a stale owner whose memory lagged the log re-applied a lost-ack retry and rebuilt exactly
//     the event already stored at that seq. A log store that accepted such an exact repeat made the
//     runtime report the retry as applied, breaking exactly-once at the runtime. The logstore
//     contract refuses a taken seq even for an identical event (conformance case
//     ExactRepeatIsRefused), so the stale owner rebuilds from the log and dedups the retry.
func TestDST_FailoverRegressionSeeds(t *testing.T) {
	for _, seed := range []int64{1} {
		runFailoverScenario(t, seed)
	}
}
