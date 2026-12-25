//go:build chaos

package node

import (
	"fmt"
	"log/slog"
	"net/http"
	"sync/atomic"
	"time"
)

// chaosBuild reports whether the test-only chaos hooks are compiled in.
const chaosBuild = true

// skewNanos is the clock offset applied to this node's lease math. Process-wide on purpose: the
// chaos suite runs one node per process and moves that process's clock.
var skewNanos atomic.Int64

// chaosClock offsets base by AETHER_CHAOS_CLOCK_SKEW (a signed duration, e.g. "-3s") — how the
// real-services chaos suite gives nodes clocks that disagree. The offset applies to every clock the
// node does lease and membership math with, never to timers, so a skewed node still sleeps and
// times out in real time, exactly as a node with a wrong wall clock would.
//
// The skew can be changed at runtime through the admin listener (see registerChaosHandlers).
func chaosClock(base func() time.Time, getenv Getenv, log *slog.Logger) (func() time.Time, error) {
	if v, ok := getenv(chaosClockSkewEnv); ok && v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			return nil, fmt.Errorf("%s: %q is not a duration", chaosClockSkewEnv, v)
		}
		skewNanos.Store(int64(d))
		log.Warn("CHAOS BUILD: lease clock skewed", "skew", d)
	}
	return func() time.Time { return base().Add(time.Duration(skewNanos.Load())) }, nil
}

// registerChaosHandlers exposes GET/PUT /chaos/clock-skew on the admin listener (loopback by
// default): GET returns the current skew, PUT ?d=<duration> sets it — letting a running test move a
// node's clock mid-class without restarting it.
func registerChaosHandlers(mux *http.ServeMux, log *slog.Logger) {
	mux.HandleFunc("/chaos/clock-skew", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
		case http.MethodPut, http.MethodPost:
			d, err := time.ParseDuration(r.URL.Query().Get("d"))
			if err != nil {
				http.Error(w, "d must be a duration, e.g. ?d=-2s", http.StatusBadRequest)
				return
			}
			skewNanos.Store(int64(d))
			log.Warn("CHAOS BUILD: lease clock skew changed", "skew", d)
		default:
			http.Error(w, "GET or PUT", http.StatusMethodNotAllowed)
			return
		}
		_, _ = fmt.Fprintln(w, time.Duration(skewNanos.Load()).String())
	})
}
