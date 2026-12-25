//go:build !chaos

package node

import (
	"log/slog"
	"net/http"
	"time"
)

// chaosBuild reports whether the test-only chaos hooks are compiled in. Production builds have none:
// the hooks live in chaos_on.go, compiled only with -tags chaos.
const chaosBuild = false

// chaosClock returns base unchanged. A production binary must not let an environment variable move
// its lease clock, so AETHER_CHAOS_CLOCK_SKEW is ignored here — loudly, so a chaos harness that
// forgot the build tag finds out instead of measuring an unskewed run.
func chaosClock(base func() time.Time, getenv Getenv, log *slog.Logger) (func() time.Time, error) {
	if v, ok := getenv(chaosClockSkewEnv); ok && v != "" {
		log.Warn("ignoring "+chaosClockSkewEnv+": this binary was built without -tags chaos", "value", v)
	}
	return base, nil
}

// registerChaosHandlers adds nothing to the admin mux outside chaos builds.
func registerChaosHandlers(*http.ServeMux, *slog.Logger) {}
