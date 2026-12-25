//go:build !chaos

package node

import (
	"net/http"
	"testing"
	"time"
)

// A production build ignores AETHER_CHAOS_CLOCK_SKEW: no environment variable may move the clock a
// real node does lease math with.
func TestDefaultBuildIgnoresChaosClockSkew(t *testing.T) {
	if chaosBuild {
		t.Fatal("default build reports chaos hooks compiled in")
	}
	clock, err := chaosClock(time.Now, MapEnv(map[string]string{chaosClockSkewEnv: "1h"}), testLogger(t))
	if err != nil {
		t.Fatal(err)
	}
	if d := time.Until(clock()); d > time.Second || d < -time.Second {
		t.Fatalf("default build skewed the clock by %v", d)
	}
}

// ...and serves no chaos endpoints on the admin listener.
func TestDefaultBuildHasNoChaosEndpoints(t *testing.T) {
	n := startNode(t, testConfig(t, "n", nil), WithGetenv(MapEnv(map[string]string{chaosClockSkewEnv: "1h"})))
	if got := httpStatus(t, "http://"+n.AdminAddr().String()+"/chaos/clock-skew"); got != http.StatusNotFound {
		t.Fatalf("/chaos/clock-skew = %d in a default build, want 404", got)
	}
}
