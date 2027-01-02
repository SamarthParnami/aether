//go:build chaos

package node

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

// With -tags chaos the skew moves every clock the node does lease math with: a node 1h ahead
// mints leases that expire 1h + TTL from real time.
func TestChaosClockSkewAppliesToLeases(t *testing.T) {
	t.Cleanup(func() { skewNanos.Store(0) })
	b := MemoryBackends()
	n := startNode(t, testConfig(t, "skewed", nil), WithBackends(b),
		WithGetenv(MapEnv(map[string]string{chaosClockSkewEnv: "1h"})))

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c := dialNode(ctx, t, n, "alice")
	c.join(ctx, "r", "n", 0)
	c.mustRecv(ctx)

	// Read the lease as a node 1h ahead would; the expiry is about an hour past real time.
	l, ok, err := b.Coord.Current(ctx, "r", time.Now().Add(time.Hour))
	if err != nil || !ok {
		t.Fatalf("lease not visible to a skewed reader: ok=%v err=%v", ok, err)
	}
	if ahead := time.Until(l.Expiry); ahead < 59*time.Minute {
		t.Fatalf("lease expiry is %v from now, want ≈1h + TTL (skewed clock not used)", ahead)
	}
}

func TestChaosClockSkewAdminEndpoint(t *testing.T) {
	t.Cleanup(func() { skewNanos.Store(0) })
	n := startNode(t, testConfig(t, "n", nil))
	base := "http://" + n.AdminAddr().String() + "/chaos/clock-skew"

	req, _ := http.NewRequest(http.MethodPut, base+"?d=-3s", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || strings.TrimSpace(string(body)) != "-3s" {
		t.Fatalf("PUT skew = %d %q", resp.StatusCode, body)
	}
	if d := time.Until(n.now()); d > -2*time.Second || d < -4*time.Second {
		t.Fatalf("node clock offset %v after PUT -3s", d)
	}

	req, _ = http.NewRequest(http.MethodPut, base+"?d=soon", nil)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("PUT bad duration = %d, want 400", resp.StatusCode)
	}
}

func TestChaosClockSkewRejectsGarbage(t *testing.T) {
	if _, err := chaosClock(time.Now, MapEnv(map[string]string{chaosClockSkewEnv: "a while"}), testLogger(t)); err == nil {
		t.Fatal("a non-duration skew must fail startup in a chaos build")
	}
}

// ...and through Main it is a configuration error (exit 2), not a machine failure.
func TestChaosClockSkewGarbageExitsTwo(t *testing.T) {
	var out strings.Builder
	env := testEnv("n", map[string]string{chaosClockSkewEnv: "a while"})
	if code := Main([]string{"-dev"}, MapEnv(env), io.Discard, &out); code != 2 {
		t.Fatalf("exit %d, want 2; output:\n%s", code, out.String())
	}
}
