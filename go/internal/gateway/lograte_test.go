package gateway

import (
	"bytes"
	"log"
	"os"
	"strings"
	"testing"
	"time"
)

// sampledLog writes at most one line per refusalLogEvery and reports what it held back.
func TestSampledLog(t *testing.T) {
	var buf bytes.Buffer
	log.SetOutput(&buf)
	defer log.SetOutput(os.Stderr)
	flags := log.Flags()
	log.SetFlags(0)
	defer log.SetFlags(flags)

	var l sampledLog
	t0 := time.Unix(1_900_000_000, 0)
	for _, at := range []time.Duration{0, time.Second, refusalLogEvery - time.Nanosecond, refusalLogEvery, refusalLogEvery + time.Second, 3 * refusalLogEvery} {
		l.event(t0.Add(at), "refused")
	}
	want := "refused\nrefused (2 more since the last line)\nrefused (1 more since the last line)\n"
	if got := buf.String(); got != want {
		t.Fatalf("log =\n%s\nwant\n%s", got, want)
	}
	if strings.Count(buf.String(), "\n") != 3 {
		t.Fatal("line count")
	}
}
