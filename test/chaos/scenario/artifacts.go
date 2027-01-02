package scenario

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/SamarthParnami/aether/test/chaos/history"
)

// writeArtifacts writes what a failed test leaves behind to $AETHER_CHAOS_ARTIFACTS/<test>/ (CI uploads the
// directory): every history as JSONL, every node's output, and the room's log if there is one to read. The
// seed replays a run's choices, not its timing, so this may be all there is of a failure.
func writeArtifacts(t testing.TB, clients []history.Client, outputs map[string][]byte, log any) {
	dir := os.Getenv("AETHER_CHAOS_ARTIFACTS")
	if dir == "" || !t.Failed() {
		return
	}
	dir = filepath.Join(dir, strings.NewReplacer("/", "_", " ", "_").Replace(t.Name()))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Logf("artifacts: %v", err)
		return
	}
	write := func(name string, b []byte) {
		if err := os.WriteFile(filepath.Join(dir, name), b, 0o644); err != nil {
			t.Logf("artifacts: %v", err)
		}
	}
	for _, h := range clients {
		var b bytes.Buffer
		_ = history.WriteJSONL(&b, h.Records)
		write(h.Name+".jsonl", b.Bytes())
	}
	for name, out := range outputs {
		write(name+".log", out)
	}
	if log != nil {
		b, err := json.MarshalIndent(log, "", " ")
		if err != nil {
			b = []byte(err.Error())
		}
		write("room-log.json", b)
	}
	t.Logf("artifacts in %s", dir)
}
