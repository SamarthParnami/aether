package testenv

// Regression tests from the #87 delta review (telemetry guard), adopted as written.
//
// HARD RULE: these run only a FAKE java; the real DynamoDB Local is never started without both
// -disableTelemetry and DDB_LOCAL_TELEMETRY=0.

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
)

// checkOffline itself, on hand-built commands: it must refuse each missing or overridden guard.
func TestCheckOfflineRefusesEveryMissingOrOverriddenGuard(t *testing.T) {
	good := func() *exec.Cmd { return DynamoDBLocalCommand("/nonexistent/java", "/opt/ddb", t.TempDir(), 8123) }
	if err := checkOffline(good()); err != nil {
		t.Fatalf("refused the real builder's command: %v", err)
	}
	for name, edit := range map[string]func(c *exec.Cmd){
		"no -disableTelemetry": func(c *exec.Cmd) {
			var a []string
			for _, s := range c.Args {
				if s != "-disableTelemetry" {
					a = append(a, s)
				}
			}
			c.Args = a
		},
		"no env guard": func(c *exec.Cmd) {
			var e []string
			for _, s := range c.Env {
				if s != "DDB_LOCAL_TELEMETRY=0" {
					e = append(e, s)
				}
			}
			c.Env = e
		},
		"nil env (inherits)": func(c *exec.Cmd) { c.Env = nil },
		"guard overridden later in env": func(c *exec.Cmd) {
			c.Env = append(c.Env, "DDB_LOCAL_TELEMETRY=1")
		},
		"guard first, inherited value wins": func(c *exec.Cmd) {
			c.Env = append([]string{"DDB_LOCAL_TELEMETRY=0"}, "DDB_LOCAL_TELEMETRY=1", "HOME=/x")
		},
	} {
		c := good()
		edit(c)
		if err := checkOffline(c); err == nil {
			t.Errorf("%s: checkOffline accepted %q env-tail %q", name, c.Args, tail(c.Env))
		}
	}
}

func tail(e []string) []string {
	var out []string
	for _, s := range e {
		if strings.HasPrefix(s, "DDB_") {
			out = append(out, s)
		}
	}
	return out
}

// recTB records a Fatalf/Skipf and ends the calling goroutine, so DynamoDB(tb) can be observed
// refusing without failing this test.
type recTB struct {
	testing.TB
	mu  sync.Mutex
	msg string
}

func (r *recTB) Fatalf(f string, a ...any) { r.set("FATAL: " + fmt.Sprintf(f, a...)); runtime.Goexit() }
func (r *recTB) Skipf(f string, a ...any)  { r.set("SKIP: " + fmt.Sprintf(f, a...)); runtime.Goexit() }
func (r *recTB) Fatal(a ...any)            { r.set("FATAL: " + fmt.Sprint(a...)); runtime.Goexit() }
func (r *recTB) set(s string)              { r.mu.Lock(); r.msg = s; r.mu.Unlock() }

// DynamoDB(t) with a fake java: report whether it refused and what the fake was started with.
func TestDynamoDBStartsTheFakeJavaGuarded(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip()
	}
	fakes, rec, jarDir := t.TempDir(), t.TempDir(), t.TempDir()
	ddbReply := "HTTP/1.1 200 OK\r\nContent-Type: application/x-amz-json-1.0\r\nContent-Length: 17\r\nConnection: close\r\n\r\n{\"TableNames\":[]}"
	writeFake(t, fakes, rec, "java", ddbReply)
	if err := os.WriteFile(filepath.Join(jarDir, "DynamoDBLocal.jar"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", fakes+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv(envDynamoDB, "")
	t.Setenv(envDynamoDBDir, jarDir)
	tb := &recTB{TB: t}
	var ep string
	done := make(chan struct{})
	go func() { defer close(done); ep = DynamoDB(tb) }()
	<-done
	_, statErr := os.Stat(filepath.Join(rec, "java.argv"))
	ran := statErr == nil
	t.Logf("DynamoDB(tb) = %q, msg=%q, fake java ran=%v", ep, tb.msg, ran)
	if tb.msg != "" {
		if ran {
			t.Fatalf("refused (%s) but the fake java was started anyway", tb.msg)
		}
		t.Fatalf("DynamoDB(tb) refused or skipped: %s", tb.msg)
	}
	env := strings.Split(readRecord(t, rec, "java", "env"), "\n")
	var ddb []string
	for _, s := range env {
		if strings.HasPrefix(s, "DDB_LOCAL_TELEMETRY=") {
			ddb = append(ddb, s)
		}
	}
	argv := strings.Split(readRecord(t, rec, "java", "argv"), "\n")
	hasFlag := false
	for _, a := range argv {
		hasFlag = hasFlag || a == "-disableTelemetry"
	}
	if len(ddb) != 1 || ddb[0] != "DDB_LOCAL_TELEMETRY=0" || !hasFlag {
		t.Fatalf("fake java STARTED unguarded: env %q, -disableTelemetry=%v", ddb, hasFlag)
	}
}
