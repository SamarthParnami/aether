//go:build linux

package nodeproc

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
)

// dieWithParent makes the kernel kill the node if the test binary dies first (a timeout panic, a
// kill -9 of go test), so no node outlives the run that started it.
func dieWithParent(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
}

// standsStill reports whether every thread of process pid is stopped.
func standsStill(pid int) (bool, error) {
	stats, err := filepath.Glob(fmt.Sprintf("/proc/%d/task/*/stat", pid))
	if err != nil {
		return false, err
	}
	if len(stats) == 0 {
		return false, fmt.Errorf("nodeproc: no threads of process %d in /proc", pid)
	}
	for _, stat := range stats {
		b, err := os.ReadFile(stat)
		if err != nil {
			continue // a thread that has just ended
		}
		// "tid (name) state ...": the name may hold anything, so the state is what follows the last ')'.
		if rest := b[bytes.LastIndexByte(b, ')')+1:]; len(rest) < 2 || rest[1] != 'T' {
			return false, nil
		}
	}
	return true, nil
}
