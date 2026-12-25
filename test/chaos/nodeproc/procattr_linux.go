//go:build linux

package nodeproc

import (
	"os/exec"
	"syscall"
)

// dieWithParent makes the kernel kill the node if the test binary dies first (a timeout panic, a
// kill -9 of go test), so no node outlives the run that started it.
func dieWithParent(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
}
