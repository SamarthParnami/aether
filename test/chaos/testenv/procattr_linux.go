package testenv

import (
	"os/exec"
	"syscall"
)

// dieWithParent makes the kernel kill the child if the test process dies first (a timeout's
// SIGQUIT, a SIGKILL), so a crashed test run never leaves a DynamoDB Local or redis-server behind.
func dieWithParent(cmd *exec.Cmd) {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.Pdeathsig = syscall.SIGKILL
}
