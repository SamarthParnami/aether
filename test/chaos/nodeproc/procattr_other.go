//go:build !linux

package nodeproc

import "os/exec"

// dieWithParent has no portable equivalent outside Linux; the test cleanup still kills the node.
func dieWithParent(*exec.Cmd) {}

// standsStill cannot tell outside Linux. The signal has been sent, and that has to do.
func standsStill(int) (bool, error) { return true, nil }
