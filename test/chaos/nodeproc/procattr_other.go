//go:build !linux

package nodeproc

import "os/exec"

// dieWithParent has no portable equivalent outside Linux; the test cleanup still kills the node.
func dieWithParent(*exec.Cmd) {}
