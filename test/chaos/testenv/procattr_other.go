//go:build !linux

package testenv

import "os/exec"

// dieWithParent is Linux-only (Pdeathsig); elsewhere children are stopped by test cleanup alone.
func dieWithParent(*exec.Cmd) {}
