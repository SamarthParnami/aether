//go:build !linux

package testenv

import "os/exec"

// dieWithParent is Linux-only (Pdeathsig); elsewhere children are stopped by test cleanup alone.
func dieWithParent(*exec.Cmd) {}

// listensOn cannot tell which process holds a port outside Linux; it trusts the TCP connect.
func listensOn(int, int) (bool, error) { return true, nil }
