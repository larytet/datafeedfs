//go:build linux

package main

import (
	"os/exec"
	"syscall"
)

// dieWithParent makes the kernel kill the child when node-decode dies (ssh dropped, killed), so an aborted pass leaves no decompressor
// running on the node. The caller keeps its OS thread locked: the signal is tied to the thread that started the child.
func dieWithParent(command *exec.Cmd) {
	command.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
}
