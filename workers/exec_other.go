//go:build !unix

package workers

import "os/exec"

// isolateProcess does nothing: this system has no process groups to signal.
func isolateProcess(*exec.Cmd) {}

// killProcess kills the command alone. A process it started runs on, and the
// attempt stops waiting for that process's output after processWaitDelay.
func killProcess(cmd *exec.Cmd) error { return cmd.Process.Kill() }
