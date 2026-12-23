//go:build unix

package workers

import (
	"os/exec"
	"syscall"
)

// isolateProcess gives cmd a process group of its own, so killProcess reaches
// the processes the command starts and not only the command itself. One that
// moves to a group or a session of its own is out of its reach.
func isolateProcess(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
}

// killProcess kills cmd's process group. When no signal can reach the group,
// what cmd.Process.Kill reports stands, which is os.ErrProcessDone for a command
// that has already exited.
func killProcess(cmd *exec.Cmd) error {
	if err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL); err != nil {
		return cmd.Process.Kill()
	}
	return nil
}
