//go:build unix

package main

import (
	"os"
	"os/signal"
	"syscall"
)

// hangupNow returns what SIGHUP is to do to this process. It asks before the process
// takes the signal, since that ends its being ignored.
//
// The process's own terminal counts, not whether its input is one: `serve </dev/null`
// in a shell must still end with the shell.
func hangupNow() hangup {
	if signal.Ignored(syscall.SIGHUP) {
		return hangupIgnored
	}
	terminal, err := os.OpenFile("/dev/tty", os.O_RDONLY|syscall.O_NOCTTY, 0)
	if err != nil {
		return hangupReloads
	}
	_ = terminal.Close()
	return hangupStops
}
