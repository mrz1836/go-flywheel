package main

import (
	"os"
	"syscall"
)

// virtualTerminal is ENABLE_VIRTUAL_TERMINAL_PROCESSING: the console acts on
// ANSI sequences instead of printing them.
const virtualTerminal = 0x4

// isTerminal reports whether f is a console that understands ANSI sequences.
// One that doesn't gets the output a pipe does. NUL is not a console.
func isTerminal(f *os.File) bool {
	conn, err := f.SyscallConn()
	if err != nil {
		return false
	}
	var (
		mode    uint32
		modeErr error
	)
	if err := conn.Control(func(fd uintptr) {
		modeErr = syscall.GetConsoleMode(syscall.Handle(fd), &mode)
	}); err != nil {
		return false
	}
	return modeErr == nil && mode&virtualTerminal != 0
}
