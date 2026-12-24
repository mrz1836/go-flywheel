//go:build darwin || linux

package main

import (
	"os"
	"syscall"
	"unsafe"
)

// isTerminal reports whether f is a terminal: a device that has terminal
// settings to read. The file mode can't tell, since /dev/null is a character
// device too.
func isTerminal(f *os.File) bool {
	conn, err := f.SyscallConn()
	if err != nil {
		return false
	}
	var (
		settings syscall.Termios
		errno    syscall.Errno
	)
	if err := conn.Control(func(fd uintptr) {
		_, _, errno = syscall.Syscall(syscall.SYS_IOCTL, fd, readTermios, uintptr(unsafe.Pointer(&settings)))
	}); err != nil {
		return false
	}
	return errno == 0
}
