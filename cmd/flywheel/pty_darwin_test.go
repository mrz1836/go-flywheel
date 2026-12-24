package main

import (
	"bytes"
	"os"
	"syscall"
	"unsafe"
)

// ptySlave unlocks the pseudo-terminal behind master and returns its path.
func ptySlave(master *os.File) (string, error) {
	for _, request := range []uintptr{syscall.TIOCPTYGRANT, syscall.TIOCPTYUNLK} {
		if err := ptyControl(master, request, nil); err != nil {
			return "", err
		}
	}
	name := make([]byte, 128)
	if err := ptyControl(master, syscall.TIOCPTYGNAME, unsafe.Pointer(&name[0])); err != nil {
		return "", err
	}
	name, _, _ = bytes.Cut(name, []byte{0})
	return string(name), nil
}
