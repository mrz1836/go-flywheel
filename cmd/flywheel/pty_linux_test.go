package main

import (
	"os"
	"strconv"
	"syscall"
	"unsafe"
)

// ptySlave unlocks the pseudo-terminal behind master and returns its path.
func ptySlave(master *os.File) (string, error) {
	var lock int32
	if err := ptyControl(master, syscall.TIOCSPTLCK, unsafe.Pointer(&lock)); err != nil {
		return "", err
	}
	var number uint32
	if err := ptyControl(master, syscall.TIOCGPTN, unsafe.Pointer(&number)); err != nil {
		return "", err
	}
	return "/dev/pts/" + strconv.FormatUint(uint64(number), 10), nil
}
