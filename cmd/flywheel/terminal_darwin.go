package main

import "syscall"

// readTermios is the ioctl that reads a terminal's settings.
const readTermios = syscall.TIOCGETA
