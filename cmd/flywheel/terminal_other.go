//go:build !darwin && !linux && !windows

package main

import "os"

// isTerminal reports false: on a system the CLI has no check for, it writes
// what it writes to a pipe.
func isTerminal(*os.File) bool { return false }
