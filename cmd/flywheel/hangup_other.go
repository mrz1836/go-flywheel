//go:build !unix

package main

// hangupNow returns that this system sends no SIGHUP.
func hangupNow() hangup { return hangupUnsupported }
