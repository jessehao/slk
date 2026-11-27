//go:build !windows

package main

import "syscall"

// listenDisableCoreDumps keeps a crash from writing the session token to a core file.
func listenDisableCoreDumps() error {
	return syscall.Setrlimit(syscall.RLIMIT_CORE, &syscall.Rlimit{})
}
