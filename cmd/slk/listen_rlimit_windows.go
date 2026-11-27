//go:build windows

package main

// listenDisableCoreDumps is a no-op: Windows has no RLIMIT_CORE.
func listenDisableCoreDumps() error { return nil }
