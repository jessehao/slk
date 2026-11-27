//go:build windows

package slackdesktop

import "io/fs"

// ownedByCurrentUser: the Windows temp directory is per-user already.
func ownedByCurrentUser(fs.FileInfo) bool { return true }
