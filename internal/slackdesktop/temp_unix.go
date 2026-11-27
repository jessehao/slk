//go:build !windows

package slackdesktop

import (
	"io/fs"
	"os"
	"syscall"
)

// ownedByCurrentUser guards SweepStaleTemp on systems where the temp directory
// is shared between users.
func ownedByCurrentUser(info fs.FileInfo) bool {
	stat, ok := info.Sys().(*syscall.Stat_t)
	return ok && stat.Uid == uint32(os.Geteuid())
}
