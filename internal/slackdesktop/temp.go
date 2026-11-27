package slackdesktop

import (
	"os"
	"strings"
	"time"
)

// localStorageTempPrefix names the directories copyDirToTemp creates. It must
// match the pattern in localstorage.go; TestLocalStorageTempPrefix checks it.
const localStorageTempPrefix = "slk-ls-"

// SweepStaleTemp removes copies of the Slack profile databases, owned by the
// current user and last modified more than maxAge ago, that an earlier process
// left in the temp directory because it was killed before it could clean up.
// Pick maxAge well above how long one read takes, so a copy that another
// process is still using is never removed. Errors are ignored: this is
// best-effort housekeeping.
func SweepStaleTemp(maxAge time.Duration) {
	dir := os.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		return
	}
	defer root.Close()
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	cutoff := time.Now().Add(-maxAge)
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasPrefix(name, localStorageTempPrefix) && !strings.HasPrefix(name, cookieTempPrefix) {
			continue
		}
		info, err := root.Lstat(name)
		if err != nil || !info.ModTime().Before(cutoff) || !ownedByCurrentUser(info) {
			continue
		}
		// Lstat never follows a symlink, so a link planted under one of our
		// prefixes is left alone: only real directories are removed.
		if info.IsDir() {
			root.RemoveAll(name)
		}
	}
}
