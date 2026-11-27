package slackdesktop

import (
	"database/sql"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"

	_ "modernc.org/sqlite"
)

const cookieQuery = `SELECT value, encrypted_value FROM cookies WHERE host_key=".slack.com" AND name="d"`

// readCookieRow returns the plaintext value (usually empty) and the encrypted
// value blob for the Slack `d` cookie.
//
// Slack keeps the Cookies DB open (often in WAL mode) while running, so we copy
// it, together with its -wal and -shm sidecars, into a private temp directory
// and read the copy. This avoids taking a lock on — or writing side-effect
// files into — Slack's live profile directory, and sidesteps cross-platform
// read-only DSN quirks. The sidecars matter: rows not yet checkpointed live
// only in the -wal file.
func readCookieRow(dbPath string) (string, []byte, error) {
	if _, err := os.Stat(dbPath); err != nil {
		return "", nil, ErrCookieDBMissing
	}

	tmp, err := copyToTemp(dbPath, IsFileLockError)
	if err != nil {
		return "", nil, err
	}
	defer os.RemoveAll(filepath.Dir(tmp))

	db, err := sql.Open("sqlite", tmp)
	if err != nil {
		return "", nil, err
	}
	defer db.Close()

	var plain string
	var enc []byte
	if err := db.QueryRow(cookieQuery).Scan(&plain, &enc); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			// DB exists but has no `d` cookie: installed, never signed in.
			return "", nil, ErrCookieDBMissing
		}
		return "", nil, err
	}
	return plain, enc, nil
}

// cookieTempPrefix names the private directories copyToTemp creates; see
// SweepStaleTemp.
const cookieTempPrefix = "slk-cookies-"

// copyToTemp copies src, plus its -wal and -shm sidecars when present, into a
// fresh private (0700) temp directory and returns the path of the copied main
// file. The caller must remove the whole directory, filepath.Dir of the result.
func copyToTemp(src string, isLockError func(error) bool) (string, error) {
	in, err := os.Open(src)
	if err != nil {
		// In Windows, a running Slack process locks the Cookie file,
		// preventing access to other processes. If the Cookie file is locked,
		// inform the user to close Slack and try again.
		if isLockError(err) {
			return "", ErrCookieLocked
		}
		if errors.Is(err, fs.ErrNotExist) {
			return "", ErrCookieDBMissing
		}
		return "", fmt.Errorf("%w: %w", ErrCookieDBUnreadable, err)
	}
	defer in.Close()

	dir, err := os.MkdirTemp("", cookieTempPrefix+"*")
	if err != nil {
		return "", err
	}
	dst := filepath.Join(dir, "Cookies")
	if err := copyStream(in, dst); err != nil {
		os.RemoveAll(dir)
		return "", err
	}
	for _, suffix := range []string{"-wal", "-shm"} {
		if err := copyOptional(src+suffix, dst+suffix); err != nil {
			os.RemoveAll(dir)
			return "", err
		}
	}
	return dst, nil
}

// copyOptional copies src to dst, treating a missing src as success.
func copyOptional(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return err
	}
	defer in.Close()
	return copyStream(in, dst)
}

// copyStream writes in to a new file at dst, which must not already exist.
func copyStream(in io.Reader, dst string) error {
	f, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	if _, err := io.Copy(f, in); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}
