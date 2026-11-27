package slackdesktop

import (
	"database/sql"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestSweepStaleTemp(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("TMPDIR", dir)
	t.Setenv("TEMP", dir)
	old := filepath.Join(dir, localStorageTempPrefix+"old")
	oldCookie := filepath.Join(dir, cookieTempPrefix+"old")
	fresh := filepath.Join(dir, localStorageTempPrefix+"fresh")
	unrelated := filepath.Join(dir, "unrelated")
	for _, path := range []string{old, oldCookie, fresh, unrelated} {
		if err := os.Mkdir(path, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(oldCookie, "Cookies"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	then := time.Now().Add(-time.Hour)
	for _, path := range []string{old, oldCookie, unrelated} {
		if err := os.Chtimes(path, then, then); err != nil {
			t.Fatal(err)
		}
	}

	SweepStaleTemp(10 * time.Minute)

	for _, path := range []string{old, oldCookie} {
		if _, err := os.Lstat(path); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("stale copy %s was not removed", filepath.Base(path))
		}
	}
	for _, path := range []string{fresh, unrelated} {
		if _, err := os.Lstat(path); err != nil {
			t.Errorf("entry %s was not kept", filepath.Base(path))
		}
	}
}

func TestLocalStorageTempPrefix(t *testing.T) {
	src := t.TempDir()
	if err := os.WriteFile(filepath.Join(src, "CURRENT"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	tmp, err := copyDirToTemp(src)
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tmp)
	if !strings.HasPrefix(filepath.Base(tmp), localStorageTempPrefix) {
		t.Errorf("copyDirToTemp dir %q lacks prefix %q", filepath.Base(tmp), localStorageTempPrefix)
	}
}

// Rows not yet checkpointed exist only in the -wal sidecar; the copy must
// carry it, and must not outlive the read.
func TestReadCookieRowSeesUncheckpointedWAL(t *testing.T) {
	tmpRoot := t.TempDir()
	t.Setenv("TMPDIR", tmpRoot)
	t.Setenv("TEMP", tmpRoot)

	path := filepath.Join(t.TempDir(), "Cookies")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1) // one connection, held open: no checkpoint on close
	for _, q := range []string{
		`PRAGMA journal_mode=WAL`,
		`PRAGMA wal_autocheckpoint=0`,
		`CREATE TABLE cookies (host_key TEXT, name TEXT, value TEXT, encrypted_value BLOB)`,
		`INSERT INTO cookies VALUES ('.slack.com','d','wal-only-value',x'')`,
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := os.Stat(path + "-wal"); err != nil {
		t.Skipf("no WAL sidecar produced: %v", err)
	}

	plain, _, err := readCookieRow(path)
	if err != nil {
		t.Fatal(err)
	}
	if plain != "wal-only-value" {
		t.Errorf("plain = %q, want the WAL-only row", plain)
	}
	left, _ := os.ReadDir(tmpRoot)
	if len(left) != 0 {
		t.Errorf("temp copy left behind: %v", left)
	}
}
