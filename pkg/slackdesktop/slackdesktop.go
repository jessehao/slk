package slackdesktop

import (
	"fmt"
	"time"

	internal "github.com/gammons/slk/internal/slackdesktop"
)

// Workspace is one workspace the Slack desktop app is signed in to.
type Workspace = internal.Workspace

// Sentinel errors, matchable with errors.Is. They are the same values the
// internal package returns.
var (
	ErrDesktopNotFound    = internal.ErrDesktopNotFound
	ErrNotSignedIn        = internal.ErrNotSignedIn
	ErrCookieDBMissing    = internal.ErrCookieDBMissing
	ErrCookieDBUnreadable = internal.ErrCookieDBUnreadable
	ErrCookieLocked       = internal.ErrCookieLocked
	ErrKeyringLocked      = internal.ErrKeyringLocked
	ErrNoSecretService    = internal.ErrNoSecretService
	ErrSecretNotFound     = internal.ErrSecretNotFound
	ErrDecryptFailed      = internal.ErrDecryptFailed
)

// Workspaces lists the workspaces the desktop app is signed in to.
func Workspaces() ([]Workspace, error) { return internal.Workspaces() }

// TokenForTeam returns the xoxc token of the workspace with the given team ID.
// It wraps ErrNotSignedIn when the desktop app has no token for that team.
func TokenForTeam(teamID string) (string, error) {
	tokens, err := internal.Tokens()
	if err != nil {
		return "", err
	}
	tok, ok := tokens[teamID]
	if !ok {
		return "", fmt.Errorf("%w: no token for team %s", ErrNotSignedIn, teamID)
	}
	return tok, nil
}

// Cookie returns the decrypted `d` session cookie. On macOS this reads the
// "Slack Safe Storage" keychain item and can raise an authorization prompt.
func Cookie() (string, error) { return internal.Cookie() }

// SweepStaleTemp removes temporary copies of Slack's databases that a killed
// process left behind and that are older than maxAge. Call it at startup.
func SweepStaleTemp(maxAge time.Duration) { internal.SweepStaleTemp(maxAge) }
