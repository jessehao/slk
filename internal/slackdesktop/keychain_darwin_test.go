//go:build darwin && cgo

package slackdesktop

import (
	"slices"
	"testing"
)

// The keychain itself is never touched here: reading it can raise an
// authorization prompt. Only the pure ordering logic is covered.

// Each keychain read can raise an authorization prompt, so the candidate that
// matches the profile we are reading must come first.
func TestOrderAccountsForProfile(t *testing.T) {
	accounts := []string{"Slack App Store Key", "Slack Key"}

	if got := orderAccountsForProfile(accounts, false); !slices.Equal(got, []string{"Slack Key", "Slack App Store Key"}) {
		t.Errorf("standalone profile: got %q, want the non-App-Store key first", got)
	}
	if got := orderAccountsForProfile(accounts, true); !slices.Equal(got, []string{"Slack App Store Key", "Slack Key"}) {
		t.Errorf("sandboxed profile: got %q, want the App Store key first", got)
	}
}
