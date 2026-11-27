package slackdesktop_test

import (
	"errors"
	"fmt"
	"time"

	"github.com/gammons/slk/pkg/slackdesktop"
)

// This example is compiled but not run (it has no Output comment): running it
// would read the real keychain and Slack profile.
func Example() {
	slackdesktop.SweepStaleTemp(10 * time.Minute)

	workspaces, err := slackdesktop.Workspaces()
	if err != nil {
		if errors.Is(err, slackdesktop.ErrNotSignedIn) {
			fmt.Println("sign in to the Slack desktop app first")
		}
		return
	}
	token, err := slackdesktop.TokenForTeam(workspaces[0].TeamID)
	if err != nil {
		return
	}
	cookie, err := slackdesktop.Cookie()
	if err != nil {
		return
	}
	// Use token and cookie to call Slack. Never print or log them.
	_, _ = token, cookie
}
