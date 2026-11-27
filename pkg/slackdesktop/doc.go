// Package slackdesktop lets other Go modules read a Slack workspace's xoxc
// token and the `d` session cookie from the Slack desktop app installed on
// this machine. It is a thin facade over this module's internal/slackdesktop
// package, kept separate so the internal code stays identical to upstream.
//
// Use Workspaces to list the signed-in workspaces, TokenForTeam for a
// workspace's token and Cookie for the cookie. Slack only accepts the pair
// together.
//
// # How the secrets are read
//
// Tokens come from the app's Local Storage LevelDB. The cookie comes from its
// Cookies sqlite database, which is encrypted with a key held by the OS:
//
//   - macOS: the "Slack Safe Storage" keychain item. Builds with cgo (the
//     default on a Mac) ask Security.framework directly, so the "Always Allow"
//     choice in the keychain prompt authorizes only the calling binary, not
//     every process on the machine. Without cgo the package falls back to
//     /usr/bin/security, and then "Always Allow" authorizes that tool for
//     everyone; build with cgo.
//   - Linux: the Secret Service (D-Bus) or KWallet.
//   - Windows: the key in the app's Local State file.
//
// The databases are copied, with their WAL sidecars, into private temporary
// directories and removed after each read. Call SweepStaleTemp at startup to
// clear copies left by a killed process.
//
// # Handling the results
//
// The token and cookie are credentials for the user's Slack account. Callers
// must never print, log or persist them in plain text, and must not put them
// in error messages or telemetry.
package slackdesktop
