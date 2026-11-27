package slackclient

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
)

// maxRedirects matches net/http's default limit.
const maxRedirects = 10

// slackOnlyRedirect is the CheckRedirect policy of the API client. Its
// requests carry the xoxc token (form body or query string) and the d cookie,
// and net/http replays the original body on 307/308, so a redirect to a host
// outside Slack would hand the token over. Only https redirects to slack.com
// or one of its subdomains are followed; anything else fails the request
// instead.
func slackOnlyRedirect(req *http.Request, via []*http.Request) error {
	if len(via) >= maxRedirects {
		return errors.New("stopped after 10 redirects")
	}
	host := strings.ToLower(req.URL.Hostname())
	if req.URL.Scheme != "https" || (host != "slack.com" && !strings.HasSuffix(host, ".slack.com")) {
		return fmt.Errorf("refusing redirect to %s://%s: not an https slack.com host", req.URL.Scheme, req.URL.Host)
	}
	return nil
}
