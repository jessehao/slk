package slackclient

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
)

// A 307 makes net/http replay the request body, which for API calls holds the
// token. The second server stands in for a host outside Slack: it must not see
// any request at all.
func TestAPIClientDoesNotFollowRedirectOutsideSlack(t *testing.T) {
	var hits atomic.Int32
	var leaked atomic.Bool
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if r.PostFormValue("token") != "" {
			leaked.Store(true)
		}
	}))
	defer target.Close()

	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+"/steal", http.StatusTemporaryRedirect)
	}))
	defer origin.Close()

	client := newCookieHTTPClient("d-cookie", nil)
	resp, err := client.Post(origin.URL+"/api/auth.test", "application/x-www-form-urlencoded",
		strings.NewReader("token=xoxc-fake"))
	if err == nil {
		resp.Body.Close()
		t.Fatal("redirect to a non-Slack host was followed")
	}
	if !strings.Contains(err.Error(), "refusing redirect") {
		t.Errorf("error = %v, want the redirect guard's error", err)
	}
	if n := hits.Load(); n != 0 {
		t.Errorf("redirect target received %d request(s), want 0", n)
	}
	if leaked.Load() {
		t.Error("token reached the redirect target")
	}
}

func TestSlackOnlyRedirect(t *testing.T) {
	tests := []struct {
		url   string
		allow bool
	}{
		{"https://slack.com/x", true},
		{"https://files.slack.com/x", true},
		{"https://Edgeapi.Slack.com:443/x", true},
		{"http://slack.com/x", false},
		{"https://slack.com.evil.example/x", false},
		{"https://evilslack.com/x", false},
		{"https://example.com/slack.com", false},
		{"https://127.0.0.1:8080/x", false},
	}
	for _, tc := range tests {
		u, err := url.Parse(tc.url)
		if err != nil {
			t.Fatal(err)
		}
		err = slackOnlyRedirect(&http.Request{URL: u}, nil)
		if (err == nil) != tc.allow {
			t.Errorf("%s: err = %v, allow = %v", tc.url, err, tc.allow)
		}
	}
}

func TestSlackOnlyRedirectLimit(t *testing.T) {
	u, _ := url.Parse("https://slack.com/")
	if err := slackOnlyRedirect(&http.Request{URL: u}, make([]*http.Request, maxRedirects)); err == nil {
		t.Error("expected redirect limit error")
	}
}
