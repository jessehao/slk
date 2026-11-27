package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/slack-go/slack"

	slackclient "github.com/gammons/slk/internal/slack"
)

// fakeListenClient stands in for *slackclient.Client.
type fakeListenClient struct {
	mu       sync.Mutex
	userID   string
	teamID   string
	connect  func(call int) error
	start    func(call int, c *fakeListenClient, h slackclient.EventHandler) error
	info     func(channel string) ([]byte, error)
	done     chan struct{}
	handler  slackclient.EventHandler
	connects int
	starts   int
	infos    int
	stopped  atomic.Bool
}

func (f *fakeListenClient) Connect(context.Context) error {
	f.mu.Lock()
	f.connects++
	n := f.connects
	f.mu.Unlock()
	if f.connect != nil {
		return f.connect(n)
	}
	return nil
}

func (f *fakeListenClient) StartWebSocket(h slackclient.EventHandler) error {
	f.mu.Lock()
	f.starts++
	n := f.starts
	f.handler = h
	f.done = make(chan struct{})
	f.mu.Unlock()
	if f.start != nil {
		return f.start(n, f, h)
	}
	return nil
}

func (f *fakeListenClient) StopWebSocket() error { f.stopped.Store(true); return nil }

func (f *fakeListenClient) WsDone() <-chan struct{} {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.done
}

func (f *fakeListenClient) PostForm(_ context.Context, method string, form url.Values) ([]byte, error) {
	f.mu.Lock()
	f.infos++
	f.mu.Unlock()
	if method != "conversations.info" {
		return nil, fmt.Errorf("unexpected method %s", method)
	}
	if f.info != nil {
		return f.info(form.Get("channel"))
	}
	return []byte(`{"ok":true,"channel":{"is_member":true}}`), nil
}

func (f *fakeListenClient) TeamID() string { return f.teamID }
func (f *fakeListenClient) UserID() string { return f.userID }

func (f *fakeListenClient) drop() { close(f.done) }

type lockedBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuf) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuf) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

func newTestListener(client listenClient, events *[]listenEvent) *listener {
	ctx, cancel := context.WithCancel(context.Background())
	return &listener{
		ctx:    ctx,
		client: client,
		me:     "U1",
		info:   newListenChannelInfo(client),
		edits:  newListenEditCache(100),
		emitFn: func(ev listenEvent) error { *events = append(*events, ev); return nil },
		cancel: cancel,
	}
}

// line is an event as it appears on stdout, with the clock zeroed.
func listenLine(t *testing.T, ev listenEvent) string {
	t.Helper()
	if _, err := time.Parse(time.RFC3339Nano, ev.At); err != nil {
		t.Errorf("at %q is not RFC3339: %v", ev.At, err)
	}
	ev.At = "T"
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf) // as on stdout: no HTML escaping
	enc.SetEscapeHTML(false)
	if err := enc.Encode(ev); err != nil {
		t.Fatal(err)
	}
	return strings.TrimSuffix(buf.String(), "\n")
}

type onMessageCall struct {
	channel, user, ts, text, threadTS, subtype string
	changed                                    bool
	files                                      []slack.File
	attachments                                []slack.Attachment
	botID, username                            string
}

func (c onMessageCall) deliver(h slackclient.EventHandler) {
	h.OnMessage(c.channel, c.user, c.ts, c.text, c.threadTS, c.subtype, c.changed, c.changed, c.files, slack.Blocks{}, c.attachments, c.botID, c.username)
}

func TestListenHandlerOnMessageJSON(t *testing.T) {
	file := slack.File{Name: "report.pdf"}
	cases := []struct {
		name string
		call onMessageCall
		want string // "" = dropped
	}{
		{
			name: "plain with mention and here",
			call: onMessageCall{channel: "C1", user: "U2", ts: "1.2", threadTS: "1.0", text: "hi <@U1> <!here>"},
			want: `{"type":"message","at":"T","channel":"C1","channel_type":"public","is_member":true,"ts":"1.2","thread_ts":"1.0","user":"U2","text":"hi <@U1> <!here>","mentions_me":true,"broadcast":"here"}`,
		},
		{
			name: "thread parent is top level",
			call: onMessageCall{channel: "C1", user: "U2", ts: "1.0", threadTS: "1.0", text: "x"},
			want: `{"type":"message","at":"T","channel":"C1","channel_type":"public","is_member":true,"ts":"1.0","user":"U2","text":"x"}`,
		},
		{
			name: "mine and labelled mention in a DM",
			call: onMessageCall{channel: "D1", user: "U1", ts: "1.2", text: "ping <@U1|me>"},
			want: `{"type":"message","at":"T","channel":"D1","channel_type":"im","is_member":true,"ts":"1.2","user":"U1","text":"ping <@U1|me>","mentions_me":true,"mine":true}`,
		},
		{
			name: "channel broadcast",
			call: onMessageCall{channel: "C1", user: "U2", ts: "1.2", text: "<!channel> deploy"},
			want: `{"type":"message","at":"T","channel":"C1","channel_type":"public","is_member":true,"ts":"1.2","user":"U2","text":"<!channel> deploy","broadcast":"channel"}`,
		},
		{
			name: "everyone broadcast",
			call: onMessageCall{channel: "C1", user: "U2", ts: "1.2", text: "<!everyone>"},
			want: `{"type":"message","at":"T","channel":"C1","channel_type":"public","is_member":true,"ts":"1.2","user":"U2","text":"<!everyone>","broadcast":"everyone"}`,
		},
		{
			name: "bot post falls back to attachment fallback",
			call: onMessageCall{channel: "C1", ts: "1.2", subtype: "bot_message", botID: "B1", username: "ci", attachments: []slack.Attachment{{Fallback: "build failed"}}},
			want: `{"type":"message","at":"T","channel":"C1","channel_type":"public","is_member":true,"ts":"1.2","bot_id":"B1","username":"ci","subtype":"bot_message","text":"build failed"}`,
		},
		{
			name: "attachment prefers pretext, then text, then fallback",
			call: onMessageCall{channel: "C1", ts: "1.2", attachments: []slack.Attachment{{Pretext: "p", Text: "t", Fallback: "f"}, {Text: "t2", Fallback: "f2"}}},
			want: `{"type":"message","at":"T","channel":"C1","channel_type":"public","is_member":true,"ts":"1.2","text":"p\nt2"}`,
		},
		{
			name: "files after attachments when there is no text",
			call: onMessageCall{channel: "C1", user: "U2", ts: "1.2", subtype: "file_share", files: []slack.File{file}},
			want: `{"type":"message","at":"T","channel":"C1","channel_type":"public","is_member":true,"ts":"1.2","user":"U2","subtype":"file_share","text":"[file] report.pdf"}`,
		},
		{
			name: "edit with new text",
			call: onMessageCall{channel: "C1", user: "U2", ts: "1.2", threadTS: "1.0", text: "new <@U1>", changed: true},
			want: `{"type":"message","at":"T","channel":"C1","channel_type":"public","is_member":true,"ts":"1.2","thread_ts":"1.0","user":"U2","text":"new <@U1>","changed":true,"mentions_me":true}`,
		},
		{name: "reply count housekeeping", call: onMessageCall{channel: "C1", ts: "1.2", subtype: "message_replied"}},
		{name: "join", call: onMessageCall{channel: "C1", ts: "1.2", subtype: "channel_join"}},
		{name: "leave", call: onMessageCall{channel: "C1", ts: "1.2", subtype: "group_leave"}},
		{name: "topic", call: onMessageCall{channel: "C1", ts: "1.2", subtype: "channel_topic"}},
		{name: "pinned", call: onMessageCall{channel: "C1", ts: "1.2", subtype: "pinned_item"}},
		{name: "no ts", call: onMessageCall{channel: "C1", user: "U2", text: "x"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var events []listenEvent
			l := newTestListener(&fakeListenClient{userID: "U1"}, &events)
			tc.call.deliver(&listenHandler{l: l})
			if tc.want == "" {
				if len(events) != 0 {
					t.Fatalf("want dropped, got %+v", events)
				}
				return
			}
			if len(events) != 1 {
				t.Fatalf("got %d events, want 1", len(events))
			}
			if got := listenLine(t, events[0]); got != tc.want {
				t.Errorf("got  %s\nwant %s", got, tc.want)
			}
		})
	}
}

func TestListenHandlerHelloAndDeleted(t *testing.T) {
	var events []listenEvent
	l := newTestListener(&fakeListenClient{userID: "U1", teamID: "T1"}, &events)
	h := &listenHandler{l: l}
	h.OnConnect()
	h.OnMessageDeleted("C1", "1.2")
	h.OnMessageDeleted("C1", "")
	h.OnDisconnect()
	if len(events) != 2 {
		t.Fatalf("got %d events, want 2: %+v", len(events), events)
	}
	if got, want := listenLine(t, events[0]), `{"type":"hello","at":"T","team_id":"T1","user_id":"U1"}`; got != want {
		t.Errorf("got %s want %s", got, want)
	}
	if got, want := listenLine(t, events[1]), `{"type":"message_deleted","at":"T","channel":"C1","ts":"1.2"}`; got != want {
		t.Errorf("got %s want %s", got, want)
	}
}

func TestListenEditCacheTellsRealEditsFromRedelivery(t *testing.T) {
	var events []listenEvent
	l := newTestListener(&fakeListenClient{userID: "U1"}, &events)
	h := &listenHandler{l: l}
	send := func(text string, changed bool) {
		onMessageCall{channel: "C1", user: "U2", ts: "1.2", text: text, changed: changed}.deliver(h)
	}
	send("old", false)
	send("old", true) // unfurl: same text
	if len(events) != 1 {
		t.Fatalf("unfurl-only edit was emitted: %d events", len(events))
	}
	send("new", true)
	if len(events) != 2 || !events[1].Changed || events[1].Text != "new" {
		t.Fatalf("real edit missing: %+v", events)
	}
	send("new", true) // another unfurl after the edit
	if len(events) != 2 {
		t.Fatalf("redelivery of the edit was emitted: %d events", len(events))
	}
	send("old", true) // back to the first text is a real change
	if len(events) != 3 {
		t.Fatalf("revert was dropped: %d events", len(events))
	}
	// A message this process never saw passes through as an edit.
	onMessageCall{channel: "C1", user: "U2", ts: "9.9", text: "unknown", changed: true}.deliver(h)
	if len(events) != 4 || !events[3].Changed {
		t.Fatalf("unseen edit was dropped: %+v", events)
	}
}

func TestListenEditCacheIsBounded(t *testing.T) {
	c := newListenEditCache(3)
	sum := func(s string) [32]byte { var b [32]byte; copy(b[:], s); return b }
	for _, k := range []string{"a", "b", "c", "d", "e"} {
		c.swap(k, sum(k))
		if len(c.sums) > 3 || len(c.ring) > 3 {
			t.Fatalf("cache grew past its bound: %d/%d", len(c.sums), len(c.ring))
		}
	}
	if _, seen := c.swap("a", sum("x")); seen {
		t.Error("oldest entry should have been evicted")
	}
	if prev, seen := c.swap("e", sum("e")); !seen || prev != sum("e") {
		t.Error("newest entry should still be cached")
	}
	if len(c.sums) != len(c.ring) {
		t.Errorf("map and ring disagree: %d vs %d", len(c.sums), len(c.ring))
	}
}

func TestListenChannelInfoCachesFailureUntilRetry(t *testing.T) {
	var calls atomic.Int32
	client := &fakeListenClient{info: func(string) ([]byte, error) {
		switch calls.Add(1) {
		case 1:
			return []byte(`{"ok":false,"error":"channel_not_found"}`), nil
		}
		return []byte(`{"ok":true,"channel":{"is_member":true}}`), nil
	}}
	info := newListenChannelInfo(client)
	for range 2 {
		if typ, member := info.lookup(t.Context(), "C1"); typ != "" || member != nil {
			t.Fatal("failed lookup should return unknown")
		}
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("failed lookup made %d requests, want 1", got)
	}
	info.cache["C1"] = listenChannelKind{retryAt: time.Now().Add(-time.Second)}
	if typ, member := info.lookup(t.Context(), "C1"); typ != "public" || member == nil || !*member {
		t.Fatal("expired failure was not retried")
	}
	info.lookup(t.Context(), "C1")
	if got := calls.Load(); got != 2 {
		t.Fatalf("successful lookup was not cached: %d requests", got)
	}
}

func TestListenChannelInfoKinds(t *testing.T) {
	resp := func(s string) func(string) ([]byte, error) {
		return func(string) ([]byte, error) { return []byte(s), nil }
	}
	cases := []struct {
		name       string
		channel    string
		info       func(string) ([]byte, error)
		wantType   string
		wantMember bool
	}{
		{"D prefix is im without a lookup", "D1", nil, "im", true},
		{"mpim is a member", "G1", resp(`{"ok":true,"channel":{"is_mpim":true}}`), "mpim", true},
		{"private", "G2", resp(`{"ok":true,"channel":{"is_private":true,"is_member":true}}`), "private", true},
		{"public not joined", "C1", resp(`{"ok":true,"channel":{"is_member":false}}`), "public", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client := &fakeListenClient{info: tc.info}
			typ, member := newListenChannelInfo(client).lookup(t.Context(), tc.channel)
			if typ != tc.wantType || member == nil || *member != tc.wantMember {
				t.Errorf("got %q %v", typ, member)
			}
			if tc.info == nil && client.infos != 0 {
				t.Error("a D channel should not be looked up")
			}
		})
	}
}

func TestListenIsMemberOmittedWhenSlackOmitsIt(t *testing.T) {
	var events []listenEvent
	client := &fakeListenClient{userID: "U1", info: func(string) ([]byte, error) {
		return []byte(`{"ok":true,"channel":{"is_private":true}}`), nil
	}}
	l := newTestListener(client, &events)
	onMessageCall{channel: "G1", user: "U2", ts: "1.2", text: "x"}.deliver(&listenHandler{l: l})
	if len(events) != 1 || events[0].IsMember != nil || events[0].ChannelType != "private" {
		t.Fatalf("got %+v", events)
	}
	if got := listenLine(t, events[0]); strings.Contains(got, "is_member") {
		t.Errorf("is_member should be absent: %s", got)
	}
}

func TestListenRedact(t *testing.T) {
	in := `dial wss://wss-primary.slack.com/?token=xoxc-123-456-abc&x=1 failed; d=xoxd-SECRET%2Fabc; channel_id=C1`
	out := listenRedact(in)
	for _, leak := range []string{"xoxc-123", "xoxd-SECRET", "abc&"} {
		if strings.Contains(out, leak) {
			t.Errorf("redact left %q in %q", leak, out)
		}
	}
	if !strings.Contains(out, "channel_id=C1") {
		t.Errorf("redact touched an unrelated parameter: %q", out)
	}
}

func TestListenRedactorRemovesRawAndEscapedValues(t *testing.T) {
	token, cookie := "plainsecret1", "cookie/with+chars=="
	r := listenRedactor{secrets: []string{token, cookie, ""}}
	in := "a " + token + " b " + url.QueryEscape(cookie) + " c " + cookie + " d"
	out := r.redact(in)
	for _, leak := range []string{token, cookie, url.QueryEscape(cookie)} {
		if strings.Contains(out, leak) {
			t.Errorf("redact left %q in %q", leak, out)
		}
	}
	if !strings.HasPrefix(out, "a REDACTED b REDACTED c REDACTED d") {
		t.Errorf("unexpected output %q", out)
	}
}

func TestListenPickWorkspace(t *testing.T) {
	wss := []listenWorkspace{{Name: "AfterShip", Domain: "aftership", TeamID: "T1"}, {Name: "Other", Domain: "other", TeamID: "T2"}}
	if _, err := pickListenWorkspace(wss, ""); !errors.Is(err, errListenSessionUnusable) {
		t.Error("two workspaces and no choice should require user action")
	}
	if _, err := pickListenWorkspace(wss, "nope"); !errors.Is(err, errListenSessionUnusable) {
		t.Error("an unknown workspace should require user action")
	}
	for _, want := range []string{"AFTERSHIP", "t1", "aftership"} {
		if w, err := pickListenWorkspace(wss, want); err != nil || w.TeamID != "T1" {
			t.Errorf("%q: got %+v %v", want, w, err)
		}
	}
	if w, err := pickListenWorkspace(wss[:1], ""); err != nil || w.TeamID != "T1" {
		t.Errorf("got %+v %v", w, err)
	}
}

func TestListenIsAuthError(t *testing.T) {
	wrap := func(code string) error {
		return fmt.Errorf("auth test failed: %w", slack.SlackErrorResponse{Err: code})
	}
	for code := range listenAuthErrorCodes {
		if !listenIsAuthError(wrap(code)) {
			t.Errorf("%s should be an auth error", code)
		}
	}
	for _, err := range []error{nil, wrap("ratelimited"), errors.New("connection refused"), websocket.ErrBadHandshake} {
		if listenIsAuthError(err) {
			t.Errorf("%v should not be an auth error", err)
		}
	}
	if !listenIsAuthError(errors.New("auth test failed: invalid_auth")) {
		t.Error("a flattened invalid_auth should still count")
	}
}

// testDeps returns deps wired to the fake client, plus the buffers and the
// exit codes the injected exit saw.
func testDeps(client *fakeListenClient) (listenDeps, *lockedBuf, *lockedBuf, *[]int) {
	stdout, stderr := &lockedBuf{}, &lockedBuf{}
	var exits []int
	var mu sync.Mutex
	return listenDeps{
		stdout:  stdout,
		stderr:  stderr,
		getenv:  func(string) string { return "" },
		exit:    func(c int) { mu.Lock(); exits = append(exits, c); mu.Unlock() },
		getppid: func() int { return 1 },
		disableCore: func() error {
			return nil
		},
		loadSession: func(string) (*listenSession, error) {
			return &listenSession{teamID: "T1", token: "xoxc-secret-token", cookie: "xoxd-secret-cookie"}, nil
		},
		newClient:      func(string, string) listenClient { return client },
		parentInterval: time.Hour,
		startupTimeout: time.Hour,
	}, stdout, stderr, &exits
}

func TestListenExitCodeTwoWhenSessionRejectedAtStart(t *testing.T) {
	client := &fakeListenClient{connect: func(int) error {
		return fmt.Errorf("auth test failed: %w", slack.SlackErrorResponse{Err: "invalid_auth"})
	}}
	d, stdout, stderr, _ := testDeps(client)
	if code := runListenWith(t.Context(), d, []string{"--json"}); code != 2 {
		t.Fatalf("exit code %d, want 2 (stderr %q)", code, stderr.String())
	}
	if stdout.String() != "" {
		t.Errorf("stdout should stay empty, got %q", stdout.String())
	}
	if client.starts != 0 {
		t.Error("no socket should be opened with a rejected session")
	}
}

func TestListenExitCodes(t *testing.T) {
	unusable := fmt.Errorf("%w: keychain denied", errListenSessionUnusable)
	cases := []struct {
		name string
		load error
		conn error
		want int
	}{
		{"keychain denied or desktop signed out", unusable, nil, 2},
		{"network failure at auth.test", nil, errors.New("auth test failed: dial tcp: i/o timeout"), 1},
		{"other load failure", errors.New("disk on fire"), nil, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client := &fakeListenClient{connect: func(int) error { return tc.conn }}
			d, _, _, _ := testDeps(client)
			d.loadSession = func(string) (*listenSession, error) {
				if tc.load != nil {
					return nil, tc.load
				}
				return &listenSession{token: "t", cookie: "c"}, nil
			}
			if code := runListenWith(t.Context(), d, []string{"--json"}); code != tc.want {
				t.Errorf("exit code %d, want %d", code, tc.want)
			}
		})
	}
}

func TestListenAmbiguousWorkspaceExitsTwo(t *testing.T) {
	client := &fakeListenClient{}
	d, _, stderr, _ := testDeps(client)
	wss := []listenWorkspace{{Domain: "a", TeamID: "T1"}, {Domain: "b", TeamID: "T2"}}
	d.loadSession = func(want string) (*listenSession, error) {
		_, err := pickListenWorkspace(wss, want)
		return nil, err
	}
	if code := runListenWith(t.Context(), d, []string{"--json"}); code != 2 {
		t.Fatalf("exit code %d, want 2", code)
	}
	if !strings.Contains(stderr.String(), "pass --workspace") {
		t.Errorf("stderr %q should say how to fix it", stderr.String())
	}
}

func TestListenWorkspaceFlagAndEnvReachTheLoader(t *testing.T) {
	var got []string
	client := &fakeListenClient{connect: func(int) error { return errors.New("stop") }}
	d, _, _, _ := testDeps(client)
	d.getenv = func(k string) string {
		if k == "SLACK_WATCH_WORKSPACE" {
			return "fromenv"
		}
		return ""
	}
	d.loadSession = func(want string) (*listenSession, error) {
		got = append(got, want)
		return &listenSession{token: "t", cookie: "c"}, nil
	}
	runListenWith(t.Context(), d, []string{"--json"})
	runListenWith(t.Context(), d, []string{"--json", "--workspace", "flag"})
	if len(got) != 2 || got[0] != "fromenv" || got[1] != "flag" {
		t.Errorf("loader saw %v", got)
	}
}

func TestListenRefusesBadInvocation(t *testing.T) {
	cases := []struct {
		name string
		args []string
		env  string
		core error
	}{
		{"no --json", nil, "", nil},
		{"extra argument", []string{"--json", "now"}, "", nil},
		{"unknown flag", []string{"--json", "--frames"}, "", nil},
		{"http2debug", []string{"--json"}, "http2debug=2", nil},
		{"core dumps stay on", []string{"--json"}, "", errors.New("denied")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client := &fakeListenClient{}
			d, stdout, _, _ := testDeps(client)
			d.disableCore = func() error { return tc.core }
			d.getenv = func(k string) string {
				if k == "GODEBUG" {
					return tc.env
				}
				return ""
			}
			loaded := false
			d.loadSession = func(string) (*listenSession, error) { loaded = true; return nil, errors.New("x") }
			if code := runListenWith(t.Context(), d, tc.args); code != 1 {
				t.Errorf("exit code %d, want 1", code)
			}
			if loaded || stdout.String() != "" {
				t.Error("nothing should run or print")
			}
		})
	}
}

func TestListenDiscardsStdlibLog(t *testing.T) {
	prev := log.Writer()
	defer log.SetOutput(prev)
	log.SetOutput(os.Stderr)
	client := &fakeListenClient{connect: func(int) error { return errors.New("stop") }}
	d, _, _, _ := testDeps(client)
	runListenWith(t.Context(), d, []string{"--json"})
	if log.Writer() != io.Discard {
		t.Error("stdlib log must be discarded on the listen path")
	}
}

func TestListenStartupDeadlineExitsTwo(t *testing.T) {
	client := &fakeListenClient{}
	d, _, stderr, exits := testDeps(client)
	d.startupTimeout = 20 * time.Millisecond
	release := make(chan struct{})
	var mu sync.Mutex
	d.exit = func(c int) {
		mu.Lock()
		*exits = append(*exits, c)
		mu.Unlock()
		close(release)
	}
	d.loadSession = func(string) (*listenSession, error) {
		<-release // the keychain prompt nobody answers
		return nil, errors.New("late")
	}
	runListenWith(t.Context(), d, []string{"--json"})
	mu.Lock()
	defer mu.Unlock()
	if len(*exits) != 1 || (*exits)[0] != 2 {
		t.Fatalf("exits %v, want [2]", *exits)
	}
	if !strings.Contains(stderr.String(), "keychain prompt not answered") {
		t.Errorf("stderr %q", stderr.String())
	}
}

func TestListenStartupDeadlineStopsOnceSessionIsUp(t *testing.T) {
	client := &fakeListenClient{}
	d, _, _, exits := testDeps(client)
	d.startupTimeout = 30 * time.Millisecond
	ctx, cancel := context.WithCancel(t.Context())
	client.start = func(int, *fakeListenClient, slackclient.EventHandler) error {
		time.Sleep(100 * time.Millisecond) // well past the deadline
		cancel()
		return nil
	}
	if code := runListenWith(ctx, d, []string{"--json"}); code != 0 {
		t.Fatalf("exit code %d, want 0", code)
	}
	if len(*exits) != 0 {
		t.Errorf("deadline fired after auth succeeded: %v", *exits)
	}
}

func TestListenParentChangeExitsZero(t *testing.T) {
	var ppid atomic.Int32
	ppid.Store(100)
	exited := make(chan int, 1)
	done := make(chan struct{})
	defer close(done)
	go listenWatchParent(done, func() int { return int(ppid.Load()) }, 5*time.Millisecond, func(c int) { exited <- c })
	select {
	case c := <-exited:
		t.Fatalf("exited %d with the parent unchanged", c)
	case <-time.After(30 * time.Millisecond):
	}
	ppid.Store(1)
	select {
	case c := <-exited:
		if c != 0 {
			t.Errorf("exit code %d, want 0", c)
		}
	case <-time.After(time.Second):
		t.Fatal("parent change was not noticed")
	}
}

func TestListenStopsOnContextCancelWithExitZero(t *testing.T) {
	client := &fakeListenClient{userID: "U1", teamID: "T1"}
	ctx, cancel := context.WithCancel(t.Context())
	client.start = func(_ int, c *fakeListenClient, h slackclient.EventHandler) error {
		go func() {
			h.OnConnect()
			cancel()
		}()
		return nil
	}
	d, stdout, _, _ := testDeps(client)
	if code := runListenWith(ctx, d, []string{"--json"}); code != 0 {
		t.Fatalf("exit code %d, want 0", code)
	}
	if !client.stopped.Load() {
		t.Error("socket was not closed on shutdown")
	}
	if got := stdout.String(); !strings.HasPrefix(got, `{"type":"hello","at":"`) || !strings.Contains(got, `"team_id":"T1","user_id":"U1"}`+"\n") {
		t.Errorf("stdout %q", got)
	}
}

func TestListenAuthErrorAfterDropExitsTwo(t *testing.T) {
	client := &fakeListenClient{userID: "U1", teamID: "T1"}
	client.connect = func(n int) error {
		if n == 1 {
			return nil // startup auth.test
		}
		return fmt.Errorf("auth test failed: %w", slack.SlackErrorResponse{Err: "token_revoked"})
	}
	client.start = func(_ int, c *fakeListenClient, h slackclient.EventHandler) error {
		h.OnConnect()
		c.drop() // dies at once: a short connection
		return nil
	}
	d, stdout, stderr, _ := testDeps(client)
	if code := runListenWith(t.Context(), d, []string{"--json"}); code != 2 {
		t.Fatalf("exit code %d, want 2 (stderr %q)", code, stderr.String())
	}
	lines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
	if len(lines) != 2 || !strings.Contains(lines[0], `"type":"hello"`) || !strings.Contains(lines[1], `"type":"disconnected"`) {
		t.Fatalf("stdout %q", stdout.String())
	}
	if !strings.Contains(lines[1], `"error":"closed"`) {
		t.Errorf("a plain drop should report closed: %s", lines[1])
	}
	if client.connects != 2 {
		t.Errorf("auth.test ran %d times, want 2 (start + after the short connection)", client.connects)
	}
}

func TestListenHandshakeFailureChecksAuthAndRedactsError(t *testing.T) {
	client := &fakeListenClient{userID: "U1"}
	client.connect = func(n int) error {
		if n == 1 {
			return nil
		}
		return fmt.Errorf("auth test failed: %w", slack.SlackErrorResponse{Err: "invalid_auth"})
	}
	client.start = func(int, *fakeListenClient, slackclient.EventHandler) error {
		return fmt.Errorf("websocket connect failed: %w (wss://x/?token=%s&d=%s)", websocket.ErrBadHandshake, url.QueryEscape("xoxc-secret-token"), "xoxd-secret-cookie")
	}
	d, stdout, stderr, _ := testDeps(client)
	if code := runListenWith(t.Context(), d, []string{"--json"}); code != 2 {
		t.Fatalf("exit code %d, want 2", code)
	}
	out := stdout.String() + stderr.String()
	for _, leak := range []string{"xoxc-secret-token", "xoxd-secret-cookie", url.QueryEscape("xoxc-secret-token")} {
		if strings.Contains(out, leak) {
			t.Errorf("output leaks %q: %s", leak, out)
		}
	}
	if !strings.Contains(stdout.String(), `"type":"disconnected"`) {
		t.Errorf("no disconnected event: %q", stdout.String())
	}
}

func TestListenReconnectsAfterBackoff(t *testing.T) {
	client := &fakeListenClient{userID: "U1", teamID: "T1"}
	ctx, cancel := context.WithCancel(t.Context())
	var starts []time.Time
	client.start = func(n int, c *fakeListenClient, h slackclient.EventHandler) error {
		starts = append(starts, time.Now())
		if n == 1 {
			c.drop()
			return nil
		}
		go func() { h.OnConnect(); cancel() }()
		return nil
	}
	d, stdout, _, _ := testDeps(client)
	if code := runListenWith(ctx, d, []string{"--json"}); code != 0 {
		t.Fatalf("exit code %d, want 0", code)
	}
	if len(starts) != 2 {
		t.Fatalf("%d connection attempts, want 2", len(starts))
	}
	if gap := starts[1].Sub(starts[0]); gap < 900*time.Millisecond {
		t.Errorf("reconnected after %v, want the 1s first backoff", gap)
	}
	if got := strings.Count(stdout.String(), "\n"); got != 2 {
		t.Errorf("stdout has %d lines, want disconnected + hello: %q", got, stdout.String())
	}
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, errors.New("broken pipe") }

func TestListenStdoutWriteFailureExitsOne(t *testing.T) {
	client := &fakeListenClient{userID: "U1"}
	client.start = func(int, *fakeListenClient, slackclient.EventHandler) error { return errors.New("dial failed") }
	d, _, stderr, _ := testDeps(client)
	d.stdout = failingWriter{}
	if code := runListenWith(t.Context(), d, []string{"--json"}); code != 1 {
		t.Fatalf("exit code %d, want 1 (stderr %q)", code, stderr.String())
	}
}

// main must send `listen` away before debuglog.Init, which would create
// slk-debug.log in the working directory whenever SLK_DEBUG is set.
func TestListenIsDispatchedBeforeDebugLog(t *testing.T) {
	src, err := os.ReadFile("main.go")
	if err != nil {
		t.Fatal(err)
	}
	s := string(src)
	listenAt := strings.Index(s, `os.Args[1] == "listen"`)
	debugAt := strings.Index(s, "debuglog.Init()")
	if listenAt < 0 || debugAt < 0 || listenAt > debugAt {
		t.Errorf("listen dispatch at %d must come before debuglog.Init at %d", listenAt, debugAt)
	}
}
