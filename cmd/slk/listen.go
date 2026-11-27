package main

// `slk listen --json`: stream the signed-in user's Slack messages as NDJSON
// over the WebSocket the Slack web client uses. It borrows the session of the
// Slack desktop app on this machine (nothing is read from or written to slk's
// own token store) and has no code path that posts or changes anything.
//
// Exit codes: 0 stopped by SIGINT/SIGTERM or the parent process went away;
// 2 the session is unusable and the user has to act (sign in to the Slack
// desktop app, allow the keychain prompt, pick a workspace); 1 anything else.
// stdout carries NDJSON only; diagnostics go to stderr as one line.
//
// It is dispatched from main before debuglog.Init, so it never opens
// slk-debug.log, and it discards the stdlib logger so nothing can reach a
// file or stderr by that route.

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/url"
	"os"
	"os/signal"
	"regexp"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/gorilla/websocket"
	"github.com/slack-go/slack"

	slackclient "github.com/gammons/slk/internal/slack"
	"github.com/gammons/slk/internal/slackdesktop"
)

const (
	listenStartupTimeout  = 10 * time.Minute
	listenParentInterval  = 10 * time.Second
	listenEditCacheSize   = 10000
	listenInfoRetryAfter  = time.Minute
	listenShortConnection = 30 * time.Second
	listenAPITimeout      = 30 * time.Second
	listenStopGrace       = 3 * time.Second
	listenMaxBackoff      = 30 * time.Second
)

// errListenSessionUnusable means the user has to act. The process exits 2.
var errListenSessionUnusable = errors.New("slack session unusable")

// listenEvent is one NDJSON line on stdout. Empty fields are left out.
type listenEvent struct {
	Type string `json:"type"`
	At   string `json:"at"`

	TeamID string `json:"team_id,omitempty"`
	UserID string `json:"user_id,omitempty"`
	Error  string `json:"error,omitempty"`

	Channel     string `json:"channel,omitempty"`
	ChannelType string `json:"channel_type,omitempty"` // im, mpim, private, public
	IsMember    *bool  `json:"is_member,omitempty"`
	TS          string `json:"ts,omitempty"`
	ThreadTS    string `json:"thread_ts,omitempty"`
	User        string `json:"user,omitempty"`
	BotID       string `json:"bot_id,omitempty"`
	Username    string `json:"username,omitempty"`
	Subtype     string `json:"subtype,omitempty"`
	Text        string `json:"text,omitempty"`
	Changed     bool   `json:"changed,omitempty"`
	MentionsMe  bool   `json:"mentions_me,omitempty"`
	Broadcast   string `json:"broadcast,omitempty"` // here, channel, everyone
	Mine        bool   `json:"mine,omitempty"`
}

type listenEmitFunc func(listenEvent) error

func listenNow() string { return time.Now().UTC().Format(time.RFC3339Nano) }

// listenClient is the part of *slackclient.Client the listener uses.
type listenClient interface {
	Connect(ctx context.Context) error
	StartWebSocket(handler slackclient.EventHandler) error
	StopWebSocket() error
	WsDone() <-chan struct{}
	PostForm(ctx context.Context, method string, form url.Values) ([]byte, error)
	TeamID() string
	UserID() string
}

// listenDeps is everything runListenWith touches outside the process, so
// tests can drive it with fakes.
type listenDeps struct {
	stdout, stderr io.Writer
	getenv         func(string) string
	exit           func(int)
	getppid        func() int
	disableCore    func() error
	loadSession    func(workspace string) (*listenSession, error)
	newClient      func(token, cookie string) listenClient
	parentInterval time.Duration
	startupTimeout time.Duration
}

func runListen(args []string) int {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	return runListenWith(ctx, listenDeps{
		stdout:      os.Stdout,
		stderr:      os.Stderr,
		getenv:      os.Getenv,
		exit:        os.Exit,
		getppid:     os.Getppid,
		disableCore: listenDisableCoreDumps,
		loadSession: loadListenSession,
		newClient: func(token, cookie string) listenClient {
			c := slackclient.NewClient(token, cookie)
			// listen makes only short API calls (auth.test,
			// conversations.info); none may stall the reconnect loop.
			c.HTTPClient().Timeout = listenAPITimeout
			return c
		},
		parentInterval: listenParentInterval,
		startupTimeout: listenStartupTimeout,
	}, args)
}

func runListenWith(ctx context.Context, d listenDeps, args []string) int {
	if err := d.disableCore(); err != nil {
		fmt.Fprintln(d.stderr, "could not disable core dumps")
		return 1
	}
	if strings.Contains(d.getenv("GODEBUG"), "http2debug") {
		fmt.Fprintln(d.stderr, "refusing to run with http2debug in GODEBUG")
		return 1
	}
	// Nothing may reach the stdlib logger's default sink (stderr) either.
	log.SetOutput(io.Discard)

	fs := flag.NewFlagSet("slk listen", flag.ContinueOnError)
	fs.SetOutput(d.stderr)
	asJSON := fs.Bool("json", false, "write NDJSON events to stdout (required)")
	workspace := fs.String("workspace", d.getenv("SLACK_WATCH_WORKSPACE"), "workspace domain, team ID or name")
	if err := fs.Parse(args); err != nil {
		return 1
	}
	if !*asJSON || fs.NArg() > 0 {
		fmt.Fprintln(d.stderr, "usage: slk listen --json [--workspace <team id|domain|name>]")
		return 1
	}

	// Started by a hub: end with it, even if it dies without stopping us.
	done := make(chan struct{})
	defer close(done)
	go listenWatchParent(done, d.getppid, d.parentInterval, d.exit)
	// A signal must end us promptly even when a dial or an API call is
	// stuck and the loop cannot notice the cancelled context.
	go func() {
		select {
		case <-ctx.Done():
		case <-done:
			return
		}
		select {
		case <-time.After(listenStopGrace):
			d.exit(0)
		case <-done:
		}
	}()
	startup := time.AfterFunc(d.startupTimeout, func() {
		fmt.Fprintln(d.stderr, "keychain prompt not answered in time")
		d.exit(2)
	})

	var redactor listenRedactor
	var client listenClient
	sess, err := d.loadSession(*workspace)
	if err == nil {
		redactor = listenRedactor{secrets: []string{sess.token, sess.cookie}}
		client = d.newClient(sess.token, sess.cookie)
		err = listenAuth(ctx, client)
	}
	startup.Stop()

	if err == nil {
		enc := json.NewEncoder(d.stdout)
		enc.SetEscapeHTML(false)
		var mu sync.Mutex
		emit := func(ev listenEvent) error {
			mu.Lock()
			defer mu.Unlock()
			return enc.Encode(ev)
		}
		err = listen(ctx, client, emit, redactor)
	}
	if err == nil {
		return 0
	}
	fmt.Fprintln(d.stderr, redactor.redact(err.Error()))
	if errors.Is(err, errListenSessionUnusable) {
		return 2
	}
	return 1
}

func listenWatchParent(done <-chan struct{}, getppid func() int, interval time.Duration, exit func(int)) {
	parent := getppid()
	tick := time.NewTicker(interval)
	defer tick.Stop()
	for {
		select {
		case <-done:
			return
		case <-tick.C:
			if getppid() != parent {
				exit(0)
				return
			}
		}
	}
}

// listenAuth is auth.test (Client.Connect). A rejected session is unusable.
func listenAuth(ctx context.Context, c listenClient) error {
	err := c.Connect(ctx)
	if err != nil && listenIsAuthError(err) {
		return fmt.Errorf("%w: %v", errListenSessionUnusable, err)
	}
	return err
}

var listenAuthErrorCodes = map[string]bool{
	"invalid_auth": true, "not_authed": true, "token_revoked": true,
	"token_expired": true, "account_inactive": true, "user_removed_from_team": true,
	"team_access_not_granted": true,
}

// listenIsAuthError reports whether err is a Slack API answer that means the
// session ended. Client.Connect wraps slack-go's error as "auth test failed: ...".
func listenIsAuthError(err error) bool {
	if err == nil {
		return false
	}
	var resp slack.SlackErrorResponse
	if errors.As(err, &resp) {
		return listenAuthErrorCodes[resp.Err]
	}
	msg := err.Error()
	if i := strings.LastIndex(msg, ": "); i >= 0 {
		msg = msg[i+2:]
	}
	return listenAuthErrorCodes[msg]
}

// listen holds the socket open until ctx ends, reconnecting with backoff. It
// returns errListenSessionUnusable when Slack no longer accepts the session.
func listen(ctx context.Context, client listenClient, emit listenEmitFunc, redactor listenRedactor) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	l := &listener{
		ctx:    ctx,
		client: client,
		me:     client.UserID(),
		info:   newListenChannelInfo(client),
		edits:  newListenEditCache(listenEditCacheSize),
		emitFn: emit,
		cancel: cancel,
	}
	h := &listenHandler{l: l}

	backoff := time.Second
	for {
		if ctx.Err() != nil {
			return l.finish()
		}
		err := client.StartWebSocket(h)
		var duration time.Duration
		if err == nil {
			connectedAt := time.Now()
			select {
			case <-ctx.Done():
				client.StopWebSocket()
				return l.finish()
			case <-client.WsDone():
			}
			duration = time.Since(connectedAt)
		}
		if ctx.Err() != nil {
			return l.finish()
		}
		if emitErr := l.emit(listenEvent{Type: "disconnected", At: listenNow(), Error: redactor.redact(listenErrString(err))}); emitErr != nil {
			return emitErr
		}
		// A refused handshake or a short connection may mean the session ended.
		if errors.Is(err, websocket.ErrBadHandshake) || listenIsAuthError(err) || duration < listenShortConnection {
			if aerr := listenAuth(ctx, client); errors.Is(aerr, errListenSessionUnusable) {
				return aerr
			}
		}
		if duration > time.Minute {
			backoff = time.Second
		}
		select {
		case <-ctx.Done():
			return l.finish()
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, listenMaxBackoff)
	}
}

func listenErrString(err error) string {
	if err == nil {
		return "closed"
	}
	return err.Error()
}

// listener is the state shared by the reconnect loop and the event handler.
type listener struct {
	ctx    context.Context
	client listenClient
	me     string
	info   *listenChannelInfo
	edits  *listenEditCache
	emitFn listenEmitFunc
	cancel context.CancelFunc

	mu      sync.Mutex
	emitErr error
}

// emit writes one event. A write failure (stdout closed) ends the listener.
func (l *listener) emit(ev listenEvent) error {
	if err := l.emitFn(ev); err != nil {
		l.mu.Lock()
		if l.emitErr == nil {
			l.emitErr = err
		}
		l.mu.Unlock()
		l.cancel()
		return err
	}
	return nil
}

// finish is the result once the context ended: a failed write, else a plain stop.
func (l *listener) finish() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.emitErr
}

// listenHandler turns the upstream client's events into NDJSON events. Every
// event the listener does not report is ignored.
type listenHandler struct {
	listenNopHandler
	l *listener
}

func (h *listenHandler) OnConnect() {
	h.l.emit(listenEvent{Type: "hello", At: listenNow(), TeamID: h.l.client.TeamID(), UserID: h.l.me})
}

func (h *listenHandler) OnMessageDeleted(channelID, ts string) {
	if ts == "" {
		return
	}
	h.l.emit(listenEvent{Type: "message_deleted", At: listenNow(), Channel: channelID, TS: ts})
}

func (h *listenHandler) OnMessage(channelID, userID, ts, text, threadTS, subtype string, changed, edited bool, files []slack.File, blocks slack.Blocks, attachments []slack.Attachment, botID, username string) {
	ev, ok := h.l.messageEvent(listenMessage{
		channel: channelID, user: userID, ts: ts, text: text, threadTS: threadTS, subtype: subtype,
		changed: changed, files: files, attachments: attachments, botID: botID, username: username,
	})
	if !ok {
		return
	}
	ev.ChannelType, ev.IsMember = h.l.info.lookup(h.l.ctx, ev.Channel)
	h.l.emit(ev)
}

// listenMessage is the part of an OnMessage call the events are built from.
type listenMessage struct {
	channel, user, ts, text, threadTS, subtype string
	changed                                    bool
	files                                      []slack.File
	attachments                                []slack.Attachment
	botID, username                            string
}

// listenDroppedSubtypes are housekeeping messages, not conversation.
var listenDroppedSubtypes = map[string]bool{
	"message_replied": true, "channel_join": true, "channel_leave": true,
	"group_join": true, "group_leave": true, "channel_topic": true,
	"channel_purpose": true, "pinned_item": true, "unpinned_item": true,
}

// messageEvent turns a message into an event. An edit that did not change the
// text (an unfurl added, a reply count) and housekeeping subtypes are dropped.
func (l *listener) messageEvent(m listenMessage) (listenEvent, bool) {
	if m.ts == "" {
		return listenEvent{}, false
	}
	if !m.changed && listenDroppedSubtypes[m.subtype] {
		return listenEvent{}, false
	}
	// The upstream handler does not carry the previous text of an edit, so
	// compare against what this process saw. An unseen message passes.
	sum := sha256.Sum256([]byte(m.text))
	if prev, seen := l.edits.swap(m.channel+"/"+m.ts, sum); m.changed && seen && prev == sum {
		return listenEvent{}, false
	}
	ev := listenEvent{Type: "message", At: listenNow(), Channel: m.channel, Changed: m.changed}
	ev.TS, ev.ThreadTS = m.ts, m.threadTS
	if ev.ThreadTS == ev.TS {
		ev.ThreadTS = "" // a thread parent is a top-level message
	}
	ev.User, ev.BotID, ev.Username, ev.Subtype = m.user, m.botID, m.username, m.subtype
	ev.Text = listenMessageText(m)
	ev.Mine = l.me != "" && m.user == l.me
	ev.MentionsMe = l.me != "" && (strings.Contains(m.text, "<@"+l.me+">") || strings.Contains(m.text, "<@"+l.me+"|"))
	switch {
	case strings.Contains(m.text, "<!here"):
		ev.Broadcast = "here"
	case strings.Contains(m.text, "<!channel"):
		ev.Broadcast = "channel"
	case strings.Contains(m.text, "<!everyone"):
		ev.Broadcast = "everyone"
	}
	return ev, true
}

// listenMessageText is the text, or for bot posts without text, their attachments.
func listenMessageText(m listenMessage) string {
	if strings.TrimSpace(m.text) != "" {
		return m.text
	}
	var parts []string
	for _, a := range m.attachments {
		for _, t := range []string{a.Pretext, a.Text, a.Fallback} {
			if strings.TrimSpace(t) != "" {
				parts = append(parts, t)
				break
			}
		}
	}
	for _, f := range m.files {
		parts = append(parts, "[file] "+f.Name)
	}
	return strings.Join(parts, "\n")
}

// listenEditCache remembers a digest of the text of recent messages, keyed by
// channel/ts, to tell a real edit from a re-delivery. It holds at most max
// entries; the oldest inserted goes first.
type listenEditCache struct {
	mu   sync.Mutex
	max  int
	sums map[string][sha256.Size]byte
	ring []string
	next int
}

func newListenEditCache(max int) *listenEditCache {
	return &listenEditCache{max: max, sums: make(map[string][sha256.Size]byte)}
}

// swap stores sum for key and returns what was stored before.
func (c *listenEditCache) swap(key string, sum [sha256.Size]byte) ([sha256.Size]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	prev, seen := c.sums[key]
	if !seen {
		if len(c.ring) < c.max {
			c.ring = append(c.ring, key)
		} else {
			delete(c.sums, c.ring[c.next])
			c.ring[c.next] = key
			c.next = (c.next + 1) % c.max
		}
	}
	c.sums[key] = sum
	return prev, seen
}

// listenChannelInfo caches what kind of conversation a channel is and whether
// the user is in it. Failed lookups are retried after a minute.
type listenChannelInfo struct {
	client listenClient
	mu     sync.Mutex
	cache  map[string]listenChannelKind
}

type listenChannelKind struct {
	typ     string
	member  *bool
	retryAt time.Time
}

func newListenChannelInfo(c listenClient) *listenChannelInfo {
	return &listenChannelInfo{client: c, cache: map[string]listenChannelKind{}}
}

func (c *listenChannelInfo) lookup(ctx context.Context, channel string) (string, *bool) {
	if strings.HasPrefix(channel, "D") {
		t := true
		return "im", &t
	}
	c.mu.Lock()
	k, ok := c.cache[channel]
	c.mu.Unlock()
	if ok && (k.retryAt.IsZero() || time.Now().Before(k.retryAt)) {
		return k.typ, k.member
	}
	cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var r struct {
		OK      bool `json:"ok"`
		Channel struct {
			IsIM      bool  `json:"is_im"`
			IsMpim    bool  `json:"is_mpim"`
			IsPrivate bool  `json:"is_private"`
			IsMember  *bool `json:"is_member"`
		} `json:"channel"`
	}
	raw, err := c.client.PostForm(cctx, "conversations.info", url.Values{"channel": {channel}})
	if err == nil {
		err = json.Unmarshal(raw, &r)
	}
	if err != nil || !r.OK {
		c.mu.Lock()
		c.cache[channel] = listenChannelKind{retryAt: time.Now().Add(listenInfoRetryAfter)}
		c.mu.Unlock()
		return "", nil
	}
	k = listenChannelKind{}
	switch {
	case r.Channel.IsIM:
		k.typ = "im"
	case r.Channel.IsMpim:
		k.typ = "mpim"
	case r.Channel.IsPrivate:
		k.typ = "private"
	default:
		k.typ = "public"
	}
	k.member = r.Channel.IsMember // nil when Slack omits it
	if k.typ == "im" || k.typ == "mpim" {
		t := true
		k.member = &t
	}
	c.mu.Lock()
	c.cache[channel] = k
	c.mu.Unlock()
	return k.typ, k.member
}

// listenWorkspace is one signed-in workspace of the Slack desktop app.
type listenWorkspace struct {
	Name   string
	Domain string
	TeamID string
}

// listenSession is the user's own session, borrowed from the Slack desktop
// app. The token and cookie stay in this process: never printed or written.
type listenSession struct {
	teamID string
	domain string
	token  string
	cookie string
}

func pickListenWorkspace(wss []listenWorkspace, want string) (listenWorkspace, error) {
	if want == "" {
		if len(wss) == 1 {
			return wss[0], nil
		}
		names := make([]string, 0, len(wss))
		for _, w := range wss {
			names = append(names, w.Domain)
		}
		return listenWorkspace{}, fmt.Errorf("%w: signed in to %d workspaces (%s); pass --workspace", errListenSessionUnusable, len(wss), strings.Join(names, ", "))
	}
	for _, w := range wss {
		if strings.EqualFold(w.Domain, want) || strings.EqualFold(w.TeamID, want) || strings.EqualFold(w.Name, want) {
			return w, nil
		}
	}
	return listenWorkspace{}, fmt.Errorf("%w: not signed in to workspace %q in the Slack desktop app", errListenSessionUnusable, want)
}

// listenUnusable marks errors that only the user can fix.
func listenUnusable(err error) error {
	switch {
	case errors.Is(err, slackdesktop.ErrDesktopNotFound),
		errors.Is(err, slackdesktop.ErrNotSignedIn),
		errors.Is(err, slackdesktop.ErrCookieDBMissing),
		errors.Is(err, slackdesktop.ErrSecretNotFound),
		errors.Is(err, slackdesktop.ErrKeyringLocked),
		errors.Is(err, slackdesktop.ErrDecryptFailed):
		return fmt.Errorf("%w: %v", errListenSessionUnusable, err)
	}
	return err
}

// loadListenSession reads the session from the Slack desktop app. Reading the
// cookie's key makes macOS ask the user the first time (and after every
// rebuild of this binary).
func loadListenSession(want string) (*listenSession, error) {
	slackdesktop.SweepStaleTemp(10 * time.Minute)
	dws, err := slackdesktop.Workspaces()
	if err != nil {
		return nil, listenUnusable(err)
	}
	wss := make([]listenWorkspace, 0, len(dws))
	for _, w := range dws {
		wss = append(wss, listenWorkspace{Name: w.Name, Domain: w.Domain, TeamID: w.TeamID})
	}
	ws, err := pickListenWorkspace(wss, want)
	if err != nil {
		return nil, err
	}
	tokens, err := slackdesktop.Tokens()
	if err != nil {
		return nil, listenUnusable(err)
	}
	token := tokens[ws.TeamID]
	if token == "" {
		return nil, fmt.Errorf("%w: the Slack desktop app holds no token for %s", errListenSessionUnusable, ws.Domain)
	}
	cookie, err := slackdesktop.Cookie()
	if err != nil {
		return nil, listenUnusable(err)
	}
	return &listenSession{teamID: ws.TeamID, domain: ws.Domain, token: token, cookie: cookie}, nil
}

var (
	listenTokenRe      = regexp.MustCompile(`xox[a-z]-[A-Za-z0-9%-]+`)
	listenTokenParamRe = regexp.MustCompile(`(?i)\b(token|d)=[^&\s"']+`)
)

// listenRedact strips anything token-shaped from text that may end up in output.
func listenRedact(s string) string {
	s = listenTokenRe.ReplaceAllString(s, "xox?-REDACTED")
	return listenTokenParamRe.ReplaceAllString(s, "$1=REDACTED")
}

// listenRedactor also removes the session's own token and cookie, raw and
// query-escaped, wherever they appear.
type listenRedactor struct{ secrets []string }

func (r listenRedactor) redact(message string) string {
	for _, v := range r.secrets {
		if v != "" {
			message = strings.ReplaceAll(message, url.QueryEscape(v), "REDACTED")
			message = strings.ReplaceAll(message, v, "REDACTED")
		}
	}
	return listenRedact(message)
}

// listenNopHandler is the slackclient.EventHandler methods the listener does
// not report; listenHandler overrides the ones it does.
type listenNopHandler struct{}

func (listenNopHandler) OnMessage(channelID, userID, ts, text, threadTS, subtype string, changed, edited bool, files []slack.File, blocks slack.Blocks, attachments []slack.Attachment, botID, username string) {
}
func (listenNopHandler) OnMessageDeleted(channelID, ts string)                               {}
func (listenNopHandler) OnConnect()                                                          {}
func (listenNopHandler) OnDisconnect()                                                       {}
func (listenNopHandler) OnEphemeralMessage(m slackclient.EphemeralMessage)                   {}
func (listenNopHandler) OnViewOpened(v slackclient.View)                                     {}
func (listenNopHandler) OnViewUpdated(viewID string, v *slackclient.View)                    {}
func (listenNopHandler) OnReactionAdded(channelID, ts, userID, emoji string)                 {}
func (listenNopHandler) OnReactionRemoved(channelID, ts, userID, emoji string)               {}
func (listenNopHandler) OnPresenceChange(userID, presence string)                            {}
func (listenNopHandler) OnUserTyping(channelID, userID string)                               {}
func (listenNopHandler) OnAssistantStatus(s slackclient.AssistantStatus)                     {}
func (listenNopHandler) OnSelfPresenceChange(presence string)                                {}
func (listenNopHandler) OnDNDChange(enabled bool, endUnix int64)                             {}
func (listenNopHandler) OnBadgeCountsUpdated(activityTotal int)                              {}
func (listenNopHandler) OnChannelMarked(channelID, ts string, unreadCount, mentionCount int) {}
func (listenNopHandler) OnThreadMarked(channelID, threadTS, lastRead string, subscribed slackclient.Subscribed) {
}
func (listenNopHandler) OnThreadSubscriptionChanged(channelID, threadTS, lastRead string, active bool) {
}
func (listenNopHandler) OnConversationOpened(channel slack.Channel)                             {}
func (listenNopHandler) OnChannelSectionUpserted(ev slackclient.ChannelSectionUpserted)         {}
func (listenNopHandler) OnChannelSectionDeleted(sectionID string)                               {}
func (listenNopHandler) OnChannelSectionChannelsUpserted(sectionID string, channelIDs []string) {}
func (listenNopHandler) OnChannelSectionChannelsRemoved(sectionID string, channelIDs []string)  {}
func (listenNopHandler) OnPrefChange(name, value string)                                        {}
func (listenNopHandler) OnMemberJoined(channelID, userID string)                                {}
func (listenNopHandler) OnMemberLeft(channelID, userID string)                                  {}
func (listenNopHandler) OnUserStatusChange(userID string, st slackclient.UserStatus)            {}
func (listenNopHandler) OnUserInvalidated(userID string)                                        {}
func (listenNopHandler) OnDNDInvalidated(userID string)                                         {}
func (listenNopHandler) OnUserDNDChange(userID string, enabled bool, endUnix int64)             {}
func (listenNopHandler) OnEmojiChanged(subtype, name string, names []string, value string)      {}
func (listenNopHandler) OnStarChanged(change slackclient.StarChange, starred bool)              {}
