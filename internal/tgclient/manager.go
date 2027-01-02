// Package tgclient runs the two gotd/td MTProto clients:
//
//   - Bot client: token login, receives forwarded media and commands,
//     whitelist-checked.
//   - User client: phone + verification code (+ optional 2FA password)
//     login, listens to channels/groups and opt-in Saved Messages, creates
//     download tasks, back-scans history (RESUME_SCAN_LIMIT) on start.
//
// It also implements engine.ChunkSource (part fetching with
// file-reference refresh) and one-shot session verification used by
// migration. No real credentials are ever logged.
package tgclient

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/gotd/td/session"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/auth"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"

	"github.com/steven754/TgPorter/internal/engine"
	"github.com/steven754/TgPorter/internal/proxyx"
	"github.com/steven754/TgPorter/internal/store"
)

// Hooks are callbacks into the rest of the app.
type Hooks struct {
	Enqueue    func(engine.EnqueueRequest) (*store.Task, error)
	PauseAll   func()
	ResumeAll  func()
	StatusText func() string
	// OnAuthorized fires whenever a client (re)connects and logs in, so
	// the engine can clear its circuit breaker and resume immediately
	// instead of waiting out the cooldown.
	OnAuthorized func(kind string)
}

type ClientStatus struct {
	Kind       string `json:"kind"`  // user|bot
	State      string `json:"state"` // disconnected|connecting|authorized|unauthorized|error|waiting_code|waiting_password
	Username   string `json:"username,omitempty"`
	UserID     int64  `json:"user_id,omitempty"`
	Phone      string `json:"phone,omitempty"`
	Error      string `json:"error,omitempty"`
	HasSession bool   `json:"has_session"`
	// ReconnectAttempt counts consecutive reconnect tries since the last
	// successful connection; NextRetryAt is when the next try happens.
	ReconnectAttempt int   `json:"reconnect_attempt,omitempty"`
	NextRetryAt      int64 `json:"next_retry_at,omitempty"`
}

type hashCacheEntry struct {
	hash int64
	at   time.Time
}

type clientState struct {
	kind     string
	cancel   context.CancelFunc
	done     chan struct{}
	mu       sync.Mutex
	state    string
	username string
	userID   int64
	err      string
	api      *tg.Client
	client   downloadClient
	// reconnect bookkeeping, surfaced on the overview
	attempt     int
	nextRetryAt time.Time
	authorized  bool // has logged in at least once in this process
}

func (cs *clientState) update(fn func(*clientState)) {
	cs.mu.Lock()
	fn(cs)
	cs.mu.Unlock()
}

func (cs *clientState) snapshot() (state, username string, userID int64, err string, attempt int, nextRetry time.Time) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	return cs.state, cs.username, cs.userID, cs.err, cs.attempt, cs.nextRetryAt
}

type loginFlow struct {
	phone   string
	stage   string // connecting|connected|sending_code|waiting_code|waiting_password|authorized|error
	err     string
	codeCh  chan string
	passCh  chan string
	changed chan struct{}
	mu      sync.Mutex
	// diagnostics: where exactly a send-code attempt got stuck
	startedAt time.Time
	dials     int
	lastDial  string
}

func (f *loginFlow) noteDial(addr string, d time.Duration, err error) {
	f.mu.Lock()
	f.dials++
	if err != nil {
		f.lastDial = fmt.Sprintf("拨号 %s 失败（%s）: %v", addr, d.Round(time.Millisecond), err)
	} else {
		f.lastDial = fmt.Sprintf("拨号 %s 成功（%s）", addr, d.Round(time.Millisecond))
	}
	f.mu.Unlock()
}

func (f *loginFlow) diag() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return fmt.Sprintf("阶段=%s，已拨号 %d 次，最近一次：%s", f.stage, f.dials, f.lastDial)
}

func (f *loginFlow) setStage(stage, errMsg string) {
	f.mu.Lock()
	f.stage = stage
	f.err = errMsg
	close(f.changed)
	f.changed = make(chan struct{})
	f.mu.Unlock()
}

func (f *loginFlow) waitStage(ctx context.Context, stages ...string) (string, string) {
	for {
		f.mu.Lock()
		stage, errMsg, changed := f.stage, f.err, f.changed
		f.mu.Unlock()
		for _, s := range stages {
			if stage == s {
				return stage, errMsg
			}
		}
		if stage == "error" || stage == "authorized" {
			return stage, errMsg
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return stage, ctx.Err().Error()
		}
	}
}

type Manager struct {
	st     *store.Store
	hooks  Hooks
	logf   func(level, category, format string, args ...any)
	notify func(event, title, body string)

	mu            sync.Mutex
	user          *clientState
	bot           *clientState
	flow          *loginFlow
	rootCtx       context.Context
	userLifecycle sync.Mutex
	botLifecycle  sync.Mutex

	discMu       sync.Mutex
	discTried    map[int64]time.Time
	poolMu       sync.Mutex
	pools        map[string]*downloadPool
	poolHomeDC   map[string]int // DC_ID_INVALID fallback, scoped to the current login
	poolBadUntil map[string]time.Time
	floodUntil   time.Time // checked by RPCs already waiting on a pool/refresh
	healthMu     sync.Mutex
	refreshSem   chan struct{} // serializes file_reference refresh (single-flight)
	refreshSemMu sync.Mutex
	refreshLast  time.Time
	hashCacheMu  sync.Mutex
	hashCache    map[int64]hashCacheEntry
	lastFetchErr string
	lastFetchAt  time.Time
	lastOKAt     time.Time
	backscanDone bool
}

// DownloadHealth reflects real download-connection health for the overview.
type DownloadHealth struct {
	Pools       map[string]PoolStats `json:"pools,omitempty"`
	OK          bool                 `json:"ok"`
	LastError   string               `json:"last_error,omitempty"`
	LastErrorAt int64                `json:"last_error_at,omitempty"`
	LastOKAt    int64                `json:"last_ok_at,omitempty"`
}

func (m *Manager) DownloadHealth() DownloadHealth {
	pools := m.poolStats()
	m.healthMu.Lock()
	defer m.healthMu.Unlock()
	h := DownloadHealth{OK: true, LastError: m.lastFetchErr, Pools: pools}
	if !m.lastFetchAt.IsZero() {
		h.LastErrorAt = m.lastFetchAt.Unix()
	}
	if !m.lastOKAt.IsZero() {
		h.LastOKAt = m.lastOKAt.Unix()
	}
	// Unhealthy if the latest fetch outcome was a connection error.
	if m.lastFetchErr != "" && m.lastFetchAt.After(m.lastOKAt) {
		h.OK = false
	}
	return h
}

func (m *Manager) recordFetch(err error) {
	m.healthMu.Lock()
	defer m.healthMu.Unlock()
	if err != nil && engine.IsConnDeadError(err) {
		m.lastFetchErr = err.Error()
		m.lastFetchAt = time.Now()
	} else if err == nil {
		m.lastOKAt = time.Now()
		m.lastFetchErr = ""
	}
}

// clearFetchError marks download-connection health good again. Called on
// (re)authorization: previously a stale "connection dead" kept the
// overview red forever because only a successful Fetch cleared it, and
// Fetch could not run while the breaker was open.
func (m *Manager) clearFetchError() {
	m.healthMu.Lock()
	m.lastFetchErr = ""
	m.healthMu.Unlock()
}

func New(st *store.Store, hooks Hooks,
	logf func(level, category, format string, args ...any),
	notify func(event, title, body string)) *Manager {
	return &Manager{st: st, hooks: hooks, logf: logf, notify: notify}
}

// SessionPath is where a client's gotd session lives (0600).
func (m *Manager) SessionPath(kind string) string {
	return filepath.Join(m.st.Dir(), kind+".gotd.session")
}

func (m *Manager) hasSession(kind string) bool {
	fi, err := os.Stat(m.SessionPath(kind))
	return err == nil && fi.Size() > 0
}

func (m *Manager) settings() store.Settings {
	st, _ := m.st.GetSettings()
	return st
}

func (m *Manager) proxyConfig() proxyx.Config {
	st := m.settings()
	pass, _ := m.st.GetSecret(store.SecretProxyPass)
	return proxyx.Config{URL: st.ProxyURL, Username: st.ProxyUser, Password: pass}
}

// ProxyConfig exposes the current proxy for API-layer use (tests, getMe).
func (m *Manager) ProxyConfig() proxyx.Config { return m.proxyConfig() }

func (m *Manager) credentials() (apiID int, apiHash, botToken string, err error) {
	st := m.settings()
	apiHash, _ = m.st.GetSecret(store.SecretAPIHash)
	botToken, _ = m.st.GetSecret(store.SecretBotToken)
	if st.APIID == 0 || apiHash == "" {
		return 0, "", "", errors.New("API_ID/API_HASH not configured")
	}
	return int(st.APIID), apiHash, botToken, nil
}

// Start launches both clients when configured. If a migration import is
// pending activation (old tg-saver container may still be online with the
// same auth_key), clients are NOT started until Activate is called.
func (m *Manager) Start(ctx context.Context) {
	m.mu.Lock()
	m.rootCtx = ctx
	m.mu.Unlock()
	st := m.settings()
	if st.MigrationPending {
		m.logf("warn", "system", "已导入旧 session 但尚未启用：请先停掉旧 tg-saver 容器，再在界面启用（同一 auth_key 双端同时在线可能导致会话失效）")
		return
	}
	m.StartBot()
	m.StartUser()
}

// Activate clears the migration-pending flag and starts both clients.
func (m *Manager) Activate() error {
	st := m.settings()
	st.MigrationPending = false
	if err := m.st.SaveSettings(st); err != nil {
		return err
	}
	m.StartBot()
	m.StartUser()
	return nil
}

func (m *Manager) stateOf(kind string) *clientState {
	m.mu.Lock()
	defer m.mu.Unlock()
	if kind == "bot" {
		return m.bot
	}
	return m.user
}

func (m *Manager) setState(kind string, cs *clientState) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if kind == "bot" {
		m.bot = cs
	} else {
		m.user = cs
	}
}

// Status returns both clients' status for the overview/wizard.
func (m *Manager) Status() (user, bot ClientStatus) {
	mk := func(kind string) ClientStatus {
		cs := m.stateOf(kind)
		out := ClientStatus{Kind: kind, State: "disconnected", HasSession: m.hasSession(kind)}
		if cs != nil {
			out.State, out.Username, out.UserID, out.Error, out.ReconnectAttempt, _ = cs.snapshot()
			cs.mu.Lock()
			if !cs.nextRetryAt.IsZero() {
				out.NextRetryAt = cs.nextRetryAt.Unix()
			}
			cs.mu.Unlock()
		}
		return out
	}
	user = mk("user")
	user.Phone = m.settings().UserPhone
	bot = mk("bot")
	if bot.Username == "" {
		bot.Username = m.settings().BotUsername
	}
	return user, bot
}

// Ready gates new work. In-flight requests can still use a valid pool
// during gotd's own short reconnects.
func (m *Manager) Ready() bool {
	cs := m.stateOf("user")
	if cs == nil {
		return false
	}
	cs.mu.Lock()
	defer cs.mu.Unlock()
	return cs.state == "authorized" && cs.authorized && cs.client != nil
}

// Only one owner of a session may run at a time. Never hold m.mu while
// waiting for the old Run to exit, it needs that lock during shutdown.
func (m *Manager) lifecycle(kind string) *sync.Mutex {
	if kind == "bot" {
		return &m.botLifecycle
	}
	return &m.userLifecycle
}

func (m *Manager) Stop(kind string) {
	mu := m.lifecycle(kind)
	mu.Lock()
	defer mu.Unlock()
	if err := m.stopLocked(kind, 20*time.Second); err != nil {
		m.logf("warn", "system", "%v", err)
	}
}

func (m *Manager) stopLocked(kind string, timeout time.Duration) error {
	cs := m.stateOf(kind)
	if cs != nil && cs.cancel != nil {
		cs.update(func(c *clientState) { c.state = "disconnected" })
		cs.cancel()
		if cs.done != nil {
			select {
			case <-cs.done:
			case <-time.After(timeout):
				return fmt.Errorf("%s 旧连接尚未退出，暂不重复启动，请稍后再试", kind)
			}
		}
	}
	m.setState(kind, &clientState{kind: kind, state: "disconnected"})
	return nil
}

func (m *Manager) StartBot()  { m.startConfigured("bot") }
func (m *Manager) StartUser() { m.startConfigured("user") }

func (m *Manager) startConfigured(kind string) {
	if err := m.restart(kind, false); err != nil {
		m.logf("warn", "system", "%s 启动失败：%v", kind, err)
	}
}

// Restart keeps the saved session. It never starts a migration-pending
// account or interrupts an interactive login to send another code.
func (m *Manager) Restart(kind string) error {
	if kind != "bot" && kind != "user" {
		return errors.New("未知账号类型")
	}
	return m.restart(kind, true)
}

func (m *Manager) restart(kind string, manual bool) error {
	mu := m.lifecycle(kind)
	if manual {
		if !mu.TryLock() {
			return errors.New("账号正在切换连接，请稍后再试")
		}
	} else {
		mu.Lock()
	}
	defer mu.Unlock()
	if m.settings().MigrationPending {
		return errors.New("请先确认旧客户端已停止并启用迁移会话")
	}
	if manual && kind == "user" {
		m.mu.Lock()
		flow := m.flow
		m.mu.Unlock()
		if flow != nil {
			flow.mu.Lock()
			active := flow.stage != "authorized" && flow.stage != "error"
			flow.mu.Unlock()
			if active {
				return errors.New("请先完成当前登录")
			}
		}
	}
	_, _, token, err := m.credentials()
	if err != nil || (kind == "user" && !m.hasSession(kind)) || (kind == "bot" && token == "") {
		if manual {
			return errors.New("缺少账号配置或会话，请先完成配置向导")
		}
		return nil
	}
	if err := m.stopLocked(kind, 20*time.Second); err != nil {
		return err
	}
	m.launchLocked(kind, nil)
	return nil
}

func (m *Manager) launchLocked(kind string, flow *loginFlow) {
	m.mu.Lock()
	root := m.rootCtx
	m.mu.Unlock()
	if root == nil {
		root = context.Background()
	}
	ctx, cancel := context.WithCancel(root)
	cs := &clientState{kind: kind, state: "connecting", cancel: cancel, done: make(chan struct{})}
	m.setState(kind, cs)
	go func() {
		defer close(cs.done)
		m.runClient(ctx, cs, flow)
	}()
}

func (m *Manager) newTelegramClient(kind string, cs *clientState, handler telegram.UpdateHandler, noUpdates bool, flow ...*loginFlow) (*telegram.Client, error) {
	apiID, apiHash, _, err := m.credentials()
	if err != nil {
		return nil, err
	}
	rawDial, err := m.proxyConfig().DialContext()
	if err != nil {
		return nil, err
	}
	// Same proxy dial for bot/user/login/download; wrap it so a stuck
	// connection is diagnosable (which DC address, how long, what error)
	// instead of surfacing only as a bare "context deadline exceeded".
	dial := func(ctx context.Context, network, addr string) (net.Conn, error) {
		start := time.Now()
		conn, err := rawDial(ctx, network, addr)
		d := time.Since(start)
		if len(flow) > 0 && flow[0] != nil {
			flow[0].noteDial(addr, d, err)
		}
		if err != nil {
			m.logf("warn", "system", "%s 拨号 %s 失败（%s）: %v", kind, addr, d.Round(time.Millisecond), err)
		} else if len(flow) > 0 && flow[0] != nil {
			m.logf("info", "system", "%s 拨号 %s 成功（%s），等待 MTProto 握手", kind, addr, d.Round(time.Millisecond))
		}
		if err != nil {
			return conn, err
		}
		// Proxy CONNECT success != DC reachable: if the server sends
		// nothing in 12s the upstream is blackholed; fail fast so the
		// rotating resolver tries the next DC IP.
		return wrapFirstRead(conn, 12*time.Second), nil
	}
	// gotd calls OnDead for individual data connections as well. Only
	// the primary reconnect backoff can change the account's readiness.
	// gotd requires auth transfers to be serialized per account.
	transfer := make(chan struct{}, 1)
	opts := telegram.Options{
		// Fast first reconnect (500ms) growing to at most 15s; the wrapper
		// also drives the overview's reconnect attempt / next-retry display,
		// since gotd exposes no on-ready callback.
		ReconnectionBackoff: func() backoff.BackOff {
			b := backoff.NewExponentialBackOff()
			b.InitialInterval = 500 * time.Millisecond
			b.MaxInterval = 15 * time.Second
			b.MaxElapsedTime = 0
			return &reconnectBackoff{inner: b, m: m, kind: kind, cs: cs}
		},
		DialTimeout:     15 * time.Second,
		ExchangeTimeout: 12 * time.Second,
		OnTransfer: func(ctx context.Context, _ *telegram.Client, fn func(context.Context) error) error {
			select {
			case transfer <- struct{}{}:
				defer func() { <-transfer }()
				if m.flooded() {
					return engine.ErrSourceNotReady
				}
				err := fn(ctx)
				m.noteFlood(err)
				return err
			case <-ctx.Done():
				return ctx.Err()
			}
		},
		SessionStorage: &session.FileStorage{Path: m.SessionPath(kind)},
		Resolver:       newRotatingResolver(dial, kind, m.logf),
		NoUpdates:      noUpdates,
		Device: telegram.DeviceConfig{
			DeviceModel:    "TGPorter",
			SystemVersion:  "fnOS",
			AppVersion:     "1.0.0",
			SystemLangCode: "zh",
			LangCode:       "zh",
		},
	}
	if handler != nil {
		opts.UpdateHandler = handler
	}
	return telegram.NewClient(apiID, apiHash, opts), nil
}

var errUnauthorized = errors.New("session not authorized")

// reconnectBackoff wraps gotd's internal reconnection backoff so the
// overview can show real reconnect progress: NextBackOff is called when a
// retry is scheduled, Reset when a connection becomes ready again.
type reconnectBackoff struct {
	inner *backoff.ExponentialBackOff
	m     *Manager
	kind  string
	cs    *clientState
}

func (r *reconnectBackoff) NextBackOff() time.Duration {
	d := r.inner.NextBackOff()
	if r.cs != nil && d != backoff.Stop {
		r.cs.update(func(cs *clientState) {
			cs.attempt++
			cs.nextRetryAt = time.Now().Add(d)
			if cs.state == "authorized" || cs.state == "connecting" {
				cs.state = "reconnecting"
			}
		})
		_, _, _, _, attempt, _ := r.cs.snapshot()
		// A long outage can strand the current client and its pools.
		// Hand control to the supervisor only for a previously live
		// session. It waits for Run to finish before loading the session.
		if attempt >= 8 && !r.m.flooded() {
			r.cs.mu.Lock()
			live := r.cs.authorized && r.cs.client != nil
			r.cs.mu.Unlock()
			if live {
				r.m.logf("warn", "system", "%s 连续 %d 次重连未恢复，将重新加载已有会话", r.kind, attempt)
				return backoff.Stop
			}
		}
		if attempt == 1 || attempt%10 == 0 {
			r.m.logf("warn", "system", "%s 连接失败，第 %d 次重连将在 %s 后进行", r.kind, attempt, d.Round(100*time.Millisecond))
		}
	}
	return d
}

func (r *reconnectBackoff) Reset() {
	r.inner.Reset()
	if r.cs == nil {
		return
	}
	restored := false
	r.cs.update(func(cs *clientState) {
		cs.attempt = 0
		cs.nextRetryAt = time.Time{}
		// Connection ready again after having logged in before: the
		// session is still authorized, no callback fires for this.
		if cs.state == "reconnecting" && cs.authorized && cs.client != nil {
			cs.state = "authorized"
			cs.err = ""
			restored = true
		}
	})
	if restored {
		r.m.clearFetchError()
		r.m.logf("info", "system", "%s 连接已恢复", r.kind)
		if r.m.hooks.OnAuthorized != nil {
			r.m.hooks.OnAuthorized(r.kind)
		}
	}
}

// supervisorDelay is how long to wait before relaunching a client whose
// Run returned. Auth-key errors retry slowly (a duplicate key clears once
// the old instance stops; an expired session needs re-login but a slow
// retry is harmless and self-heals if it was transient).
func supervisorDelay(consecutive int, authKeyErr bool) time.Duration {
	if authKeyErr {
		d := 30 * time.Second << min(consecutive, 2) // 30s, 60s, 120s cap
		return d
	}
	d := 2 * time.Second << min(consecutive, 5) // 2s .. 64s
	if d > 60*time.Second {
		d = 60 * time.Second
	}
	return d
}

// runClient supervises one client forever (until ctx ends): gotd
// reconnects internally while Run is alive, but Run itself returns on
// permanent errors (AUTH_KEY_DUPLICATED during an upgrade overlap,
// SESSION_EXPIRED, a failed Auth().Status/Self in the callback, a
// corrupted session file...). Previously that left the client dead until
// the whole app restarted, with the overview stuck on "未登录".
func (m *Manager) runClient(ctx context.Context, cs *clientState, flow *loginFlow) {
	m.supervise(ctx, cs, flow, m.runClientOnce)
}

func (m *Manager) supervise(ctx context.Context, cs *clientState, flow *loginFlow, run func(context.Context, *clientState, *loginFlow) (bool, error)) {
	consecutive := 0
	notifiedAuthKey := false
	for {
		started := time.Now()
		authorized, runErr := run(ctx, cs, flow)
		if ctx.Err() != nil {
			cs.update(func(c *clientState) {
				c.state = "disconnected"
				c.nextRetryAt = time.Time{}
			})
			return
		}
		if authorized {
			// The one-time code/password flow has finished. Subsequent
			// launches must use the stored session, even if Run returned
			// an error long after the interactive login.
			flow = nil
		}
		if flow != nil || errors.Is(runErr, errUnauthorized) {
			// Interactive login failed, or session truly unauthorized:
			// relaunching cannot fix it; wait for the user.
			return
		}
		if authorized && time.Since(started) > 30*time.Second {
			consecutive = 0
			notifiedAuthKey = false
		}
		authKeyErr := runErr != nil && isAuthKeyError(runErr)
		if authKeyErr && !notifiedAuthKey && m.notify != nil {
			notifiedAuthKey = true
			m.notify("session_invalid", "会话异常", fmt.Sprintf("%s 客户端会话异常（%v），正在自动重试；如长时间不恢复请重新登录", cs.kind, runErr))
		}
		delay := supervisorDelay(consecutive, authKeyErr)
		if wait, ok := floodErr(runErr); ok {
			m.noteFlood(runErr)
			delay = max(delay, wait)
		}
		consecutive++
		cs.update(func(c *clientState) {
			c.attempt = consecutive
			c.nextRetryAt = time.Now().Add(delay)
			if c.authorized {
				c.state = "reconnecting"
			} else {
				c.state = "connecting"
			}
			if runErr != nil {
				c.err = runErr.Error()
			}
		})
		m.logf("warn", "system", "%s 客户端退出（%v），%s 后自动重启（第 %d 次）", cs.kind, runErr, delay, consecutive)
		select {
		case <-ctx.Done():
			cs.update(func(c *clientState) {
				c.state = "disconnected"
				c.nextRetryAt = time.Time{}
			})
			return
		case <-time.After(delay):
		}
	}
}

func (m *Manager) runClientOnce(ctx context.Context, cs *clientState, flow *loginFlow) (authorized bool, runErr error) {
	kind := cs.kind
	dispatcher := tg.NewUpdateDispatcher()
	if kind == "bot" {
		dispatcher.OnNewMessage(func(ctx context.Context, e tg.Entities, u *tg.UpdateNewMessage) error {
			m.onBotMessage(ctx, e, u.Message)
			return nil
		})
	} else {
		dispatcher.OnNewChannelMessage(func(ctx context.Context, e tg.Entities, u *tg.UpdateNewChannelMessage) error {
			m.onUserMessage(e, u.Message)
			return nil
		})
		dispatcher.OnNewMessage(func(ctx context.Context, e tg.Entities, u *tg.UpdateNewMessage) error {
			m.onUserMessage(e, u.Message)
			return nil
		})
	}
	client, err := m.newTelegramClient(kind, cs, dispatcher, false, flow)
	if err != nil {
		cs.update(func(c *clientState) { c.state = "error"; c.err = err.Error() })
		m.logf("error", "system", "%s 客户端创建失败: %v", kind, err)
		if flow != nil {
			flow.setStage("error", err.Error())
		}
		return false, err
	}
	hadSession := m.hasSession(kind)
	if flow != nil {
		flow.setStage("connecting", "")
		m.logf("info", "system", "用户登录：正在连接 Telegram（已有 session=%v，代理=%s）", hadSession, m.proxyConfig().URL)
	}
	runErr = client.Run(ctx, func(ctx context.Context) error {
		if flow != nil {
			flow.setStage("connected", "")
			m.logf("info", "system", "用户登录：MTProto 连接已建立，正在检查授权状态")
		}
		checkCtx, cancelCheck := context.WithTimeout(ctx, 30*time.Second)
		status, err := client.Auth().Status(checkCtx)
		cancelCheck()
		if err != nil {
			if flow != nil {
				m.logf("error", "system", "用户登录：检查授权状态失败: %v", err)
			}
			return err
		}
		if !status.Authorized {
			switch {
			case kind == "bot":
				_, _, token, _ := m.credentials()
				if token == "" {
					return errors.New("bot token not configured")
				}
				if _, err := client.Auth().Bot(ctx, token); err != nil {
					return fmt.Errorf("bot login: %w", err)
				}
			case flow != nil:
				if err := m.doUserLogin(ctx, client, flow); err != nil {
					return err
				}
			default:
				cs.update(func(c *clientState) { c.state = "unauthorized" })
				if hadSession {
					m.logf("warn", "system", "用户账号会话已失效，需要重新登录")
					if m.notify != nil {
						m.notify("session_invalid", "会话失效", "Telegram 用户账号会话已失效，请重新登录")
					}
				}
				return errUnauthorized
			}
		}
		selfCtx, cancelSelf := context.WithTimeout(ctx, 30*time.Second)
		self, err := client.Self(selfCtx)
		cancelSelf()
		if err != nil {
			return err
		}
		authorized = true
		cs.update(func(c *clientState) {
			c.state = "authorized"
			c.username = self.Username
			c.userID = self.ID
			c.err = ""
			c.api = client.API()
			c.client = client
			c.authorized = true
			c.attempt = 0
			c.nextRetryAt = time.Time{}
		})
		m.clearFetchError()
		// Pools belong to a client instance/auth state: any pool
		// cached from a previous run may hold an auth key that is
		// unregistered on its DC now. Force fresh pools (with a
		// fresh authorization transfer) for this client.
		m.dropPools(kind)
		if m.hooks.OnAuthorized != nil {
			m.hooks.OnAuthorized(kind)
		}
		_ = os.Chmod(m.SessionPath(kind), 0600)
		m.logf("info", "system", "%s 客户端已登录 @%s (%d)", kind, self.Username, self.ID)
		if flow != nil {
			flow.setStage("authorized", "")
		}
		if kind == "bot" {
			st := m.settings()
			if st.BotUsername != self.Username {
				st.BotUsername = self.Username
				_ = m.st.SaveSettings(st)
			}
		}
		if kind == "user" {
			st := m.settings()
			if st.OwnerUserID != self.ID {
				st.OwnerUserID = self.ID
				_ = m.st.SaveSettings(st)
			}
			m.mu.Lock()
			already := m.backscanDone
			m.backscanDone = true
			m.mu.Unlock()
			if !already {
				go m.backscanAll(ctx)
				go m.RefreshAllDiscussions(ctx)
			}
		}
		<-ctx.Done()
		return ctx.Err()
	})
	cs.update(func(c *clientState) { c.api = nil; c.client = nil })
	m.dropPools(kind)
	if ctx.Err() != nil {
		cs.update(func(c *clientState) { c.state = "disconnected" })
		return authorized, runErr
	}
	if errors.Is(runErr, errUnauthorized) {
		cs.update(func(c *clientState) { c.state = "unauthorized" })
		if flow != nil {
			flow.setStage("error", "session not authorized")
		}
		return authorized, runErr
	}
	if runErr != nil {
		cs.update(func(c *clientState) { c.state = "error"; c.err = runErr.Error() })
		if flow != nil && !authorized {
			flow.setStage("error", runErr.Error())
		}
	}
	return authorized, runErr
}

func isAuthKeyError(err error) bool {
	s := err.Error()
	return strings.Contains(s, "AUTH_KEY") || strings.Contains(s, "SESSION_REVOKED") ||
		strings.Contains(s, "SESSION_EXPIRED") || strings.Contains(s, "USER_DEACTIVATED")
}

func (m *Manager) doUserLogin(ctx context.Context, client *telegram.Client, flow *loginFlow) error {
	flow.setStage("sending_code", "")
	m.logf("info", "system", "用户登录：连接就绪，正在向 %s 发送验证码（SendCode）", flow.phone)
	sendCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
	sent, err := client.Auth().SendCode(sendCtx, flow.phone, auth.SendCodeOptions{})
	cancel()
	if err != nil {
		wrapped := fmt.Errorf("发送验证码失败（SendCode 阶段，%s）: %w", flow.diag(), err)
		m.logf("error", "system", "用户登录：%v", wrapped)
		flow.setStage("error", wrapped.Error())
		return wrapped
	}
	m.logf("info", "system", "用户登录：验证码已发送，等待输入")
	sentCode, ok := sent.(*tg.AuthSentCode)
	if !ok {
		err := fmt.Errorf("unexpected sendCode response %T", sent)
		flow.setStage("error", err.Error())
		return err
	}
	flow.setStage("waiting_code", "")
	var code string
	select {
	case code = <-flow.codeCh:
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(10 * time.Minute):
		flow.setStage("error", "验证码输入超时")
		return errors.New("code input timeout")
	}
	_, err = client.Auth().SignIn(ctx, flow.phone, code, sentCode.PhoneCodeHash)
	if errors.Is(err, auth.ErrPasswordAuthNeeded) {
		flow.setStage("waiting_password", "")
		var password string
		select {
		case password = <-flow.passCh:
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(10 * time.Minute):
			flow.setStage("error", "2FA 密码输入超时")
			return errors.New("password input timeout")
		}
		if _, err := client.Auth().Password(ctx, password); err != nil {
			flow.setStage("error", err.Error())
			return err
		}
		return nil
	}
	if err != nil {
		flow.setStage("error", err.Error())
		return err
	}
	return nil
}

// SendLoginCode starts the user login flow and waits until the code has
// been sent (or an error occurs).
func (m *Manager) SendLoginCode(ctx context.Context, phone string) error {
	if _, _, _, err := m.credentials(); err != nil {
		return err
	}
	phone = normalizePhone(phone)
	// Re-login means a FRESH session. The old user session file (migrated
	// auth_key/DC) was previously kept: gotd then reconnects to that DC
	// with a dead/duplicated auth_key forever, the Run callback never
	// fires, and send-code only surfaces as "context deadline exceeded"
	// after the wait — while the bot (healthy session) connects fine.
	// Archive the old session (rollback) and start clean on the default
	// DC, exactly like a first login.
	m.userLifecycle.Lock()
	if err := m.stopLocked("user", 20*time.Second); err != nil {
		m.userLifecycle.Unlock()
		return err
	}
	if m.hasSession("user") {
		bak := m.SessionPath("user") + ".bak-" + time.Now().Format("20060102150405")
		if err := os.Rename(m.SessionPath("user"), bak); err != nil {
			m.logf("warn", "system", "归档旧用户 session 失败: %v", err)
		} else {
			m.logf("info", "system", "重新登录：旧用户 session 已归档为 %s，使用全新 session 登录", filepath.Base(bak))
		}
	}
	flow := &loginFlow{
		phone: phone, stage: "starting", startedAt: time.Now(),
		codeCh: make(chan string, 1), passCh: make(chan string, 1),
		changed: make(chan struct{}),
	}
	m.mu.Lock()
	m.flow = flow
	m.mu.Unlock()
	st := m.settings()
	st.UserPhone = phone
	_ = m.st.SaveSettings(st)
	m.launchLocked("user", flow)
	m.userLifecycle.Unlock()
	waitCtx, cancel := context.WithTimeout(ctx, 120*time.Second)
	defer cancel()
	stage, errMsg := flow.waitStage(waitCtx, "waiting_code", "authorized")
	if stage == "waiting_code" || stage == "authorized" {
		return nil
	}
	if stage == "error" && errMsg != "" {
		return errors.New(errMsg)
	}
	// Timed out waiting: say exactly where it is stuck (dial / handshake /
	// SendCode) instead of a bare context deadline.
	return fmt.Errorf("发送验证码超时（120 秒未完成）：%s。代理=%s；详情见日志页", flow.diag(), m.proxyConfig().URL)
}

// SubmitLoginCode delivers the verification code; returns
// "waiting_password" if 2FA is needed, "authorized" on success.
func (m *Manager) SubmitLoginCode(ctx context.Context, code string) (string, error) {
	m.mu.Lock()
	flow := m.flow
	m.mu.Unlock()
	if flow == nil {
		return "", errors.New("no login in progress; send code first")
	}
	select {
	case flow.codeCh <- code:
	default:
		return "", errors.New("code already submitted")
	}
	waitCtx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	stage, errMsg := flow.waitStage(waitCtx, "waiting_password", "authorized")
	if stage == "waiting_password" || stage == "authorized" {
		return stage, nil
	}
	return stage, errors.New(errMsg)
}

// SubmitLoginPassword delivers the 2FA password.
func (m *Manager) SubmitLoginPassword(ctx context.Context, password string) error {
	m.mu.Lock()
	flow := m.flow
	m.mu.Unlock()
	if flow == nil {
		return errors.New("no login in progress")
	}
	select {
	case flow.passCh <- password:
	default:
		return errors.New("password already submitted")
	}
	waitCtx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	stage, errMsg := flow.waitStage(waitCtx, "authorized")
	if stage == "authorized" {
		return nil
	}
	return errors.New(errMsg)
}

// ValidateBotToken checks a token via the Bot API getMe (through proxy)
// and returns the bot username/id. Does not store anything.
func (m *Manager) ValidateBotToken(ctx context.Context, token string) (username string, id int64, err error) {
	client, err := m.proxyConfig().HTTPClient(20 * time.Second)
	if err != nil {
		return "", 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet,
		"https://api.telegram.org/bot"+token+"/getMe", nil)
	if err != nil {
		return "", 0, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return "", 0, err
	}
	defer resp.Body.Close()
	var body struct {
		OK     bool `json:"ok"`
		Result struct {
			ID       int64  `json:"id"`
			Username string `json:"username"`
		} `json:"result"`
		Description string `json:"description"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&body); err != nil {
		return "", 0, err
	}
	if !body.OK {
		return "", 0, fmt.Errorf("bot token invalid: %s", body.Description)
	}
	return body.Result.Username, body.Result.ID, nil
}

// VerifySession performs a one-shot short connection with the stored
// session to check validity, then disconnects immediately. WARNING: if the
// same auth_key is online elsewhere (old tg-saver container), even a short
// overlapping connection can trigger AUTH_KEY_DUPLICATED / session
// invalidation on Telegram's side. Callers must warn the user.
func (m *Manager) VerifySession(ctx context.Context, kind string) (ClientStatus, error) {
	out := ClientStatus{Kind: kind, State: "disconnected", HasSession: m.hasSession(kind)}
	if !out.HasSession {
		return out, errors.New("no session file")
	}
	client, err := m.newTelegramClient(kind, nil, nil, true)
	if err != nil {
		return out, err
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	err = client.Run(ctx, func(ctx context.Context) error {
		status, err := client.Auth().Status(ctx)
		if err != nil {
			return err
		}
		if !status.Authorized {
			out.State = "unauthorized"
			return nil
		}
		self, err := client.Self(ctx)
		if err != nil {
			return err
		}
		out.State = "authorized"
		out.Username = self.Username
		out.UserID = self.ID
		return nil
	})
	if err != nil && out.State == "disconnected" {
		out.State = "error"
		out.Error = err.Error()
		return out, err
	}
	return out, nil
}

// apiFor returns the account API if it has authorized in this process
// and its client is still alive. State alone must not gate this: a
// connection flap flips state to "reconnecting" while cs.api stays
// valid (gotd queues invokes until the session is back) and the
// download pool keeps fetching — gating on state=="authorized" made
// file-reference refresh report "user client not authorized" for
// downloads that were actively running. Ready() remains the strict
// gate for scheduling NEW work.
func (m *Manager) apiFor(kind string) *tg.Client {
	api, _ := m.accountAPI(kind)
	return api
}

// Read both values under the same lock. InputPeerSelf depends on the
// session making the request, not on the last owner saved in settings.
func (m *Manager) accountAPI(kind string) (*tg.Client, int64) {
	cs := m.stateOf(kind)
	if cs == nil {
		return nil, 0
	}
	cs.mu.Lock()
	defer cs.mu.Unlock()
	if !cs.authorized || cs.api == nil {
		return nil, 0
	}
	return cs.api, cs.userID
}

// clientDiag describes why an account API is unavailable, for logs:
// distinguishes never-authorized from authorized-but-reconnecting.
func (m *Manager) clientDiag(kind string) string {
	cs := m.stateOf(kind)
	if cs == nil {
		return kind + " client missing"
	}
	cs.mu.Lock()
	defer cs.mu.Unlock()
	return fmt.Sprintf("%s client unavailable (state=%s authorized=%v api=%v)", kind, cs.state, cs.authorized, cs.api != nil)
}

// isAuthKeyUnregistered detects a pool connection whose auth key was
// never imported/registered on that DC (401 AUTH_KEY_UNREGISTERED),
// even if wrapped with %v.
func isAuthKeyUnregistered(err error) bool {
	return err != nil && (tgerr.Is(err, "AUTH_KEY_UNREGISTERED") ||
		strings.Contains(err.Error(), "AUTH_KEY_UNREGISTERED"))
}

// parseMigrate extracts the migration kind and target DC from 303
// *_MIGRATE errors in every shape seen in the wild: tgerr type
// USER_MIGRATE with Argument, "USER_MIGRATE_5", and the log format
// "USER_MIGRATE (5)", including %v-wrapped pool errors.
func parseMigrate(err error) (string, int, bool) {
	if err == nil {
		return "", 0, false
	}
	if rpcErr, ok := tgerr.As(err); ok && strings.HasSuffix(rpcErr.Type, "_MIGRATE") && rpcErr.Argument > 0 {
		return rpcErr.Type, rpcErr.Argument, true
	}
	msg := err.Error()
	for _, kind := range []string{"FILE_MIGRATE", "USER_MIGRATE", "PHONE_MIGRATE", "NETWORK_MIGRATE", "STATS_MIGRATE"} {
		i := strings.Index(msg, kind)
		if i < 0 {
			continue
		}
		rest := msg[i+len(kind):]
		rest = strings.TrimLeft(rest, "_ (")
		n := 0
		for _, c := range rest {
			if c < '0' || c > '9' {
				break
			}
			n = n*10 + int(c-'0')
		}
		if n > 0 {
			return kind, n, true
		}
	}
	return "", 0, false
}

// parseFileMigrate extracts X from FILE_MIGRATE_X errors.
func parseFileMigrate(err error) (int, bool) {
	kind, dc, ok := parseMigrate(err)
	return dc, ok && kind == "FILE_MIGRATE"
}

func floodErr(err error) (time.Duration, bool) {
	if err == nil {
		return 0, false
	}
	if w, ok := telegram.AsFloodWait(err); ok {
		return w, true
	}
	return engine.ParseFloodWait(err)
}

// isFileRefExpired detects FILE_REFERENCE_EXPIRED even if some layer
// wrapped the RPC error with %v (breaking the tgerr chain).
func isFileRefExpired(err error) bool {
	return err != nil && (tgerr.Is(err, "FILE_REFERENCE_EXPIRED") ||
		tgerr.Is(err, "FILE_REFERENCE_INVALID", "FILE_REFERENCE_EMPTY") ||
		strings.Contains(err.Error(), "FILE_REFERENCE_EXPIRED") ||
		strings.Contains(err.Error(), "FILE_REFERENCE_INVALID") ||
		strings.Contains(err.Error(), "FILE_REFERENCE_EMPTY"))
}

// alignPartLimit rounds an upload.getFile limit up to a multiple of
// 1KB. Telegram rejects any other limit with LIMIT_INVALID; this
// guards the tail part if a caller passes the remaining byte count.
func alignPartLimit(limit int) int {
	if limit <= 0 {
		return 512 * 1024
	}
	return (limit + 1023) / 1024 * 1024
}

func (m *Manager) fetchPart(ctx context.Context, api *tg.Client, task *store.Task, offset int64, limit int) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var location tg.InputFileLocationClass
	if strings.HasPrefix(task.FileKey, "photo:") {
		location = &tg.InputPhotoFileLocation{
			ID: task.DocID, AccessHash: task.DocAccessHash,
			FileReference: task.FileRef, ThumbSize: task.ThumbSize,
		}
	} else {
		location = &tg.InputDocumentFileLocation{
			ID: task.DocID, AccessHash: task.DocAccessHash,
			FileReference: task.FileRef, ThumbSize: "",
		}
	}
	limit = alignPartLimit(limit)
	if m.flooded() {
		return nil, engine.ErrSourceNotReady
	}
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	res, err := api.UploadGetFile(ctx, &tg.UploadGetFileRequest{
		Location: location, Offset: offset, Limit: limit, CDNSupported: false,
	})
	if err != nil {
		m.noteFlood(err)
		if errors.Is(err, io.EOF) {
			// Only an actual empty upload.file is end-of-file.
			return nil, fmt.Errorf("connection closed: %v", err)
		}
		if ctx.Err() == nil && errors.Is(err, context.Canceled) {
			return nil, fmt.Errorf("connection closed: %v", err)
		}
		return nil, err
	}
	switch f := res.(type) {
	case *tg.UploadFile:
		if len(f.Bytes) == 0 {
			return nil, io.EOF
		}
		return f.Bytes, nil
	case *tg.UploadFileCDNRedirect:
		return nil, errors.New("server returned CDN redirect; CDN download not supported in this build")
	default:
		return nil, fmt.Errorf("unexpected upload.getFile response %T", res)
	}
}

// refreshTarget is one place to refetch the original message from.
type refreshTarget struct {
	kind       string // user|bot account to ask
	peerType   string // channel|chat|user|self
	chatID     int64  // marked
	accessHash int64
	messageID  int
}

// refreshTargets builds the ordered, de-duplicated refetch candidates
// for a task. Legacy tasks (pre-0.1.11) have no refresh locator and Bot
// forwards stored channel ChatID + Bot-DM MessageID, so candidates
// cover: stored locator, source peer via its origin account, channel
// via the user account, and bare messages.getMessages via both
// accounts (finds the Bot DM copy by its DM message ID).
func refreshTargets(task *store.Task) []refreshTarget {
	var out []refreshTarget
	seen := map[refreshTarget]bool{}
	add := func(rt refreshTarget) {
		if rt.messageID == 0 || seen[rt] {
			return
		}
		seen[rt] = true
		out = append(out, rt)
	}
	if task.RefreshMessageID != 0 {
		add(refreshTarget{task.RefreshOrigin, task.RefreshPeerType, task.RefreshChatID, task.RefreshAccessHash, task.RefreshMessageID})
	}
	add(refreshTarget{task.Origin, task.PeerType, task.ChatID, task.AccessHash, task.MessageID})
	if task.PeerType == "channel" {
		add(refreshTarget{"user", "channel", task.ChatID, task.AccessHash, task.MessageID})
	}
	// Bare-ID lookups only help Bot forwards (DM copy). For channel-sync
	// / discussion tasks they search unrelated dialogs and only add RPC
	// + flood risk, so skip them there.
	if task.RefreshMessageID == 0 && task.PeerType != "self" && task.SourceKind != "channel" && task.SourceKind != "discussion" {
		add(refreshTarget{"bot", "", 0, 0, task.MessageID})
		add(refreshTarget{"user", "", 0, 0, task.MessageID})
	}
	return out
}

// matchMedia finds the task's media in refetched messages, matching by
// document/photo ID (robust to file_key prefix changes).
func matchMedia(msgs []tg.MessageClass, task *store.Task) (*MediaInfo, bool) {
	for _, mc := range msgs {
		msg, ok := mc.(*tg.Message)
		if !ok || task.PeerType == "self" && !isSavedMessage(msg, task.ChatID) {
			continue
		}
		info, ok := ExtractMedia(msg)
		if !ok {
			continue
		}
		if task.DocID != 0 && info.DocID != task.DocID {
			continue
		}
		if (strings.HasPrefix(task.FileKey, "photo:") || strings.HasPrefix(task.FileKey, "doc:")) &&
			strings.HasPrefix(task.FileKey, "photo:") != strings.HasPrefix(info.FileKey, "photo:") {
			continue
		}
		if info.FileKey == task.FileKey || (task.DocID != 0 && info.DocID == task.DocID) {
			return info, true
		}
	}
	return nil, false
}

// preferRefreshErr keeps the most informative refresh failure: a real
// Telegram error must not be masked by a later bare-ID target failing
// only because that account is momentarily unavailable.
func preferRefreshErr(prev, next error) error {
	if prev == nil {
		return next
	}
	if strings.Contains(prev.Error(), "client unavailable") && !strings.Contains(next.Error(), "client unavailable") {
		return next
	}
	if strings.Contains(next.Error(), "client unavailable") {
		return prev
	}
	return next
}

func (m *Manager) applyRefreshed(task *store.Task, info *MediaInfo, usedKind string, rt refreshTarget) error {
	if task.Downloaded > 0 && ((task.Size > 0 && info.Size > 0 && task.Size != info.Size) ||
		(task.ThumbSize != "" && info.ThumbSize != "" && task.ThumbSize != info.ThumbSize)) {
		return errors.New("媒体大小或图片规格已变更，保留原断点以免拼接不同文件")
	}
	task.FileRef = info.FileRef
	if info.DocID != 0 {
		task.DocID = info.DocID
	}
	if info.FileKey != "" {
		task.FileKey = info.FileKey
	}
	task.DocAccessHash = info.DocAccessHash
	task.DCID = info.DCID
	if info.Size > 0 {
		task.Size = info.Size
	}
	if info.ThumbSize != "" {
		task.ThumbSize = info.ThumbSize
	}
	// Persist account context + locator: next start/retry must download
	// with the account that fetched this reference.
	if usedKind != "" {
		task.Origin = usedKind
	}
	if rt.messageID != 0 {
		task.RefreshOrigin = usedKind
		task.RefreshPeerType = rt.peerType
		task.RefreshChatID = rt.chatID
		task.RefreshAccessHash = rt.accessHash
		task.RefreshMessageID = rt.messageID
	}
	return m.st.UpdateTaskMedia(*task)
}

// diagnoseMiss explains why refetch found no matching media, so logs
// and task Error show the true cause instead of bare EXPIRED.
func diagnoseMiss(msgs []tg.MessageClass, task *store.Task) string {
	if len(msgs) == 0 {
		return "原消息为空（可能已删除或消息ID错位）"
	}
	empty, noMedia := 0, 0
	var otherDoc int64
	for _, mc := range msgs {
		msg, ok := mc.(*tg.Message)
		if !ok {
			empty++
			continue
		}
		info, ok := ExtractMedia(msg)
		if !ok {
			noMedia++
			continue
		}
		otherDoc = info.DocID
	}
	if empty == len(msgs) {
		return "原消息已删除或消息ID错位（messageEmpty）"
	}
	if otherDoc != 0 {
		return fmt.Sprintf("文档ID不匹配（原消息文档 %d，任务文档 %d，可能已被编辑替换）", otherDoc, task.DocID)
	}
	return fmt.Sprintf("原消息无媒体（empty=%d noMedia=%d）", empty, noMedia)
}

// isChannelInvalid reports peer-resolution failures caused by a
// missing/stale access hash or a channel the account cannot see with
// the stored peer. Retrying with a freshly resolved peer often fixes
// the first two; the last stays an error after resolution.
func isChannelInvalid(err error) bool {
	return tgerr.Is(err, "CHANNEL_INVALID") || tgerr.Is(err, "CHANNEL_PRIVATE") ||
		tgerr.Is(err, "ACCESS_HASH_INVALID") || tgerr.Is(err, "PEER_ID_INVALID")
}

// freshChannelHash resolves a channel/supergroup peer afresh on the
// USER account: by public username first, then the joined-dialog list
// (authoritative for private channels the account joined), then
// channels.getChannels. On success the hash is persisted back to the
// source/discussion record so later calls stop failing.
func (m *Manager) freshChannelHash(ctx context.Context, chatID int64, username string) (int64, error) {
	m.hashCacheMu.Lock()
	if e, ok := m.hashCache[chatID]; ok && time.Since(e.at) < 10*time.Minute {
		m.hashCacheMu.Unlock()
		return e.hash, nil
	}
	m.hashCacheMu.Unlock()
	h, err := m.freshChannelHashUncached(ctx, chatID, username)
	if err == nil && h != 0 {
		m.hashCacheMu.Lock()
		if m.hashCache == nil {
			m.hashCache = map[int64]hashCacheEntry{}
		}
		m.hashCache[chatID] = hashCacheEntry{h, time.Now()}
		m.hashCacheMu.Unlock()
	}
	return h, err
}

func (m *Manager) freshChannelHashUncached(ctx context.Context, chatID int64, username string) (int64, error) {
	api := m.apiFor("user")
	if api == nil {
		return 0, nil
	}
	if username == "" {
		if src, err := m.st.GetSourceByChat(chatID); err == nil && src != nil {
			username = src.Username
		}
	}
	username = strings.TrimPrefix(strings.TrimSpace(username), "@")
	if username != "" {
		if res, err := api.ContactsResolveUsername(ctx, &tg.ContactsResolveUsernameRequest{Username: username}); err == nil {
			for _, c := range res.Chats {
				if ch, ok := c.(*tg.Channel); ok && MarkChannelID(ch.ID) == chatID && ch.AccessHash != 0 {
					m.st.UpdateSourceAccessHash(chatID, ch.AccessHash, username)
					return ch.AccessHash, nil
				}
			}
		} else if _, flood := floodErr(err); flood {
			return 0, err
		}
	}
	if dialogs, err := m.listDialogs(ctx, false); err == nil {
		for _, d := range dialogs {
			if d.ChatID == chatID && d.AccessHash != 0 {
				m.st.UpdateSourceAccessHash(chatID, d.AccessHash, d.Username)
				return d.AccessHash, nil
			}
		}
	} else if _, flood := floodErr(err); flood {
		return 0, err
	}
	if res, err := api.ChannelsGetChannels(ctx, []tg.InputChannelClass{
		&tg.InputChannel{ChannelID: UnmarkChannelID(chatID), AccessHash: 0},
	}); err == nil {
		for _, c := range res.GetChats() {
			if ch, ok := c.(*tg.Channel); ok && MarkChannelID(ch.ID) == chatID && ch.AccessHash != 0 {
				m.st.UpdateSourceAccessHash(chatID, ch.AccessHash, ch.Username)
				return ch.AccessHash, nil
			}
		}
	} else if _, flood := floodErr(err); flood {
		return 0, err
	}
	return 0, nil
}

// resolveAccessHash fills a missing peer access hash from the source
// record or the parent source's discussion record. Callers retry
// with freshChannelHash when Telegram rejects it (CHANNEL_INVALID).
func (m *Manager) resolveAccessHash(ctx context.Context, api *tg.Client, peerType string, chatID, hash int64) int64 {
	if hash != 0 {
		return hash
	}
	if src, err := m.st.GetSourceByChat(chatID); err == nil && src != nil && src.AccessHash != 0 {
		return src.AccessHash
	}
	if parent, err := m.st.GetSourceByDiscussion(chatID); err == nil && parent != nil && parent.DiscussionAccessHash != 0 {
		return parent.DiscussionAccessHash
	}
	return hash
}

func messagesOf(res tg.MessagesMessagesClass) []tg.MessageClass {
	switch r := res.(type) {
	case *tg.MessagesMessages:
		return r.Messages
	case *tg.MessagesMessagesSlice:
		return r.Messages
	case *tg.MessagesChannelMessages:
		return r.Messages
	}
	return nil
}

func entitiesOf(res tg.MessagesMessagesClass) tg.Entities {
	e := tg.Entities{Users: map[int64]*tg.User{}, Chats: map[int64]*tg.Chat{}, Channels: map[int64]*tg.Channel{}}
	var chats []tg.ChatClass
	var users []tg.UserClass
	switch r := res.(type) {
	case *tg.MessagesMessages:
		chats, users = r.Chats, r.Users
	case *tg.MessagesMessagesSlice:
		chats, users = r.Chats, r.Users
	case *tg.MessagesChannelMessages:
		chats, users = r.Chats, r.Users
	}
	for _, c := range chats {
		switch ch := c.(type) {
		case *tg.Channel:
			e.Channels[ch.ID] = ch
		case *tg.Chat:
			e.Chats[ch.ID] = ch
		}
	}
	for _, u := range users {
		if user, ok := u.(*tg.User); ok {
			e.Users[user.ID] = user
		}
	}
	return e
}

// onUserMessage handles new messages seen by the user client.
func (m *Manager) onUserMessage(e tg.Entities, mc tg.MessageClass) {
	msg, ok := mc.(*tg.Message)
	if !ok {
		return
	}
	// Saved Messages may be outgoing or forwarded from another peer.
	// Never let a private dialog reach AutoAddSources or discussion lookup.
	if _, private := msg.PeerID.(*tg.PeerUser); private {
		m.onSavedMessage(msg)
		return
	}
	if msg.Out {
		return
	}
	peer, ok := PeerFromMessage(msg, e)
	if !ok {
		return
	}
	info, hasMedia := ExtractMedia(msg)
	if !hasMedia {
		return
	}
	src, err := m.st.GetSourceByChat(peer.ChatID)
	if err != nil {
		m.logf("error", "error", "查询来源失败: %v", err)
		return
	}
	if src == nil {
		// Linked discussion group of a listened channel?
		if parent, derr := m.st.GetSourceByDiscussion(peer.ChatID); derr == nil && parent != nil {
			dpeer := peer
			dpeer.Title = parent.Title // group into the channel source dir
			if dpeer.AccessHash == 0 {
				dpeer.AccessHash = parent.DiscussionAccessHash
			}
			m.enqueue(dpeer, msg, info, "user", parent)
			return
		}
		if !m.settings().AutoAddSources {
			return
		}
		src, err = m.st.UpsertSource(store.Source{
			ChatID: peer.ChatID, PeerType: peer.PeerType, Kind: peer.Kind, AccessHash: peer.AccessHash,
			Username: peer.Username, Title: peer.Title, Enabled: true,
		}, false)
		if err != nil {
			m.logf("error", "error", "自动添加来源失败: %v", err)
			return
		}
		m.logf("info", "system", "自动添加来源 %s", peer.Title)
	} else if (peer.AccessHash != 0 && src.AccessHash != peer.AccessHash) || (src.Kind == "" && peer.Kind != "") {
		_, _ = m.st.UpsertSource(store.Source{
			ChatID: peer.ChatID, PeerType: peer.PeerType, Kind: peer.Kind, AccessHash: peer.AccessHash,
			Username: peer.Username, Title: peer.Title, Enabled: src.Enabled,
		}, false)
	}
	if !src.Enabled {
		return
	}
	if peer.AccessHash == 0 {
		peer.AccessHash = src.AccessHash
	}
	if src.ListenDiscussion && src.DiscussionChatID == 0 && src.PeerType == "channel" {
		m.refreshDiscussionAsync(*src)
	}
	m.enqueue(peer, msg, info, "user", src)
}

func (m *Manager) enqueue(peer PeerInfo, msg *tg.Message, info *MediaInfo, origin string, src *store.Source) {
	m.enqueueRefresh(peer, msg, msg.ID, info, origin, src, peer, msg.ID, origin)
}

// enqueueRefresh: peer/messageID identify the source message (dedup,
// grouping); refreshPeer/refreshMsgID/refreshOrigin identify where the
// original message can be refetched when file_reference expires. They
// differ for Bot forwards: source = origin channel + channel post ID,
// refresh = Bot DM copy (the only copy the Bot account can refetch;
// the user account may not have joined that channel yet).
func (m *Manager) enqueueRefresh(peer PeerInfo, msg *tg.Message, messageID int, info *MediaInfo, origin string, src *store.Source, refreshPeer PeerInfo, refreshMsgID int, refreshOrigin string) {
	title := peer.Title
	if title == "" && src != nil {
		title = src.Title
	}
	if title == "" {
		title = fmt.Sprintf("%d", peer.ChatID)
	}
	kind := "channel"
	if origin == "bot" {
		kind = "bot"
	} else if peer.PeerType == "self" {
		kind = "saved"
	} else if src != nil && src.DiscussionChatID != 0 && peer.ChatID == src.DiscussionChatID {
		kind = "discussion"
	}
	_, err := m.hooks.Enqueue(engine.EnqueueRequest{
		SourceKind: kind,
		ChatID:     peer.ChatID, MessageID: messageID, FileKey: info.FileKey,
		SourceTitle: title, OrigName: info.OrigName, MediaType: info.MediaType,
		MimeType: info.MimeType, Size: info.Size, Origin: origin,
		PeerType: peer.PeerType, AccessHash: peer.AccessHash,
		DocID: info.DocID, DocAccessHash: info.DocAccessHash,
		FileRef: info.FileRef, DCID: info.DCID, ThumbSize: info.ThumbSize,
		RefreshOrigin: refreshOrigin, RefreshPeerType: refreshPeer.PeerType,
		RefreshChatID: refreshPeer.ChatID, RefreshAccessHash: refreshPeer.AccessHash,
		RefreshMessageID: refreshMsgID,
		MessageDate:      MessageDate(msg), Source: src, Force: origin == "bot",
	})
	if err != nil {
		m.logf("error", "download", "创建下载任务失败 %s: %v", info.OrigName, err)
	}
}

// onBotMessage handles commands and forwarded/sent media to the bot.
func (m *Manager) onBotMessage(ctx context.Context, e tg.Entities, mc tg.MessageClass) {
	msg, ok := mc.(*tg.Message)
	if !ok || msg.Out {
		return
	}
	peer, ok := PeerFromMessage(msg, e)
	if !ok || peer.PeerType != "user" {
		return
	}
	senderID := peer.RawID
	st := m.settings()
	allowed := st.AllowedUsers
	isAllowed := m.botAllowed(senderID, peer.Username, st)
	reply := func(text string) {
		api := m.apiFor("bot")
		if api == nil {
			return
		}
		n, _ := rand.Int(rand.Reader, big.NewInt(1<<62))
		_, err := api.MessagesSendMessage(ctx, &tg.MessagesSendMessageRequest{
			Peer:     &tg.InputPeerUser{UserID: senderID, AccessHash: peer.AccessHash},
			Message:  text,
			RandomID: n.Int64(),
		})
		if err != nil {
			m.logf("warn", "system", "Bot 回复失败: %v", err)
		}
	}
	if !isAllowed {
		if len(allowed) == 0 && len(st.AllowedUserNames) == 0 {
			reply(fmt.Sprintf("你的 TG 用户 ID 是 %d。白名单留空时仅账号本人可用，如需授权他人请在 TG搬运工设置里加入白名单。", senderID))
		} else {
			m.logf("warn", "system", "忽略非白名单用户 %d 的 Bot 消息", senderID)
		}
		return
	}
	text := strings.TrimSpace(msg.Message)
	if strings.HasPrefix(text, "/") {
		cmd := strings.Fields(text)[0]
		cmd = strings.Split(cmd, "@")[0]
		switch cmd {
		case "/start", "/help":
			reply("TG搬运工 Bot：转发媒体给我即可下载到 NAS；转发频道消息可自动添加来源。\n指令：/status 状态，/pauseall 暂停全部，/resumeall 继续全部")
		case "/status":
			if m.hooks.StatusText != nil {
				reply(m.hooks.StatusText())
			}
		case "/pauseall":
			if m.hooks.PauseAll != nil {
				m.hooks.PauseAll()
			}
			reply("已暂停全部下载")
		case "/resumeall":
			if m.hooks.ResumeAll != nil {
				m.hooks.ResumeAll()
			}
			reply("已继续全部下载")
		default:
			reply("未知指令，发送 /help 查看帮助")
		}
		return
	}
	info, hasMedia := ExtractMedia(msg)
	if !hasMedia {
		return
	}
	// Forwarded from a channel/group: register it as a source and download
	// via the user client identity of that source when possible. The media
	// file_reference here belongs to the bot context, so origin stays bot
	// for this task; future channel posts arrive via the user client.
	if origin, ok := ForwardOrigin(msg, e); ok && origin.PeerType != "user" {
		src, err := m.st.UpsertSource(store.Source{
			ChatID: origin.ChatID, PeerType: origin.PeerType, Kind: origin.Kind, AccessHash: origin.AccessHash,
			Username: origin.Username, Title: origin.Title, Enabled: true,
		}, false)
		if err == nil {
			m.logf("info", "system", "通过 Bot 转发添加来源 %s", origin.Title)
			postID := ForwardChannelPost(msg)
			if postID == 0 {
				postID = msg.ID
			}
			m.enqueueRefresh(origin, msg, postID, info, "bot", src, peer, msg.ID, "bot")
			reply(fmt.Sprintf("已添加来源「%s」并加入下载队列：%s", origin.Title, info.OrigName))
			return
		}
	}
	// Direct media to bot: source is the sender.
	src, _ := m.st.GetSourceByChat(peer.ChatID)
	if src != nil && src.PeerType == "self" {
		src = nil // The owner's Bot DM must not inherit Saved Messages filters.
	}
	m.enqueue(peer, msg, info, "bot", src)
	reply("已加入下载队列：" + info.OrigName)
}

// backscanAll scans enabled sources' history after user login.
func (m *Manager) backscanAll(ctx context.Context) {
	limit := m.settings().ResumeScanLimit
	if limit <= 0 {
		return
	}
	sources, err := m.st.ListSources()
	if err != nil {
		return
	}
	for _, src := range sources {
		if ctx.Err() != nil {
			return
		}
		if !src.Enabled || (src.PeerType == "self" && src.ChatID != m.CurrentUserID()) {
			continue
		}
		found, queued, err := m.ScanSource(ctx, src, limit)
		if err != nil {
			m.logf("warn", "system", "回扫来源 %s 失败: %v", src.Title, err)
			continue
		}
		m.logf("info", "system", "回扫来源 %s：检查 %d 条，新建任务 %d 个", src.Title, found, queued)
		select {
		case <-time.After(time.Second):
		case <-ctx.Done():
			return
		}
	}
}

// RefreshDiscussion resolves a channel's linked discussion group
// (comments) via channels.getFullChannel and stores it on the source.
func (m *Manager) RefreshDiscussion(ctx context.Context, src store.Source) {
	if src.PeerType != "channel" || !src.ListenDiscussion {
		return
	}
	api := m.apiFor("user")
	if api == nil {
		return
	}
	hash := m.resolveAccessHash(ctx, api, "channel", src.ChatID, src.AccessHash)
	getFull := func(h int64) (*tg.MessagesChatFull, error) {
		return api.ChannelsGetFullChannel(ctx, &tg.InputChannel{
			ChannelID: UnmarkChannelID(src.ChatID), AccessHash: h,
		})
	}
	res, err := getFull(hash)
	if err != nil && isChannelInvalid(err) {
		// Legacy/migrated sources may carry a missing or bot-context
		// access hash: resolve the peer on the user account and retry.
		if fresh, resolveErr := m.freshChannelHash(ctx, src.ChatID, src.Username); resolveErr == nil && fresh != 0 && fresh != hash {
			res, err = getFull(fresh)
		}
	}
	if err != nil {
		m.logf("warn", "system", "识别讨论群失败 %s: %v（账号可能未加入该频道，或频道已失效）", src.Title, err)
		return
	}
	full, ok := res.FullChat.(*tg.ChannelFull)
	if !ok {
		return
	}
	linkedID, ok := full.GetLinkedChatID()
	if !ok || linkedID == 0 {
		return
	}
	var linkedHash int64
	var title string
	for _, c := range res.Chats {
		if ch, ok := c.(*tg.Channel); ok && ch.ID == linkedID {
			linkedHash, title = ch.AccessHash, ch.Title
		}
	}
	marked := MarkChannelID(linkedID)
	if src.DiscussionChatID != marked {
		m.logf("info", "system", "来源 %s 绑定讨论群 %s，评论区媒体将一并下载", src.Title, title)
	}
	m.st.SetDiscussion(src.ID, marked, linkedHash, title)
}

func (m *Manager) refreshDiscussionAsync(src store.Source) {
	m.discMu.Lock()
	if m.discTried == nil {
		m.discTried = map[int64]time.Time{}
	}
	if time.Since(m.discTried[src.ChatID]) < time.Hour {
		m.discMu.Unlock()
		return
	}
	m.discTried[src.ChatID] = time.Now()
	m.discMu.Unlock()
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		m.RefreshDiscussion(ctx, src)
	}()
}

// RefreshAllDiscussions resolves linked discussion groups for all
// enabled channel sources with discussion listening on.
func (m *Manager) RefreshAllDiscussions(ctx context.Context) {
	sources, err := m.st.ListSources()
	if err != nil {
		return
	}
	for _, src := range sources {
		if ctx.Err() != nil {
			return
		}
		if src.Enabled && src.ListenDiscussion && src.PeerType == "channel" {
			m.RefreshDiscussion(ctx, src)
		}
	}
}

// ScanSource walks up to limit recent messages of a source and enqueues
// media (dedup skips already-downloaded). Returns messages checked and
// newly queued tasks.
func (m *Manager) ScanSource(ctx context.Context, src store.Source, limit int) (checked, queued int, err error) {
	api := m.apiFor("user")
	if api == nil {
		return 0, 0, errors.New("user client not authorized")
	}
	if limit <= 0 {
		limit = m.settings().ResumeScanLimit
	}
	peer := InputPeer(src.PeerType, src.ChatID, src.AccessHash)
	offsetID := 0
	for checked < limit {
		if src.PeerType == "self" {
			if err := m.checkSavedScan(api, src); err != nil {
				return checked, queued, err
			}
		}
		page := limit - checked
		if page > 100 {
			page = 100
		}
		res, err := api.MessagesGetHistory(ctx, &tg.MessagesGetHistoryRequest{
			Peer: peer, OffsetID: offsetID, Limit: page,
		})
		if err != nil {
			if wait, ok := telegram.AsFloodWait(err); ok {
				select {
				case <-time.After(wait):
					continue
				case <-ctx.Done():
					return checked, queued, ctx.Err()
				}
			}
			return checked, queued, err
		}
		msgs := messagesOf(res)
		if len(msgs) == 0 {
			break
		}
		if src.PeerType == "self" {
			if err := m.checkSavedScan(api, src); err != nil {
				return checked, queued, err
			}
		}
		entities := entitiesOf(res)
		lastID := 0
		for _, mc := range msgs {
			// A page ending in service messages must still advance.
			if mc.GetID() > 0 {
				lastID = mc.GetID()
			}
			msg, ok := mc.(*tg.Message)
			if !ok {
				continue
			}
			checked++
			info, hasMedia := ExtractMedia(msg)
			if !hasMedia {
				continue
			}
			p, ok := PeerFromMessage(msg, entities)
			if src.PeerType == "self" {
				if !isSavedMessage(msg, src.ChatID) {
					continue
				}
				p = savedPeer(src)
			} else if !ok {
				p = PeerInfo{ChatID: src.ChatID, PeerType: src.PeerType, AccessHash: src.AccessHash, Title: src.Title, Username: src.Username}
			}
			if p.Title == "" {
				p.Title = src.Title
			}
			if p.AccessHash == 0 {
				p.AccessHash = src.AccessHash
			}
			before, _ := m.st.FindLatestTaskByFile(p.ChatID, msg.ID, info.FileKey)
			m.enqueue(p, msg, info, "user", &src)
			after, _ := m.st.FindLatestTaskByFile(p.ChatID, msg.ID, info.FileKey)
			if after != nil && after.Status == store.StatusQueued && (before == nil || before.ID != after.ID) {
				queued++
			}
		}
		if lastID == 0 || (offsetID != 0 && lastID >= offsetID) || len(msgs) < page {
			break
		}
		offsetID = lastID
	}
	m.st.TouchSourceScan(src.ChatID)
	if src.PeerType == "channel" && src.ListenDiscussion && src.DiscussionChatID != 0 {
		disc := src
		disc.ChatID = src.DiscussionChatID
		disc.AccessHash = src.DiscussionAccessHash
		disc.ListenDiscussion = false // avoid recursion; Title kept for grouping
		c2, q2, err2 := m.ScanSource(ctx, disc, limit)
		checked += c2
		queued += q2
		if err == nil {
			err = err2
		}
	}
	return checked, queued, err
}

// ResolveSource resolves a t.me link / @username into a source record.
// With join=true the user account joins the channel/group first.
func (m *Manager) ResolveSource(ctx context.Context, link string, join bool) (*store.Source, error) {
	username := ParseUsername(link)
	if username == "" {
		return nil, fmt.Errorf("无法识别的来源链接 %q（支持 t.me/用户名 或 @用户名；私有邀请链接请先加入后转发一条消息给 Bot）", link)
	}
	api := m.apiFor("user")
	kind := "user"
	if api == nil {
		api = m.apiFor("bot")
		kind = "bot"
	}
	if api == nil {
		return nil, errors.New("telegram client not authorized")
	}
	res, err := api.ContactsResolveUsername(ctx, &tg.ContactsResolveUsernameRequest{Username: username})
	if err != nil {
		return nil, err
	}
	var peer PeerInfo
	switch p := res.Peer.(type) {
	case *tg.PeerChannel:
		peer = PeerInfo{ChatID: MarkChannelID(p.ChannelID), RawID: p.ChannelID, PeerType: "channel", Kind: "channel"}
		for _, c := range res.Chats {
			if ch, ok := c.(*tg.Channel); ok && ch.ID == p.ChannelID {
				peer.AccessHash, peer.Title, peer.Username = ch.AccessHash, ch.Title, ch.Username
				if ch.Megagroup || ch.Gigagroup {
					peer.Kind = "supergroup"
				}
			}
		}
	case *tg.PeerChat:
		peer = PeerInfo{ChatID: -p.ChatID, RawID: p.ChatID, PeerType: "chat", Kind: "group"}
		for _, c := range res.Chats {
			if ch, ok := c.(*tg.Chat); ok && ch.ID == p.ChatID {
				peer.Title = ch.Title
			}
		}
	case *tg.PeerUser:
		peer = PeerInfo{ChatID: p.UserID, RawID: p.UserID, PeerType: "user"}
		for _, u := range res.Users {
			if user, ok := u.(*tg.User); ok && user.ID == p.UserID {
				peer.AccessHash = user.AccessHash
				peer.Title = strings.TrimSpace(user.FirstName + " " + user.LastName)
				peer.Username = user.Username
			}
		}
	default:
		return nil, fmt.Errorf("unexpected peer type %T", res.Peer)
	}
	if join && kind == "user" && peer.PeerType == "channel" {
		if _, err := api.ChannelsJoinChannel(ctx,
			&tg.InputChannel{ChannelID: peer.RawID, AccessHash: peer.AccessHash}); err != nil {
			m.logf("warn", "system", "加入频道 %s 失败（可能已加入）: %v", peer.Title, err)
		}
	}
	return m.st.UpsertSource(store.Source{
		ChatID: peer.ChatID, PeerType: peer.PeerType, Kind: peer.Kind, AccessHash: peer.AccessHash,
		Username: peer.Username, Title: peer.Title, Enabled: true,
	}, false)
}

// normalizePhone strips spaces/dashes and keeps a leading +.
func normalizePhone(phone string) string {
	phone = strings.TrimSpace(phone)
	phone = strings.NewReplacer(" ", "", "-", "", "(", "", ")", "").Replace(phone)
	return phone
}

// ParseUsername extracts a public username from t.me links / @name / name.
func ParseUsername(link string) string {
	s := strings.TrimSpace(link)
	s = strings.TrimPrefix(s, "https://")
	s = strings.TrimPrefix(s, "http://")
	s = strings.TrimPrefix(s, "t.me/")
	s = strings.TrimPrefix(s, "telegram.me/")
	s = strings.TrimPrefix(s, "@")
	if i := strings.IndexAny(s, "/?#"); i >= 0 {
		s = s[:i]
	}
	if s == "" || strings.HasPrefix(s, "+") || s == "joinchat" {
		return ""
	}
	for _, r := range s {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_') {
			return ""
		}
	}
	return s
}

// botAllowed: explicit whitelist if configured; empty whitelist means
// only the owner (logged-in user account) may use the bot.
func (m *Manager) botAllowed(senderID int64, username string, st store.Settings) bool {
	for _, id := range st.AllowedUsers {
		if id == senderID {
			return true
		}
	}
	if username != "" {
		for _, name := range st.AllowedUserNames {
			if strings.EqualFold(strings.TrimPrefix(strings.TrimSpace(name), "@"), username) {
				return true
			}
		}
	}
	if len(st.AllowedUsers) == 0 && len(st.AllowedUserNames) == 0 {
		owner := st.OwnerUserID
		if owner == 0 {
			if u := m.stateOf("user"); u != nil {
				_, _, owner, _, _, _ = u.snapshot()
			}
		}
		return owner != 0 && senderID == owner
	}
	return false
}
