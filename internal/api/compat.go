package api

// Frontend compatibility layer.
//
// The embedded frontend (internal/web/index.html) speaks camelCase and
// partial-update JSON, while the original backend API is snake_case.
// Rather than rewriting the frontend, this file adds aliases and
// view-shaping so every frontend fetch() call works against the real
// routes, while the original snake_case fields remain available.

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/steven754/TgPorter/internal/store"
	"github.com/steven754/TgPorter/internal/web"
)

// ---------- generic helpers ----------

func readRawMap(r *http.Request) (map[string]json.RawMessage, error) {
	defer r.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		return nil, err
	}
	if len(strings.TrimSpace(string(raw))) == 0 {
		return map[string]json.RawMessage{}, nil
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, err
	}
	if m == nil {
		m = map[string]json.RawMessage{}
	}
	return m, nil
}

func rawString(m map[string]json.RawMessage, keys ...string) (string, bool) {
	for _, k := range keys {
		if v, ok := m[k]; ok {
			var s string
			if json.Unmarshal(v, &s) == nil {
				return s, true
			}
			var n json.Number
			if json.Unmarshal(v, &n) == nil {
				return n.String(), true
			}
		}
	}
	return "", false
}

func rawInt64(m map[string]json.RawMessage, keys ...string) (int64, bool) {
	for _, k := range keys {
		if v, ok := m[k]; ok {
			var n int64
			if json.Unmarshal(v, &n) == nil {
				return n, true
			}
			var s string
			if json.Unmarshal(v, &s) == nil {
				if parsed, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64); err == nil {
					return parsed, true
				}
			}
		}
	}
	return 0, false
}

func rawBool(m map[string]json.RawMessage, keys ...string) (bool, bool) {
	for _, k := range keys {
		if v, ok := m[k]; ok {
			var b bool
			if json.Unmarshal(v, &b) == nil {
				return b, true
			}
		}
	}
	return false, false
}

func rawStringSlice(m map[string]json.RawMessage, keys ...string) ([]string, bool) {
	for _, k := range keys {
		if v, ok := m[k]; ok {
			var ss []string
			if json.Unmarshal(v, &ss) == nil {
				return ss, true
			}
			// Tolerate a single string / comma list.
			var s string
			if json.Unmarshal(v, &s) == nil && s != "" {
				return strings.Split(s, ","), true
			}
		}
	}
	return nil, false
}

func atName(username string) string {
	username = strings.TrimSpace(username)
	if username == "" {
		return ""
	}
	if strings.HasPrefix(username, "@") {
		return username
	}
	return "@" + username
}

func msTime(sec int64) int64 {
	if sec <= 0 {
		return 0
	}
	return sec * 1000
}

// frontend media type <-> backend media type
func feType(backend string) string {
	switch backend {
	case "photo", "image":
		return "image"
	case "document", "file", "other", "voice", "animation", "sticker":
		if backend == "animation" {
			return "video"
		}
		return "file"
	default:
		return backend // video, audio
	}
}

func beTypes(frontend []string) []string {
	if frontend == nil {
		return nil
	}
	out := []string{}
	seen := map[string]bool{}
	add := func(v string) {
		if !seen[v] {
			seen[v] = true
			out = append(out, v)
		}
	}
	for _, t := range frontend {
		switch strings.ToLower(strings.TrimSpace(t)) {
		case "image", "photo":
			add("photo")
		case "file", "document":
			add("document")
			add("voice")
			add("sticker")
		case "video":
			add("video")
			add("animation")
		case "audio":
			add("audio")
			add("voice")
		case "":
		default:
			add(strings.ToLower(strings.TrimSpace(t)))
		}
	}
	return out
}

func feTypes(backend []string) []string {
	if len(backend) == 0 {
		return []string{}
	}
	out := []string{}
	seen := map[string]bool{}
	for _, t := range backend {
		fe := feType(t)
		if !seen[fe] {
			seen[fe] = true
			out = append(out, fe)
		}
	}
	return out
}

// ---------- authorized directories (fnOS) ----------

// AccessiblePaths returns user-authorized directories injected by fnOS
// (TRIM_DATA_ACCESSIBLE_PATHS, colon separated). Empty in dev mode.
func (s *Server) AccessiblePaths() []string {
	if s.accessiblePaths != nil {
		return s.accessiblePaths
	}
	raw := os.Getenv("TRIM_DATA_ACCESSIBLE_PATHS")
	if strings.TrimSpace(raw) == "" {
		return []string{}
	}
	out := []string{}
	for _, p := range strings.Split(raw, ":") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// checkAuthorizedPath verifies p is inside an authorized directory when
// fnOS injected any. In dev mode (none injected) everything is allowed.
func (s *Server) checkAuthorizedPath(p string) error {
	paths := s.AccessiblePaths()
	if len(paths) == 0 {
		return nil
	}
	abs, err := filepath.Abs(p)
	if err != nil {
		return err
	}
	for _, root := range paths {
		rootAbs, err := filepath.Abs(root)
		if err != nil {
			continue
		}
		if abs == rootAbs || strings.HasPrefix(abs, rootAbs+string(os.PathSeparator)) {
			return nil
		}
	}
	return fmt.Errorf("目录 %s 不在飞牛已授权目录范围内（已授权：%s）。请先在飞牛应用设置里授权该目录并重启应用，再回来填写", p, strings.Join(paths, "、"))
}

// ---------- index page / gateway prefix ----------

const gatewayPrefix = "/app/tgporter"

// stripGatewayPrefix lets the same mux serve both the fnOS gateway paths
// (/app/tgporter, /app/tgporter/, /app/tgporter/api/...) and plain
// dev paths (/, /api/...).
func stripGatewayPrefix(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == gatewayPrefix || strings.HasPrefix(r.URL.Path, gatewayPrefix+"/") {
			r2 := r.Clone(r.Context())
			r2.URL.Path = strings.TrimPrefix(r.URL.Path, gatewayPrefix)
			if r2.URL.Path == "" {
				r2.URL.Path = "/"
			}
			// Remember we came via the gateway so the index page can
			// pin a <base> that makes relative api/... calls resolve
			// under /app/tgporter/ even when the entry URL has no
			// trailing slash (/app/tgporter).
			r2.Header.Set("X-TgPorter-Gateway-Prefix", gatewayPrefix)
			next.ServeHTTP(w, r2)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) indexPage(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" && r.URL.Path != "/index.html" {
		writeErr(w, http.StatusNotFound, errors.New("not found"))
		return
	}
	base := "/"
	if r.Header.Get("X-TgPorter-Gateway-Prefix") == gatewayPrefix {
		base = gatewayPrefix + "/"
	}
	html := string(web.IndexHTML)
	// Inject <base> right after <head> so relative "api/..." fetches
	// resolve correctly from /app/tgporter (no trailing slash),
	// /app/tgporter/ and / alike.
	if i := strings.Index(html, "<head>"); i >= 0 {
		html = html[:i+len("<head>")] + `<base href="` + base + `">` + html[i+len("<head>"):]
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	_, _ = io.WriteString(w, html)
}

// ---------- view shaping ----------

func taskView(t store.Task) map[string]any {
	raw, _ := json.Marshal(t)
	var m map[string]any
	_ = json.Unmarshal(raw, &m)
	status := t.Status
	if status == "canceled" {
		status = "cancelled"
	}
	m["status"] = status
	m["fileName"] = t.FileName
	m["source"] = t.SourceTitle
	m["type"] = feType(t.MediaType)
	m["totalBytes"] = t.Size
	m["downloadedBytes"] = t.Downloaded
	m["speed"] = t.SpeedBps
	m["etaSeconds"] = t.ETASeconds
	m["percent"] = t.Percent
	m["finishedAt"] = msTime(t.FinishedAt)
	m["createdAt"] = msTime(t.CreatedAt)
	m["priorityFlag"] = t.Priority > 0
	return m
}

func taskViews(tasks []store.Task) []map[string]any {
	out := make([]map[string]any, 0, len(tasks))
	for _, t := range tasks {
		out = append(out, taskView(t))
	}
	return out
}

func sourceView(src store.Source) map[string]any {
	raw, _ := json.Marshal(src)
	var m map[string]any
	_ = json.Unmarshal(raw, &m)
	kindCode := src.Kind
	if kindCode == "" {
		switch src.PeerType {
		case "chat":
			kindCode = "group"
		case "user":
			kindCode = "user"
		default:
			kindCode = "channel"
		}
	}
	kind := map[string]string{
		"channel": "频道", "supergroup": "超级群组", "group": "群组",
		"discussion": "讨论群", "user": "用户", "saved": "个人收藏",
	}[kindCode]
	if kind == "" {
		kind = "频道"
	}
	link := ""
	if src.Username != "" {
		link = "https://t.me/" + strings.TrimPrefix(src.Username, "@")
	}
	m["name"] = src.Title
	m["kind"] = kind
	m["kind_code"] = kindCode
	m["has_discussion"] = src.DiscussionChatID != 0
	m["saveDir"] = src.SaveDir
	m["types"] = feTypes(src.Types)
	m["maxFileMB"] = src.MaxFileMB
	m["todayCount"] = src.TodayCount
	m["totalCount"] = src.TotalCount
	m["link"] = link
	m["rescan"] = "new"
	m["listenDiscussion"] = src.ListenDiscussion
	m["discussionTitle"] = src.DiscussionTitle
	return m
}

func sourceViews(sources []store.Source) []map[string]any {
	// A source that is another source's linked discussion group is a 讨论群.
	discussionOf := map[int64]string{}
	for _, src := range sources {
		if src.DiscussionChatID != 0 {
			discussionOf[src.DiscussionChatID] = src.Title
		}
	}
	out := make([]map[string]any, 0, len(sources))
	for _, src := range sources {
		v := sourceView(src)
		if parent, ok := discussionOf[src.ChatID]; ok {
			v["kind"] = "讨论群"
			v["kind_code"] = "discussion"
			v["discussion_of"] = parent
		}
		out = append(out, v)
	}
	return out
}

func notificationView(n store.Notification) map[string]any {
	typ := n.Event
	switch n.Event {
	case "session_invalid":
		typ = "error"
	case "completed":
		typ = "completed"
	case "failed":
		typ = "failed"
	}
	return map[string]any{
		"id": n.ID, "event": n.Event, "type": typ,
		"title": n.Title, "message": n.Body, "body": n.Body,
		"read": n.Read, "time": msTime(n.CreatedAt),
		"createdAt": msTime(n.CreatedAt), "created_at": n.CreatedAt,
		"channel": "",
	}
}

func notificationViews(notifs []store.Notification) []map[string]any {
	out := make([]map[string]any, 0, len(notifs))
	for _, n := range notifs {
		out = append(out, notificationView(n))
	}
	return out
}

func logView(e store.LogEntry) map[string]any {
	return map[string]any{
		"id": e.ID, "level": e.Level, "category": e.Category,
		"message": e.Message, "time": msTime(e.CreatedAt),
		"createdAt": msTime(e.CreatedAt), "created_at": e.CreatedAt,
	}
}

// configuredForFrontend: credentials + bot token + download dir + a user
// session (authorized or imported). Requiring state=="authorized" here
// would bounce the user back to the wizard right after a login-free
// migration while the client is still connecting.
func (s *Server) configuredForFrontend() bool {
	st, _ := s.St.GetSettings()
	user, _ := s.Manager.Status()
	return st.APIID != 0 && s.St.HasSecret(store.SecretAPIHash) &&
		s.St.HasSecret(store.SecretBotToken) && st.DownloadDir != "" &&
		(user.State == "authorized" || user.HasSession)
}

func mustSecret(s *Server, key string) string { v, _ := s.St.GetSecret(key); return v }

func proxyView(st store.Settings, passMasked string, lastOK *bool) map[string]any {
	view := map[string]any{
		"enabled": false, "type": "", "host": "", "port": 0,
		"username": st.ProxyUser, "passwordMasked": passMasked,
	}
	if strings.TrimSpace(st.ProxyURL) != "" {
		view["enabled"] = true
		if u, err := url.Parse(st.ProxyURL); err == nil {
			view["type"] = u.Scheme
			view["host"] = u.Hostname()
			if p, err := strconv.Atoi(u.Port()); err == nil {
				view["port"] = p
			}
			if view["username"] == "" && u.User != nil {
				view["username"] = u.User.Username()
			}
		}
	}
	if lastOK != nil {
		view["ok"] = *lastOK
	}
	return view
}

// ---------- settings view / merge ----------

// channel field mapping: frontend field -> backend config key
var channelFieldMap = map[string]map[string]string{
	"wecom":      {"webhook": "webhook_url"},
	"dingtalk":   {"webhook": "webhook_url", "secret": "secret"},
	"feishu":     {"webhook": "webhook_url", "secret": "secret"},
	"webhook":    {"url": "url", "secret": "token"},
	"email":      {"host": "host", "port": "port", "username": "username", "password": "password", "to": "to", "from": "from"},
	"bark":       {"server": "server", "key": "key"},
	"serverchan": {"sendKey": "sendkey"},
	"pushplus":   {"token": "token"},
	"ntfy":       {"server": "server", "topic": "topic", "token": "token"},
	"tgbot":      {"chatId": "chat_id"},
}

var channelKindsFE = []string{"internal", "wecom", "dingtalk", "feishu", "webhook", "email", "bark", "serverchan", "pushplus", "ntfy", "tgbot"}

func feEvents(backend map[string]bool) map[string]bool {
	return map[string]bool{
		"completed":      backend["completed"],
		"failed":         backend["failed"],
		"sessionExpired": backend["session_invalid"],
	}
}

func beEvents(frontend map[string]bool) map[string]bool {
	out := map[string]bool{}
	for k, v := range frontend {
		if k == "sessionExpired" {
			out["session_invalid"] = v
		} else {
			out[k] = v
		}
	}
	return out
}

func (s *Server) notifyView(st store.Settings) map[string]any {
	out := map[string]any{}
	// internal
	internalEnabled := true
	if st.InternalNotifyEnabled != nil {
		internalEnabled = *st.InternalNotifyEnabled
	}
	internalEvents := map[string]bool{"completed": true, "failed": true, "session_invalid": true}
	if len(st.InternalNotifyEvents) > 0 {
		internalEvents = st.InternalNotifyEvents
	}
	out["internal"] = map[string]any{
		"enabled": internalEnabled,
		"events":  feEvents(internalEvents),
	}
	channels, _ := s.St.ListNotifyChannels()
	byKind := map[string]store.NotifyChannel{}
	for _, ch := range channels {
		if _, exists := byKind[ch.Kind]; !exists {
			byKind[ch.Kind] = ch // first channel of each kind is the UI one
		}
	}
	for _, kind := range channelKindsFE[1:] {
		cfg := map[string]any{
			"enabled": false,
			"events":  map[string]bool{"completed": false, "failed": false, "sessionExpired": false},
		}
		if ch, ok := byKind[kind]; ok {
			cfg["enabled"] = ch.Enabled
			cfg["events"] = feEvents(ch.Events)
			masked := store.MaskChannelConfig(kind, ch.Config)
			for feField, beKey := range channelFieldMap[kind] {
				if v, ok := masked[beKey]; ok && v != "" {
					if store.IsSecretConfigKey(kind, beKey) {
						cfg[feField+"Masked"] = v
					} else {
						cfg[feField] = v
					}
				}
			}
		}
		out[kind] = cfg
	}
	return out
}

func (s *Server) settingsFrontendView() map[string]any {
	st, _ := s.St.GetSettings()
	botToken, _ := s.St.GetSecret(store.SecretBotToken)
	apiHash, _ := s.St.GetSecret(store.SecretAPIHash)
	proxyPass, _ := s.St.GetSecret(store.SecretProxyPass)

	raw, _ := json.Marshal(settingsView{
		Settings: st, BotTokenMasked: store.Mask(botToken),
		APIHashMasked: store.Mask(apiHash), ProxyPassMasked: store.Mask(proxyPass),
		HasBotToken: botToken != "", HasAPIHash: apiHash != "",
	})
	var m map[string]any
	_ = json.Unmarshal(raw, &m)

	apiIDMasked := ""
	if st.APIID != 0 {
		s2 := strconv.FormatInt(st.APIID, 10)
		apiIDMasked = s2[:1] + strings.Repeat("•", max(3, len(s2)-1))
	}
	whitelist := []string{}
	for _, id := range st.AllowedUsers {
		whitelist = append(whitelist, strconv.FormatInt(id, 10))
	}
	for _, name := range st.AllowedUserNames {
		whitelist = append(whitelist, atName(name))
	}
	notifyUser := st.NotifyUser
	if notifyUser == "" && st.NotifyUserID != 0 {
		notifyUser = strconv.FormatInt(st.NotifyUserID, 10)
	}
	m["maxConcurrent"] = st.MaxConcurrent
	m["groupBySource"] = st.GroupBySource
	m["groupByType"] = st.GroupByType
	m["skipDuplicate"] = st.SkipDuplicate
	m["fileNameTemplate"] = st.FilenameTemplate
	m["maxFileMB"] = st.MaxFileMB
	m["resumeScanLimit"] = st.ResumeScanLimit
	m["saveDir"] = st.DownloadDir
	m["apiIdMasked"] = apiIDMasked
	m["apiHashMasked"] = store.Mask(apiHash)
	m["botTokenMasked"] = store.Mask(botToken)
	m["botUsername"] = atName(st.BotUsername)
	m["proxy"] = proxyView(st, store.Mask(proxyPass), s.lastProxyOK())
	m["whitelist"] = whitelist
	m["notifyUser"] = notifyUser
	m["notify"] = s.notifyView(st)
	m["authorizedPaths"] = s.AccessiblePaths()
	m["accessiblePaths"] = s.AccessiblePaths()
	m["configured"] = s.configuredForFrontend()
	return m
}

func max(a, b int) int {
	if a > b {
		return a
	}
	return b
}

// saveProxyString stores a proxy URL string (wizard style), extracting
// any embedded password into encrypted secret storage.
func (s *Server) saveProxyString(proxy string) (changed bool, err error) {
	st, _ := s.St.GetSettings()
	proxy = strings.TrimSpace(proxy)
	if proxy == "" {
		if st.ProxyURL != "" {
			st.ProxyURL = ""
			st.ProxyUser = ""
			return true, s.St.SaveSettings(st)
		}
		return false, nil
	}
	if !strings.Contains(proxy, "://") {
		proxy = "http://" + proxy
	}
	u, err := url.Parse(proxy)
	if err != nil || u.Host == "" {
		return false, fmt.Errorf("代理地址格式不对，应形如 http://192.168.31.6:7891 或 socks5://…")
	}
	if u.User != nil {
		st.ProxyUser = u.User.Username()
		if pw, ok := u.User.Password(); ok && pw != "" {
			_ = s.St.SetSecret(store.SecretProxyPass, pw)
		}
		u.User = nil
	}
	newURL := u.String()
	changed = newURL != st.ProxyURL
	st.ProxyURL = newURL
	return changed, s.St.SaveSettings(st)
}

// applyNotifyCompat upserts one frontend channel config (merge semantics:
// blank/masked secret fields keep the stored value).
func (s *Server) applyNotifyCompat(kind string, raw json.RawMessage) error {
	var cfg struct {
		Enabled *bool           `json:"enabled"`
		Events  map[string]bool `json:"events"`
		Fields  map[string]any  `json:"-"`
	}
	var fields map[string]any
	if err := json.Unmarshal(raw, &fields); err != nil {
		return err
	}
	_ = json.Unmarshal(raw, &cfg)

	if kind == "internal" {
		st, _ := s.St.GetSettings()
		if cfg.Enabled != nil {
			st.InternalNotifyEnabled = cfg.Enabled
		}
		if cfg.Events != nil {
			st.InternalNotifyEvents = beEvents(cfg.Events)
		}
		return s.St.SaveSettings(st)
	}
	fieldMap, ok := channelFieldMap[kind]
	if !ok {
		return fmt.Errorf("unknown notify channel %q", kind)
	}
	// Find existing channel of this kind (UI manages one per kind).
	channels, _ := s.St.ListNotifyChannels()
	var existing *store.NotifyChannel
	for i := range channels {
		if channels[i].Kind == kind {
			existing = &channels[i]
			break
		}
	}
	ch := store.NotifyChannel{Kind: kind, Name: kind, Config: map[string]string{}, Events: map[string]bool{}}
	if existing != nil {
		ch = *existing
		if ch.Config == nil {
			ch.Config = map[string]string{}
		}
		if ch.Events == nil {
			ch.Events = map[string]bool{}
		}
	}
	if cfg.Enabled != nil {
		ch.Enabled = *cfg.Enabled
	}
	if cfg.Events != nil {
		ch.Events = beEvents(cfg.Events)
	}
	for feField, beKey := range fieldMap {
		v, present := fields[feField]
		if !present {
			continue
		}
		str := strings.TrimSpace(fmt.Sprint(v))
		if str == "" || isMasked(str) {
			continue // blank/masked = keep stored secret
		}
		ch.Config[beKey] = str
	}
	// email: from defaults to username
	if kind == "email" && ch.Config["from"] == "" && ch.Config["username"] != "" {
		ch.Config["from"] = ch.Config["username"]
	}
	// tgbot: empty chatId falls back to notify user / first whitelist ID
	if kind == "tgbot" && ch.Config["chat_id"] == "" {
		st, _ := s.St.GetSettings()
		if st.NotifyUserID != 0 {
			ch.Config["chat_id"] = strconv.FormatInt(st.NotifyUserID, 10)
		} else if st.OwnerUserID != 0 {
			ch.Config["chat_id"] = strconv.FormatInt(st.OwnerUserID, 10)
		} else if len(st.AllowedUsers) > 0 {
			ch.Config["chat_id"] = strconv.FormatInt(st.AllowedUsers[0], 10)
		}
	}
	_, err := s.St.UpsertNotifyChannel(ch)
	return err
}

// ---------- extra route handlers (frontend aliases) ----------

func (s *Server) readAllNotifications(w http.ResponseWriter, r *http.Request) {
	if err := s.St.MarkNotificationsRead(nil); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) testNotifyByKind(w http.ResponseWriter, r *http.Request) {
	kind := r.PathValue("kind")
	if kind == "internal" {
		s.Notify.Notify("system", "TG搬运工 测试通知", "应用内通知中心配置正常。")
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "message": "测试通知已发送到应用内通知中心"})
		return
	}
	channels, _ := s.St.ListNotifyChannels()
	for _, ch := range channels {
		if ch.Kind == kind {
			ctx := r.Context()
			if err := s.Notify.Test(ctx, ch); err != nil {
				writeErr(w, http.StatusBadGateway, err)
				return
			}
			writeJSON(w, http.StatusOK, map[string]any{"ok": true, "message": "测试通知已发送，请查收"})
			return
		}
	}
	writeErr(w, http.StatusBadRequest, fmt.Errorf("渠道 %s 尚未配置，请先填写并保存", kind))
}

// library item id = base64url(relative path), safe for inline onclick.
func libraryID(rel string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(rel))
}

func libraryRelFromID(id string) (string, error) {
	raw, err := base64.RawURLEncoding.DecodeString(id)
	if err != nil {
		return "", fmt.Errorf("invalid library id")
	}
	return string(raw), nil
}

type libraryItem struct {
	ID         string `json:"id"`
	FileName   string `json:"fileName"`
	Source     string `json:"source"`
	Type       string `json:"type"`
	SizeBytes  int64  `json:"sizeBytes"`
	ModifiedAt int64  `json:"modifiedAt"`
	Path       string `json:"path"`
}

// libraryItems walks the download root (bounded) for the frontend grid.
func (s *Server) libraryItems() ([]libraryItem, int64) {
	root := s.downloadRoot()
	items := []libraryItem{}
	var total int64
	if root == "" {
		return items, 0
	}
	const maxItems = 2000
	_ = filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		rel, rerr := filepath.Rel(root, path)
		if rerr != nil || rel == "." {
			return nil
		}
		parts := strings.Split(filepath.ToSlash(rel), "/")
		if parts[0] == trashDirName {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if d.IsDir() {
			return nil
		}
		if strings.HasSuffix(d.Name(), ".part") {
			return nil
		}
		info, ierr := d.Info()
		if ierr != nil {
			return nil
		}
		source := "根目录"
		if len(parts) > 1 {
			source = parts[0]
		}
		typ := fileKind(d.Name())
		if typ == "other" {
			typ = "file"
		}
		relSlash := filepath.ToSlash(rel)
		items = append(items, libraryItem{
			ID: libraryID(relSlash), FileName: d.Name(), Source: source,
			Type: typ, SizeBytes: info.Size(),
			ModifiedAt: info.ModTime().UnixMilli(), Path: relSlash,
		})
		total += info.Size()
		if len(items) >= maxItems {
			return filepath.SkipAll
		}
		return nil
	})
	sort.Slice(items, func(i, j int) bool { return items[i].ModifiedAt > items[j].ModifiedAt })
	return items, total
}

func (s *Server) libraryDeleteCompat(w http.ResponseWriter, r *http.Request) {
	m, err := readRawMap(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	rel, _ := rawString(m, "path")
	if rel == "" {
		if id, ok := rawString(m, "id"); ok && id != "" {
			rel, err = libraryRelFromID(id)
			if err != nil {
				writeErr(w, http.StatusBadRequest, err)
				return
			}
		}
	}
	if rel == "" {
		writeErr(w, http.StatusBadRequest, errors.New("id or path required"))
		return
	}
	s.deleteLibraryRel(w, rel)
}

func (s *Server) libraryOpenDir(w http.ResponseWriter, r *http.Request) {
	m, _ := readRawMap(r)
	rel, _ := rawString(m, "path")
	if rel == "" {
		if id, ok := rawString(m, "id"); ok && id != "" {
			rel, _ = libraryRelFromID(id)
		}
	}
	root := s.downloadRoot()
	dir := root
	if rel != "" {
		dir = filepath.Join(root, filepath.Dir(filepath.FromSlash(rel)))
	}
	// A gateway-only app cannot drive the fnOS file manager window;
	// return the exact directory so the UI/user can locate it.
	writeJSON(w, http.StatusOK, map[string]any{
		"ok": true, "path": rel, "dir": dir,
		"message": "所在目录：" + dir + "（请在飞牛文件管理中打开）",
	})
}

// wizard aliases -------------------------------------------------------

func (s *Server) wizardLoginSendCode(w http.ResponseWriter, r *http.Request) {
	m, err := readRawMap(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if _, err := s.applyProxyFromMap(m); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	phone, _ := rawString(m, "phone")
	if strings.TrimSpace(phone) == "" {
		writeErr(w, http.StatusBadRequest, errors.New("phone required"))
		return
	}
	// Re-login: stop downloads immediately; queue waits (no failures)
	// until the user account authorizes again.
	s.Engine.SuspendDownloads()
	if err := s.Manager.SendLoginCode(r.Context(), strings.TrimSpace(phone)); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok": true, "stage": "waiting_code",
		"message": "验证码已发送到你的 Telegram 客户端，请填入验证码",
	})
}

func (s *Server) wizardLoginVerify(w http.ResponseWriter, r *http.Request) {
	m, err := readRawMap(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if _, err := s.applyProxyFromMap(m); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	code, _ := rawString(m, "code")
	password, _ := rawString(m, "password")
	stage := ""
	if password != "" && strings.TrimSpace(code) == "" {
		if err := s.Manager.SubmitLoginPassword(r.Context(), password); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		stage = "authorized"
	} else {
		var err error
		stage, err = s.Manager.SubmitLoginCode(r.Context(), strings.TrimSpace(code))
		if err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		if stage == "waiting_password" {
			if password == "" {
				writeJSON(w, http.StatusOK, map[string]any{
					"ok": true, "needPassword": true, "stage": stage,
					"message": "该账号开启了两步验证，请填写 2FA 密码",
				})
				return
			}
			if err := s.Manager.SubmitLoginPassword(r.Context(), password); err != nil {
				writeErr(w, http.StatusBadRequest, err)
				return
			}
			stage = "authorized"
		}
	}
	user, _ := s.Manager.Status()
	writeJSON(w, http.StatusOK, map[string]any{
		"ok": true, "needPassword": false, "stage": stage,
		"username": atName(user.Username),
	})
}

func (s *Server) wizardComplete(w http.ResponseWriter, r *http.Request) {
	m, err := readRawMap(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if _, err := s.applyProxyFromMap(m); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	dir, _ := rawString(m, "saveDir", "download_dir", "downloadDir", "path")
	if strings.TrimSpace(dir) != "" {
		if err := s.setDownloadDir(strings.TrimSpace(dir)); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
	}
	st, _ := s.St.GetSettings()
	if !st.MigrationPending {
		s.Manager.StartBot()
		s.Manager.StartUser()
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok": true, "configured": s.configuredForFrontend(),
		"download_dir": st.DownloadDir, "saveDir": st.DownloadDir,
		"message": "配置完成",
	})
}

// setDownloadDir validates (absolute, authorized, writable) and saves.
func (s *Server) setDownloadDir(path string) error {
	if !filepath.IsAbs(path) {
		return errors.New("保存目录必须是绝对路径")
	}
	if err := s.checkAuthorizedPath(path); err != nil {
		return err
	}
	if err := os.MkdirAll(path, 0755); err != nil {
		return err
	}
	probe := filepath.Join(path, ".tgporter-write-test")
	if err := os.WriteFile(probe, []byte("ok"), 0644); err != nil {
		return fmt.Errorf("目录不可写: %w", err)
	}
	_ = os.Remove(probe)
	st, _ := s.St.GetSettings()
	st.DownloadDir = path
	if err := s.St.SaveSettings(st); err != nil {
		return err
	}
	s.Engine.ApplySettings(st)
	return nil
}
