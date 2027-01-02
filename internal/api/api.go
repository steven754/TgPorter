// Package api exposes the JSON HTTP API consumed by the frontend.
// The main program serves Handler() on the fnOS unified-gateway Unix
// socket (and optionally a TCP address for local development).
package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/steven754/TgPorter/internal/engine"
	"github.com/steven754/TgPorter/internal/migrate"
	"github.com/steven754/TgPorter/internal/notify"
	"github.com/steven754/TgPorter/internal/proxyx"
	"github.com/steven754/TgPorter/internal/store"
	"github.com/steven754/TgPorter/internal/tgclient"
)

type Server struct {
	St      *store.Store
	Engine  *engine.Engine
	Manager *tgclient.Manager
	Notify  *notify.Service
	Logf    func(level, category, format string, args ...any)

	accessiblePaths []string // nil = read TRIM_DATA_ACCESSIBLE_PATHS
	proxyMu         sync.Mutex
	proxyLastOK     *bool
}

func (s *Server) lastProxyOK() *bool {
	s.proxyMu.Lock()
	defer s.proxyMu.Unlock()
	return s.proxyLastOK
}

func (s *Server) setLastProxyOK(ok bool) {
	s.proxyMu.Lock()
	defer s.proxyMu.Unlock()
	s.proxyLastOK = &ok
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", s.indexPage)
	mux.HandleFunc("GET /index.html", s.indexPage)
	mux.HandleFunc("GET /api/health", s.health)
	mux.HandleFunc("GET /api/overview", s.overview)
	mux.HandleFunc("GET /api/status", s.status)

	mux.HandleFunc("GET /api/tasks", s.listTasks)
	mux.HandleFunc("POST /api/tasks/pause-all", func(w http.ResponseWriter, r *http.Request) {
		s.Engine.PauseAll()
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	})
	mux.HandleFunc("POST /api/tasks/resume-all", func(w http.ResponseWriter, r *http.Request) {
		s.Engine.ResumeAll()
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	})
	mux.HandleFunc("POST /api/tasks/batch", s.taskBatch)
	mux.HandleFunc("POST /api/tasks/{id}/{action}", s.taskAction)
	mux.HandleFunc("DELETE /api/tasks/{id}", s.deleteTask)

	mux.HandleFunc("GET /api/sources", s.listSources)
	mux.HandleFunc("GET /api/sources/sync-preview", s.syncPreview)
	mux.HandleFunc("POST /api/sources/sync-add", s.syncAdd)
	mux.HandleFunc("POST /api/sources/batch-delete", s.batchDeleteSources)
	mux.HandleFunc("POST /api/sources", s.createSource)
	mux.HandleFunc("PUT /api/sources/{id}", s.updateSource)
	mux.HandleFunc("PATCH /api/sources/{id}", s.updateSource)
	mux.HandleFunc("DELETE /api/sources/{id}", s.deleteSource)
	mux.HandleFunc("POST /api/sources/{id}/scan", s.scanSource)
	mux.HandleFunc("POST /api/sources/{id}/rescan", s.scanSource)
	mux.HandleFunc("POST /api/sources/{id}/toggle", s.toggleSource)

	mux.HandleFunc("GET /api/library", s.libraryList)
	mux.HandleFunc("GET /api/library/file", s.libraryFile)
	mux.HandleFunc("POST /api/library/delete", s.libraryDelete)
	mux.HandleFunc("DELETE /api/library", s.libraryDeleteCompat)
	mux.HandleFunc("POST /api/library/open-dir", s.libraryOpenDir)
	mux.HandleFunc("GET /api/library/trash", s.trashList)
	mux.HandleFunc("POST /api/library/trash/empty", s.trashEmpty)

	mux.HandleFunc("GET /api/settings", s.getSettings)
	mux.HandleFunc("PUT /api/settings", s.putSettings)

	mux.HandleFunc("GET /api/wizard/state", s.wizardState)
	mux.HandleFunc("POST /api/wizard/api-credentials", s.wizardAPICredentials)
	mux.HandleFunc("POST /api/wizard/bot-token", s.wizardBotToken)
	mux.HandleFunc("POST /api/wizard/send-code", s.wizardSendCode)
	mux.HandleFunc("POST /api/wizard/login/send-code", s.wizardLoginSendCode)
	mux.HandleFunc("POST /api/wizard/login/verify", s.wizardLoginVerify)
	mux.HandleFunc("POST /api/wizard/complete", s.wizardComplete)
	mux.HandleFunc("POST /api/wizard/submit-code", s.wizardSubmitCode)
	mux.HandleFunc("POST /api/wizard/submit-password", s.wizardSubmitPassword)
	mux.HandleFunc("POST /api/wizard/download-dir", s.wizardDownloadDir)
	mux.HandleFunc("POST /api/wizard/proxy-test", s.proxyTest)
	mux.HandleFunc("POST /api/proxy/test", s.proxyTest)
	mux.HandleFunc("GET /api/dirs", s.listDirs)

	mux.HandleFunc("POST /api/clients/{kind}/{action}", s.clientAction)
	mux.HandleFunc("POST /api/clients/activate", s.clientActivate)

	mux.HandleFunc("GET /api/notifications", s.listNotifications)
	mux.HandleFunc("POST /api/notifications/read", s.readNotifications)
	mux.HandleFunc("POST /api/notify/read-all", s.readAllNotifications)
	mux.HandleFunc("POST /api/notifications/read-all", s.readAllNotifications)
	mux.HandleFunc("POST /api/notify/test/{kind}", s.testNotifyByKind)
	mux.HandleFunc("GET /api/notify-kinds", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"kinds": notify.Kinds})
	})
	mux.HandleFunc("GET /api/notify-channels", s.listChannels)
	mux.HandleFunc("POST /api/notify-channels", s.upsertChannel)
	mux.HandleFunc("PUT /api/notify-channels/{id}", s.upsertChannel)
	mux.HandleFunc("DELETE /api/notify-channels/{id}", s.deleteChannel)
	mux.HandleFunc("POST /api/notify-channels/{id}/test", s.testChannel)

	mux.HandleFunc("GET /api/logs", s.listLogs)
	mux.HandleFunc("GET /api/logs/export", s.exportLogs)
	mux.HandleFunc("GET /api/events", s.events)
	mux.HandleFunc("POST /api/migrate", s.migrateOld)

	return stripGatewayPrefix(mux)
}

// ---------- helpers ----------

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, err error) {
	writeJSON(w, code, map[string]any{"ok": false, "error": err.Error()})
}

func decodeJSON(r *http.Request, v any) error {
	defer r.Body.Close()
	dec := json.NewDecoder(io.LimitReader(r.Body, 1<<20))
	return dec.Decode(v)
}

func pathID(r *http.Request) (int64, error) {
	return strconv.ParseInt(r.PathValue("id"), 10, 64)
}

func queryInt(r *http.Request, key string, def int) int {
	if v := r.URL.Query().Get(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

// ---------- overview / status ----------

func (s *Server) health(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "app": "tgporter"})
}

func (s *Server) status(w http.ResponseWriter, r *http.Request) {
	user, bot := s.Manager.Status()
	st, _ := s.St.GetSettings()
	writeJSON(w, http.StatusOK, map[string]any{
		"user": user, "bot": bot,
		"migration_pending": st.MigrationPending,
		"running_tasks":     s.Engine.RunningCount(),
		"max_concurrent":    st.MaxConcurrent,
	})
}

func (s *Server) overview(w http.ResponseWriter, r *http.Request) {
	stats, err := s.St.Stats()
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	user, bot := s.Manager.Status()
	st, _ := s.St.GetSettings()
	active, _, _ := s.St.ListTasks(store.TaskFilter{Status: "active", Limit: 50})
	s.Engine.DecorateTasks(active)
	recent, _, _ := s.St.ListTasks(store.TaskFilter{Status: store.StatusCompleted, Limit: 10})
	s.Engine.DecorateTasks(recent)
	failed, _, _ := s.St.ListTasks(store.TaskFilter{Status: store.StatusFailed, Limit: 5})
	notifs, unread, _ := s.St.ListNotifications(10, false)
	var diskFree, diskTotal uint64
	if st.DownloadDir != "" {
		var fs syscall.Statfs_t
		if err := syscall.Statfs(st.DownloadDir, &fs); err == nil {
			diskFree = fs.Bavail * uint64(fs.Bsize)
			diskTotal = fs.Blocks * uint64(fs.Bsize)
		}
	}
	var totalSpeed float64
	for _, t := range active {
		totalSpeed += t.SpeedBps
	}
	proxyPass, _ := s.St.GetSecret(store.SecretProxyPass)
	dlHealth := s.Manager.DownloadHealth()
	breaker := s.Engine.Health()
	sessionOK := user.State == "authorized" && dlHealth.OK && !breaker.BreakerOpen && !breaker.FloodWait && !breaker.Suspended
	writeJSON(w, http.StatusOK, map[string]any{
		// frontend shape
		"configured": s.configuredForFrontend(),
		"userAccount": map[string]any{
			"loggedIn": user.State == "authorized", "state": user.State,
			"name": atName(user.Username), "username": atName(user.Username),
			"sessionOk": sessionOK, "hasSession": user.HasSession,
			"downloadHealth": dlHealth, "breaker": breaker,
			"error": user.Error, "reconnectAttempt": user.ReconnectAttempt,
			"nextRetryAt": user.NextRetryAt,
		},
		"bot": map[string]any{
			"loggedIn": bot.State == "authorized", "state": bot.State,
			"username": atName(bot.Username), "hasSession": bot.HasSession,
			"error": bot.Error, "reconnectAttempt": bot.ReconnectAttempt,
			"nextRetryAt": bot.NextRetryAt,
		},
		"proxy": proxyView(st, store.Mask(proxyPass), s.lastProxyOK()),
		"today": map[string]any{
			"count": stats.TodayCount, "bytes": stats.TodayBytes,
			"failed": stats.Failed,
		},
		"sources": map[string]any{
			"total": stats.SourceCount, "enabled": stats.EnabledSources,
			"disabled": stats.SourceCount - stats.EnabledSources,
		},
		"storage": map[string]any{
			"usedBytes": stats.TotalBytes, "freeBytes": diskFree,
			"totalBytes": diskTotal, "path": st.DownloadDir,
			"downloaded_bytes": stats.TotalBytes,
			"disk_free_bytes":  diskFree,
			"disk_total_bytes": diskTotal,
		},
		"concurrency": map[string]any{
			"active": s.Engine.RunningCount(), "limit": st.MaxConcurrent,
		},
		"totalSpeed":    totalSpeed,
		"notifications": notificationViews(notifs),
		// original shape (kept for compatibility)
		"stats": stats, "user": user,
		"active_tasks": taskViews(active), "recent_completed": taskViews(recent), "recent_failed": taskViews(failed),
		"unread_notifications": unread,
		"download_dir":         st.DownloadDir, "saveDir": st.DownloadDir,
		"migration_pending": st.MigrationPending,
		"max_concurrent":    st.MaxConcurrent,
		"authorizedPaths":   s.AccessiblePaths(),
	})
}

// ---------- tasks ----------

func (s *Server) listTasks(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	chatID, _ := strconv.ParseInt(q.Get("chat_id"), 10, 64)
	filter := store.TaskFilter{
		Status: q.Get("status"), Query: q.Get("q"), ChatID: chatID, SourceKind: q.Get("source_kind"),
		Limit: queryInt(r, "limit", 500), Offset: queryInt(r, "offset", 0),
	}
	tasks, total, err := s.St.ListTasks(filter)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	s.Engine.DecorateTasks(tasks)
	result := map[string]any{"tasks": taskViews(tasks), "total": total, "health": s.Engine.Health()}
	if q.Get("summary") == "1" {
		counts, err := s.St.TaskCounts(filter)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
		result["counts"] = counts
		result["totalSpeed"] = s.Engine.TotalSpeed()
	}
	writeJSON(w, http.StatusOK, result)
}

func (s *Server) taskAction(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	var actErr error
	switch r.PathValue("action") {
	case "pause":
		actErr = s.Engine.Pause(id)
	case "resume":
		actErr = s.Engine.Resume(id)
	case "cancel":
		actErr = s.Engine.Cancel(id)
	case "retry":
		actErr = s.Engine.Retry(id)
	case "prioritize", "priority":
		actErr = s.Engine.Prioritize(id)
	default:
		writeErr(w, http.StatusNotFound, errors.New("unknown action"))
		return
	}
	if actErr != nil {
		writeErr(w, http.StatusBadRequest, actErr)
		return
	}
	task, _ := s.St.GetTask(id)
	var view any
	if task != nil {
		s.Engine.DecorateTasks([]store.Task{*task})
		// DecorateTasks copies slice header only; re-read runtime fields
		// via a one-element slice so speed/percent are filled.
		one := []store.Task{*task}
		s.Engine.DecorateTasks(one)
		view = taskView(one[0])
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "task": view})
}

// taskBatch: {action: pause|resume|start|cancel|retry|delete, ids:[...]}
func (s *Server) taskBatch(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Action string  `json:"action"`
		IDs    []int64 `json:"ids"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	switch req.Action {
	case "pause", "resume", "start", "cancel", "retry", "delete":
	default:
		writeErr(w, http.StatusBadRequest, errors.New("unknown batch action"))
		return
	}
	if len(req.IDs) == 0 || len(req.IDs) > 2000 {
		writeErr(w, http.StatusBadRequest, errors.New("ids must be 1..2000"))
		return
	}
	if req.Action == "delete" {
		seen := map[int64]bool{}
		ids := make([]int64, 0, len(req.IDs))
		for _, id := range req.IDs {
			if id <= 0 {
				writeErr(w, http.StatusBadRequest, errors.New("无效的任务编号"))
				return
			}
			if !seen[id] {
				seen[id] = true
				ids = append(ids, id)
			}
		}
		n, err := s.Engine.DeleteHistory(ids)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "succeeded": n, "skipped": len(ids) - n, "total": len(ids)})
		return
	}
	ok, fail := s.Engine.Batch(req.Action, req.IDs)
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "succeeded": ok, "failed": fail, "total": len(req.IDs)})
}

func (s *Server) deleteTask(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	removePart := r.URL.Query().Get("remove_part") == "1" || r.URL.Query().Get("remove_part") == "true"
	if err := s.Engine.Delete(id, removePart); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

// ---------- sources ----------

func (s *Server) listSources(w http.ResponseWriter, r *http.Request) {
	sources, err := s.St.ListSources()
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	settings, _ := s.St.GetSettings()
	writeJSON(w, http.StatusOK, map[string]any{
		"sources": sourceViews(sources), "downloadDir": settings.DownloadDir,
		"currentUserId": s.Manager.CurrentUserID(),
	})
}

// The ID in the form is an account-switch guard, never an arbitrary
// destination for InputPeerSelf. Ignore stale OwnerUserID in settings.
func (s *Server) checkSavedAccount(chatID int64) error {
	id := s.Manager.CurrentUserID()
	if id <= 0 {
		return errors.New("请先登录 Telegram 用户账号，Bot 无法读取「我的收藏」")
	}
	if id != chatID {
		return errors.New("账号已切换，请刷新来源列表后再操作「我的收藏」")
	}
	return nil
}

func scanLimit(rescan string) int {
	if rescan == "all" {
		return math.MaxInt // ScanSource stops on the last page. Zero means startup policy.
	}
	n, err := strconv.Atoi(rescan)
	if err != nil || n < 0 {
		return 0
	}
	return n
}

// syncPreview lists joined channels/groups vs existing sources.
func (s *Server) syncPreview(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Minute)
	defer cancel()
	dialogs, err := s.Manager.ListDialogs(ctx)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	sources, _ := s.St.ListSources()
	existing := map[int64]bool{}
	discussionOf := map[int64]string{} // discussion chat_id -> parent channel title
	for _, src := range sources {
		existing[src.ChatID] = true
		if src.DiscussionChatID != 0 {
			discussionOf[src.DiscussionChatID] = src.Title
		}
	}
	items := make([]map[string]any, 0, len(dialogs))
	missing := 0
	for _, d := range dialogs {
		listened := existing[d.ChatID]
		if !listened {
			missing++
		}
		kind, kindCode := d.Kind, d.KindCode
		discOf := discussionOf[d.ChatID]
		if discOf != "" {
			kind, kindCode = "讨论群", "discussion"
		}
		items = append(items, map[string]any{
			"chat_id": d.ChatID, "name": d.Title, "kind": kind, "kind_code": kindCode,
			"members": d.Members, "username": d.Username, "listened": listened,
			"discussion_of": discOf,
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"total": len(dialogs), "missing": missing, "items": items,
	})
}

// syncAdd batch-adds selected dialogs as enabled sources. Dialog data is
// re-fetched server-side so access hashes never come from the client.
func (s *Server) syncAdd(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ChatIDs []int64 `json:"chat_ids"`
	}
	if err := decodeJSON(r, &req); err != nil || len(req.ChatIDs) == 0 {
		writeErr(w, http.StatusBadRequest, errors.New("chat_ids required"))
		return
	}
	want := map[int64]bool{}
	for _, id := range req.ChatIDs {
		want[id] = true
	}
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Minute)
	defer cancel()
	dialogs, err := s.Manager.ListDialogs(ctx)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	added, skipped := 0, 0
	for _, d := range dialogs {
		if !want[d.ChatID] {
			continue
		}
		if existing, _ := s.St.GetSourceByChat(d.ChatID); existing != nil {
			if existing.Kind == "" && d.KindCode != "" {
				_, _ = s.St.UpsertSource(store.Source{
					ChatID: d.ChatID, PeerType: d.PeerType, Kind: d.KindCode,
					AccessHash: d.AccessHash, Username: d.Username, Title: d.Title,
					Enabled: existing.Enabled,
				}, false)
			}
			skipped++
			continue
		}
		if _, err := s.St.UpsertSource(store.Source{
			ChatID: d.ChatID, PeerType: d.PeerType, Kind: d.KindCode, AccessHash: d.AccessHash,
			Username: d.Username, Title: d.Title, Enabled: true,
		}, false); err != nil {
			skipped++
			continue
		}
		added++
	}
	s.Logf("info", "system", "同步我的频道：新增来源 %d 个，跳过 %d 个", added, skipped)
	go s.Manager.RefreshAllDiscussions(context.Background())
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "added": added, "skipped": skipped})
}

// batchDeleteSources removes selected sources; downloaded files untouched.
func (s *Server) batchDeleteSources(w http.ResponseWriter, r *http.Request) {
	var req struct {
		IDs []int64 `json:"ids"`
	}
	if err := decodeJSON(r, &req); err != nil || len(req.IDs) == 0 {
		writeErr(w, http.StatusBadRequest, errors.New("ids required"))
		return
	}
	deleted, failed := 0, 0
	for _, id := range req.IDs {
		if err := s.St.DeleteSource(id); err != nil {
			failed++
		} else {
			deleted++
		}
	}
	s.Logf("info", "system", "批量移除来源 %d 个，失败 %d 个", deleted, failed)
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "deleted": deleted, "failed": failed})
}

// The directory picker returns absolute paths. The engine stores
// source folders relative to the global download directory.
func (s *Server) sourceDir(dir string) (string, error) {
	dir = strings.TrimSpace(dir)
	if dir == "" {
		return "", nil
	}
	if filepath.IsAbs(dir) {
		settings, err := s.St.GetSettings()
		if err != nil {
			return "", err
		}
		dir, err = filepath.Rel(settings.DownloadDir, dir)
		if err != nil {
			return "", errors.New("请在默认保存目录下选择子目录")
		}
	}
	dir = filepath.Clean(dir)
	if dir == "." || !filepath.IsLocal(dir) {
		return "", errors.New("来源目录须为默认保存目录的子目录，使用默认规则请留空")
	}
	return dir, nil
}

func (s *Server) createSource(w http.ResponseWriter, r *http.Request) {
	m, err := readRawMap(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	link, _ := rawString(m, "link", "url", "username")
	join, _ := rawBool(m, "join")
	chatID, _ := rawInt64(m, "chat_id", "chatId")
	peerType, _ := rawString(m, "peer_type", "peerType")
	saveDir, hasSaveDir := rawString(m, "save_dir", "saveDir")
	saveDir, err = s.sourceDir(saveDir)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	listen, hasListen := rawBool(m, "listen_discussion", "listenDiscussion")
	typesFE, hasTypes := rawStringSlice(m, "types")
	maxFileMB, hasMax := rawInt64(m, "max_file_mb", "maxFileMB")
	rescan, _ := rawString(m, "rescan")
	scanFlag, _ := rawBool(m, "scan")
	limit := scanLimit(rescan)
	scan := scanFlag || limit > 0
	if peerType == "self" {
		if link != "" || join {
			writeErr(w, http.StatusBadRequest, errors.New("添加我的收藏无需填写链接或加入频道"))
			return
		}
		if err := s.checkSavedAccount(chatID); err != nil {
			writeErr(w, http.StatusConflict, err)
			return
		}
		hasListen = false
	}
	var src *store.Source
	if strings.TrimSpace(link) != "" {
		src, err = s.Manager.ResolveSource(r.Context(), link, join)
		if err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
	} else if chatID != 0 {
		enabled := true
		if v, ok := rawBool(m, "enabled"); ok {
			enabled = v
		}
		if peerType == "" {
			peerType = "channel"
		}
		accessHash, _ := rawInt64(m, "access_hash", "accessHash")
		username, _ := rawString(m, "username")
		title, _ := rawString(m, "title", "name")
		src, err = s.St.UpsertSource(store.Source{
			ChatID: chatID, PeerType: peerType, AccessHash: accessHash,
			Username: username, Title: title, Enabled: enabled,
			SaveDir: saveDir, Types: beTypes(typesFE), MaxFileMB: maxFileMB,
		}, true)
		if err != nil {
			if errors.Is(err, store.ErrSavedSourceConflict) {
				writeErr(w, http.StatusConflict, err)
				return
			}
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
	} else {
		writeErr(w, http.StatusBadRequest, errors.New("link or chat_id required"))
		return
	}
	if src != nil && (hasListen || (link != "" && (hasSaveDir || hasTypes || hasMax))) {
		merged := *src
		if hasSaveDir {
			merged.SaveDir = saveDir
		}
		if hasTypes {
			merged.Types = beTypes(typesFE)
		}
		if hasMax {
			merged.MaxFileMB = maxFileMB
		}
		if hasListen {
			merged.ListenDiscussion = listen
		}
		src, err = s.St.UpdateSource(src.ID, merged)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
	}
	if scan && src != nil {
		go func(src store.Source, limit int) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
			defer cancel()
			checked, queued, err := s.Manager.ScanSource(ctx, src, limit)
			if err != nil {
				s.Logf("warn", "system", "来源 %s 回扫失败: %v", src.Title, err)
			} else {
				s.Logf("info", "system", "来源 %s 回扫完成：检查 %d 条，新建任务 %d 个", src.Title, checked, queued)
			}
		}(*src, limit)
	}
	var view any
	if src != nil {
		view = sourceView(*src)
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "source": view})
}

func (s *Server) updateSource(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	existing, err := s.St.GetSource(id)
	if err != nil || existing == nil {
		writeErr(w, http.StatusNotFound, errors.New("source not found"))
		return
	}
	m, err := readRawMap(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	merged := *existing
	if v, ok := rawBool(m, "enabled"); ok {
		if v && existing.PeerType == "self" {
			if err := s.checkSavedAccount(existing.ChatID); err != nil {
				writeErr(w, http.StatusConflict, err)
				return
			}
		}
		merged.Enabled = v
	}
	if v, ok := rawString(m, "save_dir", "saveDir"); ok {
		if v != existing.SaveDir {
			merged.SaveDir, err = s.sourceDir(v)
			if err != nil {
				writeErr(w, http.StatusBadRequest, err)
				return
			}
		}
	}
	if v, ok := rawStringSlice(m, "types"); ok {
		merged.Types = beTypes(v)
	}
	if v, ok := rawInt64(m, "max_file_mb", "maxFileMB"); ok {
		merged.MaxFileMB = v
	}
	if v, ok := rawString(m, "title", "name"); ok && strings.TrimSpace(v) != "" {
		merged.Title = v
	}
	if v, ok := rawBool(m, "listen_discussion", "listenDiscussion"); ok {
		merged.ListenDiscussion = v
	}
	updated, err := s.St.UpdateSource(id, merged)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if updated.ListenDiscussion {
		go s.Manager.RefreshDiscussion(context.Background(), *updated)
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "source": sourceView(*updated)})
}

func (s *Server) toggleSource(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	existing, err := s.St.GetSource(id)
	if err != nil || existing == nil {
		writeErr(w, http.StatusNotFound, errors.New("source not found"))
		return
	}
	var req struct {
		Enabled *bool `json:"enabled"`
	}
	_ = decodeJSON(r, &req)
	enabled := !existing.Enabled
	if req.Enabled != nil {
		enabled = *req.Enabled
	}
	if enabled && existing.PeerType == "self" {
		if err := s.checkSavedAccount(existing.ChatID); err != nil {
			writeErr(w, http.StatusConflict, err)
			return
		}
	}
	existing.Enabled = enabled
	updated, err := s.St.UpdateSource(id, *existing)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "source": sourceView(*updated)})
}

func (s *Server) deleteSource(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if err := s.St.DeleteSource(id); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) scanSource(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	src, err := s.St.GetSource(id)
	if err != nil || src == nil {
		writeErr(w, http.StatusNotFound, errors.New("source not found"))
		return
	}
	var req struct {
		Limit  int    `json:"limit"`
		Rescan string `json:"rescan"`
	}
	_ = decodeJSON(r, &req)
	if req.Limit <= 0 {
		req.Limit = scanLimit(req.Rescan)
	}
	if src.PeerType == "self" {
		if err := s.checkSavedAccount(src.ChatID); err != nil {
			writeErr(w, http.StatusConflict, err)
			return
		}
		if !src.Enabled {
			writeErr(w, http.StatusConflict, errors.New("请先启用「我的收藏」监听"))
			return
		}
		if req.Limit == 0 {
			req.Limit = 500
		}
	}
	// Async: back-scans can take a while; progress shows via tasks/SSE.
	go func(src store.Source, limit int) {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Minute)
		defer cancel()
		checked, queued, err := s.Manager.ScanSource(ctx, src, limit)
		if err != nil {
			s.Logf("warn", "system", "来源 %s 回扫失败: %v", src.Title, err)
		} else {
			s.Logf("info", "system", "来源 %s 回扫完成：检查 %d 条，新建任务 %d 个", src.Title, checked, queued)
		}
	}(*src, req.Limit)
	writeJSON(w, http.StatusAccepted, map[string]any{"ok": true, "started": true, "message": "已开始回扫，进度见下载任务"})
}

// ---------- media library ----------

// SafeJoin joins rel onto root and guarantees the result stays inside
// root, rejecting "..", absolute paths and symlink escapes.
func SafeJoin(root, rel string) (string, error) {
	if root == "" {
		return "", errors.New("download directory not configured")
	}
	absRoot, err := filepath.Abs(root)
	if err != nil {
		return "", err
	}
	rel = strings.TrimSpace(rel)
	rel = strings.TrimPrefix(rel, "/")
	clean := filepath.Clean("/" + rel) // force relative, collapse ..
	joined := filepath.Join(absRoot, clean)
	if joined != absRoot && !strings.HasPrefix(joined, absRoot+string(os.PathSeparator)) {
		return "", errors.New("path escapes download directory")
	}
	// Symlink check on the deepest existing ancestor.
	probe := joined
	for {
		if resolved, err := filepath.EvalSymlinks(probe); err == nil {
			realRoot, err := filepath.EvalSymlinks(absRoot)
			if err != nil {
				realRoot = absRoot
			}
			if resolved != realRoot && !strings.HasPrefix(resolved, realRoot+string(os.PathSeparator)) {
				// Allow the trash dir itself etc. only inside root.
				return "", errors.New("path escapes download directory via symlink")
			}
			break
		}
		parent := filepath.Dir(probe)
		if parent == probe {
			break
		}
		probe = parent
	}
	return joined, nil
}

type libraryEntry struct {
	Name    string `json:"name"`
	Path    string `json:"path"` // relative to download root
	IsDir   bool   `json:"is_dir"`
	Size    int64  `json:"size"`
	ModTime int64  `json:"mod_time"`
	Kind    string `json:"kind"` // image|video|audio|other|dir
}

func fileKind(name string) string {
	switch strings.ToLower(filepath.Ext(name)) {
	case ".jpg", ".jpeg", ".png", ".gif", ".webp", ".bmp", ".heic":
		return "image"
	case ".mp4", ".mov", ".mkv", ".webm", ".avi", ".m4v":
		return "video"
	case ".mp3", ".ogg", ".m4a", ".flac", ".wav", ".opus":
		return "audio"
	default:
		return "other"
	}
}

func (s *Server) downloadRoot() string {
	st, _ := s.St.GetSettings()
	return st.DownloadDir
}

func (s *Server) listDir(w http.ResponseWriter, rel string) {
	root := s.downloadRoot()
	abs, err := SafeJoin(root, rel)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	entries, err := os.ReadDir(abs)
	if err != nil {
		writeErr(w, http.StatusNotFound, err)
		return
	}
	out := []libraryEntry{}
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".part") {
			continue // in-progress downloads are not library items
		}
		if rel == "" && e.Name() == ".trash" {
			continue
		}
		info, err := e.Info()
		if err != nil {
			continue
		}
		entry := libraryEntry{
			Name: e.Name(), IsDir: e.IsDir(), ModTime: info.ModTime().Unix(),
			Path: filepath.ToSlash(filepath.Join(rel, e.Name())),
		}
		if e.IsDir() {
			entry.Kind = "dir"
		} else {
			entry.Size = info.Size()
			entry.Kind = fileKind(e.Name())
		}
		out = append(out, entry)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].IsDir != out[j].IsDir {
			return out[i].IsDir
		}
		return out[i].Name < out[j].Name
	})
	items, totalBytes := s.libraryItems()
	writeJSON(w, http.StatusOK, map[string]any{
		"path": rel, "entries": out,
		"items": items, "totalBytes": totalBytes,
	})
}

func (s *Server) libraryList(w http.ResponseWriter, r *http.Request) {
	s.listDir(w, r.URL.Query().Get("path"))
}

func (s *Server) libraryFile(w http.ResponseWriter, r *http.Request) {
	rel := r.URL.Query().Get("path")
	if rel == "" {
		if id := r.URL.Query().Get("id"); id != "" {
			decoded, err := libraryRelFromID(id)
			if err != nil {
				writeErr(w, http.StatusBadRequest, err)
				return
			}
			rel = decoded
		}
	}
	abs, err := SafeJoin(s.downloadRoot(), rel)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	fi, err := os.Stat(abs)
	if err != nil || fi.IsDir() {
		writeErr(w, http.StatusNotFound, errors.New("file not found"))
		return
	}
	f, err := os.Open(abs)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	defer f.Close()
	// ServeContent handles Range requests for video preview/seek.
	http.ServeContent(w, r, filepath.Base(abs), fi.ModTime(), f)
}

const trashDirName = ".trash"

func (s *Server) libraryDelete(w http.ResponseWriter, r *http.Request) {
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
		writeErr(w, http.StatusBadRequest, errors.New("path required"))
		return
	}
	s.deleteLibraryRel(w, rel)
}

// deleteLibraryRel moves one library file/dir into the recycle bin.
func (s *Server) deleteLibraryRel(w http.ResponseWriter, rel string) {
	root := s.downloadRoot()
	abs, err := SafeJoin(root, rel)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if abs == filepath.Clean(root) {
		writeErr(w, http.StatusBadRequest, errors.New("cannot delete download root"))
		return
	}
	if _, err := os.Stat(abs); err != nil {
		writeErr(w, http.StatusNotFound, err)
		return
	}
	trashDir := filepath.Join(root, trashDirName, time.Now().Format("20060102-150405"))
	if err := os.MkdirAll(trashDir, 0755); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	dst := filepath.Join(trashDir, filepath.Base(abs))
	if _, err := os.Stat(dst); err == nil {
		dst = filepath.Join(trashDir, fmt.Sprintf("%d_%s", time.Now().UnixNano(), filepath.Base(abs)))
	}
	if err := os.Rename(abs, dst); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	s.Logf("info", "system", "媒体库文件移入回收站: %s", rel)
	trashRel, _ := filepath.Rel(root, dst)
	writeJSON(w, http.StatusOK, map[string]any{
		"ok": true, "recycled": true,
		"trash_path": filepath.ToSlash(trashRel),
	})
}

func (s *Server) trashList(w http.ResponseWriter, r *http.Request) {
	s.listDir(w, filepath.ToSlash(filepath.Join(trashDirName, r.URL.Query().Get("path"))))
}

func (s *Server) trashEmpty(w http.ResponseWriter, r *http.Request) {
	root := s.downloadRoot()
	if root == "" {
		writeErr(w, http.StatusBadRequest, errors.New("download directory not configured"))
		return
	}
	if err := os.RemoveAll(filepath.Join(root, trashDirName)); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	s.Logf("info", "system", "回收站已清空")
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

// ---------- settings ----------

type settingsView struct {
	store.Settings
	BotTokenMasked  string `json:"bot_token_masked"`
	APIHashMasked   string `json:"api_hash_masked"`
	ProxyPassMasked string `json:"proxy_password_masked"`
	HasBotToken     bool   `json:"has_bot_token"`
	HasAPIHash      bool   `json:"has_api_hash"`
}

func (s *Server) settingsView() settingsView {
	st, _ := s.St.GetSettings()
	botToken, _ := s.St.GetSecret(store.SecretBotToken)
	apiHash, _ := s.St.GetSecret(store.SecretAPIHash)
	proxyPass, _ := s.St.GetSecret(store.SecretProxyPass)
	return settingsView{
		Settings:       st,
		BotTokenMasked: store.Mask(botToken), APIHashMasked: store.Mask(apiHash),
		ProxyPassMasked: store.Mask(proxyPass),
		HasBotToken:     botToken != "", HasAPIHash: apiHash != "",
	}
}

func (s *Server) getSettings(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.settingsFrontendView())
}

func isMasked(v string) bool { return strings.Contains(v, "•") }

// putSettings merges a partial update onto stored settings. The frontend
// saves download / proxy / whitelist / each notify channel separately,
// so absent fields must keep their stored values (never zero-wiped).
// Both camelCase (frontend) and snake_case (original API) keys work.
func (s *Server) putSettings(w http.ResponseWriter, r *http.Request) {
	m, err := readRawMap(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	old, _ := s.St.GetSettings()
	st := old

	if v, ok := rawInt64(m, "max_concurrent", "maxConcurrent"); ok {
		st.MaxConcurrent = int(v)
	}
	if v, ok := rawInt64(m, "max_file_mb", "maxFileMB"); ok {
		st.MaxFileMB = v
	}
	if v, ok := rawInt64(m, "resume_scan_limit", "resumeScanLimit"); ok {
		st.ResumeScanLimit = int(v)
	}
	if v, ok := rawInt64(m, "api_id", "apiId"); ok {
		st.APIID = v
	}
	if v, ok := rawBool(m, "group_by_source", "groupBySource"); ok {
		st.GroupBySource = v
	}
	if v, ok := rawBool(m, "group_by_type", "groupByType"); ok {
		st.GroupByType = v
	}
	if v, ok := rawBool(m, "skip_duplicate", "skipDuplicate"); ok {
		st.SkipDuplicate = v
	}
	if v, ok := rawBool(m, "auto_add_sources", "autoAddSources"); ok {
		st.AutoAddSources = v
	}
	if v, ok := rawString(m, "filename_template", "fileNameTemplate", "filenameTemplate"); ok && strings.TrimSpace(v) != "" {
		st.FilenameTemplate = v
	}
	downloadDirChanged := false
	if v, ok := rawString(m, "download_dir", "saveDir", "downloadDir"); ok && strings.TrimSpace(v) != "" {
		if err := s.checkAuthorizedPath(strings.TrimSpace(v)); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		st.DownloadDir = strings.TrimSpace(v)
		downloadDirChanged = st.DownloadDir != old.DownloadDir
	}
	if v, ok := rawStringSlice(m, "download_types", "downloadTypes"); ok {
		st.DownloadTypes = beTypes(v)
	}
	// whitelist: frontend strings ("@name" or numeric ID)
	if raw, ok := m["whitelist"]; ok {
		var list []string
		_ = json.Unmarshal(raw, &list)
		st.AllowedUsers = []int64{}
		st.AllowedUserNames = []string{}
		for _, entry := range list {
			entry = strings.TrimSpace(entry)
			if entry == "" {
				continue
			}
			if id, err := strconv.ParseInt(entry, 10, 64); err == nil {
				st.AllowedUsers = append(st.AllowedUsers, id)
			} else {
				st.AllowedUserNames = append(st.AllowedUserNames, strings.TrimPrefix(entry, "@"))
			}
		}
	}
	if raw, ok := m["allowed_users"]; ok {
		var ids []int64
		if json.Unmarshal(raw, &ids) == nil {
			st.AllowedUsers = ids
		}
	}
	if v, ok := rawString(m, "notifyUser", "notify_user"); ok {
		st.NotifyUser = strings.TrimSpace(v)
		if id, err := strconv.ParseInt(st.NotifyUser, 10, 64); err == nil {
			st.NotifyUserID = id
		} else if st.NotifyUser == "" {
			st.NotifyUserID = 0
		}
	}
	if v, ok := rawInt64(m, "notify_user_id", "notifyUserId"); ok {
		st.NotifyUserID = v
	}
	// proxy: structured object (frontend) or proxy_url string
	proxyChanged := false
	var proxyPassword *string
	if raw, ok := m["proxy"]; ok {
		var proxy struct {
			Enabled  *bool  `json:"enabled"`
			Type     string `json:"type"`
			Host     string `json:"host"`
			Port     int    `json:"port"`
			Username string `json:"username"`
			Password string `json:"password"`
		}
		if err := json.Unmarshal(raw, &proxy); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		enabled := proxy.Enabled != nil && *proxy.Enabled
		if !enabled || strings.TrimSpace(proxy.Host) == "" {
			if st.ProxyURL != "" {
				proxyChanged = true
			}
			st.ProxyURL = ""
			st.ProxyUser = ""
		} else {
			scheme := strings.ToLower(strings.TrimSpace(proxy.Type))
			if scheme == "" {
				scheme = "http"
			}
			host := strings.TrimSpace(proxy.Host)
			if proxy.Port > 0 && !strings.Contains(host, ":") {
				host = fmt.Sprintf("%s:%d", host, proxy.Port)
			}
			newURL := scheme + "://" + host
			proxyChanged = newURL != st.ProxyURL || proxy.Username != st.ProxyUser
			st.ProxyURL = newURL
			st.ProxyUser = strings.TrimSpace(proxy.Username)
		}
		if proxy.Password != "" && !isMasked(proxy.Password) {
			pw := proxy.Password
			proxyPassword = &pw
			proxyChanged = true
		}
	}
	if v, ok := rawString(m, "proxy_url", "proxyUrl"); ok {
		v = strings.TrimSpace(v)
		if v == "" {
			st.ProxyURL = ""
			st.ProxyUser = ""
		} else {
			if !strings.Contains(v, "://") {
				v = "http://" + v
			}
			if u, err := url.Parse(v); err == nil && u.Host != "" {
				if u.User != nil {
					st.ProxyUser = u.User.Username()
					if pw, has := u.User.Password(); has && pw != "" {
						p := pw
						proxyPassword = &p
					}
					u.User = nil
				}
				st.ProxyURL = u.String()
			} else {
				writeErr(w, http.StatusBadRequest, errors.New("proxy_url format invalid"))
				return
			}
		}
		proxyChanged = true
	}
	if v, ok := rawString(m, "proxy_user", "proxyUser"); ok {
		st.ProxyUser = v
	}
	st.Normalize()
	if st.DownloadDir != "" {
		if err := os.MkdirAll(st.DownloadDir, 0755); err != nil {
			writeErr(w, http.StatusBadRequest, fmt.Errorf("download dir: %w", err))
			return
		}
	}
	if err := s.St.SaveSettings(st); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	restartClients := proxyChanged || old.APIID != st.APIID
	setSecret := func(key string, keys ...string) {
		if v, ok := rawString(m, keys...); ok && v != "" && !isMasked(v) {
			_ = s.St.SetSecret(key, v)
			restartClients = true
		}
	}
	setSecret(store.SecretBotToken, "bot_token", "botToken")
	setSecret(store.SecretAPIHash, "api_hash", "apiHash")
	setSecret(store.SecretProxyPass, "proxy_password", "proxyPassword")
	if proxyPassword != nil {
		_ = s.St.SetSecret(store.SecretProxyPass, *proxyPassword)
	}
	// notify channels (frontend per-kind object)
	if raw, ok := m["notify"]; ok {
		var byKind map[string]json.RawMessage
		if err := json.Unmarshal(raw, &byKind); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		for kind, cfgRaw := range byKind {
			if err := s.applyNotifyCompat(kind, cfgRaw); err != nil {
				writeErr(w, http.StatusBadRequest, err)
				return
			}
		}
	}
	s.Engine.ApplySettings(st)
	if restartClients && !st.MigrationPending {
		s.Manager.StartBot()
		s.Manager.StartUser()
	}
	_ = downloadDirChanged
	s.Logf("info", "system", "设置已更新（同时下载数 %d）", st.MaxConcurrent)
	writeJSON(w, http.StatusOK, map[string]any{
		"ok": true, "settings": s.settingsFrontendView(),
		"clients_restarted": restartClients,
	})
}

// ---------- wizard ----------

func (s *Server) wizardState(w http.ResponseWriter, r *http.Request) {
	st, _ := s.St.GetSettings()
	user, bot := s.Manager.Status()
	writeJSON(w, http.StatusOK, map[string]any{
		"has_api_credentials": st.APIID != 0 && s.St.HasSecret(store.SecretAPIHash),
		"api_id":              st.APIID,
		"has_bot_token":       s.St.HasSecret(store.SecretBotToken),
		"bot_username":        st.BotUsername,
		"user":                user,
		"bot":                 bot,
		"download_dir":        st.DownloadDir,
		"proxy_url":           st.ProxyURL,
		"proxy":               proxyView(st, store.Mask(mustSecret(s, store.SecretProxyPass)), s.lastProxyOK()),
		"migration_pending":   st.MigrationPending,
		"configured":          s.configuredForFrontend(),
		"authorized":          user.State == "authorized",
		"saveDir":             st.DownloadDir,
		"authorizedPaths":     s.AccessiblePaths(),
	})
}

func (s *Server) wizardAPICredentials(w http.ResponseWriter, r *http.Request) {
	m, err := readRawMap(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	apiID, _ := rawInt64(m, "api_id", "apiId")
	apiHash, _ := rawString(m, "api_hash", "apiHash")
	if apiID <= 0 || strings.TrimSpace(apiHash) == "" {
		writeErr(w, http.StatusBadRequest, errors.New("API_ID 与 API_HASH 不能为空"))
		return
	}
	st, _ := s.St.GetSettings()
	st.APIID = apiID
	if err := s.St.SaveSettings(st); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if err := s.St.SetSecret(store.SecretAPIHash, strings.TrimSpace(apiHash)); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	s.Logf("info", "system", "API_ID/API_HASH 已保存（加密存储）")
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "api_id": apiID, "apiId": apiID, "message": "API 凭据已加密保存"})
}

func (s *Server) wizardBotToken(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Token string `json:"token"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	token := strings.TrimSpace(req.Token)
	if token == "" {
		writeErr(w, http.StatusBadRequest, errors.New("token required"))
		return
	}
	username, id, err := s.Manager.ValidateBotToken(r.Context(), token)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if err := s.St.SetSecret(store.SecretBotToken, token); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	st, _ := s.St.GetSettings()
	st.BotUsername = username
	_ = s.St.SaveSettings(st)
	if !st.MigrationPending {
		s.Manager.StartBot()
	}
	s.Logf("info", "system", "Bot Token 校验通过 @%s", username)
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "bot_username": username, "botUsername": atName(username), "username": atName(username), "bot_id": id})
}

func (s *Server) wizardSendCode(w http.ResponseWriter, r *http.Request) {
	s.wizardLoginSendCode(w, r)
}

func (s *Server) wizardSubmitCode(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Code string `json:"code"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	stage, err := s.Manager.SubmitLoginCode(r.Context(), strings.TrimSpace(req.Code))
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "stage": stage, "needPassword": stage == "waiting_password"})
}

func (s *Server) wizardSubmitPassword(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Password string `json:"password"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if err := s.Manager.SubmitLoginPassword(r.Context(), req.Password); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "stage": "authorized", "needPassword": false})
}

func (s *Server) wizardDownloadDir(w http.ResponseWriter, r *http.Request) {
	m, err := readRawMap(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	path, _ := rawString(m, "path", "saveDir", "download_dir", "downloadDir")
	path = strings.TrimSpace(path)
	if path == "" {
		writeErr(w, http.StatusBadRequest, errors.New("保存目录不能为空"))
		return
	}
	if err := s.setDownloadDir(path); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "download_dir": path, "saveDir": path})
}

func (s *Server) proxyTest(w http.ResponseWriter, r *http.Request) {
	m, _ := readRawMap(r)
	proxyStr, _ := rawString(m, "proxy", "proxy_url", "proxyUrl", "url")
	proxyUser, _ := rawString(m, "proxy_user", "proxyUser", "username")
	proxyPass, _ := rawString(m, "proxy_password", "proxyPassword", "password")
	target, _ := rawString(m, "target")
	cfg := proxyx.Config{URL: strings.TrimSpace(proxyStr), Username: proxyUser, Password: proxyPass}
	if raw, ok := m["proxy"]; ok && len(raw) > 0 && raw[0] == '{' {
		var p proxyInput
		if err := json.Unmarshal(raw, &p); err == nil && strings.TrimSpace(p.Host) != "" {
			host := strings.TrimSpace(p.Host)
			if p.Port > 0 && !strings.Contains(host, ":") {
				host = fmt.Sprintf("%s:%d", host, p.Port)
			}
			cfg = proxyx.Config{URL: strings.ToLower(p.Type) + "://" + host, Username: p.Username, Password: p.Password}
			if cfg.Password == "" || isMasked(cfg.Password) {
				cfg.Password, _ = s.St.GetSecret(store.SecretProxyPass)
			}
		}
	}
	if cfg.URL == "" {
		cfg = s.Manager.ProxyConfig()
	} else if !strings.Contains(cfg.URL, "://") {
		cfg.URL = "http://" + cfg.URL
	}
	res := cfg.Test(r.Context(), target)
	s.setLastProxyOK(res.OK)
	if !res.OK {
		msg := res.Error
		if msg == "" {
			msg = "代理不通"
		}
		writeJSON(w, http.StatusBadGateway, map[string]any{
			"ok": false, "error": msg, "message": msg,
			"latencyMs": res.LatencyMS, "latency_ms": res.LatencyMS, "target": res.Target,
		})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok": true, "message": "代理连通",
		"latencyMs": res.LatencyMS, "latency_ms": res.LatencyMS, "target": res.Target,
	})
}

// ---------- clients ----------

func (s *Server) clientAction(w http.ResponseWriter, r *http.Request) {
	kind := r.PathValue("kind")
	action := r.PathValue("action")
	if kind != "user" && kind != "bot" {
		writeErr(w, http.StatusBadRequest, errors.New("kind must be user|bot"))
		return
	}
	switch action {
	case "start", "restart":
		if err := s.Manager.Restart(kind); err != nil {
			writeErr(w, http.StatusConflict, err)
			return
		}
	case "stop":
		s.Manager.Stop(kind)
	default:
		writeErr(w, http.StatusNotFound, errors.New("unknown action"))
		return
	}
	user, bot := s.Manager.Status()
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "user": user, "bot": bot})
}

func (s *Server) clientActivate(w http.ResponseWriter, r *http.Request) {
	if err := s.Manager.Activate(); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	s.Logf("info", "system", "迁移 session 已启用（用户确认旧容器已停）")
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

// ---------- notifications & channels ----------

func (s *Server) listNotifications(w http.ResponseWriter, r *http.Request) {
	notifs, unread, err := s.St.ListNotifications(queryInt(r, "limit", 50), r.URL.Query().Get("unread") == "1")
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"notifications": notificationViews(notifs), "unread": unread})
}

func (s *Server) readNotifications(w http.ResponseWriter, r *http.Request) {
	var req struct {
		IDs []int64 `json:"ids"`
	}
	_ = decodeJSON(r, &req)
	if err := s.St.MarkNotificationsRead(req.IDs); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func maskedChannel(c store.NotifyChannel) store.NotifyChannel {
	c.Config = store.MaskChannelConfig(c.Kind, c.Config)
	return c
}

func (s *Server) listChannels(w http.ResponseWriter, r *http.Request) {
	channels, err := s.St.ListNotifyChannels()
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	out := make([]store.NotifyChannel, len(channels))
	for i, c := range channels {
		out[i] = maskedChannel(c)
	}
	writeJSON(w, http.StatusOK, map[string]any{"channels": out, "kinds": notify.Kinds})
}

func (s *Server) upsertChannel(w http.ResponseWriter, r *http.Request) {
	var ch store.NotifyChannel
	if err := decodeJSON(r, &ch); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if idStr := r.PathValue("id"); idStr != "" {
		id, err := strconv.ParseInt(idStr, 10, 64)
		if err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		ch.ID = id
	}
	valid := false
	for _, k := range notify.Kinds {
		if k.Kind == ch.Kind {
			valid = true
		}
	}
	if !valid {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("unknown channel kind %q", ch.Kind))
		return
	}
	saved, err := s.St.UpsertNotifyChannel(ch)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "channel": maskedChannel(*saved)})
}

func (s *Server) deleteChannel(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if err := s.St.DeleteNotifyChannel(id); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) testChannel(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	ch, err := s.St.GetNotifyChannel(id)
	if err != nil || ch == nil {
		writeErr(w, http.StatusNotFound, errors.New("channel not found"))
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 25*time.Second)
	defer cancel()
	if err := s.Notify.Test(ctx, *ch); err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "message": "测试通知已发送，请查收"})
}

// ---------- logs ----------

func (s *Server) listLogs(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	category, level := q.Get("category"), q.Get("level")
	// Frontend filters: category=all|download|error|system,
	// level=all|debug|info|warn|error. "error" category means
	// level=error OR category=error (handled post-query below).
	queryCategory, queryLevel := category, level
	if queryCategory == "all" || queryCategory == "error" {
		queryCategory = ""
	}
	if queryLevel == "all" || queryLevel == "debug" {
		queryLevel = ""
	}
	logs, total, err := s.St.ListLogs(queryCategory, queryLevel,
		queryInt(r, "limit", 200), queryInt(r, "offset", 0))
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if category == "error" {
		filtered := logs[:0]
		for _, e := range logs {
			if e.Level == "error" || e.Category == "error" {
				filtered = append(filtered, e)
			}
		}
		logs = filtered
		total = len(logs)
	}
	views := make([]map[string]any, 0, len(logs))
	for _, e := range logs {
		views = append(views, logView(e))
	}
	writeJSON(w, http.StatusOK, map[string]any{"logs": views, "total": total})
}

func (s *Server) exportLogs(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	category, level := q.Get("category"), q.Get("level")
	if category == "all" || category == "error" {
		category = ""
	}
	if level == "all" || level == "debug" {
		level = ""
	}
	logs, _, err := s.St.ListLogs(category, level, 1000, 0)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("Content-Disposition", "attachment; filename=tgporter-logs.txt")
	// Oldest first in the export.
	for i := len(logs) - 1; i >= 0; i-- {
		e := logs[i]
		fmt.Fprintf(w, "%s [%s/%s] %s\n",
			time.Unix(e.CreatedAt, 0).Format("2006-01-02 15:04:05"), e.Category, e.Level, e.Message)
	}
}

// ---------- SSE ----------

func (s *Server) events(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeErr(w, http.StatusInternalServerError, errors.New("streaming unsupported"))
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	ch, cancel := s.Engine.Subscribe()
	defer cancel()
	fmt.Fprintf(w, ": connected\n\n")
	flusher.Flush()
	heartbeat := time.NewTicker(20 * time.Second)
	defer heartbeat.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-heartbeat.C:
			if _, err := fmt.Fprint(w, "event: heartbeat\ndata: {}\n\n"); err != nil {
				return
			}
			flusher.Flush()
		case ev := <-ch:
			payload := map[string]any{"type": ev.Type}
			if ev.Task != nil {
				payload["task"] = taskView(*ev.Task)
			}
			if ev.Notification != nil {
				payload["notification"] = notificationView(*ev.Notification)
				payload["title"] = ev.Notification.Title
			}
			raw, err := json.Marshal(payload)
			if err != nil {
				continue
			}
			fmt.Fprintf(w, "event: %s\ndata: %s\n\n", ev.Type, raw)
			flusher.Flush()
		}
	}
}

// ---------- migration ----------

type migrateReq struct {
	DataDir        string // old tg-saver data dir (sessions + downloaded.json)
	DownloadDir    string // existing download dir to reuse
	EnvPath        string // optional .env path (default: <data_dir>/.env, ../.env)
	ImportEntities bool
	VerifySession  bool // one-shot short connect (dual-online risk!)
	Activate       bool // start clients now (caller asserts old container stopped)
}

type migrateReport struct {
	OK               bool                             `json:"ok"`
	LoginFree        bool                             `json:"loginFree"`
	Imported         map[string]any                   `json:"imported"`
	ImportedItems    []string                         `json:"imported_items"`
	Warnings         []string                         `json:"warnings"`
	Message          string                           `json:"message"`
	UserSessionDC    int                              `json:"user_session_dc,omitempty"`
	BotSessionDC     int                              `json:"bot_session_dc,omitempty"`
	DedupParsed      int                              `json:"dedup_parsed"`
	DedupInserted    int                              `json:"dedup_inserted"`
	EntitiesImported int                              `json:"entities_imported"`
	NoRelogin        string                           `json:"no_relogin"`
	Verify           map[string]tgclient.ClientStatus `json:"verify,omitempty"`
	MigrationPending bool                             `json:"migration_pending"`
}

func (s *Server) migrateOld(w http.ResponseWriter, r *http.Request) {
	m, err := readRawMap(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	var req migrateReq
	req.DataDir, _ = rawString(m, "data_dir", "dataDir")
	req.DownloadDir, _ = rawString(m, "download_dir", "downloadDir")
	req.EnvPath, _ = rawString(m, "env_path", "envPath")
	// Frontend migration also imports channel entities as sources by
	// default; explicit import_entities/importEntities=false opts out.
	req.ImportEntities = true
	if v, ok := rawBool(m, "import_entities", "importEntities"); ok {
		req.ImportEntities = v
	}
	req.VerifySession, _ = rawBool(m, "verify_session", "verifySession")
	req.Activate, _ = rawBool(m, "activate")
	if stopped, ok := rawBool(m, "oldContainerStopped", "old_container_stopped"); ok && stopped {
		req.Activate = true
	}
	if strings.TrimSpace(req.DataDir) == "" {
		writeErr(w, http.StatusBadRequest, errors.New("请填写旧 data 目录"))
		return
	}
	for _, dir := range []string{req.DataDir, req.DownloadDir} {
		if strings.TrimSpace(dir) != "" {
			if err := s.checkAuthorizedPath(dir); err != nil {
				writeErr(w, http.StatusBadRequest, err)
				return
			}
		}
	}
	report := migrateReport{OK: true, NoRelogin: "not_imported", Verify: map[string]tgclient.ClientStatus{}, ImportedItems: []string{}, Warnings: []string{}}
	configImported := false
	ctx := r.Context()

	// 1. .env config.
	envPath := req.EnvPath
	if envPath == "" {
		for _, cand := range []string{
			filepath.Join(req.DataDir, ".env"),
			filepath.Join(filepath.Dir(req.DataDir), ".env"),
		} {
			if _, err := os.Stat(cand); err == nil {
				envPath = cand
				break
			}
		}
	}
	if envPath != "" {
		env, err := migrate.ParseEnv(envPath)
		if err != nil {
			report.Warnings = append(report.Warnings, ".env 读取失败: "+err.Error())
		} else {
			imported, err := migrate.ApplyEnv(s.St, env, req.DownloadDir)
			if err != nil {
				report.Warnings = append(report.Warnings, ".env 导入失败: "+err.Error())
			}
			if len(imported) > 0 {
				configImported = true
			}
			report.ImportedItems = append(report.ImportedItems, imported...)
		}
	} else if req.DownloadDir != "" {
		st, _ := s.St.GetSettings()
		st.DownloadDir = req.DownloadDir
		_ = s.St.SaveSettings(st)
		report.ImportedItems = append(report.ImportedItems, "下载目录")
	}

	// 2. Telethon sessions -> gotd sessions (same auth_key, no re-login).
	sessionImported := false
	for _, kind := range []string{"user", "bot"} {
		src := filepath.Join(req.DataDir, kind+".session")
		if _, err := os.Stat(src); err != nil {
			report.Warnings = append(report.Warnings, fmt.Sprintf("未找到 %s.session", kind))
			continue
		}
		dc, err := migrate.ImportTelethonSessionFile(ctx, src, s.Manager.SessionPath(kind))
		if err != nil {
			report.Warnings = append(report.Warnings, fmt.Sprintf("%s.session 导入失败: %v", kind, err))
			continue
		}
		sessionImported = true
		report.ImportedItems = append(report.ImportedItems, kind+".session(auth_key 免登录)")
		if kind == "user" {
			report.UserSessionDC = dc
		} else {
			report.BotSessionDC = dc
		}
	}
	if sessionImported {
		report.NoRelogin = "imported_pending_activation"
		report.Warnings = append(report.Warnings,
			"导入的是与旧容器相同的 auth_key：同一 auth_key 双端同时在线可能被 Telegram 判定 AUTH_KEY_DUPLICATED 并使会话失效。请先停掉旧 tg-saver 容器，再启用本应用客户端。")
	}

	// 3. downloaded.json -> dedup.
	dedupPath := filepath.Join(req.DataDir, "downloaded.json")
	if _, err := os.Stat(dedupPath); err == nil {
		parsed, inserted, err := migrate.ImportDownloadedJSON(s.St, dedupPath)
		if err != nil {
			report.Warnings = append(report.Warnings, "downloaded.json 导入失败: "+err.Error())
		} else {
			report.DedupParsed = parsed
			report.DedupInserted = inserted
			report.ImportedItems = append(report.ImportedItems, fmt.Sprintf("去重库 %d 条", inserted))
		}
	} else {
		report.Warnings = append(report.Warnings, "未找到 downloaded.json")
	}

	// 4. Optional: entities -> sources (access hashes).
	if req.ImportEntities {
		if entities, err := migrate.ReadTelethonEntities(filepath.Join(req.DataDir, "user.session")); err == nil {
			for _, e := range entities {
				if e.ID == 0 || e.Hash == 0 {
					continue
				}
				// Telethon entity ids are marked peer ids.
				peerType := "user"
				switch {
				case e.ID < -1000000000000:
					peerType = "channel"
				case e.ID < 0:
					peerType = "chat"
				}
				if peerType == "user" {
					continue
				}
				if _, err := s.St.UpsertSource(store.Source{
					ChatID: e.ID, PeerType: peerType, AccessHash: e.Hash,
					Username: e.Username, Title: e.Name, Enabled: true,
				}, false); err == nil {
					report.EntitiesImported++
				}
			}
			if report.EntitiesImported > 0 {
				report.ImportedItems = append(report.ImportedItems, fmt.Sprintf("来源(access_hash) %d 个", report.EntitiesImported))
			}
		} else {
			report.Warnings = append(report.Warnings, "entities 读取失败: "+err.Error())
		}
	}

	// 5. Activation state.
	st, _ := s.St.GetSettings()
	if sessionImported && !req.Activate {
		st.MigrationPending = true
		_ = s.St.SaveSettings(st)
		// Make sure nothing is running with the imported key yet.
		s.Manager.Stop("user")
		s.Manager.Stop("bot")
	}
	report.MigrationPending = st.MigrationPending
	s.Engine.ApplySettings(st)

	// 6. Optional one-shot verification (short connect, then disconnect).
	if req.VerifySession && sessionImported {
		report.Warnings = append(report.Warnings,
			"已按要求短连接校验 session：校验期间与旧容器同 auth_key 短暂双在线，仍有会话失效风险；校验后已立即断开。")
		for _, kind := range []string{"user", "bot"} {
			status, err := s.Manager.VerifySession(ctx, kind)
			report.Verify[kind] = status
			if err != nil {
				report.Warnings = append(report.Warnings, fmt.Sprintf("%s session 校验失败: %v", kind, err))
			}
		}
		if v, ok := report.Verify["user"]; ok {
			if v.State == "authorized" {
				report.NoRelogin = "verified_authorized"
			} else if v.State == "unauthorized" {
				report.NoRelogin = "verified_unauthorized"
			}
		}
	}

	if req.Activate {
		if err := s.Manager.Activate(); err != nil {
			report.Warnings = append(report.Warnings, "启用客户端失败: "+err.Error())
		} else {
			report.MigrationPending = false
			report.ImportedItems = append(report.ImportedItems, "客户端已启用")
		}
	}
	finalSettings, _ := s.St.GetSettings()
	report.LoginFree = sessionImported && (req.Activate || report.NoRelogin == "verified_authorized")
	if sessionImported && req.Activate && !report.MigrationPending {
		report.NoRelogin = "imported_activated"
	}
	report.Imported = map[string]any{
		"config":       configImported,
		"session":      sessionImported,
		"dedupRecords": report.DedupInserted,
		"downloadDir":  finalSettings.DownloadDir,
	}
	if report.LoginFree {
		report.Message = "迁移完成，已免登录并启用客户端（旧容器须保持停止）"
	} else if sessionImported {
		report.Message = "session 已导入但尚未启用：请先停掉旧 tg-saver 容器，再启用客户端"
	} else {
		report.Message = "未导入登录 session，请走验证码登录向导"
	}
	if len(report.Warnings) > 0 {
		report.Message += "。" + strings.Join(report.Warnings, "；")
	}
	s.Engine.ApplySettings(finalSettings)
	s.Logf("info", "system", "tg-saver 迁移导入完成: %s", strings.Join(report.ImportedItems, ", "))
	writeJSON(w, http.StatusOK, report)
}
