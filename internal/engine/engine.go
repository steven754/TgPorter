// Package engine is the download queue: configurable concurrency (1-32,
// adjustable at runtime), chunked downloads with .part-file resume,
// pause/resume/cancel/prioritize/retry, per-task speed & ETA, dedup and
// size-limit checks, grouped output directories and filename templates.
package engine

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/steven754/TgPorter/internal/naming"
	"github.com/steven754/TgPorter/internal/store"
)

// ChunkSource fetches file parts. Implemented by the Telegram client layer;
// tests use a fake. Fetch must return the bytes starting at offset
// (at most limit). Returning io.EOF with no bytes signals end of file.
type ChunkSource interface {
	Fetch(ctx context.Context, task *store.Task, offset int64, limit int) ([]byte, error)
}

// ErrSourceNotReady means no Telegram client is authorized yet (still
// connecting/reconnecting). It is not a download failure: tasks wait in
// queue without burning attempts or tripping the breaker.
var ErrSourceNotReady = errors.New("telegram client not connected (waiting for login/reconnect)")

// ReadySource is optionally implemented by ChunkSource.
type ReadySource interface{ Ready() bool }

// Event is broadcast to subscribers (SSE) on task changes.
type Event struct {
	Type         string              `json:"type"` // task|notification
	Task         *store.Task         `json:"task,omitempty"`
	Notification *store.Notification `json:"notification,omitempty"`
}

type Engine struct {
	st     *store.Store
	src    ChunkSource
	logf   func(level, category, format string, args ...any)
	notify func(event, title, body string)

	mu       sync.Mutex
	running  map[int64]*runState
	wake     chan struct{}
	subs     map[chan Event]struct{}
	settings store.Settings
	// circuit breaker for a dead download connection
	consecDead   int
	breakerUntil time.Time
	lastConnErr  string
	breakerTold  bool
	floodUntil   time.Time
	floodSince   time.Time
	suspended    bool // re-login in progress: queue paused, no failures
}

// Health reports download-connection circuit-breaker state.
type Health struct {
	BreakerOpen bool   `json:"breaker_open"`
	RetryAfter  int64  `json:"retry_after_seconds,omitempty"`
	LastConnErr string `json:"last_conn_error,omitempty"`
	ConsecDead  int    `json:"consecutive_dead"`
	FloodWait   bool   `json:"flood_wait,omitempty"`
	FloodUntil  int64  `json:"flood_until,omitempty"` // unix seconds
	FloodSince  int64  `json:"flood_since,omitempty"` // unix seconds
	Suspended   bool   `json:"suspended,omitempty"`
}

func (e *Engine) Health() Health {
	e.mu.Lock()
	defer e.mu.Unlock()
	h := Health{LastConnErr: e.lastConnErr, ConsecDead: e.consecDead}
	if time.Now().Before(e.breakerUntil) {
		h.BreakerOpen = true
		h.RetryAfter = int64(time.Until(e.breakerUntil).Seconds()) + 1
	}
	if time.Now().Before(e.floodUntil) {
		h.FloodWait = true
		h.FloodUntil = e.floodUntil.Unix()
		if !e.floodSince.IsZero() {
			h.FloodSince = e.floodSince.Unix()
		}
		if ra := int64(time.Until(e.floodUntil).Seconds()) + 1; ra > h.RetryAfter {
			h.RetryAfter = ra
		}
	}
	h.Suspended = e.suspended
	return h
}

// IsConnDeadError classifies connection-layer failures that must trip the
// breaker instead of being counted as per-file failures.
func IsConnDeadError(err error) bool {
	if err == nil {
		return false
	}
	s := err.Error()
	for _, k := range []string{"connection dead", "DC is closed", "DC closed", "client already closed", "engine was closed",
		"session closed", "connection closed", "use of closed network connection",
		"connection reset", "broken pipe", "i/o timeout", "context deadline exceeded",
		"no such host", "proxy CONNECT", "dial proxy", "EOF"} {
		if strings.Contains(s, k) {
			return true
		}
	}
	return false
}

var floodWaitRe = regexp.MustCompile(`FLOOD(?:_PREMIUM)?_WAIT[_ (]*(\d+)`)

// ParseFloodWait extracts the wait seconds from a FLOOD_WAIT error.
func ParseFloodWait(err error) (time.Duration, bool) {
	if err == nil {
		return 0, false
	}
	m := floodWaitRe.FindStringSubmatch(err.Error())
	if m == nil {
		return 0, false
	}
	n, e := strconv.ParseInt(m[1], 10, 64)
	if e != nil || n > int64((1<<63-1)/time.Second) {
		return 0, false
	}
	return time.Duration(max(n, 1)) * time.Second, true
}

// SuspendDownloads pauses the whole queue immediately (re-login): running
// downloads are interrupted and requeued, nothing counts as failed.
func (e *Engine) SuspendDownloads() {
	e.mu.Lock()
	e.suspended = true
	for _, rs := range e.running {
		rs.cancel()
	}
	e.mu.Unlock()
}

// ResumeDownloads lifts the re-login suspension (user re-authorized).
func (e *Engine) ResumeDownloads() {
	e.mu.Lock()
	e.suspended = false
	e.mu.Unlock()
	e.Wake()
}

const (
	maxAutoAttempts = 3 // consecutive transient failures without a complete part
	breakerTrip     = 3 // consecutive conn-dead failures
	breakerCooldown = 60 * time.Second
)

type runState struct {
	cancel     context.CancelFunc
	task       store.Task // owned by download, including mutable Telegram references
	downloaded int64      // protected by Engine.mu, like speed
	// speed tracking
	lastBytes int64
	lastTime  time.Time
	speed     float64
}

func New(st *store.Store, src ChunkSource,
	logf func(level, category, format string, args ...any),
	notify func(event, title, body string)) *Engine {
	return &Engine{
		st: st, src: src, logf: logf, notify: notify,
		running: map[int64]*runState{},
		wake:    make(chan struct{}, 1),
		subs:    map[chan Event]struct{}{},
	}
}

func (e *Engine) SetSource(src ChunkSource) {
	e.mu.Lock()
	e.src = src
	e.mu.Unlock()
	e.Wake()
}

// ApplySettings updates runtime settings; concurrency changes take effect
// immediately (scheduler re-evaluates on wake).
func (e *Engine) ApplySettings(s store.Settings) {
	e.mu.Lock()
	e.settings = s
	e.mu.Unlock()
	e.Wake()
}

func (e *Engine) Settings() store.Settings {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.settings
}

// ResetBreaker clears the circuit breaker immediately (called when a
// Telegram client re-authorizes) and wakes the scheduler.
func (e *Engine) ResetBreaker() {
	e.mu.Lock()
	e.consecDead = 0
	e.breakerUntil = time.Time{}
	e.breakerTold = false
	e.lastConnErr = ""
	// Reconnecting doesn't shorten a server-mandated wait.
	e.suspended = false
	e.mu.Unlock()
	e.Wake()
}

func (e *Engine) Wake() {
	select {
	case e.wake <- struct{}{}:
	default:
	}
}

// Subscribe returns a channel of task events; call cancel to unsubscribe.
func (e *Engine) Subscribe() (<-chan Event, func()) {
	ch := make(chan Event, 64)
	e.mu.Lock()
	e.subs[ch] = struct{}{}
	e.mu.Unlock()
	return ch, func() {
		e.mu.Lock()
		delete(e.subs, ch)
		e.mu.Unlock()
	}
}

func (e *Engine) broadcast(ev Event) {
	e.mu.Lock()
	subs := make([]chan Event, 0, len(e.subs))
	for ch := range e.subs {
		subs = append(subs, ch)
	}
	e.mu.Unlock()
	for _, ch := range subs {
		select {
		case ch <- ev:
		default: // slow consumer: drop, client can refetch
		}
	}
}

// BroadcastNotification pushes a notification-center entry to SSE clients.
func (e *Engine) BroadcastNotification(n store.Notification) {
	cp := n
	e.broadcast(Event{Type: "notification", Notification: &cp})
}

func (e *Engine) emitTask(t *store.Task) {
	if t == nil {
		return
	}
	cp := *t
	e.decorate(&cp)
	e.broadcast(Event{Type: "task", Task: &cp})
}

// decorate fills runtime progress fields (speed/eta/percent).
func (e *Engine) decorate(t *store.Task) {
	if t.Size > 0 {
		t.Percent = float64(t.Downloaded) * 100 / float64(t.Size)
	}
	e.mu.Lock()
	if rs, ok := e.running[t.ID]; ok {
		t.SpeedBps = rs.speed
		t.Downloaded = rs.downloaded
		if t.Size > 0 {
			t.Percent = float64(t.Downloaded) * 100 / float64(t.Size)
		}
		if rs.speed > 0 && t.Size > t.Downloaded {
			t.ETASeconds = int64(float64(t.Size-t.Downloaded) / rs.speed)
		}
	}
	e.mu.Unlock()
}

// DecorateTasks fills runtime fields for a list (used by the API).
func (e *Engine) DecorateTasks(tasks []store.Task) {
	for i := range tasks {
		e.decorate(&tasks[i])
	}
}

func (e *Engine) RunningCount() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.running)
}

// EnqueueRequest describes a media item discovered by a client.
type EnqueueRequest struct {
	ChatID        int64
	MessageID     int
	FileKey       string
	SourceTitle   string
	OrigName      string
	MediaType     string
	MimeType      string
	Size          int64
	Origin        string // user|bot
	SourceKind    string // bot|channel|discussion|saved
	PeerType      string
	AccessHash    int64
	DocID         int64
	DocAccessHash int64
	FileRef       []byte
	DCID          int
	ThumbSize     string
	// Refresh locator (see store.Task); empty = same as main peer/message.
	RefreshOrigin     string
	RefreshPeerType   string
	RefreshChatID     int64
	RefreshAccessHash int64
	RefreshMessageID  int
	MessageDate       time.Time
	Source            *store.Source // matched source, may be nil (bot forwards)
	Priority          int
	Force             bool // explicit user forward: revive a failed/canceled task
}

// Enqueue applies dedup / type filter / size limit, computes the target
// path, and creates the task. Skipped items are recorded with status
// "skipped" so history shows why nothing was downloaded.
func (e *Engine) Enqueue(req EnqueueRequest) (*store.Task, error) {
	st := e.Settings()
	task := store.Task{
		ChatID: req.ChatID, MessageID: req.MessageID, FileKey: req.FileKey,
		SourceTitle: req.SourceTitle, MediaType: req.MediaType, MimeType: req.MimeType,
		Size: req.Size, Origin: req.Origin, SourceKind: req.SourceKind, PeerType: req.PeerType,
		AccessHash: req.AccessHash, DocID: req.DocID, DocAccessHash: req.DocAccessHash,
		FileRef: req.FileRef, DCID: req.DCID, ThumbSize: req.ThumbSize, Priority: req.Priority,
		RefreshOrigin: req.RefreshOrigin, RefreshPeerType: req.RefreshPeerType,
		RefreshChatID: req.RefreshChatID, RefreshAccessHash: req.RefreshAccessHash,
		RefreshMessageID: req.RefreshMessageID,
	}
	if task.Origin == "" {
		task.Origin = "user"
	}
	if task.PeerType == "" {
		task.PeerType = "channel"
	}
	if task.RefreshMessageID == 0 {
		task.RefreshOrigin, task.RefreshPeerType = task.Origin, task.PeerType
		task.RefreshChatID, task.RefreshAccessHash = task.ChatID, task.AccessHash
		task.RefreshMessageID = task.MessageID
	}
	date := req.MessageDate
	if date.IsZero() {
		date = time.Now()
	}
	task.FileName = naming.Render(st.FilenameTemplate, naming.Vars{
		Source: req.SourceTitle, Date: date, MessageID: req.MessageID,
		OrigName: req.OrigName, Type: req.MediaType, Size: req.Size,
	})

	skip := func(reason string) (*store.Task, error) {
		// Reuse an existing skipped/completed record so history back-scans
		// don't flood the task list with duplicate skip entries.
		if existing, err := e.st.FindLatestTaskByFile(req.ChatID, req.MessageID, req.FileKey); err == nil && existing != nil &&
			(existing.Status == store.StatusSkipped || existing.Status == store.StatusCompleted) {
			return existing, nil
		}
		task.Status = store.StatusSkipped
		task.Error = reason
		created, err := e.st.CreateTask(task)
		if err == nil {
			e.logf("info", "download", "跳过 %s（%s）: %s", task.FileName, req.SourceTitle, reason)
			e.emitTask(created)
		}
		return created, err
	}

	// Type filter: source-level overrides global.
	types := st.DownloadTypes
	if req.Source != nil && len(req.Source.Types) > 0 {
		types = req.Source.Types
	}
	if len(types) > 0 && !contains(types, req.MediaType) {
		return skip("类型过滤")
	}
	// Size limit: source-level overrides global.
	maxMB := st.MaxFileMB
	if req.Source != nil && req.Source.MaxFileMB > 0 {
		maxMB = req.Source.MaxFileMB
	}
	if maxMB > 0 && req.Size > maxMB<<20 {
		return skip(fmt.Sprintf("超过单文件上限 %d MB", maxMB))
	}
	// Never re-enqueue a terminal task (history back-scan / reconnect
	// loops previously recreated failed tasks endlessly).
	if existing, err := e.st.FindLatestTaskByFile(req.ChatID, req.MessageID, req.FileKey); err == nil && existing != nil {
		// The owner's Bot DM and Saved Messages share a user ID but use
		// different message namespaces. Never exchange account-local references.
		if (existing.PeerType == "self") != (task.PeerType == "self") {
			return existing, nil
		}
		// Fresh sighting = fresh file_reference + locator; store them so
		// a later retry/refresh does not reuse the expired reference.
		upd := task
		upd.ID = existing.ID
		_ = e.st.UpdateTaskMedia(upd)
		switch existing.Status {
		case store.StatusCompleted, store.StatusSkipped:
			return existing, nil
		case store.StatusFailed, store.StatusCanceled:
			if !req.Force {
				return existing, nil
			}
			if err := e.Resume(existing.ID); err != nil {
				return nil, err
			}
			return e.st.GetTask(existing.ID)
		}
	}
	// Dedup.
	if st.SkipDuplicate {
		if e.st.DedupSeenFileKey(req.FileKey) {
			return skip("已下载（去重）")
		}
		seen, path, err := e.st.DedupSeen(req.ChatID, req.MessageID, req.FileKey)
		if err != nil {
			return nil, err
		}
		if seen {
			if path != "" {
				task.SavePath = path
			}
			return skip("已下载（去重）")
		}
		if active, err := e.st.FindActiveTask(req.ChatID, req.MessageID, req.FileKey); err == nil && active != nil {
			return active, nil
		}
	}
	// Target path.
	root := st.DownloadDir
	if root == "" {
		return nil, errors.New("download directory not configured")
	}
	saveDir := ""
	if req.Source != nil {
		saveDir = req.Source.SaveDir
	}
	rel := naming.RelDir(st.GroupBySource, st.GroupByType, req.SourceTitle, req.MediaType, saveDir)
	dir := filepath.Join(root, rel)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, err
	}
	final := filepath.Join(dir, task.FileName)
	if req.Size > 0 {
		if fi, err := os.Stat(final); err == nil && fi.Size() == req.Size {
			// Already on disk (e.g. downloaded by old tg-saver): dedup.
			_ = e.st.DedupAdd(req.ChatID, req.MessageID, req.FileKey, final, req.Size)
			task.SavePath = final
			return skip("文件已存在（去重）")
		}
	}
	seed := fmt.Sprintf("%d:%d:%s", req.ChatID, req.MessageID, req.FileKey)
	final = naming.UniquePath(final, seed, func(p string) bool {
		if _, err := os.Stat(p); err == nil {
			return true
		}
		if _, err := os.Stat(p + ".part"); err == nil {
			return true
		}
		return false
	})
	task.FileName = filepath.Base(final)
	task.SavePath = final
	task.PartPath = final + ".part"
	task.Status = store.StatusQueued
	created, err := e.st.CreateTask(task)
	if err != nil {
		return nil, err
	}
	e.logf("info", "download", "加入队列 %s（%s，%d 字节）", task.FileName, req.SourceTitle, req.Size)
	e.emitTask(created)
	e.Wake()
	return created, nil
}

func contains(list []string, v string) bool {
	for _, s := range list {
		if s == v {
			return true
		}
	}
	return false
}

// Run is the scheduler loop; blocks until ctx is done.
func (e *Engine) Run(ctx context.Context) {
	if n, err := e.st.ResetInterrupted(); err == nil && n > 0 {
		e.logf("info", "system", "恢复 %d 个中断的下载任务", n)
	}
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		e.schedule(ctx)
		select {
		case <-ctx.Done():
			e.mu.Lock()
			for _, rs := range e.running {
				rs.cancel()
			}
			e.mu.Unlock()
			return
		case <-e.wake:
		case <-ticker.C:
		}
	}
}

func (e *Engine) schedule(ctx context.Context) {
	if h := e.Health(); h.BreakerOpen || h.FloodWait || h.Suspended {
		return // breaker / FLOOD_WAIT / re-login: queue waits, no failures
	}
	e.mu.Lock()
	limit := e.settings.MaxConcurrent
	if limit < 1 {
		limit = 16
	}
	free := limit - len(e.running)
	src := e.src
	e.mu.Unlock()
	if free <= 0 || src == nil {
		return
	}
	if rs, ok := src.(ReadySource); ok && !rs.Ready() {
		return // clients still connecting/reconnecting; ticker re-checks
	}
	queued, err := e.st.NextQueued(free)
	if err != nil {
		e.logf("error", "error", "读取下载队列失败: %v", err)
		return
	}
	for _, t := range queued {
		e.mu.Lock()
		if len(e.running) >= limit || e.suspended || time.Now().Before(e.floodUntil) || time.Now().Before(e.breakerUntil) {
			e.mu.Unlock()
			break
		}
		if _, ok := e.running[t.ID]; ok {
			e.mu.Unlock()
			continue
		}
		taskCtx, cancel := context.WithCancel(ctx)
		rs := &runState{cancel: cancel, task: t, downloaded: t.Downloaded}
		e.running[t.ID] = rs
		e.mu.Unlock()
		go e.download(taskCtx, rs)
	}
}

// download performs one task: resume from .part, write parts sequentially
// (part size configurable), persist progress, rename on completion.
func (e *Engine) download(ctx context.Context, rs *runState) {
	t := rs.task
	defer func() {
		rs.cancel()
		e.mu.Lock()
		delete(e.running, t.ID)
		e.mu.Unlock()
		e.Wake()
	}()
	started, err := e.st.StartQueued(t.ID)
	if err != nil {
		e.logf("error", "error", "更新任务状态失败: %v", err)
		return
	}
	if !started {
		return
	}
	t.Status = store.StatusDownloading
	// StartQueued cleared the queued reason (e.g. 等待账号连接恢复) in DB;
	// clear the in-memory copy too, otherwise progress events keep
	// re-sending the stale reason while the task is downloading.
	t.Error = ""
	rs.task.Status = t.Status
	rs.task.Error = ""
	e.emitTask(&t)

	err = e.downloadInner(ctx, rs)
	wait, flood := ParseFloodWait(err)
	if flood {
		e.pauseForFlood(wait)
	}
	// Re-read status: pause/cancel set it before canceling ctx.
	current, _ := e.st.GetTask(t.ID)
	if current != nil && (current.Status == store.StatusPaused || current.Status == store.StatusCanceled) {
		e.emitTask(current)
		return
	}
	if err != nil {
		if ctx.Err() != nil || errors.Is(err, context.Canceled) {
			_ = e.st.RequeueWithoutAttempt(t.ID, "")
			return
		}
		attempts := t.Attempts + 1
		if current != nil {
			attempts = current.Attempts
		}
		if flood || (errors.Is(err, ErrSourceNotReady) && e.Health().FloodWait) {
			_ = e.st.RequeueWithoutAttempt(t.ID, "Telegram 限流，等待恢复")
			q, _ := e.st.GetTask(t.ID)
			e.emitTask(q)
			return
		}
		if errors.Is(err, ErrSourceNotReady) {
			_ = e.st.RequeueAfter(t.ID, "等待账号连接恢复", 5*time.Second, false)
			q, _ := e.st.GetTask(t.ID)
			e.emitTask(q)
			return
		}
		if IsConnDeadError(err) {
			e.mu.Lock()
			e.consecDead++
			e.lastConnErr = err.Error()
			trip := e.consecDead >= breakerTrip && !e.breakerTold
			if e.consecDead >= breakerTrip {
				e.breakerUntil = time.Now().Add(breakerCooldown)
				e.breakerTold = true
			}
			e.mu.Unlock()
			if trip {
				e.logf("error", "download", "下载连接异常（%v），已熔断暂停全部下载 %s 后自动重试", err, breakerCooldown)
				if e.notify != nil {
					e.notify("failed", "下载连接异常", fmt.Sprintf("连接已断开（%v），全部下载已暂停，%s 后自动重试，不会重复刷失败。", err, breakerCooldown))
				}
			}
			// Connection-layer errors are never a per-file failure,
			// regardless of attempts (manual retries of old failed
			// tasks may already exceed maxAutoAttempts): requeue and
			// undo the attempts increment; the breaker pauses the
			// whole queue so a dead connection cannot spin.
			_ = e.st.RequeueWithoutAttempt(t.ID, "连接异常，等待重试: "+err.Error())
			q, _ := e.st.GetTask(t.ID)
			e.emitTask(q)
			return
		}
		if attempts < maxAutoAttempts && isTransient(err) {
			backoff := time.Duration(1<<attempts) * 2 * time.Second
			e.logf("warn", "download", "下载暂时失败 %s（第 %d 次），%s 后重试: %v", t.FileName, attempts, backoff, err)
			_ = e.st.RequeueAfter(t.ID, "等待重试: "+err.Error(), backoff, true)
			q, _ := e.st.GetTask(t.ID)
			e.emitTask(q)
			e.Wake()
			return
		}
		_ = e.st.SetTaskStatus(t.ID, store.StatusFailed, err.Error())
		e.logf("error", "download", "下载失败 %s: %v", t.FileName, err)
		if e.notify != nil {
			e.notify("failed", "下载失败", fmt.Sprintf("%s（%s）: %v", t.FileName, t.SourceTitle, err))
		}
		failed, _ := e.st.GetTask(t.ID)
		e.emitTask(failed)
		return
	}
	e.mu.Lock()
	e.consecDead = 0
	e.breakerTold = false
	e.lastConnErr = ""
	e.mu.Unlock()
	// Success path already finalized inside downloadInner.
	done, _ := e.st.GetTask(t.ID)
	e.emitTask(done)
}

// Let other in-flight parts finish and checkpoint. The scheduler and each
// download loop stop before starting another part, even for short waits.
func (e *Engine) pauseForFlood(wait time.Duration) {
	now := time.Now()
	e.mu.Lock()
	first := !now.Before(e.floodUntil)
	if first {
		e.floodSince = now
	}
	if until := now.Add(wait); until.After(e.floodUntil) {
		e.floodUntil = until
	}
	until := e.floodUntil
	e.mu.Unlock()
	if first {
		e.logf("warn", "download", "Telegram 限流 FLOOD_WAIT，暂停新分片至 %s 后自动恢复，不计失败", until.Format("15:04:05"))
		if e.notify != nil {
			e.notify("warn", "Telegram 限流", fmt.Sprintf("FLOOD_WAIT，下载暂停，%s 后自动恢复。", until.Format("15:04:05")))
		}
	}
}

func (e *Engine) downloadInner(ctx context.Context, rs *runState) error {
	t := &rs.task
	st := e.Settings()
	partSize := st.ChunkSizeKB * 1024
	if partSize <= 0 {
		partSize = 512 * 1024
	}
	if t.PartPath == "" {
		t.PartPath = t.SavePath + ".part"
	}
	if err := os.MkdirAll(filepath.Dir(t.PartPath), 0755); err != nil {
		return err
	}
	f, err := os.OpenFile(t.PartPath, os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return err
	}
	defer f.Close()

	// Resume offset: trust the smaller of persisted counter and actual
	// .part size, aligned down to a part boundary (Telegram part offsets
	// must align; a torn final part is refetched).
	var offset int64
	if fi, err := f.Stat(); err == nil {
		offset = fi.Size()
	}
	if t.Downloaded > 0 && t.Downloaded < offset {
		offset = t.Downloaded
	}
	offset = offset / int64(partSize) * int64(partSize)
	if t.Size > 0 && offset > t.Size {
		offset = 0
	}
	if err := f.Truncate(offset); err != nil {
		return err
	}
	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		return err
	}
	t.Downloaded = offset
	startOffset := offset
	rs.lastBytes = offset
	rs.lastTime = time.Now()
	_ = e.st.UpdateTaskProgress(t.ID, offset)

	e.mu.Lock()
	rs.downloaded = offset
	src := e.src
	e.mu.Unlock()
	if src == nil {
		return ErrSourceNotReady
	}

	reader := partReader{engine: e, src: src}
	defer reader.close()
	lastPersist := time.Now()
	for t.Size == 0 || offset < t.Size {
		if err := ctx.Err(); err != nil {
			_ = e.st.UpdateTaskProgress(t.ID, offset)
			return err
		}
		// upload.getFile requires limit to be a multiple of 1KB (and
		// offset aligned to it). Never shrink the final part to the
		// remaining byte count: that arbitrary tail limit is rejected
		// with LIMIT_INVALID at 85-97%. Always request a full part;
		// the server returns only the remaining bytes for the tail.
		limit := partSize
		data, err := reader.next(ctx, t, offset, limit)
		if errors.Is(err, io.EOF) && len(data) == 0 {
			break
		}
		if err != nil {
			_ = e.st.UpdateTaskProgress(t.ID, offset)
			return err
		}
		if len(data) == 0 {
			break
		}
		if t.Size > 0 && offset+int64(len(data)) > t.Size {
			data = data[:t.Size-offset] // never write past expected size
		}
		if len(data) < limit && t.Size > 0 && offset+int64(len(data)) < t.Size {
			// A partial response isn't a new checkpoint. Retry the entire part.
			_ = e.st.UpdateTaskProgress(t.ID, offset)
			return fmt.Errorf("short read at %d/%d", offset, t.Size)
		}
		if _, err := f.Write(data); err != nil {
			return err
		}
		offset += int64(len(data))
		t.Downloaded = offset
		if offset == startOffset+int64(limit) && t.Attempts > 0 {
			// Retry budget counts consecutive failures at the same checkpoint.
			if err := e.st.AdvanceCheckpoint(t.ID, offset); err != nil {
				return err
			}
		}
		// Speed (EWMA over ~1s windows).
		e.mu.Lock()
		rs.downloaded = offset
		now := time.Now()
		dt := now.Sub(rs.lastTime).Seconds()
		if dt >= 0.5 {
			inst := float64(offset-rs.lastBytes) / dt
			if rs.speed == 0 {
				rs.speed = inst
			} else {
				rs.speed = rs.speed*0.6 + inst*0.4
			}
			rs.lastBytes = offset
			rs.lastTime = now
		}
		e.mu.Unlock()
		if dt >= 0.5 {
			e.emitTask(t)
		}
		if time.Since(lastPersist) > 2*time.Second {
			_ = e.st.UpdateTaskProgress(t.ID, offset)
			lastPersist = time.Now()
		}
	}
	if t.Size > 0 && offset < t.Size {
		_ = e.st.UpdateTaskProgress(t.ID, offset)
		return fmt.Errorf("incomplete download %d/%d", offset, t.Size)
	}
	if err := f.Sync(); err != nil {
		return err
	}
	f.Close()
	// Finalize: if target appeared meanwhile, pick a unique name.
	final := t.SavePath
	if _, err := os.Stat(final); err == nil {
		seed := fmt.Sprintf("%d:%d:%s", t.ChatID, t.MessageID, t.FileKey)
		final = naming.UniquePath(final, seed, func(p string) bool {
			_, err := os.Stat(p)
			return err == nil
		})
	}
	if err := os.Rename(t.PartPath, final); err != nil {
		return err
	}
	t.SavePath = final
	t.Downloaded = offset
	if t.Size == 0 {
		t.Size = offset
	}
	_ = e.st.SetTaskPaths(t.ID, final, t.PartPath)
	_ = e.st.UpdateTaskProgress(t.ID, offset)
	_ = e.st.SetTaskStatus(t.ID, store.StatusCompleted, "")
	_ = e.st.DedupAdd(t.ChatID, t.MessageID, t.FileKey, final, t.Size)
	e.logf("info", "download", "下载完成 %s（%s，%d 字节）", filepath.Base(final), t.SourceTitle, t.Size)
	if e.notify != nil {
		e.notify("completed", "下载完成", fmt.Sprintf("%s（%s）", filepath.Base(final), t.SourceTitle))
	}
	return nil
}

// Pause stops a downloading/queued task, keeping .part for resume.
func (e *Engine) Pause(id int64) error {
	t, err := e.st.GetTask(id)
	if err != nil || t == nil {
		return fmt.Errorf("task not found")
	}
	if t.Status != store.StatusDownloading && t.Status != store.StatusQueued {
		return fmt.Errorf("task is %s, cannot pause", t.Status)
	}
	_ = e.st.SetTaskStatus(id, store.StatusPaused, "")
	e.mu.Lock()
	if rs, ok := e.running[id]; ok {
		rs.cancel()
	}
	e.mu.Unlock()
	updated, _ := e.st.GetTask(id)
	e.emitTask(updated)
	return nil
}

// Resume requeues a paused/failed/canceled task (resume from .part).
func (e *Engine) Resume(id int64) error {
	if err := e.st.ResumeTask(id); err != nil {
		return err
	}
	updated, _ := e.st.GetTask(id)
	e.emitTask(updated)
	e.Wake()
	return nil
}

// Retry is Resume for failed tasks (kept as a distinct API verb).
func (e *Engine) Retry(id int64) error { return e.Resume(id) }

// Cancel stops a task. The .part file is kept so Retry can resume;
// use DeleteTask with removePart to discard it.
func (e *Engine) Cancel(id int64) error {
	t, err := e.st.GetTask(id)
	if err != nil || t == nil {
		return fmt.Errorf("task not found")
	}
	switch t.Status {
	case store.StatusQueued, store.StatusDownloading, store.StatusPaused, store.StatusFailed:
	default:
		return fmt.Errorf("task is %s, cannot cancel", t.Status)
	}
	_ = e.st.SetTaskStatus(id, store.StatusCanceled, "")
	e.mu.Lock()
	if rs, ok := e.running[id]; ok {
		rs.cancel()
	}
	e.mu.Unlock()
	updated, _ := e.st.GetTask(id)
	e.emitTask(updated)
	return nil
}

// Prioritize moves a queued task to the front of the queue.
func (e *Engine) Prioritize(id int64) error {
	t, err := e.st.GetTask(id)
	if err != nil || t == nil {
		return fmt.Errorf("task not found")
	}
	// Priority above any existing: use current max + 1 via a large base.
	queued, err := e.st.NextQueued(500)
	if err != nil {
		return err
	}
	maxP := t.Priority
	for _, q := range queued {
		if q.Priority > maxP {
			maxP = q.Priority
		}
	}
	if err := e.st.SetTaskPriority(id, maxP+1); err != nil {
		return err
	}
	if t.Status == store.StatusPaused || t.Status == store.StatusFailed {
		return e.Resume(id)
	}
	updated, _ := e.st.GetTask(id)
	e.emitTask(updated)
	e.Wake()
	return nil
}

// DeleteHistory is deliberately separate from task cancellation. Also
// exclude a worker still closing a .part after a cancel or failure.
func (e *Engine) DeleteHistory(ids []int64) (int, error) {
	eligible := make([]int64, 0, len(ids))
	e.mu.Lock()
	for _, id := range ids {
		if _, busy := e.running[id]; !busy {
			eligible = append(eligible, id)
		}
	}
	e.mu.Unlock()
	n, err := e.st.DeleteHistory(eligible)
	if err == nil && n > 0 {
		e.broadcast(Event{Type: "overview"})
	}
	return n, err
}

func (e *Engine) TotalSpeed() float64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	var speed float64
	for _, rs := range e.running {
		speed += rs.speed
	}
	return speed
}

// Delete removes the task record; optionally removes .part and/or the
// downloaded file (file removal goes through the library recycle bin in
// the API layer, not here).
func (e *Engine) Delete(id int64, removePart bool) error {
	t, err := e.st.GetTask(id)
	if err != nil || t == nil {
		return fmt.Errorf("task not found")
	}
	if t.Status == store.StatusDownloading {
		_ = e.Cancel(id)
	}
	if removePart && t.PartPath != "" {
		_ = os.Remove(t.PartPath)
	}
	return e.st.DeleteTask(id)
}

// PauseAll / ResumeAll for bulk operations.
func (e *Engine) PauseAll() {
	tasks, _, _ := e.st.ListTasks(store.TaskFilter{Status: "active", Limit: 500})
	for _, t := range tasks {
		_ = e.Pause(t.ID)
	}
}

func (e *Engine) ResumeAll() {
	for _, status := range []string{store.StatusPaused, store.StatusFailed} {
		tasks, _, _ := e.st.ListTasks(store.TaskFilter{Status: status, Limit: 500})
		for _, t := range tasks {
			_ = e.Resume(t.ID)
		}
	}
}

func isTransient(err error) bool {
	s := err.Error()
	for _, k := range []string{"timeout", "temporary", "short read", "incomplete download", "FILE_REFERENCE_EXPIRED", "file_reference"} {
		if strings.Contains(s, k) {
			return true
		}
	}
	return false
}

// Batch applies one action to many tasks; returns success/failure counts.
// Actions: pause | resume/start | cancel | retry.
func (e *Engine) Batch(action string, ids []int64) (ok, fail int) {
	for _, id := range ids {
		var err error
		switch action {
		case "pause":
			err = e.Pause(id)
		case "resume", "start":
			err = e.Resume(id)
		case "cancel":
			err = e.Cancel(id)
		case "retry":
			err = e.Retry(id)
		default:
			err = fmt.Errorf("unknown batch action %q", action)
		}
		if err != nil {
			fail++
		} else {
			ok++
		}
	}
	e.Wake()
	return ok, fail
}
