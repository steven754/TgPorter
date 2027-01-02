package engine

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/steven754/TgPorter/internal/store"
)

// fakeSource serves deterministic bytes and tracks concurrency.
type fakeSource struct {
	mu        sync.Mutex
	files     map[string][]byte // file_key -> content
	delay     time.Duration
	inflight  int
	maxSeen   int
	failFirst map[string]bool
}

func (f *fakeSource) Fetch(ctx context.Context, task *store.Task, offset int64, limit int) ([]byte, error) {
	f.mu.Lock()
	f.inflight++
	if f.inflight > f.maxSeen {
		f.maxSeen = f.inflight
	}
	fail := f.failFirst[task.FileKey]
	if fail {
		delete(f.failFirst, task.FileKey)
	}
	content := f.files[task.FileKey]
	f.mu.Unlock()
	defer func() {
		f.mu.Lock()
		f.inflight--
		f.mu.Unlock()
	}()
	if f.delay > 0 {
		select {
		case <-time.After(f.delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if fail {
		return nil, fmt.Errorf("synthetic fetch failure")
	}
	if offset >= int64(len(content)) {
		return nil, io.EOF
	}
	end := offset + int64(limit)
	if end > int64(len(content)) {
		end = int64(len(content))
	}
	return content[offset:end], nil
}

func setup(t *testing.T, src ChunkSource, tweak func(*store.Settings)) (*Engine, *store.Store, string) {
	t.Helper()
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "data"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	settings := store.DefaultSettings()
	settings.DownloadDir = filepath.Join(dir, "downloads")
	settings.ChunkSizeKB = 64
	if tweak != nil {
		tweak(&settings)
	}
	if err := st.SaveSettings(settings); err != nil {
		t.Fatal(err)
	}
	eng := New(st, src, func(string, string, string, ...any) {}, nil)
	eng.ApplySettings(settings)
	return eng, st, settings.DownloadDir
}

func runEngine(t *testing.T, eng *Engine) context.CancelFunc {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	go eng.Run(ctx)
	t.Cleanup(cancel)
	return cancel
}

func waitStatus(t *testing.T, st *store.Store, id int64, want string) *store.Task {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		task, err := st.GetTask(id)
		if err == nil && task != nil && task.Status == want {
			return task
		}
		time.Sleep(20 * time.Millisecond)
	}
	task, _ := st.GetTask(id)
	t.Fatalf("task %d status = %v, want %s (err=%v)", id, task, want, task.Error)
	return nil
}

func enqueueReq(chatID int64, msgID int, key, name string, size int64) EnqueueRequest {
	return EnqueueRequest{
		ChatID: chatID, MessageID: msgID, FileKey: key, SourceTitle: "频道A",
		OrigName: name, MediaType: "video", MimeType: "video/mp4", Size: size,
		Origin: "user", PeerType: "channel",
	}
}

func TestDownloadCompletesGroupedAndDedup(t *testing.T) {
	content := make([]byte, 200*1024)
	for i := range content {
		content[i] = byte(i % 251)
	}
	src := &fakeSource{files: map[string][]byte{"doc:1": content}}
	eng, st, root := setup(t, src, nil)
	runEngine(t, eng)

	task, err := eng.Enqueue(enqueueReq(-1001, 10, "doc:1", "clip.mp4", int64(len(content))))
	if err != nil {
		t.Fatal(err)
	}
	done := waitStatus(t, st, task.ID, store.StatusCompleted)
	wantPath := filepath.Join(root, "频道A", "视频", "clip.mp4")
	if done.SavePath != wantPath {
		t.Fatalf("save path %q want %q", done.SavePath, wantPath)
	}
	got, err := os.ReadFile(wantPath)
	if err != nil || len(got) != len(content) || got[12345] != content[12345] {
		t.Fatalf("file content mismatch err=%v len=%d", err, len(got))
	}
	if _, err := os.Stat(wantPath + ".part"); !os.IsNotExist(err) {
		t.Fatal(".part left behind")
	}
	// Dedup: same file again -> no re-download; the existing completed
	// record is returned instead of flooding history with skip rows.
	again, err := eng.Enqueue(enqueueReq(-1001, 10, "doc:1", "clip.mp4", int64(len(content))))
	if err != nil {
		t.Fatal(err)
	}
	if again.ID != task.ID || again.Status != store.StatusCompleted {
		t.Fatalf("dedup returned %+v", again)
	}
	// A file known only via the dedup table (e.g. imported
	// downloaded.json) gets a visible skipped record.
	if err := st.DedupAdd(-1001, 99, "doc:imported", "/old/path.mp4", 1); err != nil {
		t.Fatal(err)
	}
	skipped, err := eng.Enqueue(enqueueReq(-1001, 99, "doc:imported", "old.mp4", 1))
	if err != nil {
		t.Fatal(err)
	}
	if skipped.Status != store.StatusSkipped {
		t.Fatalf("imported dedup status %q", skipped.Status)
	}
}

func TestResumeFromPart(t *testing.T) {
	content := make([]byte, 150*1024)
	for i := range content {
		content[i] = byte(i % 97)
	}
	src := &fakeSource{files: map[string][]byte{"doc:2": content}}
	eng, st, root := setup(t, src, nil)

	// Pre-create a partial .part with one full 64KiB chunk + torn tail,
	// and a queued task pointing at it (simulating a crash).
	dir := filepath.Join(root, "频道A", "视频")
	if err := os.MkdirAll(dir, 0755); err != nil {
		t.Fatal(err)
	}
	final := filepath.Join(dir, "resume.mp4")
	part := append(append([]byte{}, content[:64*1024]...), []byte("TORN")...)
	if err := os.WriteFile(final+".part", part, 0644); err != nil {
		t.Fatal(err)
	}
	task, err := st.CreateTask(store.Task{
		ChatID: -1001, MessageID: 11, FileKey: "doc:2", SourceTitle: "频道A",
		FileName: "resume.mp4", MediaType: "video", Size: int64(len(content)),
		Downloaded: 64 * 1024, Status: store.StatusQueued,
		SavePath: final, PartPath: final + ".part", Origin: "user", PeerType: "channel",
	})
	if err != nil {
		t.Fatal(err)
	}
	runEngine(t, eng)
	waitStatus(t, st, task.ID, store.StatusCompleted)
	got, _ := os.ReadFile(final)
	if len(got) != len(content) {
		t.Fatalf("len %d want %d", len(got), len(content))
	}
	for i := range content {
		if got[i] != content[i] {
			t.Fatalf("byte %d mismatch", i)
		}
	}
}

func TestConcurrencyLimitAndRuntimeAdjust(t *testing.T) {
	files := map[string][]byte{}
	for i := 0; i < 8; i++ {
		files[fmt.Sprintf("doc:%d", i)] = make([]byte, 64*1024)
	}
	src := &fakeSource{files: files, delay: 60 * time.Millisecond}
	eng, st, _ := setup(t, src, func(s *store.Settings) { s.MaxConcurrent = 2 })
	runEngine(t, eng)
	var ids []int64
	for i := 0; i < 8; i++ {
		task, err := eng.Enqueue(enqueueReq(-1001, 100+i, fmt.Sprintf("doc:%d", i), fmt.Sprintf("f%d.mp4", i), 64*1024))
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, task.ID)
	}
	// Raise concurrency at runtime; scheduler must pick it up.
	time.Sleep(80 * time.Millisecond)
	settings := eng.Settings()
	settings.MaxConcurrent = 6
	eng.ApplySettings(settings)
	for _, id := range ids {
		waitStatus(t, st, id, store.StatusCompleted)
	}
	src.mu.Lock()
	maxSeen := src.maxSeen
	src.mu.Unlock()
	if maxSeen > 6 {
		t.Fatalf("concurrency exceeded limit: %d", maxSeen)
	}
	if maxSeen < 3 {
		t.Fatalf("runtime concurrency increase not effective, maxSeen=%d", maxSeen)
	}
}

func TestPauseResumeCancelRetryPrioritize(t *testing.T) {
	content := make([]byte, 512*1024)
	src := &fakeSource{
		files:     map[string][]byte{"doc:p": content, "doc:f": content, "doc:s": content, "doc:q": content},
		delay:     40 * time.Millisecond,
		failFirst: map[string]bool{"doc:f": true},
	}
	eng, st, _ := setup(t, src, func(s *store.Settings) { s.MaxConcurrent = 1 })
	runEngine(t, eng)

	task, err := eng.Enqueue(enqueueReq(-1001, 20, "doc:p", "p.mp4", int64(len(content))))
	if err != nil {
		t.Fatal(err)
	}
	waitStatus(t, st, task.ID, store.StatusDownloading)
	if err := eng.Pause(task.ID); err != nil {
		t.Fatal(err)
	}
	paused := waitStatus(t, st, task.ID, store.StatusPaused)
	if paused.Downloaded >= int64(len(content)) {
		t.Fatal("pause happened after completion; test timing issue")
	}
	if err := eng.Resume(task.ID); err != nil {
		t.Fatal(err)
	}
	waitStatus(t, st, task.ID, store.StatusCompleted)

	// Failure then retry (resume).
	failTask, err := eng.Enqueue(enqueueReq(-1001, 21, "doc:f", "f.mp4", int64(len(content))))
	if err != nil {
		t.Fatal(err)
	}
	waitStatus(t, st, failTask.ID, store.StatusFailed)
	if err := eng.Retry(failTask.ID); err != nil {
		t.Fatal(err)
	}
	waitStatus(t, st, failTask.ID, store.StatusCompleted)

	// Cancel a queued task behind a running one, then prioritize another.
	slow, _ := eng.Enqueue(enqueueReq(-1001, 22, "doc:s", "slow.mp4", int64(len(content))))
	queued, _ := eng.Enqueue(enqueueReq(-1001, 23, "doc:q", "q.mp4", int64(len(content))))
	// doc:p/doc:f dedup is per message, so these are distinct tasks.
	if err := eng.Prioritize(queued.ID); err != nil {
		t.Fatal(err)
	}
	q, _ := st.GetTask(queued.ID)
	s2, _ := st.GetTask(slow.ID)
	if q.Priority <= s2.Priority {
		t.Fatalf("priority not raised: q=%d slow=%d", q.Priority, s2.Priority)
	}
	if err := eng.Cancel(queued.ID); err != nil {
		t.Fatal(err)
	}
	waitStatus(t, st, queued.ID, store.StatusCanceled)
	waitStatus(t, st, slow.ID, store.StatusCompleted)
}

func TestSizeLimitAndTypeFilterSkip(t *testing.T) {
	src := &fakeSource{files: map[string][]byte{}}
	eng, _, _ := setup(t, src, func(s *store.Settings) {
		s.MaxFileMB = 1
		s.DownloadTypes = []string{"video"}
	})
	big, err := eng.Enqueue(enqueueReq(-1001, 30, "doc:big", "big.mp4", 5<<20))
	if err != nil {
		t.Fatal(err)
	}
	if big.Status != store.StatusSkipped {
		t.Fatalf("size limit status %q", big.Status)
	}
	req := enqueueReq(-1001, 31, "doc:pic", "pic.jpg", 1024)
	req.MediaType = "photo"
	pic, err := eng.Enqueue(req)
	if err != nil {
		t.Fatal(err)
	}
	if pic.Status != store.StatusSkipped {
		t.Fatalf("type filter status %q", pic.Status)
	}
}

type deadSource struct {
	calls int
	mu    sync.Mutex
}

func (d *deadSource) Fetch(ctx context.Context, task *store.Task, offset int64, limit int) ([]byte, error) {
	d.mu.Lock()
	d.calls++
	d.mu.Unlock()
	return nil, fmt.Errorf("waitSession: connection dead")
}

func TestConnDeadBreakerAndNoReenqueue(t *testing.T) {
	src := &deadSource{}
	eng, st, _ := setup(t, src, func(s *store.Settings) { s.MaxConcurrent = 4 })
	runEngine(t, eng)
	var ids []int64
	for i := 0; i < 4; i++ {
		task, err := eng.Enqueue(enqueueReq(-1001, 100+i, fmt.Sprintf("doc:d%d", i), fmt.Sprintf("d%d.mp4", i), 1024))
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, task.ID)
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) && !eng.Health().BreakerOpen {
		time.Sleep(50 * time.Millisecond)
	}
	if !eng.Health().BreakerOpen {
		t.Fatal("breaker did not open")
	}
	stats, _ := st.Stats()
	if stats.Failed != 0 {
		t.Fatalf("conn-dead counted as failures: %d", stats.Failed)
	}
	// Terminal tasks are not re-enqueued by a back-scan.
	_ = st.SetTaskStatus(ids[0], store.StatusFailed, "x")
	again, err := eng.Enqueue(enqueueReq(-1001, 100, "doc:d0", "d0.mp4", 1024))
	if err != nil {
		t.Fatal(err)
	}
	if again.ID != ids[0] || again.Status != store.StatusFailed {
		t.Fatalf("failed task re-enqueued: %+v", again)
	}
	// Explicit forward (Force) revives it.
	req := enqueueReq(-1001, 100, "doc:d0", "d0.mp4", 1024)
	req.Force = true
	revived, _ := eng.Enqueue(req)
	if revived.ID != ids[0] || revived.Status != store.StatusQueued {
		t.Fatalf("force revive failed: %+v", revived)
	}
}

type notReadySource struct {
	mu    sync.Mutex
	ready bool
	calls int
}

func (n *notReadySource) Ready() bool { n.mu.Lock(); defer n.mu.Unlock(); return n.ready }
func (n *notReadySource) Fetch(ctx context.Context, task *store.Task, offset int64, limit int) ([]byte, error) {
	n.mu.Lock()
	n.calls++
	n.mu.Unlock()
	return nil, ErrSourceNotReady
}

// While clients reconnect, queued tasks must wait: no Fetch, no attempts
// burned, no breaker, no failures. Conn-dead cycles also must not
// consume the per-file attempt budget.
func TestNotReadyGateAndAttemptsPreserved(t *testing.T) {
	src := &notReadySource{}
	eng, st, _ := setup(t, src, func(s *store.Settings) { s.MaxConcurrent = 4 })
	runEngine(t, eng)
	task, err := eng.Enqueue(enqueueReq(-1001, 200, "doc:nr", "nr.mp4", 1024))
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(600 * time.Millisecond)
	got, _ := st.GetTask(task.ID)
	if got.Status != store.StatusQueued || got.Attempts != 0 {
		t.Fatalf("not-ready task touched: status=%q attempts=%d", got.Status, got.Attempts)
	}
	src.mu.Lock()
	calls := src.calls
	src.mu.Unlock()
	if calls != 0 {
		t.Fatalf("Fetch called %d times while not ready", calls)
	}
	if eng.Health().BreakerOpen {
		t.Fatal("breaker opened while merely not ready")
	}
	// RequeueWithoutAttempt undoes the download-start increment.
	_ = st.SetTaskStatus(task.ID, store.StatusDownloading, "")
	_ = st.RequeueWithoutAttempt(task.ID, "x")
	got, _ = st.GetTask(task.ID)
	if got.Status != store.StatusQueued || got.Attempts != 0 {
		t.Fatalf("requeue kept attempt: status=%q attempts=%d", got.Status, got.Attempts)
	}
	// ResetBreaker clears immediately.
	eng.mu.Lock()
	eng.breakerUntil = time.Now().Add(time.Minute)
	eng.consecDead = 9
	eng.mu.Unlock()
	eng.ResetBreaker()
	if eng.Health().BreakerOpen || eng.Health().ConsecDead != 0 {
		t.Fatal("ResetBreaker did not clear")
	}
}

func TestParseFloodWait(t *testing.T) {
	d, ok := ParseFloodWait(errors.New("rpc error code 420: FLOOD_WAIT (3189)"))
	if !ok || d != 3189*time.Second {
		t.Fatalf("got %v %v", d, ok)
	}
	if _, ok := ParseFloodWait(errors.New("boom")); ok {
		t.Fatal("false positive")
	}
}

func TestBatchActions(t *testing.T) {
	e, st, _ := setup(t, &fakeSource{}, nil)
	var ids []int64
	for i := 0; i < 3; i++ {
		task, err := e.Enqueue(EnqueueRequest{ChatID: 1, MessageID: i + 1, FileKey: "f" + string(rune(48+i)), SourceTitle: "s", OrigName: "a.mp4", MediaType: "video", Size: 10})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, task.ID)
	}
	if ok, fail := e.Batch("pause", ids); ok != 3 || fail != 0 {
		t.Fatalf("pause %d/%d", ok, fail)
	}
	if ok, fail := e.Batch("start", ids); ok != 3 || fail != 0 {
		t.Fatalf("start %d/%d", ok, fail)
	}
	if ok, fail := e.Batch("cancel", ids); ok != 3 || fail != 0 {
		t.Fatalf("cancel %d/%d", ok, fail)
	}
	if ok, fail := e.Batch("retry", ids); ok != 3 || fail != 0 {
		t.Fatalf("retry %d/%d", ok, fail)
	}
	_ = st
}

// limitRecordingSource fails like Telegram (LIMIT_INVALID) when limit
// is not a multiple of 1KB, and records every requested limit.
type limitRecordingSource struct {
	content []byte
	limits  []int
	mu      sync.Mutex
}

func (s *limitRecordingSource) Fetch(ctx context.Context, task *store.Task, offset int64, limit int) ([]byte, error) {
	s.mu.Lock()
	s.limits = append(s.limits, limit)
	s.mu.Unlock()
	if limit%1024 != 0 {
		return nil, fmt.Errorf("rpc error code 400: LIMIT_INVALID")
	}
	if offset >= int64(len(s.content)) {
		return nil, io.EOF
	}
	end := offset + int64(limit)
	if end > int64(len(s.content)) {
		end = int64(len(s.content))
	}
	return s.content[offset:end], nil
}

// Regression: files whose size is not a part multiple failed at
// 85-97% because the tail limit was shrunk to the remaining bytes.
func TestDownloadTailPartKeepsFullLimit(t *testing.T) {
	// 2.6MB-ish size with a non-1KB-multiple tail, chunk 64KB in setup.
	content := make([]byte, 2705678)
	for i := range content {
		content[i] = byte(i % 253)
	}
	src := &limitRecordingSource{content: content}
	eng, st, root := setup(t, src, nil)
	runEngine(t, eng)
	task, err := eng.Enqueue(enqueueReq(-1001, 11, "doc:tail", "tail.mp4", int64(len(content))))
	if err != nil {
		t.Fatal(err)
	}
	done := waitStatus(t, st, task.ID, store.StatusCompleted)
	got, err := os.ReadFile(done.SavePath)
	if err != nil || len(got) != len(content) {
		t.Fatalf("tail file mismatch err=%v len=%d want %d (root %s)", err, len(got), len(content), root)
	}
	src.mu.Lock()
	defer src.mu.Unlock()
	for _, l := range src.limits {
		if l != 64*1024 {
			t.Fatalf("requested limit %d, want full part %d for every part incl. tail", l, 64*1024)
		}
	}
}

type engineClosedSource struct{}

func (engineClosedSource) Fetch(ctx context.Context, task *store.Task, offset int64, limit int) ([]byte, error) {
	return nil, fmt.Errorf("invoke pool: rpcDoRequest: engine was closed")
}

// Regression (0.1.27): "engine was closed" (pool retired under concurrent
// downloads) and "waitSession: connection dead" on manually retried old
// tasks (attempts already >= maxAutoAttempts) must requeue, never fail.
func TestEngineClosedConnDeadNeverFails(t *testing.T) {
	for _, msg := range []string{
		"invoke pool: rpcDoRequest: engine was closed",
		"invoke pool: rpcDoRequest: waitSession: connection dead",
	} {
		if !IsConnDeadError(errors.New(msg)) {
			t.Fatalf("not classified conn-dead: %s", msg)
		}
	}
	src := engineClosedSource{}
	eng, st, _ := setup(t, src, func(s *store.Settings) { s.MaxConcurrent = 2 })
	task, err := eng.Enqueue(enqueueReq(-1001, 300, "doc:ec", "ec.mp4", 1024))
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 6; i++ { // simulate old task retried many times
		_ = st.SetTaskStatus(task.ID, store.StatusDownloading, "")
	}
	_ = st.SetTaskStatus(task.ID, store.StatusQueued, "")
	runEngine(t, eng)
	time.Sleep(1500 * time.Millisecond)
	got, _ := st.GetTask(task.ID)
	if got.Status == store.StatusFailed {
		t.Fatalf("conn-dead counted as failure: %+v", got)
	}
	stats, _ := st.Stats()
	if stats.Failed != 0 {
		t.Fatalf("failed=%d", stats.Failed)
	}
	// Manual retry resets the attempt budget.
	_ = st.SetTaskStatus(task.ID, store.StatusFailed, "x")
	if err := eng.Retry(task.ID); err != nil {
		t.Fatal(err)
	}
	got, _ = st.GetTask(task.ID)
	if got.Attempts != 0 || got.Status != store.StatusQueued {
		t.Fatalf("retry did not reset: %+v", got)
	}
}

// Regression 0.1.33: a task requeued with "等待账号连接恢复" kept showing
// that reason while downloading, because progress events re-sent the
// in-memory copy's stale Error even though StartQueued cleared it in DB.
func TestDownloadingEventClearsQueuedReason(t *testing.T) {
	content := make([]byte, 200*1024)
	src := &fakeSource{files: map[string][]byte{"doc:wait": content}, delay: 50 * time.Millisecond}
	eng, st, _ := setup(t, src, nil)
	task, err := eng.Enqueue(enqueueReq(-1001, 33, "doc:wait", "wait.mp4", int64(len(content))))
	if err != nil {
		t.Fatal(err)
	}
	if err := st.SetTaskStatus(task.ID, store.StatusQueued, "等待账号连接恢复"); err != nil {
		t.Fatal(err)
	}
	events, unsub := eng.Subscribe()
	defer unsub()
	runEngine(t, eng)
	deadline := time.After(10 * time.Second)
	for {
		select {
		case ev := <-events:
			if ev.Task != nil && ev.Task.ID == task.ID && ev.Task.Status == store.StatusDownloading {
				if ev.Task.Error != "" {
					t.Fatalf("downloading event carries stale error %q", ev.Task.Error)
				}
				waitStatus(t, st, task.ID, store.StatusCompleted)
				return
			}
		case <-deadline:
			t.Fatal("no downloading event")
		}
	}
}
