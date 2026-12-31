package api

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/steven754/TgPorter/internal/engine"
	"github.com/steven754/TgPorter/internal/notify"
	"github.com/steven754/TgPorter/internal/store"
	"github.com/steven754/TgPorter/internal/tgclient"
)

func TestSafeJoin(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "频道A", "视频"), 0755); err != nil {
		t.Fatal(err)
	}
	// Normal paths.
	got, err := SafeJoin(root, "频道A/视频/a.mp4")
	if err != nil || got != filepath.Join(root, "频道A", "视频", "a.mp4") {
		t.Fatalf("got %q err %v", got, err)
	}
	if got, err := SafeJoin(root, ""); err != nil || got != root {
		t.Fatalf("root got %q err %v", got, err)
	}
	// Traversal attempts must stay inside root (collapsed) or error.
	for _, rel := range []string{"../etc/passwd", "../../etc/passwd", "频道A/../../etc/passwd", "/etc/passwd"} {
		got, err := SafeJoin(root, rel)
		if err == nil && got != root && !strings.HasPrefix(got, root+string(os.PathSeparator)) {
			t.Fatalf("escape via %q -> %q", rel, got)
		}
	}
	// Symlink escape must be rejected.
	outside := t.TempDir()
	if err := os.WriteFile(filepath.Join(outside, "secret.txt"), []byte("x"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(root, "link")); err != nil {
		t.Skipf("symlink unsupported: %v", err)
	}
	if _, err := SafeJoin(root, "link/secret.txt"); err == nil {
		t.Fatal("symlink escape allowed")
	}
}

func newTestServer(t *testing.T) (*Server, string) {
	t.Helper()
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "data"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	settings := store.DefaultSettings()
	settings.DownloadDir = filepath.Join(dir, "downloads")
	if err := os.MkdirAll(settings.DownloadDir, 0755); err != nil {
		t.Fatal(err)
	}
	_ = st.SaveSettings(settings)
	logf := func(string, string, string, ...any) {}
	eng := engine.New(st, nil, logf, nil)
	eng.ApplySettings(settings)
	mgr := tgclient.New(st, tgclient.Hooks{Enqueue: eng.Enqueue}, logf, nil)
	ntf := notify.New(st, nil, func() string { return "" }, logf)
	return &Server{St: st, Engine: eng, Manager: mgr, Notify: ntf, Logf: logf}, settings.DownloadDir
}

func TestLibraryBrowsePreviewDeleteTrash(t *testing.T) {
	srv, root := newTestServer(t)
	handler := srv.Handler()
	dir := filepath.Join(root, "频道A", "视频")
	if err := os.MkdirAll(dir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "a.mp4"), []byte("fake-video"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "b.mp4.part"), []byte("partial"), 0644); err != nil {
		t.Fatal(err)
	}
	// List: .part hidden.
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest("GET", "/api/library?path="+filepath.ToSlash("频道A/视频"), nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "a.mp4") ||
		strings.Contains(rec.Body.String(), "b.mp4.part") {
		t.Fatalf("list code=%d body=%s", rec.Code, rec.Body.String())
	}
	// Preview with Range.
	req := httptest.NewRequest("GET", "/api/library/file?path=频道A/视频/a.mp4", nil)
	req.Header.Set("Range", "bytes=0-3")
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusPartialContent || rec.Body.String() != "fake" {
		t.Fatalf("range code=%d body=%q", rec.Code, rec.Body.String())
	}
	// Traversal via API must not serve outside files.
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest("GET", "/api/library/file?path=../../../etc/hostname", nil))
	if rec.Code == http.StatusOK {
		t.Fatalf("traversal served file: %s", rec.Body.String())
	}
	// Delete -> recycle bin.
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest("POST", "/api/library/delete",
		strings.NewReader(`{"path":"频道A/视频/a.mp4"}`)))
	if rec.Code != http.StatusOK {
		t.Fatalf("delete code=%d body=%s", rec.Code, rec.Body.String())
	}
	if _, err := os.Stat(filepath.Join(dir, "a.mp4")); !os.IsNotExist(err) {
		t.Fatal("file still in place after delete")
	}
	found := false
	_ = filepath.Walk(filepath.Join(root, ".trash"), func(p string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() && info.Name() == "a.mp4" {
			found = true
		}
		return nil
	})
	if !found {
		t.Fatal("deleted file not in recycle bin")
	}
}

func TestSettingsMaskedSecrets(t *testing.T) {
	srv, _ := newTestServer(t)
	_ = srv.St.SetSecret(store.SecretBotToken, "999:synthetic-token")
	handler := srv.Handler()
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest("GET", "/api/settings", nil))
	body := rec.Body.String()
	if strings.Contains(body, "synthetic-token") {
		t.Fatalf("settings leak token: %s", body)
	}
	if !strings.Contains(body, "bot_token_masked") {
		t.Fatalf("no masked field: %s", body)
	}
	// Overview + health smoke.
	for _, path := range []string{"/api/health", "/api/overview", "/api/tasks", "/api/sources", "/api/logs", "/api/notifications", "/api/notify-channels", "/api/wizard/state"} {
		rec = httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest("GET", path, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("%s code=%d body=%s", path, rec.Code, rec.Body.String())
		}
	}
}
