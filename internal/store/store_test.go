package store

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func openTemp(t *testing.T) *Store {
	t.Helper()
	st, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	return st
}

func TestSecretEncryptionRoundTrip(t *testing.T) {
	st := openTemp(t)
	const token = "123456:synthetic-bot-token-value"
	if err := st.SetSecret(SecretBotToken, token); err != nil {
		t.Fatal(err)
	}
	got, err := st.GetSecret(SecretBotToken)
	if err != nil || got != token {
		t.Fatalf("round trip got %q err %v", got, err)
	}
	// Ciphertext at rest must not contain the plaintext.
	raw, err := os.ReadFile(filepath.Join(st.Dir(), "tgporter.db"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), token) {
		t.Fatal("plaintext secret found in db file")
	}
	// Key file is 0600.
	fi, err := os.Stat(filepath.Join(st.Dir(), "secret.key"))
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode().Perm() != 0600 {
		t.Fatalf("secret.key perm %o", fi.Mode().Perm())
	}
	// Masking.
	if m := Mask(token); strings.Contains(m, "synthetic") || !strings.Contains(m, "•") {
		t.Fatalf("mask %q", m)
	}
	// Generic encrypt/decrypt + tamper detection.
	enc, err := st.EncryptString("hello")
	if err != nil {
		t.Fatal(err)
	}
	dec, err := st.DecryptString(enc)
	if err != nil || dec != "hello" {
		t.Fatalf("dec %q err %v", dec, err)
	}
	if _, err := st.DecryptString(enc[:len(enc)-4] + "AAAA"); err == nil {
		t.Fatal("tampered ciphertext decrypted")
	}
}

func TestSettingsDefaultsAndClamp(t *testing.T) {
	st := openTemp(t)
	s, err := st.GetSettings()
	if err != nil {
		t.Fatal(err)
	}
	if s.MaxConcurrent != 16 || s.FilenameTemplate != "{原名}" || s.ResumeScanLimit != 0 {
		t.Fatalf("defaults %+v", s)
	}
	s.MaxConcurrent = 999
	if err := st.SaveSettings(s); err != nil {
		t.Fatal(err)
	}
	s2, _ := st.GetSettings()
	if s2.MaxConcurrent != 32 {
		t.Fatalf("clamp got %d", s2.MaxConcurrent)
	}
	s2.MaxConcurrent = 0
	_ = st.SaveSettings(s2)
	s3, _ := st.GetSettings()
	if s3.MaxConcurrent != 1 {
		t.Fatalf("clamp low got %d", s3.MaxConcurrent)
	}
}

func TestDedup(t *testing.T) {
	st := openTemp(t)
	seen, _, err := st.DedupSeen(-100123, 45, "doc:9")
	if err != nil || seen {
		t.Fatalf("seen=%v err=%v", seen, err)
	}
	if err := st.DedupAdd(-100123, 45, "doc:9", "/dl/a.mp4", 100); err != nil {
		t.Fatal(err)
	}
	seen, path, _ := st.DedupSeen(-100123, 45, "doc:9")
	if !seen || path != "/dl/a.mp4" {
		t.Fatalf("seen=%v path=%q", seen, path)
	}
	// Different file in same message is not deduped by exact row.
	seen, _, _ = st.DedupSeen(-100123, 45, "doc:10")
	if seen {
		t.Fatal("different file marked seen")
	}
	// Message-level "*" row (from downloaded.json) matches any file.
	if err := st.DedupAdd(-100999, 7, "*", "", 0); err != nil {
		t.Fatal(err)
	}
	seen, _, _ = st.DedupSeen(-100999, 7, "doc:anything")
	if !seen {
		t.Fatal("wildcard dedup row did not match")
	}
	// Batch insert counts only new rows.
	n, err := st.DedupAddBatch([]DedupRow{
		{ChatID: -1, MessageID: 1, FileKey: "doc:1"},
		{ChatID: -1, MessageID: 1, FileKey: "doc:1"},
		{ChatID: -1, MessageID: 2, FileKey: "doc:2"},
	})
	if err != nil || n != 2 {
		t.Fatalf("batch n=%d err=%v", n, err)
	}
}

func TestNotifyChannelSecretMaskAndPreserve(t *testing.T) {
	st := openTemp(t)
	ch, err := st.UpsertNotifyChannel(NotifyChannel{
		Kind: "wecom", Name: "main", Enabled: true,
		Config: map[string]string{"webhook_url": "https://example.invalid/hook?key=synthetic"},
		Events: map[string]bool{"completed": true},
	})
	if err != nil {
		t.Fatal(err)
	}
	masked := MaskChannelConfig(ch.Kind, ch.Config)
	if strings.Contains(masked["webhook_url"], "synthetic") {
		t.Fatalf("masked leaks: %q", masked["webhook_url"])
	}
	// Saving back the masked value must keep the real secret.
	ch.Config = masked
	ch.Enabled = false
	saved, err := st.UpsertNotifyChannel(*ch)
	if err != nil {
		t.Fatal(err)
	}
	if saved.Config["webhook_url"] != "https://example.invalid/hook?key=synthetic" {
		t.Fatalf("secret not preserved: %q", saved.Config["webhook_url"])
	}
	if saved.Enabled {
		t.Fatal("enabled flag not updated")
	}
}

func TestDiscussionDefaultOnAndMapping(t *testing.T) {
	st := openTemp(t)
	src, err := st.UpsertSource(Source{ChatID: -100111, PeerType: "channel", Title: "频道A", Enabled: true}, false)
	if err != nil {
		t.Fatal(err)
	}
	if !src.ListenDiscussion {
		t.Fatal("new source should default listen_discussion on")
	}
	st.SetDiscussion(src.ID, -100222, 42, "频道A讨论群")
	parent, err := st.GetSourceByDiscussion(-100222)
	if err != nil || parent == nil || parent.Title != "频道A" || parent.DiscussionAccessHash != 42 {
		t.Fatalf("mapping got %+v err %v", parent, err)
	}
	// Turning the switch off removes the mapping.
	parent.ListenDiscussion = false
	if _, err := st.UpdateSource(parent.ID, *parent); err != nil {
		t.Fatal(err)
	}
	parent, _ = st.GetSourceByDiscussion(-100222)
	if parent != nil {
		t.Fatalf("switch off should unmap, got %+v", parent)
	}
}

func TestSourceKindPersistAndPreserve(t *testing.T) {
	st := openTemp(t)
	src, err := st.UpsertSource(Source{ChatID: -100333, PeerType: "channel", Kind: "supergroup", Title: "超级群", Enabled: true}, false)
	if err != nil || src.Kind != "supergroup" {
		t.Fatalf("kind not persisted: %+v err %v", src, err)
	}
	// Later upsert without kind (legacy path) must not clear it.
	src, err = st.UpsertSource(Source{ChatID: -100333, PeerType: "channel", Title: "超级群", Enabled: true}, false)
	if err != nil || src.Kind != "supergroup" {
		t.Fatalf("kind cleared by empty upsert: %+v err %v", src, err)
	}
}

func TestUpgradeKeepsResumePositionAndRetryBudget(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	task, err := st.CreateTask(Task{FileName: "video.mp4", FileKey: "doc:10", Downloaded: 3 << 30, Size: 4 << 30, Status: StatusQueued})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.SetTaskStatus(task.ID, StatusDownloading, ""); err != nil {
		t.Fatal(err)
	}
	// Reopen a pre-upgrade schema after an interrupted download.
	if _, err := st.db.Exec("ALTER TABLE tasks DROP COLUMN retry_at"); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st, err = Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if n, err := st.ResetInterrupted(); err != nil || n != 1 {
		t.Fatalf("reset %d %v", n, err)
	}
	queued, err := st.NextQueued(1)
	if err != nil || len(queued) != 1 || queued[0].ID != task.ID || queued[0].Attempts != 0 || queued[0].Downloaded != task.Downloaded {
		t.Fatalf("queued=%+v err=%v", queued, err)
	}
	// A scheduler result fetched before a pause may not override it.
	if err := st.SetTaskStatus(task.ID, StatusPaused, ""); err != nil {
		t.Fatal(err)
	}
	if started, err := st.StartQueued(task.ID); started || err != nil {
		t.Fatalf("start paused task %v %v", started, err)
	}
}

func TestDeleteAndRetryHaveOneWinner(t *testing.T) {
	st := openTemp(t)
	for i := 0; i < 20; i++ {
		task, err := st.CreateTask(Task{Status: StatusFailed})
		if err != nil {
			t.Fatal(err)
		}
		start := make(chan struct{})
		retry := make(chan error, 1)
		go func() { <-start; retry <- st.ResumeTask(task.ID) }()
		close(start)
		n, err := st.DeleteHistory([]int64{task.ID})
		retryErr := <-retry
		if err != nil {
			t.Fatal(err)
		}
		got, err := st.GetTask(task.ID)
		if err != nil {
			t.Fatal(err)
		}
		if retryErr == nil {
			if n != 0 || got == nil || got.Status != StatusQueued {
				t.Fatal("lost a resumed task")
			}
		} else if n != 1 || got != nil {
			t.Fatal("delete did not win")
		}
	}
}

func TestSavedSourceKeepsSettingsSeparateFromBot(t *testing.T) {
	st := openTemp(t)
	src := Source{ChatID: 42, PeerType: "self", Title: "ignored", AccessHash: 99, Username: "ignored",
		Enabled: true, ListenDiscussion: true, SaveDir: "downloads", Types: []string{"photo"}, MaxFileMB: 25}
	got, err := st.UpsertSource(src, true)
	if err != nil || got.Kind != "saved" || got.PeerType != "self" || got.Title != "我的收藏" ||
		got.ListenDiscussion || got.AccessHash != 0 || got.Username != "" || !got.Enabled ||
		got.SaveDir != "downloads" || len(got.Types) != 1 || got.Types[0] != "photo" || got.MaxFileMB != 25 {
		t.Fatalf("saved source: %+v, %v", got, err)
	}
	for _, peer := range []string{"self", "channel", "user"} {
		if _, err := st.UpsertSource(Source{ChatID: 42, PeerType: peer}, true); err == nil {
			t.Fatalf("allowed overwrite by %q", peer)
		}
	}
	for i, kind := range []string{"saved", "bot"} {
		if _, err := st.CreateTask(Task{ChatID: 42, SourceKind: kind, MessageID: i + 1, Status: StatusCompleted}); err != nil {
			t.Fatal(err)
		}
	}
	all, err := st.ListSources()
	if err != nil || len(all) != 1 || all[0].TotalCount != 1 {
		t.Fatalf("Bot DM included in saved count: %+v %v", all, err)
	}
}
