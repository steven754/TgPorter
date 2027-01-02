// Package store persists all TgPorter state in a single SQLite database
// (modernc.org/sqlite, pure Go, no CGO). Secrets are AES-GCM encrypted with a
// key file stored next to the database with 0600 permissions.
package store

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	_ "modernc.org/sqlite"
)

// Settings is the full user-visible configuration. Everything here is
// editable from the UI; nothing requires editing files or env vars.
type Settings struct {
	APIID            int64    `json:"api_id"`
	DownloadDir      string   `json:"download_dir"`
	MaxConcurrent    int      `json:"max_concurrent"`    // 1-32, default 16, runtime adjustable
	MaxFileMB        int64    `json:"max_file_mb"`       // 0 = unlimited
	ResumeScanLimit  int      `json:"resume_scan_limit"` // history back-scan per source on start
	GroupBySource    bool     `json:"group_by_source"`
	GroupByType      bool     `json:"group_by_type"`
	SkipDuplicate    bool     `json:"skip_duplicate"`
	FilenameTemplate string   `json:"filename_template"`            // default "{原名}" (original name)
	AllowedUsers     []int64  `json:"allowed_users"`                // bot command whitelist (TG user IDs)
	AllowedUserNames []string `json:"allowed_user_names,omitempty"` // whitelist @usernames (frontend may enter names)
	NotifyUserID     int64    `json:"notify_user_id"`               // TG user notified via bot
	NotifyUser       string   `json:"notify_user,omitempty"`        // as entered in UI (@name or numeric ID)
	// Internal notification-center preferences (nil = enabled, all events).
	InternalNotifyEnabled *bool           `json:"internal_notify_enabled,omitempty"`
	InternalNotifyEvents  map[string]bool `json:"internal_notify_events,omitempty"` // completed|failed|session_invalid
	ProxyURL              string          `json:"proxy_url"`                        // http:// or socks5:// (password stored encrypted separately if present in URL it is kept here; prefer ProxyUser/ProxyPass)
	ProxyUser             string          `json:"proxy_user"`
	AutoAddSources        bool            `json:"auto_add_sources"` // auto-register channels the user account sees updates from
	DownloadTypes         []string        `json:"download_types"`   // global type filter: video/photo/audio/document/voice/animation/sticker; empty = all
	BotUsername           string          `json:"bot_username"`
	UserPhone             string          `json:"user_phone"`
	OwnerUserID           int64           `json:"owner_user_id,omitempty"`      // logged-in user account ID (default bot whitelist / notify target)
	ScanDefaultFixed      bool            `json:"scan_default_fixed,omitempty"` // 0.1.1: old default back-scan 500 reset once
	MigrationPending      bool            `json:"migration_pending"`            // imported session not yet activated (old container still running)
	ChunkSizeKB           int             `json:"chunk_size_kb"`                // download part size, default 512
	PartThreads           int             `json:"part_threads"`                 // reserved: read-ahead is automatic, see README
}

func DefaultSettings() Settings {
	return Settings{
		MaxConcurrent:    16,
		MaxFileMB:        0,
		ResumeScanLimit:  0, // default: only new messages; history back-scan is opt-in
		GroupBySource:    true,
		GroupByType:      true,
		SkipDuplicate:    true,
		FilenameTemplate: "{原名}",
		AutoAddSources:   true,
		ChunkSizeKB:      512,
		PartThreads:      1,
	}
}

// Normalize clamps values into supported ranges.
func (s *Settings) Normalize() {
	if s.MaxConcurrent < 1 {
		s.MaxConcurrent = 1
	}
	if s.MaxConcurrent > 32 {
		s.MaxConcurrent = 32
	}
	if s.ResumeScanLimit < 0 {
		s.ResumeScanLimit = 0
	}
	if s.ResumeScanLimit > 100000 {
		s.ResumeScanLimit = 100000
	}
	if s.MaxFileMB < 0 {
		s.MaxFileMB = 0
	}
	if strings.TrimSpace(s.FilenameTemplate) == "" {
		s.FilenameTemplate = "{原名}"
	}
	if s.ChunkSizeKB < 64 {
		s.ChunkSizeKB = 64
	}
	if s.ChunkSizeKB > 1024 {
		s.ChunkSizeKB = 1024
	}
	// Telegram requires part limit to be a multiple of 1024 and <= 1MiB;
	// use power-of-two friendly sizes only.
	switch {
	case s.ChunkSizeKB >= 1024:
		s.ChunkSizeKB = 1024
	case s.ChunkSizeKB >= 512:
		s.ChunkSizeKB = 512
	case s.ChunkSizeKB >= 256:
		s.ChunkSizeKB = 256
	case s.ChunkSizeKB >= 128:
		s.ChunkSizeKB = 128
	default:
		s.ChunkSizeKB = 64
	}
	if s.AllowedUsers == nil {
		s.AllowedUsers = []int64{}
	}
	if s.DownloadTypes == nil {
		s.DownloadTypes = []string{}
	}
}

// Source is a listened channel/group/user.
type Source struct {
	ID                   int64    `json:"id"`
	ChatID               int64    `json:"chat_id"`
	PeerType             string   `json:"peer_type"`      // channel|chat|user|self
	Kind                 string   `json:"kind,omitempty"` // channel|supergroup|group|discussion|saved|"" unknown (legacy)
	AccessHash           int64    `json:"access_hash"`
	Username             string   `json:"username"`
	Title                string   `json:"title"`
	Enabled              bool     `json:"enabled"`
	SaveDir              string   `json:"save_dir"`    // relative subdir under download root, empty = default grouping
	Types                []string `json:"types"`       // empty = inherit global
	MaxFileMB            int64    `json:"max_file_mb"` // 0 = inherit global
	CreatedAt            int64    `json:"created_at"`
	UpdatedAt            int64    `json:"updated_at"`
	LastScanAt           int64    `json:"last_scan_at"`
	ListenDiscussion     bool     `json:"listen_discussion"`
	DiscussionChatID     int64    `json:"discussion_chat_id,omitempty"`
	DiscussionAccessHash int64    `json:"-"`
	DiscussionTitle      string   `json:"discussion_title,omitempty"`
	TodayCount           int      `json:"today_count,omitempty"`
	TotalCount           int      `json:"total_count,omitempty"`
}

// Task statuses.
const (
	StatusQueued      = "queued"
	StatusDownloading = "downloading"
	StatusPaused      = "paused"
	StatusCompleted   = "completed"
	StatusFailed      = "failed"
	StatusCanceled    = "canceled"
	StatusSkipped     = "skipped" // dedup / filter / size-limit skip, kept for history
)

// Task is one media download.
type Task struct {
	ID            int64  `json:"id"`
	ChatID        int64  `json:"chat_id"`
	MessageID     int    `json:"message_id"`
	FileKey       string `json:"file_key"` // unique per file: doc:<id> or photo:<id>
	SourceTitle   string `json:"source_title"`
	FileName      string `json:"file_name"`
	MediaType     string `json:"media_type"` // video|photo|audio|document|voice|animation|sticker
	MimeType      string `json:"mime_type"`
	Size          int64  `json:"size"`
	Downloaded    int64  `json:"downloaded"`
	Status        string `json:"status"`
	Priority      int    `json:"priority"`
	SavePath      string `json:"save_path"`
	PartPath      string `json:"-"`
	Error         string `json:"error,omitempty"`
	Attempts      int    `json:"attempts"`
	Origin        string `json:"origin"`      // user|bot
	SourceKind    string `json:"source_kind"` // bot|channel|discussion|saved
	PeerType      string `json:"peer_type"`
	AccessHash    int64  `json:"-"`
	DocID         int64  `json:"-"`
	DocAccessHash int64  `json:"-"`
	FileRef       []byte `json:"-"`
	DCID          int    `json:"-"`
	ThumbSize     string `json:"-"` // photo size type for InputPhotoFileLocation
	// Refresh locator: where to refetch the original message when the
	// file_reference expires. Differs from ChatID/MessageID for Bot
	// forwards (ChatID=origin channel, refresh=Bot DM message).
	RefreshOrigin     string `json:"-"`
	RefreshPeerType   string `json:"-"`
	RefreshChatID     int64  `json:"-"`
	RefreshAccessHash int64  `json:"-"`
	RefreshMessageID  int    `json:"-"`
	CreatedAt         int64  `json:"created_at"`
	StartedAt         int64  `json:"started_at"`
	FinishedAt        int64  `json:"finished_at"`
	// Runtime-only progress fields filled by the engine.
	SpeedBps   float64 `json:"speed_bps,omitempty"`
	ETASeconds int64   `json:"eta_seconds,omitempty"`
	Percent    float64 `json:"percent"`
}

// Notification is an in-app notification-center entry.
type Notification struct {
	ID        int64  `json:"id"`
	Event     string `json:"event"` // completed|failed|session_invalid|system
	Title     string `json:"title"`
	Body      string `json:"body"`
	Read      bool   `json:"read"`
	CreatedAt int64  `json:"created_at"`
}

// NotifyChannel is one external notification channel. Config holds
// channel-specific fields; secret fields inside are encrypted at rest.
type NotifyChannel struct {
	ID        int64             `json:"id"`
	Kind      string            `json:"kind"` // wecom|dingtalk|feishu|webhook|email|bark|serverchan|pushplus|ntfy|tgbot
	Name      string            `json:"name"`
	Enabled   bool              `json:"enabled"`
	Config    map[string]string `json:"config"` // masked on read
	Events    map[string]bool   `json:"events"` // completed|failed|session_invalid
	CreatedAt int64             `json:"created_at"`
	UpdatedAt int64             `json:"updated_at"`
}

// LogEntry is one application log line. Category: download|error|system.
type LogEntry struct {
	ID        int64  `json:"id"`
	Level     string `json:"level"` // info|warn|error
	Category  string `json:"category"`
	Message   string `json:"message"`
	CreatedAt int64  `json:"created_at"`
}

type Store struct {
	db  *sql.DB
	dir string
	box *secretBox
	mu  sync.Mutex // serializes writers (sqlite single-writer)
}

func Open(dir string) (*Store, error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	box, err := loadOrCreateKey(filepath.Join(dir, "secret.key"))
	if err != nil {
		return nil, err
	}
	dsn := "file:" + filepath.Join(dir, "tgporter.db") + "?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=foreign_keys(1)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	s := &Store{db: db, dir: dir, box: box}
	if err := s.migrate(); err != nil {
		db.Close()
		return nil, err
	}
	// Tighten permissions on db files (contain encrypted secrets + metadata).
	for _, suffix := range []string{"", "-wal", "-shm"} {
		_ = os.Chmod(filepath.Join(dir, "tgporter.db"+suffix), 0600)
	}
	return s, nil
}

func (s *Store) Dir() string  { return s.dir }
func (s *Store) Close() error { return s.db.Close() }

func (s *Store) migrate() error {
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS config(key TEXT PRIMARY KEY, value TEXT NOT NULL, encrypted INTEGER NOT NULL DEFAULT 0)`,
		`CREATE TABLE IF NOT EXISTS sources(
			id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER NOT NULL UNIQUE,
			peer_type TEXT NOT NULL DEFAULT 'channel', access_hash INTEGER NOT NULL DEFAULT 0,
			username TEXT NOT NULL DEFAULT '', title TEXT NOT NULL DEFAULT '',
			enabled INTEGER NOT NULL DEFAULT 1, save_dir TEXT NOT NULL DEFAULT '',
			types TEXT NOT NULL DEFAULT '[]', max_file_mb INTEGER NOT NULL DEFAULT 0,
			created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, last_scan_at INTEGER NOT NULL DEFAULT 0)`,
		`CREATE TABLE IF NOT EXISTS tasks(
			id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER NOT NULL, message_id INTEGER NOT NULL,
			file_key TEXT NOT NULL, source_title TEXT NOT NULL DEFAULT '', file_name TEXT NOT NULL DEFAULT '',
			media_type TEXT NOT NULL DEFAULT '', mime_type TEXT NOT NULL DEFAULT '',
			size INTEGER NOT NULL DEFAULT 0, downloaded INTEGER NOT NULL DEFAULT 0,
			status TEXT NOT NULL DEFAULT 'queued', priority INTEGER NOT NULL DEFAULT 0,
			save_path TEXT NOT NULL DEFAULT '', part_path TEXT NOT NULL DEFAULT '',
			error TEXT NOT NULL DEFAULT '', attempts INTEGER NOT NULL DEFAULT 0,
			origin TEXT NOT NULL DEFAULT 'user', peer_type TEXT NOT NULL DEFAULT 'channel',
			access_hash INTEGER NOT NULL DEFAULT 0, doc_id INTEGER NOT NULL DEFAULT 0,
			doc_access_hash INTEGER NOT NULL DEFAULT 0, file_ref BLOB, dc_id INTEGER NOT NULL DEFAULT 0,
			thumb_size TEXT NOT NULL DEFAULT '',
			refresh_origin TEXT NOT NULL DEFAULT '', refresh_peer_type TEXT NOT NULL DEFAULT '',
			refresh_chat_id INTEGER NOT NULL DEFAULT 0, refresh_access_hash INTEGER NOT NULL DEFAULT 0,
			refresh_message_id INTEGER NOT NULL DEFAULT 0,
			created_at INTEGER NOT NULL, started_at INTEGER NOT NULL DEFAULT 0, finished_at INTEGER NOT NULL DEFAULT 0)`,
		`CREATE INDEX IF NOT EXISTS idx_tasks_status ON tasks(status, priority DESC, id)`,
		`CREATE INDEX IF NOT EXISTS idx_tasks_chat_msg ON tasks(chat_id, message_id)`,
		`CREATE TABLE IF NOT EXISTS dedup(
			chat_id INTEGER NOT NULL, message_id INTEGER NOT NULL, file_key TEXT NOT NULL,
			path TEXT NOT NULL DEFAULT '', size INTEGER NOT NULL DEFAULT 0, created_at INTEGER NOT NULL,
			PRIMARY KEY(chat_id, message_id, file_key))`,
		`CREATE TABLE IF NOT EXISTS notifications(
			id INTEGER PRIMARY KEY AUTOINCREMENT, event TEXT NOT NULL, title TEXT NOT NULL,
			body TEXT NOT NULL DEFAULT '', read INTEGER NOT NULL DEFAULT 0, created_at INTEGER NOT NULL)`,
		`CREATE TABLE IF NOT EXISTS notify_channels(
			id INTEGER PRIMARY KEY AUTOINCREMENT, kind TEXT NOT NULL, name TEXT NOT NULL DEFAULT '',
			enabled INTEGER NOT NULL DEFAULT 0, config TEXT NOT NULL DEFAULT '{}',
			events TEXT NOT NULL DEFAULT '{}', created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL,
			UNIQUE(kind, name))`,
		`CREATE TABLE IF NOT EXISTS logs(
			id INTEGER PRIMARY KEY AUTOINCREMENT, level TEXT NOT NULL, category TEXT NOT NULL,
			message TEXT NOT NULL, created_at INTEGER NOT NULL)`,
		`CREATE INDEX IF NOT EXISTS idx_logs_cat ON logs(category, id DESC)`,
	}
	for _, q := range stmts {
		if _, err := s.db.Exec(q); err != nil {
			return fmt.Errorf("migrate: %w", err)
		}
	}
	for col, ddl := range map[string]string{
		"listen_discussion":      "INTEGER NOT NULL DEFAULT 1",
		"discussion_chat_id":     "INTEGER NOT NULL DEFAULT 0",
		"discussion_access_hash": "INTEGER NOT NULL DEFAULT 0",
		"discussion_title":       "TEXT NOT NULL DEFAULT ''",
		"kind":                   "TEXT NOT NULL DEFAULT ''",
	} {
		var n int
		if err := s.db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('sources') WHERE name=?`, col).Scan(&n); err != nil {
			return fmt.Errorf("migrate: %w", err)
		}
		if n == 0 {
			if _, err := s.db.Exec(`ALTER TABLE sources ADD COLUMN ` + col + ` ` + ddl); err != nil {
				return fmt.Errorf("migrate: %w", err)
			}
		}
	}
	// Columns added after first release: ALTER existing DBs in place.
	for col, ddl := range map[string]string{
		"retry_at":            "INTEGER NOT NULL DEFAULT 0",
		"refresh_origin":      "TEXT NOT NULL DEFAULT ''",
		"refresh_peer_type":   "TEXT NOT NULL DEFAULT ''",
		"refresh_chat_id":     "INTEGER NOT NULL DEFAULT 0",
		"refresh_access_hash": "INTEGER NOT NULL DEFAULT 0",
		"refresh_message_id":  "INTEGER NOT NULL DEFAULT 0",
		"source_kind":         "TEXT NOT NULL DEFAULT ''",
	} {
		var n int
		if err := s.db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('tasks') WHERE name=?`, col).Scan(&n); err != nil {
			return fmt.Errorf("migrate: %w", err)
		}
		if n == 0 {
			if _, err := s.db.Exec(`ALTER TABLE tasks ADD COLUMN ` + col + ` ` + ddl); err != nil {
				return fmt.Errorf("migrate: %w", err)
			}
		}
	}
	_, _ = s.db.Exec(`UPDATE tasks SET source_kind='bot' WHERE source_kind='' AND origin='bot'`)
	_, _ = s.db.Exec(`UPDATE tasks SET source_kind='discussion' WHERE source_kind='' AND chat_id IN (SELECT discussion_chat_id FROM sources WHERE discussion_chat_id!=0)`)
	_, _ = s.db.Exec(`UPDATE tasks SET source_kind='channel' WHERE source_kind=''`)
	return nil
}

func now() int64 { return time.Now().Unix() }

// ---------- secret box (AES-GCM) ----------

type secretBox struct{ gcm cipher.AEAD }

func loadOrCreateKey(path string) (*secretBox, error) {
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		raw = make([]byte, 32)
		if _, err := rand.Read(raw); err != nil {
			return nil, err
		}
		if err := os.WriteFile(path, raw, 0600); err != nil {
			return nil, err
		}
	} else if err != nil {
		return nil, err
	}
	if len(raw) != 32 {
		return nil, fmt.Errorf("secret key file %s has invalid length %d", path, len(raw))
	}
	_ = os.Chmod(path, 0600)
	block, err := aes.NewCipher(raw)
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	return &secretBox{gcm: gcm}, nil
}

// Encrypt returns base64(nonce || ciphertext).
func (b *secretBox) Encrypt(plain string) (string, error) {
	nonce := make([]byte, b.gcm.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return "", err
	}
	sealed := b.gcm.Seal(nonce, nonce, []byte(plain), nil)
	return base64.StdEncoding.EncodeToString(sealed), nil
}

func (b *secretBox) Decrypt(enc string) (string, error) {
	raw, err := base64.StdEncoding.DecodeString(enc)
	if err != nil {
		return "", err
	}
	if len(raw) < b.gcm.NonceSize() {
		return "", errors.New("ciphertext too short")
	}
	plain, err := b.gcm.Open(nil, raw[:b.gcm.NonceSize()], raw[b.gcm.NonceSize():], nil)
	if err != nil {
		return "", err
	}
	return string(plain), nil
}

// EncryptString/DecryptString expose the box for channel config secrets.
func (s *Store) EncryptString(plain string) (string, error) { return s.box.Encrypt(plain) }
func (s *Store) DecryptString(enc string) (string, error)   { return s.box.Decrypt(enc) }

// Mask renders a secret for display: first/last few chars only.
func Mask(v string) string {
	if v == "" {
		return ""
	}
	r := []rune(v)
	if len(r) <= 8 {
		return "••••"
	}
	return string(r[:4]) + "••••" + string(r[len(r)-4:])
}

// ---------- config / settings / secrets ----------

const settingsKey = "settings"

func (s *Store) GetSettings() (Settings, error) {
	st := DefaultSettings()
	var v string
	err := s.db.QueryRow(`SELECT value FROM config WHERE key=?`, settingsKey).Scan(&v)
	if errors.Is(err, sql.ErrNoRows) {
		return st, nil
	}
	if err != nil {
		return st, err
	}
	if err := json.Unmarshal([]byte(v), &st); err != nil {
		return st, fmt.Errorf("decode settings: %w", err)
	}
	st.Normalize()
	if !st.ScanDefaultFixed {
		// 0.1.0 defaulted to back-scanning 500 history messages per source
		// on every (re)login, flooding the queue. Reset that old default
		// once; a value the user sets afterwards is kept.
		if st.ResumeScanLimit == 500 {
			st.ResumeScanLimit = 0
		}
		st.ScanDefaultFixed = true
		_ = s.SaveSettings(st)
	}
	return st, nil
}

func (s *Store) SaveSettings(st Settings) error {
	st.Normalize()
	raw, err := json.Marshal(st)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err = s.db.Exec(`INSERT INTO config(key,value,encrypted) VALUES(?,?,0)
		ON CONFLICT(key) DO UPDATE SET value=excluded.value, encrypted=0`, settingsKey, string(raw))
	return err
}

// Secret keys.
const (
	SecretBotToken  = "bot_token"
	SecretAPIHash   = "api_hash"
	SecretProxyPass = "proxy_password"
)

func (s *Store) SetSecret(key, value string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if value == "" {
		_, err := s.db.Exec(`DELETE FROM config WHERE key=?`, "secret:"+key)
		return err
	}
	enc, err := s.box.Encrypt(value)
	if err != nil {
		return err
	}
	_, err = s.db.Exec(`INSERT INTO config(key,value,encrypted) VALUES(?,?,1)
		ON CONFLICT(key) DO UPDATE SET value=excluded.value, encrypted=1`, "secret:"+key, enc)
	return err
}

func (s *Store) GetSecret(key string) (string, error) {
	var v string
	var enc int
	err := s.db.QueryRow(`SELECT value, encrypted FROM config WHERE key=?`, "secret:"+key).Scan(&v, &enc)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if enc == 0 {
		return v, nil
	}
	return s.box.Decrypt(v)
}

func (s *Store) HasSecret(key string) bool {
	v, err := s.GetSecret(key)
	return err == nil && v != ""
}

// ---------- sources ----------

func scanSource(row interface{ Scan(...any) error }) (Source, error) {
	var src Source
	var enabled, listenDisc int
	var types string
	err := row.Scan(&src.ID, &src.ChatID, &src.PeerType, &src.AccessHash, &src.Username, &src.Title,
		&enabled, &src.SaveDir, &types, &src.MaxFileMB, &src.CreatedAt, &src.UpdatedAt, &src.LastScanAt,
		&listenDisc, &src.DiscussionChatID, &src.DiscussionAccessHash, &src.DiscussionTitle, &src.Kind)
	src.Enabled = enabled != 0
	src.ListenDiscussion = listenDisc != 0
	_ = json.Unmarshal([]byte(types), &src.Types)
	if src.Types == nil {
		src.Types = []string{}
	}
	return src, err
}

const sourceCols = `id, chat_id, peer_type, access_hash, username, title, enabled, save_dir, types, max_file_mb, created_at, updated_at, last_scan_at, listen_discussion, discussion_chat_id, discussion_access_hash, discussion_title, kind`

func (s *Store) ListSources() ([]Source, error) {
	rows, err := s.db.Query(`SELECT ` + sourceCols + ` FROM sources ORDER BY title, id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Source
	for rows.Next() {
		src, err := scanSource(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, src)
	}
	if out == nil {
		out = []Source{}
	}
	// Fill counts.
	dayStart := time.Now().Truncate(24 * time.Hour).Unix()
	for i := range out {
		// A Bot DM from the owner uses the same numeric chat ID as Saved Messages.
		_ = s.db.QueryRow(`SELECT COUNT(*), COUNT(CASE WHEN finished_at>=? THEN 1 END)
			FROM tasks WHERE chat_id=? AND status='completed' AND (? != 'self' OR source_kind='saved')`,
			dayStart, out[i].ChatID, out[i].PeerType).Scan(&out[i].TotalCount, &out[i].TodayCount)
	}
	return out, rows.Err()
}

func (s *Store) GetSourceByChat(chatID int64) (*Source, error) {
	src, err := scanSource(s.db.QueryRow(`SELECT `+sourceCols+` FROM sources WHERE chat_id=?`, chatID))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &src, nil
}

func (s *Store) GetSource(id int64) (*Source, error) {
	src, err := scanSource(s.db.QueryRow(`SELECT `+sourceCols+` FROM sources WHERE id=?`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &src, nil
}

// GetSourceByDiscussion finds the channel source whose linked discussion
// group is chatID and which has discussion listening on.
func (s *Store) GetSourceByDiscussion(chatID int64) (*Source, error) {
	src, err := scanSource(s.db.QueryRow(`SELECT `+sourceCols+` FROM sources WHERE discussion_chat_id=? AND listen_discussion=1 AND enabled=1`, chatID))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &src, nil
}

// UpdateSourceAccessHash persists a freshly resolved peer access hash
// (and username when known) without touching user settings.
func (s *Store) UpdateSourceAccessHash(chatID, accessHash int64, username string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, _ = s.db.Exec(`UPDATE sources SET access_hash=?, username=CASE WHEN ?!='' THEN ? ELSE username END, updated_at=? WHERE chat_id=?`,
		accessHash, username, username, now(), chatID)
	// Discussion group hash lives on the parent source row.
	_, _ = s.db.Exec(`UPDATE sources SET discussion_access_hash=?, updated_at=? WHERE discussion_chat_id=?`,
		accessHash, now(), chatID)
}

func (s *Store) SetDiscussion(sourceID, chatID, accessHash int64, title string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, _ = s.db.Exec(`UPDATE sources SET discussion_chat_id=?, discussion_access_hash=?, discussion_title=?, updated_at=? WHERE id=?`,
		chatID, accessHash, title, now(), sourceID)
}

var ErrSavedSourceConflict = errors.New("该账号已有来源，请在来源列表中管理")

// UpsertSource inserts or updates by chat_id, preserving user settings
// (enabled/save_dir/types/max) on update unless overwrite is true.
func (s *Store) UpsertSource(src Source, overwrite bool) (*Source, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	// A username lookup or manual import must never replace a self source
	// or silently convert an existing private peer into an opt-in.
	if src.ChatID > 0 {
		existing, err := s.GetSourceByChat(src.ChatID)
		if err != nil {
			return nil, err
		}
		if existing != nil && (src.PeerType == "self" || existing.PeerType == "self") {
			return nil, ErrSavedSourceConflict
		}
	}
	types, _ := json.Marshal(src.Types)
	t := now()
	if src.PeerType == "self" {
		if src.ChatID <= 0 {
			return nil, errors.New("我的收藏需要有效的用户账号")
		}
		_, err := s.db.Exec(`INSERT INTO sources(chat_id,peer_type,kind,title,enabled,save_dir,types,max_file_mb,created_at,updated_at,listen_discussion)
			VALUES(?,'self','saved','我的收藏',?,?,?,?,?,?,0)`, src.ChatID, boolInt(src.Enabled), src.SaveDir, string(types), src.MaxFileMB, t, t)
		if err != nil {
			return nil, err
		}
	} else if overwrite {
		_, err := s.db.Exec(`INSERT INTO sources(chat_id,peer_type,access_hash,username,title,enabled,save_dir,types,max_file_mb,created_at,updated_at,kind)
			VALUES(?,?,?,?,?,?,?,?,?,?,?,?)
			ON CONFLICT(chat_id) DO UPDATE SET peer_type=excluded.peer_type, access_hash=excluded.access_hash,
			username=excluded.username, title=excluded.title, enabled=excluded.enabled, save_dir=excluded.save_dir,
			types=excluded.types, max_file_mb=excluded.max_file_mb, updated_at=excluded.updated_at,
			kind=CASE WHEN excluded.kind!='' THEN excluded.kind ELSE sources.kind END`,
			src.ChatID, src.PeerType, src.AccessHash, src.Username, src.Title, boolInt(src.Enabled),
			src.SaveDir, string(types), src.MaxFileMB, t, t, src.Kind)
		if err != nil {
			return nil, err
		}
	} else {
		_, err := s.db.Exec(`INSERT INTO sources(chat_id,peer_type,access_hash,username,title,enabled,save_dir,types,max_file_mb,created_at,updated_at,kind)
			VALUES(?,?,?,?,?,?,?,?,?,?,?,?)
			ON CONFLICT(chat_id) DO UPDATE SET peer_type=excluded.peer_type,
			access_hash=CASE WHEN excluded.access_hash!=0 THEN excluded.access_hash ELSE sources.access_hash END,
			username=CASE WHEN excluded.username!='' THEN excluded.username ELSE sources.username END,
			title=CASE WHEN excluded.title!='' THEN excluded.title ELSE sources.title END,
			kind=CASE WHEN excluded.kind!='' THEN excluded.kind ELSE sources.kind END,
			updated_at=excluded.updated_at`,
			src.ChatID, src.PeerType, src.AccessHash, src.Username, src.Title, boolInt(src.Enabled),
			src.SaveDir, string(types), src.MaxFileMB, t, t, src.Kind)
		if err != nil {
			return nil, err
		}
	}
	return s.GetSourceByChat(src.ChatID)
}

func (s *Store) UpdateSource(id int64, patch Source) (*Source, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if patch.PeerType == "self" {
		patch.ListenDiscussion = false
		patch.Title = "我的收藏"
	}
	types, _ := json.Marshal(patch.Types)
	_, err := s.db.Exec(`UPDATE sources SET enabled=?, save_dir=?, types=?, max_file_mb=?, listen_discussion=?, title=CASE WHEN ?!='' THEN ? ELSE title END, updated_at=? WHERE id=?`,
		boolInt(patch.Enabled), patch.SaveDir, string(types), patch.MaxFileMB, boolInt(patch.ListenDiscussion), patch.Title, patch.Title, now(), id)
	if err != nil {
		return nil, err
	}
	return s.GetSource(id)
}

func (s *Store) DeleteSource(id int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.Exec(`DELETE FROM sources WHERE id=?`, id)
	return err
}

func (s *Store) TouchSourceScan(chatID int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, _ = s.db.Exec(`UPDATE sources SET last_scan_at=? WHERE chat_id=?`, now(), chatID)
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// ---------- tasks ----------

const taskCols = `id, chat_id, message_id, file_key, source_title, file_name, media_type, mime_type,
	size, downloaded, status, priority, save_path, part_path, error, attempts, origin, peer_type,
	access_hash, doc_id, doc_access_hash, file_ref, dc_id, thumb_size, refresh_origin, refresh_peer_type,
	refresh_chat_id, refresh_access_hash, refresh_message_id, created_at, started_at, finished_at, source_kind`

func scanTask(row interface{ Scan(...any) error }) (Task, error) {
	var t Task
	err := row.Scan(&t.ID, &t.ChatID, &t.MessageID, &t.FileKey, &t.SourceTitle, &t.FileName, &t.MediaType,
		&t.MimeType, &t.Size, &t.Downloaded, &t.Status, &t.Priority, &t.SavePath, &t.PartPath, &t.Error,
		&t.Attempts, &t.Origin, &t.PeerType, &t.AccessHash, &t.DocID, &t.DocAccessHash, &t.FileRef,
		&t.DCID, &t.ThumbSize, &t.RefreshOrigin, &t.RefreshPeerType, &t.RefreshChatID,
		&t.RefreshAccessHash, &t.RefreshMessageID, &t.CreatedAt, &t.StartedAt, &t.FinishedAt, &t.SourceKind)
	if t.Size > 0 {
		t.Percent = float64(t.Downloaded) * 100 / float64(t.Size)
	}
	return t, err
}

func (s *Store) CreateTask(t Task) (*Task, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if t.Status == "" {
		t.Status = StatusQueued
	}
	t.CreatedAt = now()
	res, err := s.db.Exec(`INSERT INTO tasks(chat_id,message_id,file_key,source_title,file_name,media_type,mime_type,
		size,downloaded,status,priority,save_path,part_path,error,attempts,origin,peer_type,access_hash,doc_id,
		doc_access_hash,file_ref,dc_id,thumb_size,refresh_origin,refresh_peer_type,refresh_chat_id,
		refresh_access_hash,refresh_message_id,created_at,started_at,finished_at,source_kind)
		VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		t.ChatID, t.MessageID, t.FileKey, t.SourceTitle, t.FileName, t.MediaType, t.MimeType, t.Size,
		t.Downloaded, t.Status, t.Priority, t.SavePath, t.PartPath, t.Error, t.Attempts, t.Origin,
		t.PeerType, t.AccessHash, t.DocID, t.DocAccessHash, t.FileRef, t.DCID, t.ThumbSize,
		t.RefreshOrigin, t.RefreshPeerType, t.RefreshChatID, t.RefreshAccessHash, t.RefreshMessageID, t.CreatedAt, 0, 0, t.SourceKind)
	if err != nil {
		return nil, err
	}
	t.ID, _ = res.LastInsertId()
	return &t, nil
}

func (s *Store) GetTask(id int64) (*Task, error) {
	t, err := scanTask(s.db.QueryRow(`SELECT `+taskCols+` FROM tasks WHERE id=?`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &t, nil
}

// FindActiveTask returns an existing non-terminal task for the same file, if any.
func (s *Store) FindActiveTask(chatID int64, messageID int, fileKey string) (*Task, error) {
	t, err := scanTask(s.db.QueryRow(`SELECT `+taskCols+` FROM tasks
		WHERE chat_id=? AND message_id=? AND file_key=? AND status IN ('queued','downloading','paused')
		ORDER BY id DESC LIMIT 1`, chatID, messageID, fileKey))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &t, nil
}

type TaskFilter struct {
	SourceKind string // bot|channel|discussion|saved|""
	Status     string // exact status, or "active" (queued+downloading+paused), "history" (completed+failed+canceled+skipped), "" = all
	Query      string
	ChatID     int64
	Limit      int
	Offset     int
}

const historyCondition = "status IN ('completed','failed','canceled','skipped')"

func taskConditions(f TaskFilter) (string, []any) {
	where := []string{"1=1"}
	args := []any{}
	switch f.Status {
	case "":
	case "active":
		where = append(where, "status IN ('queued','downloading','paused')")
	case "running":
		where = append(where, "status IN ('downloading','paused')")
	case "history":
		where = append(where, historyCondition)
	default:
		where = append(where, "status=?")
		args = append(args, f.Status)
	}
	if f.SourceKind != "" {
		where = append(where, "source_kind=?")
		args = append(args, f.SourceKind)
	}
	if f.Query != "" {
		// File names commonly contain "_" and "%". Search for those
		// characters literally, including in the tab totals.
		pattern := "%" + strings.NewReplacer("!", "!!", "%", "!%", "_", "!_").Replace(f.Query) + "%"
		where = append(where, "(file_name LIKE ? ESCAPE '!' OR source_title LIKE ? ESCAPE '!')")
		args = append(args, pattern, pattern)
	}
	if f.ChatID != 0 {
		where = append(where, "chat_id=?")
		args = append(args, f.ChatID)
	}
	return strings.Join(where, " AND "), args
}

// TaskCounts aggregates all matches before pagination. Ignore the selected
// tab so counts for the other tabs use the same file/source filter.
func (s *Store) TaskCounts(f TaskFilter) (map[string]int, error) {
	f.Status = ""
	cond, args := taskConditions(f)
	rows, err := s.db.Query(`SELECT status, COUNT(*) FROM tasks WHERE `+cond+` GROUP BY status`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	counts := map[string]int{}
	for rows.Next() {
		var status string
		var n int
		if err := rows.Scan(&status, &n); err != nil {
			return nil, err
		}
		counts[status] = n
	}
	counts["active"] = counts[StatusDownloading] + counts[StatusPaused]
	counts["history"] = counts[StatusCompleted] + counts[StatusFailed] + counts[StatusSkipped] + counts[StatusCanceled]
	return counts, rows.Err()
}

func (s *Store) ListTasks(f TaskFilter) ([]Task, int, error) {
	cond, args := taskConditions(f)
	var total int
	if err := s.db.QueryRow(`SELECT COUNT(*) FROM tasks WHERE `+cond, args...).Scan(&total); err != nil {
		return nil, 0, err
	}
	limit := f.Limit
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	rows, err := s.db.Query(`SELECT `+taskCols+` FROM tasks WHERE `+cond+
		` ORDER BY CASE status WHEN 'downloading' THEN 0 WHEN 'queued' THEN 1 WHEN 'paused' THEN 2 ELSE 3 END,
		  priority DESC, id DESC LIMIT ? OFFSET ?`, append(args, limit, f.Offset)...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	out := []Task{}
	for rows.Next() {
		t, err := scanTask(rows)
		if err != nil {
			return nil, 0, err
		}
		out = append(out, t)
	}
	return out, total, rows.Err()
}

// NextQueued skips tasks in backoff so one unavailable DC cannot starve
// other tasks or make the scheduler repeatedly open/truncate a .part.
func (s *Store) NextQueued(n int) ([]Task, error) {
	rows, err := s.db.Query(`SELECT `+taskCols+` FROM tasks WHERE status='queued' AND retry_at<=? ORDER BY priority DESC, id ASC LIMIT ?`, time.Now().UnixMilli(), n)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Task{}
	for rows.Next() {
		t, err := scanTask(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

func (s *Store) UpdateTaskProgress(id, downloaded int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.Exec(`UPDATE tasks SET downloaded=? WHERE id=?`, downloaded, id)
	return err
}

// AdvanceCheckpoint forgets previous failures after new full-part progress,
// leaving the current attempt counted until it completes or is requeued.
func (s *Store) AdvanceCheckpoint(id, downloaded int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.Exec(`UPDATE tasks SET downloaded=?, attempts=1 WHERE id=? AND status='downloading'`, downloaded, id)
	return err
}

// StartQueued claims a scheduled task only while it is still queued.
func (s *Store) StartQueued(id int64) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	res, err := s.db.Exec(`UPDATE tasks SET status='downloading', error='', started_at=?, attempts=attempts+1
		WHERE id=? AND status='queued' AND retry_at<=?`, now(), id, time.Now().UnixMilli())
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n == 1, err
}

func (s *Store) SetTaskStatus(id int64, status, errMsg string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	t := now()
	switch status {
	case StatusDownloading:
		_, err := s.db.Exec(`UPDATE tasks SET status=?, error='', started_at=?, attempts=attempts+1 WHERE id=?`, status, t, id)
		return err
	case StatusCompleted, StatusFailed, StatusCanceled, StatusSkipped:
		_, err := s.db.Exec(`UPDATE tasks SET status=?, error=?, finished_at=? WHERE id=?`, status, errMsg, t, id)
		return err
	default:
		_, err := s.db.Exec(`UPDATE tasks SET status=?, error=?, retry_at=0 WHERE id=?`, status, errMsg, id)
		return err
	}
}

// RequeueWithoutAttempt puts a task back in queue and undoes the attempts
// increment from its download start (connection-layer failures must not
// consume the per-file retry budget).
func (s *Store) RequeueWithoutAttempt(id int64, errMsg string) error {
	return s.RequeueAfter(id, errMsg, 0, false)
}

// RequeueAfter only moves a still-running task. A concurrent pause,
// cancellation or manual retry takes precedence.
func (s *Store) RequeueAfter(id int64, errMsg string, delay time.Duration, countAttempt bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.Exec(`UPDATE tasks SET status='queued', error=?, retry_at=?,
		attempts=CASE WHEN ? THEN attempts ELSE MAX(0,attempts-1) END
		WHERE id=? AND status='downloading'`, errMsg, time.Now().Add(delay).UnixMilli(), countAttempt, id)
	return err
}

// ResumeTask races safely with deletion of failed/canceled history.
// Only one of the two operations can claim the same record.
func (s *Store) ResumeTask(id int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	res, err := s.db.Exec(`UPDATE tasks SET status='queued', attempts=0, error='', retry_at=0, finished_at=0
		WHERE id=? AND status IN ('paused','failed','canceled')`, id)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return errors.New("任务不存在或当前状态不能继续下载")
	}
	return nil
}

func (s *Store) SetTaskPaths(id int64, savePath, partPath string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.Exec(`UPDATE tasks SET save_path=?, part_path=? WHERE id=?`, savePath, partPath, id)
	return err
}

func (s *Store) SetTaskPriority(id int64, priority int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.Exec(`UPDATE tasks SET priority=? WHERE id=?`, priority, id)
	return err
}

func (s *Store) UpdateTaskFileRef(id int64, ref []byte, docAccessHash int64, dcID int, size int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.Exec(`UPDATE tasks SET file_ref=?, doc_access_hash=?, dc_id=?, size=CASE WHEN ?>0 THEN ? ELSE size END WHERE id=?`,
		ref, docAccessHash, dcID, size, size, id)
	return err
}

// UpdateTaskMedia stores a fresh file_reference and refresh locator for
// an existing task (re-encountered message / revived failed task), so a
// retry does not reuse an expired reference.
func (s *Store) UpdateTaskMedia(t Task) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.Exec(`UPDATE tasks SET file_ref=?, doc_access_hash=?, dc_id=?,
		doc_id=CASE WHEN ?<>0 THEN ? ELSE doc_id END, thumb_size=CASE WHEN ?<>'' THEN ? ELSE thumb_size END,
		size=CASE WHEN ?>0 THEN ? ELSE size END, origin=CASE WHEN ?<>'' THEN ? ELSE origin END,
		refresh_origin=?, refresh_peer_type=?, refresh_chat_id=?, refresh_access_hash=?, refresh_message_id=?
		WHERE id=?`,
		t.FileRef, t.DocAccessHash, t.DCID, t.DocID, t.DocID, t.ThumbSize, t.ThumbSize,
		t.Size, t.Size, t.Origin, t.Origin,
		t.RefreshOrigin, t.RefreshPeerType, t.RefreshChatID, t.RefreshAccessHash, t.RefreshMessageID, t.ID)
	return err
}

// DeleteHistory checks the current status in the DELETE itself. Never
// cancel, unlink a file or remove a dedup entry on this path.
func (s *Store) DeleteHistory(ids []int64) (int, error) {
	if len(ids) == 0 {
		return 0, nil
	}
	args := make([]any, len(ids))
	for i, id := range ids {
		args[i] = id
	}
	marks := strings.TrimSuffix(strings.Repeat("?,", len(args)), ",")
	s.mu.Lock()
	defer s.mu.Unlock()
	res, err := s.db.Exec(`DELETE FROM tasks WHERE `+historyCondition+` AND id IN (`+marks+`)`, args...)
	if err != nil {
		return 0, err
	}
	n, err := res.RowsAffected()
	return int(n), err
}

func (s *Store) DeleteTask(id int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.Exec(`DELETE FROM tasks WHERE id=?`, id)
	return err
}

// ResetInterrupted moves downloading tasks back to queued on startup
// (their .part files + downloaded counters drive resume).
func (s *Store) ResetInterrupted() (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	res, err := s.db.Exec(`UPDATE tasks SET status='queued', attempts=MAX(0,attempts-1) WHERE status='downloading'`)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// ---------- dedup ----------

func (s *Store) DedupSeen(chatID int64, messageID int, fileKey string) (bool, string, error) {
	var path string
	// file_key='*' rows come from imported downloaded.json entries that
	// only recorded (chat, message); they match any file in that message.
	err := s.db.QueryRow(`SELECT path FROM dedup WHERE chat_id=? AND message_id=? AND file_key IN (?, '*')
		ORDER BY CASE file_key WHEN '*' THEN 1 ELSE 0 END LIMIT 1`,
		chatID, messageID, fileKey).Scan(&path)
	if errors.Is(err, sql.ErrNoRows) {
		return false, "", nil
	}
	return err == nil, path, err
}

func (s *Store) DedupAdd(chatID int64, messageID int, fileKey, path string, size int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.Exec(`INSERT INTO dedup(chat_id,message_id,file_key,path,size,created_at) VALUES(?,?,?,?,?,?)
		ON CONFLICT(chat_id,message_id,file_key) DO UPDATE SET path=excluded.path, size=excluded.size`,
		chatID, messageID, fileKey, path, size, now())
	return err
}

// DedupAddBatch inserts many rows in one transaction; returns inserted count.
func (s *Store) DedupAddBatch(rows []DedupRow) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.Begin()
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	stmt, err := tx.Prepare(`INSERT OR IGNORE INTO dedup(chat_id,message_id,file_key,path,size,created_at) VALUES(?,?,?,?,?,?)`)
	if err != nil {
		return 0, err
	}
	defer stmt.Close()
	inserted := 0
	for _, r := range rows {
		res, err := stmt.Exec(r.ChatID, r.MessageID, r.FileKey, r.Path, r.Size, now())
		if err != nil {
			return inserted, err
		}
		n, _ := res.RowsAffected()
		inserted += int(n)
	}
	return inserted, tx.Commit()
}

type DedupRow struct {
	ChatID    int64
	MessageID int
	FileKey   string
	Path      string
	Size      int64
}

func (s *Store) DedupCount() int {
	var n int
	_ = s.db.QueryRow(`SELECT COUNT(*) FROM dedup`).Scan(&n)
	return n
}

// ---------- notifications ----------

func (s *Store) AddNotification(event, title, body string) (*Notification, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := Notification{Event: event, Title: title, Body: body, CreatedAt: now()}
	res, err := s.db.Exec(`INSERT INTO notifications(event,title,body,read,created_at) VALUES(?,?,?,0,?)`,
		event, title, body, n.CreatedAt)
	if err != nil {
		return nil, err
	}
	n.ID, _ = res.LastInsertId()
	// Keep the center bounded.
	_, _ = s.db.Exec(`DELETE FROM notifications WHERE id NOT IN (SELECT id FROM notifications ORDER BY id DESC LIMIT 500)`)
	return &n, nil
}

func (s *Store) ListNotifications(limit int, unreadOnly bool) ([]Notification, int, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	cond := ""
	if unreadOnly {
		cond = "WHERE read=0"
	}
	rows, err := s.db.Query(`SELECT id,event,title,body,read,created_at FROM notifications `+cond+` ORDER BY id DESC LIMIT ?`, limit)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	out := []Notification{}
	for rows.Next() {
		var n Notification
		var read int
		if err := rows.Scan(&n.ID, &n.Event, &n.Title, &n.Body, &read, &n.CreatedAt); err != nil {
			return nil, 0, err
		}
		n.Read = read != 0
		out = append(out, n)
	}
	var unread int
	_ = s.db.QueryRow(`SELECT COUNT(*) FROM notifications WHERE read=0`).Scan(&unread)
	return out, unread, rows.Err()
}

func (s *Store) MarkNotificationsRead(ids []int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(ids) == 0 {
		_, err := s.db.Exec(`UPDATE notifications SET read=1 WHERE read=0`)
		return err
	}
	for _, id := range ids {
		if _, err := s.db.Exec(`UPDATE notifications SET read=1 WHERE id=?`, id); err != nil {
			return err
		}
	}
	return nil
}

// ---------- notify channels ----------

// SecretConfigKeys lists per-kind config fields encrypted at rest + masked.
var SecretConfigKeys = map[string][]string{
	"wecom":      {"webhook_url"},
	"dingtalk":   {"webhook_url", "secret"},
	"feishu":     {"webhook_url", "secret"},
	"webhook":    {"url", "token"},
	"email":      {"password"},
	"bark":       {"key"},
	"serverchan": {"sendkey"},
	"pushplus":   {"token"},
	"ntfy":       {"token"},
	"tgbot":      {}, // uses stored bot token
}

// IsSecretConfigKey reports whether a notify-channel config field is
// encrypted at rest and masked in API responses.
func IsSecretConfigKey(kind, key string) bool { return isSecretKey(kind, key) }

func isSecretKey(kind, key string) bool {
	for _, k := range SecretConfigKeys[kind] {
		if k == key {
			return true
		}
	}
	return false
}

// encryptChannelConfig returns a copy with secret values encrypted (prefix enc:).
func (s *Store) encryptChannelConfig(kind string, cfg map[string]string) (map[string]string, error) {
	out := map[string]string{}
	for k, v := range cfg {
		if v != "" && isSecretKey(kind, k) && !strings.HasPrefix(v, "enc:") {
			enc, err := s.box.Encrypt(v)
			if err != nil {
				return nil, err
			}
			out[k] = "enc:" + enc
		} else {
			out[k] = v
		}
	}
	return out, nil
}

func (s *Store) decryptChannelConfig(cfg map[string]string) map[string]string {
	out := map[string]string{}
	for k, v := range cfg {
		if strings.HasPrefix(v, "enc:") {
			if plain, err := s.box.Decrypt(strings.TrimPrefix(v, "enc:")); err == nil {
				out[k] = plain
				continue
			}
		}
		out[k] = v
	}
	return out
}

// MaskChannelConfig masks secret values for API responses.
func MaskChannelConfig(kind string, cfg map[string]string) map[string]string {
	out := map[string]string{}
	for k, v := range cfg {
		if isSecretKey(kind, k) && v != "" {
			out[k] = Mask(v)
		} else {
			out[k] = v
		}
	}
	return out
}

func (s *Store) ListNotifyChannels() ([]NotifyChannel, error) {
	rows, err := s.db.Query(`SELECT id,kind,name,enabled,config,events,created_at,updated_at FROM notify_channels ORDER BY kind, id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []NotifyChannel{}
	for rows.Next() {
		var c NotifyChannel
		var enabled int
		var cfg, ev string
		if err := rows.Scan(&c.ID, &c.Kind, &c.Name, &enabled, &cfg, &ev, &c.CreatedAt, &c.UpdatedAt); err != nil {
			return nil, err
		}
		c.Enabled = enabled != 0
		_ = json.Unmarshal([]byte(cfg), &c.Config)
		_ = json.Unmarshal([]byte(ev), &c.Events)
		c.Config = s.decryptChannelConfig(c.Config)
		if c.Config == nil {
			c.Config = map[string]string{}
		}
		if c.Events == nil {
			c.Events = map[string]bool{}
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

func (s *Store) GetNotifyChannel(id int64) (*NotifyChannel, error) {
	all, err := s.ListNotifyChannels()
	if err != nil {
		return nil, err
	}
	for i := range all {
		if all[i].ID == id {
			return &all[i], nil
		}
	}
	return nil, nil
}

// UpsertNotifyChannel creates/updates. Masked secret values (containing •)
// are treated as "unchanged" and keep the stored value.
func (s *Store) UpsertNotifyChannel(c NotifyChannel) (*NotifyChannel, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if c.Config == nil {
		c.Config = map[string]string{}
	}
	if c.Events == nil {
		c.Events = map[string]bool{}
	}
	// Preserve secrets sent back masked.
	if c.ID != 0 {
		var oldCfg string
		err := s.db.QueryRow(`SELECT config FROM notify_channels WHERE id=?`, c.ID).Scan(&oldCfg)
		if err == nil {
			old := map[string]string{}
			_ = json.Unmarshal([]byte(oldCfg), &old)
			old = s.decryptChannelConfig(old)
			for k, v := range c.Config {
				if strings.Contains(v, "•") {
					if ov, ok := old[k]; ok {
						c.Config[k] = ov
					}
				}
			}
		}
	}
	encCfg, err := s.encryptChannelConfig(c.Kind, c.Config)
	if err != nil {
		return nil, err
	}
	cfgRaw, _ := json.Marshal(encCfg)
	evRaw, _ := json.Marshal(c.Events)
	t := now()
	if c.ID == 0 {
		res, err := s.db.Exec(`INSERT INTO notify_channels(kind,name,enabled,config,events,created_at,updated_at) VALUES(?,?,?,?,?,?,?)
			ON CONFLICT(kind,name) DO UPDATE SET enabled=excluded.enabled, config=excluded.config, events=excluded.events, updated_at=excluded.updated_at`,
			c.Kind, c.Name, boolInt(c.Enabled), string(cfgRaw), string(evRaw), t, t)
		if err != nil {
			return nil, err
		}
		c.ID, _ = res.LastInsertId()
		if c.ID == 0 {
			_ = s.db.QueryRow(`SELECT id FROM notify_channels WHERE kind=? AND name=?`, c.Kind, c.Name).Scan(&c.ID)
		}
	} else {
		_, err := s.db.Exec(`UPDATE notify_channels SET kind=?, name=?, enabled=?, config=?, events=?, updated_at=? WHERE id=?`,
			c.Kind, c.Name, boolInt(c.Enabled), string(cfgRaw), string(evRaw), t, c.ID)
		if err != nil {
			return nil, err
		}
	}
	// re-read (without holding mu recursively: ListNotifyChannels doesn't lock)
	all, err := s.ListNotifyChannels()
	if err != nil {
		return nil, err
	}
	for i := range all {
		if all[i].ID == c.ID {
			return &all[i], nil
		}
	}
	return &c, nil
}

func (s *Store) DeleteNotifyChannel(id int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.Exec(`DELETE FROM notify_channels WHERE id=?`, id)
	return err
}

// ---------- logs ----------

func (s *Store) AddLog(level, category, message string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, _ = s.db.Exec(`INSERT INTO logs(level,category,message,created_at) VALUES(?,?,?,?)`, level, category, message, now())
	// Bound growth: keep newest 20000.
	_, _ = s.db.Exec(`DELETE FROM logs WHERE id NOT IN (SELECT id FROM logs ORDER BY id DESC LIMIT 20000)`)
}

func (s *Store) ListLogs(category, level string, limit, offset int) ([]LogEntry, int, error) {
	where := []string{"1=1"}
	args := []any{}
	if category != "" {
		where = append(where, "category=?")
		args = append(args, category)
	}
	if level != "" {
		where = append(where, "level=?")
		args = append(args, level)
	}
	cond := strings.Join(where, " AND ")
	var total int
	if err := s.db.QueryRow(`SELECT COUNT(*) FROM logs WHERE `+cond, args...).Scan(&total); err != nil {
		return nil, 0, err
	}
	if limit <= 0 || limit > 1000 {
		limit = 200
	}
	rows, err := s.db.Query(`SELECT id,level,category,message,created_at FROM logs WHERE `+cond+` ORDER BY id DESC LIMIT ? OFFSET ?`,
		append(args, limit, offset)...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	out := []LogEntry{}
	for rows.Next() {
		var e LogEntry
		if err := rows.Scan(&e.ID, &e.Level, &e.Category, &e.Message, &e.CreatedAt); err != nil {
			return nil, 0, err
		}
		out = append(out, e)
	}
	return out, total, rows.Err()
}

// ---------- overview stats ----------

type Stats struct {
	SourceCount    int   `json:"source_count"`
	EnabledSources int   `json:"enabled_sources"`
	Downloading    int   `json:"downloading"`
	Queued         int   `json:"queued"`
	Paused         int   `json:"paused"`
	Failed         int   `json:"failed"`
	CompletedTotal int   `json:"completed_total"`
	TodayCount     int   `json:"today_count"`
	TodayBytes     int64 `json:"today_bytes"`
	TotalBytes     int64 `json:"total_bytes"`
	DedupCount     int   `json:"dedup_count"`
	UnreadNotifs   int   `json:"unread_notifications"`
}

func (s *Store) Stats() (Stats, error) {
	var st Stats
	dayStart := time.Now().Truncate(24 * time.Hour).Unix()
	q := func(query string, args ...any) int64 {
		var n sql.NullInt64
		_ = s.db.QueryRow(query, args...).Scan(&n)
		return n.Int64
	}
	st.SourceCount = int(q(`SELECT COUNT(*) FROM sources`))
	st.EnabledSources = int(q(`SELECT COUNT(*) FROM sources WHERE enabled=1`))
	st.Downloading = int(q(`SELECT COUNT(*) FROM tasks WHERE status='downloading'`))
	st.Queued = int(q(`SELECT COUNT(*) FROM tasks WHERE status='queued'`))
	st.Paused = int(q(`SELECT COUNT(*) FROM tasks WHERE status='paused'`))
	st.Failed = int(q(`SELECT COUNT(*) FROM tasks WHERE status='failed'`))
	st.CompletedTotal = int(q(`SELECT COUNT(*) FROM tasks WHERE status='completed'`))
	st.TodayCount = int(q(`SELECT COUNT(*) FROM tasks WHERE status='completed' AND finished_at>=?`, dayStart))
	st.TodayBytes = q(`SELECT COALESCE(SUM(size),0) FROM tasks WHERE status='completed' AND finished_at>=?`, dayStart)
	st.TotalBytes = q(`SELECT COALESCE(SUM(size),0) FROM tasks WHERE status='completed'`)
	st.DedupCount = s.DedupCount()
	st.UnreadNotifs = int(q(`SELECT COUNT(*) FROM notifications WHERE read=0`))
	return st, nil
}

// DedupSeenFileKey reports whether any dedup row exists for a file key
// regardless of chat/message (imported rows may only know the file id).
func (s *Store) DedupSeenFileKey(fileKey string) bool {
	var n int
	_ = s.db.QueryRow(`SELECT COUNT(*) FROM dedup WHERE file_key=?`, fileKey).Scan(&n)
	return n > 0
}

// CleanupDuplicateFailed removes older duplicate failed tasks for the
// same file (0.1.0 reconnect/back-scan loop created tens of thousands),
// keeping the newest record per file. Returns rows removed.
func (s *Store) CleanupDuplicateFailed() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	res, err := s.db.Exec(`DELETE FROM tasks WHERE status='failed' AND id NOT IN
		(SELECT MAX(id) FROM tasks WHERE status='failed' GROUP BY chat_id, message_id, file_key)`)
	if err != nil {
		return 0
	}
	n, _ := res.RowsAffected()
	return n
}

// FindLatestTaskByFile returns the newest task for a file regardless of status.
func (s *Store) FindLatestTaskByFile(chatID int64, messageID int, fileKey string) (*Task, error) {
	t, err := scanTask(s.db.QueryRow(`SELECT `+taskCols+` FROM tasks
		WHERE chat_id=? AND message_id=? AND file_key=? ORDER BY id DESC LIMIT 1`, chatID, messageID, fileKey))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &t, nil
}
