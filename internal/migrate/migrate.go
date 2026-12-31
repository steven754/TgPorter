// Package migrate imports an existing tg-saver (Telethon) installation:
//
//   - user.session / bot.session (Telethon SQLite) -> gotd session storage,
//     reusing the same auth_key so no re-login is needed. gotd's
//     session.Data is exactly {DC, Addr, AuthKey, AuthKeyID, Salt, Config};
//     Telethon stores {dc_id, server_address, port, auth_key} in its
//     `sessions` table, and AuthKeyID is derived as SHA1(auth_key)[12:20]
//     (crypto.Key.WithID). gotd itself ships session.TelethonSession for
//     Telethon StringSessions, proving the same auth_key is portable
//     between the two MTProto stacks. Salt/Config are not stored by
//     Telethon; gotd renegotiates them on connect.
//   - .env configuration -> settings + encrypted secrets.
//   - downloaded.json -> dedup table.
//   - download directory is reused as-is (grouped layout is compatible).
//
// IMPORTANT (dual-online conflict): the imported auth_key is the SAME
// credential the old container uses. Telegram may invalidate the session
// (AUTH_KEY_DUPLICATED / SESSION_REVOKED) if two clients use one auth_key
// concurrently. Migration therefore imports with MigrationPending=true
// and does not start clients until the user confirms the old container is
// stopped and activates. Optional one-shot verification also briefly
// connects with the same key and carries the same risk.
package migrate

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

	"github.com/gotd/td/crypto"
	"github.com/gotd/td/session"

	_ "modernc.org/sqlite"

	"github.com/steven754/TgPorter/internal/store"
)

// TelethonSession is one row of Telethon's `sessions` table.
// AuthKey is sensitive: never log it.
type TelethonSession struct {
	DCID          int
	ServerAddress string
	Port          int
	AuthKey       []byte
}

// ReadTelethonSession opens a Telethon .session SQLite file read-only and
// extracts the session row.
func ReadTelethonSession(path string) (*TelethonSession, error) {
	if _, err := os.Stat(path); err != nil {
		return nil, err
	}
	dsn := "file:" + path + "?mode=ro&_pragma=query_only(1)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	var s TelethonSession
	err = db.QueryRow(`SELECT dc_id, server_address, port, auth_key FROM sessions LIMIT 1`).
		Scan(&s.DCID, &s.ServerAddress, &s.Port, &s.AuthKey)
	if err != nil {
		return nil, fmt.Errorf("read telethon sessions table: %w", err)
	}
	if len(s.AuthKey) != 256 {
		return nil, fmt.Errorf("auth_key length %d, want 256 (not a valid Telethon session?)", len(s.AuthKey))
	}
	if s.DCID <= 0 || s.ServerAddress == "" || s.Port <= 0 {
		return nil, fmt.Errorf("incomplete telethon session (dc=%d addr=%q port=%d)", s.DCID, s.ServerAddress, s.Port)
	}
	return &s, nil
}

// ToGotdData converts to gotd session.Data. AuthKeyID is derived exactly
// as gotd does for its own sessions (and as session.TelethonSession does
// for StringSessions).
func (s *TelethonSession) ToGotdData() *session.Data {
	var key crypto.Key
	copy(key[:], s.AuthKey)
	id := key.WithID().ID
	authKey := make([]byte, 256)
	copy(authKey, s.AuthKey)
	return &session.Data{
		DC:        s.DCID,
		Addr:      net.JoinHostPort(s.ServerAddress, strconv.Itoa(s.Port)),
		AuthKey:   authKey,
		AuthKeyID: id[:],
		// Salt and Config: Telethon does not persist them; gotd
		// renegotiates server salt / config on connect.
	}
}

// ImportTelethonSessionFile converts src (Telethon .session) into a gotd
// session file at dst (0600). Returns DC id for reporting (never the key).
func ImportTelethonSessionFile(ctx context.Context, src, dst string) (dc int, err error) {
	ts, err := ReadTelethonSession(src)
	if err != nil {
		return 0, err
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0700); err != nil {
		return 0, err
	}
	loader := session.Loader{Storage: &session.FileStorage{Path: dst}}
	if err := loader.Save(ctx, ts.ToGotdData()); err != nil {
		return 0, err
	}
	if err := os.Chmod(dst, 0600); err != nil {
		return 0, err
	}
	return ts.DCID, nil
}

// TelethonEntity is one row of Telethon's `entities` table (access hashes
// for known peers), useful to seed sources without resolving usernames.
type TelethonEntity struct {
	ID       int64
	Hash     int64
	Username string
	Name     string
}

func ReadTelethonEntities(path string) ([]TelethonEntity, error) {
	dsn := "file:" + path + "?mode=ro&_pragma=query_only(1)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	rows, err := db.Query(`SELECT id, hash, username, name FROM entities`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []TelethonEntity
	for rows.Next() {
		var e TelethonEntity
		var username, name sql.NullString
		if err := rows.Scan(&e.ID, &e.Hash, &username, &name); err != nil {
			return nil, err
		}
		e.Username = username.String
		e.Name = name.String
		out = append(out, e)
	}
	return out, rows.Err()
}

// ---------- .env ----------

// ParseEnv parses a dotenv file into a map. Supports KEY=VALUE, quotes,
// comments and `export ` prefixes.
func ParseEnv(path string) (map[string]string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return ParseEnvBytes(raw), nil
}

func ParseEnvBytes(raw []byte) map[string]string {
	out := map[string]string{}
	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		line = strings.TrimPrefix(line, "export ")
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		k = strings.TrimSpace(k)
		v = strings.TrimSpace(v)
		if len(v) >= 2 && ((v[0] == '"' && v[len(v)-1] == '"') || (v[0] == '\'' && v[len(v)-1] == '\'')) {
			v = v[1 : len(v)-1]
		} else if i := strings.Index(v, " #"); i >= 0 {
			v = strings.TrimSpace(v[:i])
		}
		out[k] = v
	}
	return out
}

func envBool(v string, def bool) bool {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "true", "1", "yes", "on":
		return true
	case "false", "0", "no", "off":
		return false
	}
	return def
}

func envInt(v string, def int64) int64 {
	n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
	if err != nil {
		return def
	}
	return n
}

// ApplyEnv maps tg-saver .env keys onto settings + secrets. Returns the
// list of imported item names (never values of secrets).
func ApplyEnv(st *store.Store, env map[string]string, downloadDir string) ([]string, error) {
	settings, err := st.GetSettings()
	if err != nil {
		return nil, err
	}
	var imported []string
	get := func(keys ...string) (string, bool) {
		for _, k := range keys {
			if v, ok := env[k]; ok && strings.TrimSpace(v) != "" {
				return v, true
			}
		}
		return "", false
	}
	if v, ok := get("API_ID"); ok {
		settings.APIID = envInt(v, settings.APIID)
		imported = append(imported, "API_ID")
	}
	if v, ok := get("API_HASH"); ok {
		if err := st.SetSecret(store.SecretAPIHash, v); err != nil {
			return imported, err
		}
		imported = append(imported, "API_HASH(加密)")
	}
	if v, ok := get("BOT_TOKEN"); ok {
		if err := st.SetSecret(store.SecretBotToken, v); err != nil {
			return imported, err
		}
		imported = append(imported, "BOT_TOKEN(加密)")
	}
	if v, ok := get("PROXY", "PROXY_URL", "HTTP_PROXY", "HTTPS_PROXY", "SOCKS5_PROXY"); ok {
		settings.ProxyURL = normalizeProxy(v)
		imported = append(imported, "代理")
	}
	if v, ok := get("PROXY_HOST"); ok {
		port := env["PROXY_PORT"]
		if port == "" {
			port = "7891"
		}
		scheme := strings.ToLower(env["PROXY_TYPE"])
		if scheme == "" {
			scheme = "http"
		}
		settings.ProxyURL = fmt.Sprintf("%s://%s:%s", scheme, v, port)
		imported = append(imported, "代理")
	}
	if v, ok := get("PROXY_USERNAME", "PROXY_USER"); ok {
		settings.ProxyUser = v
	}
	if v, ok := get("PROXY_PASSWORD", "PROXY_PASS"); ok {
		_ = st.SetSecret(store.SecretProxyPass, v)
	}
	if v, ok := get("GROUP_BY_SOURCE"); ok {
		settings.GroupBySource = envBool(v, settings.GroupBySource)
		imported = append(imported, "按来源分组")
	}
	if v, ok := get("GROUP_BY_TYPE"); ok {
		settings.GroupByType = envBool(v, settings.GroupByType)
		imported = append(imported, "按类型分组")
	}
	if v, ok := get("SKIP_DUPLICATE"); ok {
		settings.SkipDuplicate = envBool(v, settings.SkipDuplicate)
		imported = append(imported, "去重开关")
	}
	if v, ok := get("MAX_CONCURRENT"); ok {
		settings.MaxConcurrent = int(envInt(v, int64(settings.MaxConcurrent)))
		imported = append(imported, "同时下载数")
	}
	if v, ok := get("MAX_FILE_MB"); ok {
		settings.MaxFileMB = envInt(v, settings.MaxFileMB)
		imported = append(imported, "单文件上限")
	}
	if v, ok := get("RESUME_SCAN_LIMIT"); ok {
		settings.ResumeScanLimit = int(envInt(v, int64(settings.ResumeScanLimit)))
		imported = append(imported, "历史回扫条数")
	}
	if v, ok := get("ALLOWED_USERS"); ok {
		settings.AllowedUsers = parseIDList(v)
		imported = append(imported, "白名单")
	}
	if v, ok := get("NOTIFY_USER", "NOTIFY_USER_ID"); ok {
		settings.NotifyUserID = envInt(v, settings.NotifyUserID)
		imported = append(imported, "通知用户")
	}
	if v, ok := get("FILENAME_TEMPLATE"); ok {
		settings.FilenameTemplate = v
		imported = append(imported, "文件名模板")
	}
	if downloadDir != "" {
		settings.DownloadDir = downloadDir
		imported = append(imported, "下载目录")
	} else if v, ok := get("DOWNLOAD_DIR", "DOWNLOADS_DIR"); ok {
		settings.DownloadDir = v
		imported = append(imported, "下载目录")
	}
	settings.Normalize()
	if err := st.SaveSettings(settings); err != nil {
		return imported, err
	}
	return imported, nil
}

func normalizeProxy(v string) string {
	v = strings.TrimSpace(v)
	if strings.Contains(v, "://") {
		return v
	}
	// Bare host:port in tg-saver configs is an HTTP proxy.
	return "http://" + v
}

func parseIDList(v string) []int64 {
	var out []int64
	for _, part := range strings.FieldsFunc(v, func(r rune) bool {
		return r == ',' || r == ';' || r == ' ' || r == '\t'
	}) {
		if n, err := strconv.ParseInt(strings.TrimSpace(part), 10, 64); err == nil && n != 0 {
			out = append(out, n)
		}
	}
	if out == nil {
		out = []int64{}
	}
	return out
}

// ---------- downloaded.json ----------

var (
	// "chat:message:file" / "chat_message_file" style composite keys.
	compositeKeyRe = regexp.MustCompile(`^(-?\d+)[:_](\d+)[:_](.+)$`)
	chatMsgRe      = regexp.MustCompile(`^(-?\d+)[:_](\d+)$`)
)

// ParseDownloadedJSON tolerantly parses tg-saver's downloaded.json dedup
// file. Supported shapes:
//   - ["-100123:456:doc:789", ...]           composite string keys
//   - ["-100123:456", ...]                    chat:message
//   - {"-100123:456": "path", ...}            map key -> path
//   - {"-100123": [456, 457]}                 chat -> message ids
//   - [{"chat_id":..,"message_id":..,"file_id"/"file_key":..,"path":..}, ...]
//   - {"downloaded": [...]} / {"items": [...]} wrappers
//
// Rows without a file key are stored with file_key "*"; the store's
// dedup check matches "*" against any file in that message.
func ParseDownloadedJSON(raw []byte) ([]store.DedupRow, error) {
	var root any
	if err := json.Unmarshal(raw, &root); err != nil {
		return nil, fmt.Errorf("parse downloaded.json: %w", err)
	}
	var rows []store.DedupRow
	var walk func(v any)
	addString := func(s, path string) {
		s = strings.TrimSpace(s)
		if n, err := strconv.ParseInt(s, 10, 64); err == nil && n > 0 {
			// Bare file/document id list.
			rows = append(rows, store.DedupRow{ChatID: 0, MessageID: 0, FileKey: fmt.Sprintf("doc:%d", n), Path: path})
			return
		}
		if m := compositeKeyRe.FindStringSubmatch(s); m != nil {
			chatID, _ := strconv.ParseInt(m[1], 10, 64)
			msgID, _ := strconv.Atoi(m[2])
			rows = append(rows, store.DedupRow{ChatID: chatID, MessageID: msgID, FileKey: m[3], Path: path})
			return
		}
		if m := chatMsgRe.FindStringSubmatch(s); m != nil {
			chatID, _ := strconv.ParseInt(m[1], 10, 64)
			msgID, _ := strconv.Atoi(m[2])
			rows = append(rows, store.DedupRow{ChatID: chatID, MessageID: msgID, FileKey: "*", Path: path})
		}
	}
	walk = func(v any) {
		switch t := v.(type) {
		case []any:
			for _, item := range t {
				if n := toInt64(item); n > 0 {
					rows = append(rows, store.DedupRow{FileKey: fmt.Sprintf("doc:%d", n)})
					continue
				}
				walk(item)
			}
		case string:
			addString(t, "")
		case map[string]any:
			// Object record form (chat_id optional: file-id-only rows
			// still dedup via file_key).
			if _, hasChat := t["chat_id"]; hasChat || t["file_id"] != nil || t["document_id"] != nil || t["file_key"] != nil {
				row := store.DedupRow{FileKey: "*"}
				row.ChatID = toInt64(t["chat_id"])
				row.MessageID = int(toInt64(t["message_id"]))
				if fk, ok := t["file_key"].(string); ok && fk != "" {
					row.FileKey = fk
				} else if fid := toInt64(t["file_id"]); fid != 0 {
					row.FileKey = fmt.Sprintf("doc:%d", fid)
				} else if fid := toInt64(t["document_id"]); fid != 0 {
					row.FileKey = fmt.Sprintf("doc:%d", fid)
				}
				if p, ok := t["path"].(string); ok {
					row.Path = p
				}
				row.Size = toInt64(t["size"])
				if (row.ChatID != 0 && row.MessageID != 0) || row.FileKey != "*" {
					rows = append(rows, row)
				}
				return
			}
			for k, val := range t {
				switch vv := val.(type) {
				case string:
					// key -> path, or wrapper with string value
					before := len(rows)
					addString(k, vv)
					if len(rows) == before {
						// Not a composite key; maybe a wrapper field.
						continue
					}
				case []any:
					// chat -> [message ids] OR wrapper {"downloaded":[...]}
					if chatID, err := strconv.ParseInt(k, 10, 64); err == nil {
						for _, item := range vv {
							if msgID := toInt64(item); msgID != 0 {
								rows = append(rows, store.DedupRow{ChatID: chatID, MessageID: int(msgID), FileKey: "*"})
							} else {
								walk(item)
							}
						}
					} else {
						walk(vv)
					}
				case map[string]any:
					walk(vv)
				case float64:
					addString(k, "")
				}
			}
		}
	}
	walk(root)
	return rows, nil
}

func toInt64(v any) int64 {
	switch t := v.(type) {
	case float64:
		return int64(t)
	case string:
		n, _ := strconv.ParseInt(strings.TrimSpace(t), 10, 64)
		return n
	case json.Number:
		n, _ := t.Int64()
		return n
	}
	return 0
}

// ImportDownloadedJSON reads and imports the file; returns parsed/inserted.
func ImportDownloadedJSON(st *store.Store, path string) (parsed, inserted int, err error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return 0, 0, err
	}
	rows, err := ParseDownloadedJSON(raw)
	if err != nil {
		return 0, 0, err
	}
	inserted, err = st.DedupAddBatch(rows)
	return len(rows), inserted, err
}
