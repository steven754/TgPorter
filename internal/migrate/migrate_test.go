package migrate

import (
	"context"
	"crypto/sha1"
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	"github.com/gotd/td/session"

	_ "modernc.org/sqlite"

	"github.com/steven754/TgPorter/internal/store"
)

// makeTelethonSession creates a synthetic Telethon .session SQLite file.
// The auth_key is synthetic test data, not a real credential.
func makeTelethonSession(t *testing.T, path string, dc int, addr string, port int) []byte {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	stmts := []string{
		`CREATE TABLE sessions (dc_id integer primary key, server_address text, port integer, auth_key blob, takeout_id integer)`,
		`CREATE TABLE entities (id integer primary key, hash integer not null, username text, phone integer, name text, date integer)`,
		`CREATE TABLE version (version integer primary key)`,
	}
	for _, q := range stmts {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	authKey := make([]byte, 256)
	for i := range authKey {
		authKey[i] = byte(i*7 + 13) // synthetic
	}
	if _, err := db.Exec(`INSERT INTO sessions(dc_id, server_address, port, auth_key) VALUES(?,?,?,?)`,
		dc, addr, port, authKey); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO entities(id, hash, username, name) VALUES(?,?,?,?)`,
		-1001234567890, 987654321, "synthetic_chan", "合成频道"); err != nil {
		t.Fatal(err)
	}
	return authKey
}

func TestTelethonSessionImport(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "user.session")
	authKey := makeTelethonSession(t, src, 5, "91.108.56.130", 443)

	ts, err := ReadTelethonSession(src)
	if err != nil {
		t.Fatal(err)
	}
	if ts.DCID != 5 || ts.ServerAddress != "91.108.56.130" || ts.Port != 443 {
		t.Fatalf("parsed %+v", ts)
	}
	dst := filepath.Join(dir, "user.gotd.session")
	dc, err := ImportTelethonSessionFile(context.Background(), src, dst)
	if err != nil {
		t.Fatal(err)
	}
	if dc != 5 {
		t.Fatalf("dc %d", dc)
	}
	fi, err := os.Stat(dst)
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode().Perm() != 0600 {
		t.Fatalf("gotd session perm %o, want 600", fi.Mode().Perm())
	}
	// Load back through gotd's own loader and verify fields.
	loader := session.Loader{Storage: &session.FileStorage{Path: dst}}
	data, err := loader.Load(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if data.DC != 5 || data.Addr != "91.108.56.130:443" {
		t.Fatalf("data dc=%d addr=%q", data.DC, data.Addr)
	}
	if len(data.AuthKey) != 256 {
		t.Fatalf("auth key len %d", len(data.AuthKey))
	}
	for i := range authKey {
		if data.AuthKey[i] != authKey[i] {
			t.Fatal("auth key bytes differ after import")
		}
	}
	// AuthKeyID must be SHA1(auth_key)[12:20].
	sum := sha1.Sum(authKey)
	wantID := sum[12:20]
	if len(data.AuthKeyID) != 8 {
		t.Fatalf("auth key id len %d", len(data.AuthKeyID))
	}
	for i := range wantID {
		if data.AuthKeyID[i] != wantID[i] {
			t.Fatal("auth key id mismatch")
		}
	}
	// Entities readable for source seeding.
	entities, err := ReadTelethonEntities(src)
	if err != nil || len(entities) != 1 || entities[0].Username != "synthetic_chan" {
		t.Fatalf("entities %+v err %v", entities, err)
	}
}

func TestTelethonSessionRejectsBadKey(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "bad.session")
	db, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = db.Exec(`CREATE TABLE sessions (dc_id integer primary key, server_address text, port integer, auth_key blob, takeout_id integer)`)
	_, _ = db.Exec(`INSERT INTO sessions VALUES(2, '149.154.167.51', 443, X'0102', NULL)`)
	db.Close()
	if _, err := ReadTelethonSession(path); err == nil {
		t.Fatal("short auth_key accepted")
	}
}

func TestParseEnvAndApply(t *testing.T) {
	env := ParseEnvBytes([]byte(`
# comment
BOT_TOKEN=111:synthetic
API_ID=12345
API_HASH=synthetic-hash
PROXY=http://192.168.31.6:7891
GROUP_BY_SOURCE=true
GROUP_BY_TYPE=false
SKIP_DUPLICATE=true
MAX_CONCURRENT=16
MAX_FILE_MB=0
RESUME_SCAN_LIMIT=500
ALLOWED_USERS=1001, 1002
NOTIFY_USER=1001
`))
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	imported, err := ApplyEnv(st, env, "/vol/downloads/tg")
	if err != nil {
		t.Fatal(err)
	}
	if len(imported) < 8 {
		t.Fatalf("imported %v", imported)
	}
	settings, _ := st.GetSettings()
	if settings.APIID != 12345 || settings.ProxyURL != "http://192.168.31.6:7891" ||
		!settings.GroupBySource || settings.GroupByType || settings.MaxConcurrent != 16 ||
		settings.ResumeScanLimit != 0 || settings.DownloadDir != "/vol/downloads/tg" ||
		len(settings.AllowedUsers) != 2 || settings.NotifyUserID != 1001 {
		t.Fatalf("settings %+v", settings)
	}
	if tok, _ := st.GetSecret(store.SecretBotToken); tok != "111:synthetic" {
		t.Fatalf("bot token not stored encrypted: %q", tok)
	}
	if h, _ := st.GetSecret(store.SecretAPIHash); h != "synthetic-hash" {
		t.Fatalf("api hash %q", h)
	}
}

func TestParseDownloadedJSONShapes(t *testing.T) {
	cases := []struct {
		name string
		raw  string
		want int
	}{
		{"composite list", `["-100123:45:doc:9", "-100123:46:doc:10"]`, 2},
		{"chat message list", `["-100123:45", "-100123:46"]`, 2},
		{"map to path", `{"-100123:45:doc:9": "/dl/a.mp4"}`, 1},
		{"chat to ids", `{"-100123": [45, 46, 47]}`, 3},
		{"objects", `[{"chat_id": -100123, "message_id": 45, "file_id": 9, "path": "/dl/a.mp4"}]`, 1},
		{"wrapper", `{"downloaded": ["-100123:45:doc:9"]}`, 1},
		{"empty", `[]`, 0},
	}
	for _, c := range cases {
		rows, err := ParseDownloadedJSON([]byte(c.raw))
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if len(rows) != c.want {
			t.Fatalf("%s: got %d rows %+v want %d", c.name, len(rows), rows, c.want)
		}
	}
	rows, _ := ParseDownloadedJSON([]byte(`["-100123:45:doc:9"]`))
	if rows[0].ChatID != -100123 || rows[0].MessageID != 45 || rows[0].FileKey != "doc:9" {
		t.Fatalf("row %+v", rows[0])
	}
	rows, _ = ParseDownloadedJSON([]byte(`["-100123:45"]`))
	if rows[0].FileKey != "*" {
		t.Fatalf("wildcard row %+v", rows[0])
	}
}

func TestImportDownloadedJSONIntoStore(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "downloaded.json")
	if err := os.WriteFile(path, []byte(`["-100123:45:doc:9", "-100123:46"]`), 0644); err != nil {
		t.Fatal(err)
	}
	st, err := store.Open(filepath.Join(dir, "data"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	parsed, inserted, err := ImportDownloadedJSON(st, path)
	if err != nil || parsed != 2 || inserted != 2 {
		t.Fatalf("parsed=%d inserted=%d err=%v", parsed, inserted, err)
	}
	seen, _, _ := st.DedupSeen(-100123, 46, "doc:whatever")
	if !seen {
		t.Fatal("imported wildcard row does not dedup")
	}
	// Re-import is idempotent.
	_, inserted, _ = ImportDownloadedJSON(st, path)
	if inserted != 0 {
		t.Fatalf("re-import inserted %d", inserted)
	}
}

func TestParseDownloadedBareIDs(t *testing.T) {
	for _, raw := range []string{`[123,456]`, `["123","456"]`, `{"ids":[123]}`, `[{"file_id":123,"path":"/x.mp4"}]`} {
		rows, err := ParseDownloadedJSON([]byte(raw))
		if err != nil || len(rows) == 0 || rows[0].FileKey != "doc:123" {
			t.Fatalf("%s -> %+v %v", raw, rows, err)
		}
	}
}
