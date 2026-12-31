package api

// Integration tests for the frontend contract: every fetch() call in
// internal/web/index.html must have a route and return fields the
// frontend actually reads.

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/steven754/TgPorter/internal/store"
)

func doReq(t *testing.T, h http.Handler, method, path, body string) (int, map[string]any, string) {
	t.Helper()
	var rdr *strings.Reader
	if body != "" {
		rdr = strings.NewReader(body)
	} else {
		rdr = strings.NewReader("")
	}
	req := httptest.NewRequest(method, path, rdr)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	raw := rec.Body.String()
	var m map[string]any
	_ = json.Unmarshal([]byte(raw), &m)
	return rec.Code, m, raw
}

func seedFrontendData(t *testing.T, srv *Server, root string) (taskID, sourceID int64) {
	t.Helper()
	src, err := srv.St.UpsertSource(store.Source{
		ChatID: -100123, PeerType: "channel", Username: "example_a",
		Title: "来源频道 A", Enabled: true, Types: []string{"video", "photo"},
	}, true)
	if err != nil {
		t.Fatal(err)
	}
	task, err := srv.St.CreateTask(store.Task{
		ChatID: -100123, MessageID: 42, FileKey: "doc:1",
		SourceTitle: "来源频道 A", FileName: "69.mp4", MediaType: "video",
		Size: 1000, Downloaded: 400, Status: store.StatusQueued,
	})
	if err != nil {
		t.Fatal(err)
	}
	_, _ = srv.St.AddNotification("completed", "下载完成", "69.mp4")
	srv.St.AddLog("info", "download", "开始下载 69.mp4")
	srv.St.AddLog("error", "system", "示例错误日志")
	dir := filepath.Join(root, "来源频道 A", "视频")
	if err := os.MkdirAll(dir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "69.mp4"), []byte("fake-video-bytes"), 0644); err != nil {
		t.Fatal(err)
	}
	return task.ID, src.ID
}

func TestFrontendIndexAndGatewayPaths(t *testing.T) {
	srv, _ := newTestServer(t)
	h := srv.Handler()
	for _, path := range []string{"/", "/app/tgporter", "/app/tgporter/"} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest("GET", path, nil))
		body := rec.Body.String()
		if rec.Code != 200 || !strings.Contains(body, "TG搬运工") {
			t.Fatalf("%s code=%d", path, rec.Code)
		}
		wantBase := `<base href="/">`
		if strings.HasPrefix(path, "/app/") {
			wantBase = `<base href="/app/tgporter/">`
		}
		if !strings.Contains(body, wantBase) {
			t.Fatalf("%s missing %s (relative api/ would mis-resolve)", path, wantBase)
		}
	}
	// API under gateway prefix and plain path both work.
	for _, path := range []string{"/api/overview", "/app/tgporter/api/overview", "/app/tgporter/api/tasks", "/app/tgporter/api/settings"} {
		code, _, raw := doReq(t, h, "GET", path, "")
		if code != 200 {
			t.Fatalf("%s code=%d body=%s", path, code, raw)
		}
	}
}

func TestFrontendOverviewTasksSources(t *testing.T) {
	srv, root := newTestServer(t)
	taskID, sourceID := seedFrontendData(t, srv, root)
	h := srv.Handler()

	code, o, raw := doReq(t, h, "GET", "/api/overview", "")
	if code != 200 {
		t.Fatalf("overview %d %s", code, raw)
	}
	for _, key := range []string{"configured", "userAccount", "bot", "proxy", "today", "sources", "storage", "concurrency", "notifications"} {
		if _, ok := o[key]; !ok {
			t.Fatalf("overview missing %s: %s", key, raw)
		}
	}
	if o["configured"] != false {
		t.Fatalf("fresh install should be unconfigured: %v", o["configured"])
	}
	ua := o["userAccount"].(map[string]any)
	if _, ok := ua["loggedIn"]; !ok {
		t.Fatalf("userAccount.loggedIn missing: %v", ua)
	}
	notifs := o["notifications"].([]any)
	if len(notifs) == 0 {
		t.Fatal("overview notifications empty")
	}
	n0 := notifs[0].(map[string]any)
	if n0["title"] == "" || n0["time"].(float64) < 1e12 {
		t.Fatalf("notification view wrong (time must be ms): %v", n0)
	}

	code, tr, raw := doReq(t, h, "GET", "/api/tasks", "")
	if code != 200 {
		t.Fatalf("tasks %d %s", code, raw)
	}
	tasks := tr["tasks"].([]any)
	if len(tasks) != 1 {
		t.Fatalf("tasks len %d", len(tasks))
	}
	tk := tasks[0].(map[string]any)
	for _, key := range []string{"id", "fileName", "source", "type", "status", "totalBytes", "downloadedBytes", "speed", "etaSeconds"} {
		if _, ok := tk[key]; !ok {
			t.Fatalf("task missing %s: %v", key, tk)
		}
	}
	if tk["fileName"] != "69.mp4" || tk["type"] != "video" {
		t.Fatalf("task view wrong: %v", tk)
	}
	// priority alias (frontend) + pause/resume/cancel routes exist.
	for _, action := range []string{"priority", "prioritize", "pause", "resume", "cancel", "retry"} {
		code, _, raw := doReq(t, h, "POST", fmt.Sprintf("/api/tasks/%d/%s", taskID, action), `{}`)
		if code == 404 {
			t.Fatalf("task action %s 404: %s", action, raw)
		}
	}

	code, sr, raw := doReq(t, h, "GET", "/api/sources", "")
	if code != 200 {
		t.Fatalf("sources %d %s", code, raw)
	}
	sources := sr["sources"].([]any)
	if len(sources) != 1 {
		t.Fatalf("sources len %d", len(sources))
	}
	so := sources[0].(map[string]any)
	for _, key := range []string{"id", "name", "kind", "enabled", "saveDir", "types", "maxFileMB", "todayCount", "link"} {
		if _, ok := so[key]; !ok {
			t.Fatalf("source missing %s: %v", key, so)
		}
	}
	if so["name"] != "来源频道 A" || so["kind"] != "频道" {
		t.Fatalf("source view wrong: %v", so)
	}
	types := fmt.Sprint(so["types"])
	if !strings.Contains(types, "image") || strings.Contains(types, "photo") {
		t.Fatalf("source types must be frontend names: %v", so["types"])
	}
	// toggle via PUT {enabled} must not wipe title/types
	code, _, raw = doReq(t, h, "PUT", fmt.Sprintf("/api/sources/%d", sourceID), `{"enabled":false}`)
	if code != 200 {
		t.Fatalf("toggle %d %s", code, raw)
	}
	got, _ := srv.St.GetSource(sourceID)
	if got.Enabled || got.Title != "来源频道 A" || len(got.Types) != 2 {
		t.Fatalf("toggle wiped fields: %+v", got)
	}
	// edit via frontend form shape
	code, _, raw = doReq(t, h, "PUT", fmt.Sprintf("/api/sources/%d", sourceID),
		`{"saveDir":"sub","types":["video","image","file"],"maxFileMB":500,"rescan":"new"}`)
	if code != 200 {
		t.Fatalf("edit source %d %s", code, raw)
	}
	got, _ = srv.St.GetSource(sourceID)
	if got.SaveDir != "sub" || got.MaxFileMB != 500 {
		t.Fatalf("edit not applied: %+v", got)
	}
	joined := strings.Join(got.Types, ",")
	if !strings.Contains(joined, "photo") || !strings.Contains(joined, "document") {
		t.Fatalf("frontend types not mapped to backend: %v", got.Types)
	}
	// rescan alias (async; user client not authorized -> logged, still 202)
	code, _, raw = doReq(t, h, "POST", fmt.Sprintf("/api/sources/%d/rescan", sourceID), `{}`)
	if code != 202 {
		t.Fatalf("rescan %d %s", code, raw)
	}
	code, _, _ = doReq(t, h, "DELETE", fmt.Sprintf("/api/sources/%d", sourceID), "")
	if code != 200 {
		t.Fatalf("delete source %d", code)
	}
}

func TestFrontendLibrary(t *testing.T) {
	srv, root := newTestServer(t)
	seedFrontendData(t, srv, root)
	h := srv.Handler()

	code, lib, raw := doReq(t, h, "GET", "/api/library", "")
	if code != 200 {
		t.Fatalf("library %d %s", code, raw)
	}
	items, ok := lib["items"].([]any)
	if !ok || len(items) != 1 {
		t.Fatalf("library items: %s", raw)
	}
	it := items[0].(map[string]any)
	for _, key := range []string{"id", "fileName", "source", "type", "sizeBytes", "modifiedAt", "path"} {
		if _, ok := it[key]; !ok {
			t.Fatalf("library item missing %s: %v", key, it)
		}
	}
	if it["source"] != "来源频道 A" || it["type"] != "video" {
		t.Fatalf("library item wrong: %v", it)
	}
	id := it["id"].(string)
	// preview by id with Range
	req := httptest.NewRequest("GET", "/api/library/file?id="+id, nil)
	req.Header.Set("Range", "bytes=0-3")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 206 || rec.Body.String() != "fake" {
		t.Fatalf("preview by id code=%d body=%q", rec.Code, rec.Body.String())
	}
	// open-dir
	code, od, raw := doReq(t, h, "POST", "/api/library/open-dir", fmt.Sprintf(`{"id":%q}`, id))
	if code != 200 || od["dir"] == "" {
		t.Fatalf("open-dir %d %s", code, raw)
	}
	// DELETE library {id} -> recycle bin
	code, del, raw := doReq(t, h, "DELETE", "/api/library", fmt.Sprintf(`{"id":%q}`, id))
	if code != 200 || del["recycled"] != true {
		t.Fatalf("delete library %d %s", code, raw)
	}
	if _, err := os.Stat(filepath.Join(root, "来源频道 A", "视频", "69.mp4")); !os.IsNotExist(err) {
		t.Fatal("file not moved to recycle bin")
	}
}

func TestFrontendSettingsRoundTrip(t *testing.T) {
	srv, root := newTestServer(t)
	h := srv.Handler()
	_ = srv.St.SetSecret(store.SecretBotToken, "999:synthetic-token-value")
	_ = srv.St.SetSecret(store.SecretAPIHash, "synthetic-api-hash-value")

	code, s0, raw := doReq(t, h, "GET", "/api/settings", "")
	if code != 200 {
		t.Fatalf("settings %d %s", code, raw)
	}
	for _, key := range []string{"maxConcurrent", "groupBySource", "groupByType", "skipDuplicate",
		"fileNameTemplate", "maxFileMB", "resumeScanLimit", "saveDir", "apiIdMasked",
		"apiHashMasked", "botTokenMasked", "botUsername", "proxy", "whitelist", "notifyUser", "notify"} {
		if _, ok := s0[key]; !ok {
			t.Fatalf("settings missing %s: %s", key, raw)
		}
	}
	if strings.Contains(raw, "synthetic-token") || strings.Contains(raw, "synthetic-api-hash") {
		t.Fatalf("settings leak secret: %s", raw)
	}
	notify := s0["notify"].(map[string]any)
	for _, kind := range []string{"internal", "wecom", "dingtalk", "feishu", "webhook", "email", "bark", "serverchan", "pushplus", "ntfy", "tgbot"} {
		if _, ok := notify[kind]; !ok {
			t.Fatalf("notify missing kind %s", kind)
		}
	}

	// 1) download settings partial PUT
	code, _, raw = doReq(t, h, "PUT", "/api/settings",
		fmt.Sprintf(`{"maxConcurrent":8,"groupBySource":true,"groupByType":false,"skipDuplicate":true,"fileNameTemplate":"{来源}_{原名}","maxFileMB":100,"resumeScanLimit":50,"saveDir":%q}`, root))
	if code != 200 {
		t.Fatalf("put download %d %s", code, raw)
	}
	// 2) proxy partial PUT must not wipe download settings
	code, _, raw = doReq(t, h, "PUT", "/api/settings",
		`{"proxy":{"enabled":true,"type":"http","host":"192.168.31.6","port":7891,"username":"","password":""}}`)
	if code != 200 {
		t.Fatalf("put proxy %d %s", code, raw)
	}
	// 3) whitelist partial PUT
	code, _, raw = doReq(t, h, "PUT", "/api/settings",
		`{"whitelist":["@mary","123456"],"notifyUser":"123456"}`)
	if code != 200 {
		t.Fatalf("put whitelist %d %s", code, raw)
	}
	// 4) notify channel partial PUT (wecom + internal)
	code, _, raw = doReq(t, h, "PUT", "/api/settings",
		`{"notify":{"wecom":{"enabled":true,"webhook":"https://example.invalid/hook?key=secretkey","events":{"completed":true,"failed":true,"sessionExpired":false}}}}`)
	if code != 200 {
		t.Fatalf("put notify %d %s", code, raw)
	}
	code, _, raw = doReq(t, h, "PUT", "/api/settings",
		`{"notify":{"internal":{"enabled":true,"events":{"completed":true,"failed":false,"sessionExpired":true}}}}`)
	if code != 200 {
		t.Fatalf("put internal %d %s", code, raw)
	}

	code, s1, raw := doReq(t, h, "GET", "/api/settings", "")
	if code != 200 {
		t.Fatalf("get settings %d %s", code, raw)
	}
	if s1["maxConcurrent"].(float64) != 8 || s1["groupByType"] != false ||
		s1["fileNameTemplate"] != "{来源}_{原名}" || s1["saveDir"] != root {
		t.Fatalf("download settings wiped/changed: %s", raw)
	}
	proxy := s1["proxy"].(map[string]any)
	if proxy["enabled"] != true || proxy["type"] != "http" || proxy["host"] != "192.168.31.6" || proxy["port"].(float64) != 7891 {
		t.Fatalf("proxy view wrong: %v", proxy)
	}
	wl := fmt.Sprint(s1["whitelist"])
	if !strings.Contains(wl, "@mary") || !strings.Contains(wl, "123456") {
		t.Fatalf("whitelist wrong: %v", s1["whitelist"])
	}
	if s1["notifyUser"] != "123456" {
		t.Fatalf("notifyUser wrong: %v", s1["notifyUser"])
	}
	wecom := s1["notify"].(map[string]any)["wecom"].(map[string]any)
	if wecom["enabled"] != true || wecom["webhookMasked"] == "" || wecom["webhookMasked"] == nil {
		t.Fatalf("wecom view wrong: %v", wecom)
	}
	if strings.Contains(raw, "secretkey") {
		t.Fatalf("webhook secret leaked: %s", raw)
	}
	ev := wecom["events"].(map[string]any)
	if ev["completed"] != true || ev["sessionExpired"] != false {
		t.Fatalf("wecom events wrong: %v", ev)
	}
	internal := s1["notify"].(map[string]any)["internal"].(map[string]any)
	iev := internal["events"].(map[string]any)
	if iev["failed"] != false || iev["sessionExpired"] != true {
		t.Fatalf("internal events wrong: %v", iev)
	}
	// backend state really applied
	st, _ := srv.St.GetSettings()
	if st.MaxConcurrent != 8 || st.ProxyURL != "http://192.168.31.6:7891" ||
		len(st.AllowedUsers) != 1 || len(st.AllowedUserNames) != 1 || st.NotifyUserID != 123456 {
		t.Fatalf("backend settings wrong: %+v", st)
	}
	channels, _ := srv.St.ListNotifyChannels()
	found := false
	for _, ch := range channels {
		if ch.Kind == "wecom" && ch.Config["webhook_url"] == "https://example.invalid/hook?key=secretkey" &&
			ch.Events["completed"] && !ch.Events["session_invalid"] {
			found = true
		}
	}
	if !found {
		t.Fatalf("wecom channel not stored mapped: %+v", channels)
	}
	// notify/test/{kind}: internal works; unconfigured kind errors clearly
	code, nt, raw := doReq(t, h, "POST", "/api/notify/test/internal", `{}`)
	if code != 200 || nt["message"] == "" {
		t.Fatalf("notify test internal %d %s", code, raw)
	}
	code, _, _ = doReq(t, h, "POST", "/api/notify/test/bark", `{}`)
	if code == 404 || code == 200 {
		t.Fatalf("notify test unconfigured bark code=%d", code)
	}
	// read-all
	code, _, raw = doReq(t, h, "POST", "/api/notify/read-all", `{}`)
	if code != 200 {
		t.Fatalf("read-all %d %s", code, raw)
	}
}

func TestFrontendWizardAndLogs(t *testing.T) {
	srv, root := newTestServer(t)
	seedFrontendData(t, srv, root)
	h := srv.Handler()

	// api-credentials camelCase with string apiId
	code, _, raw := doReq(t, h, "POST", "/api/wizard/api-credentials",
		`{"apiId":"12345678","apiHash":"synthetic-hash-123456"}`)
	if code != 200 {
		t.Fatalf("api-credentials %d %s", code, raw)
	}
	st, _ := srv.St.GetSettings()
	if st.APIID != 12345678 || !srv.St.HasSecret(store.SecretAPIHash) {
		t.Fatalf("api credentials not saved: %+v", st)
	}
	// wizard state
	code, ws, raw := doReq(t, h, "GET", "/api/wizard/state", "")
	if code != 200 || ws["configured"] != false {
		t.Fatalf("wizard state %d %s", code, raw)
	}
	// complete with saveDir
	code, wc, raw := doReq(t, h, "POST", "/api/wizard/complete",
		fmt.Sprintf(`{"saveDir":%q,"proxy":""}`, root))
	if code != 200 || wc["saveDir"] != root {
		t.Fatalf("wizard complete %d %s", code, raw)
	}
	// proxy-test frontend shape: unreachable proxy -> HTTP error + error field
	code, pt, raw := doReq(t, h, "POST", "/api/wizard/proxy-test",
		`{"proxy":"http://127.0.0.1:1"}`)
	if code == 200 || pt["error"] == "" {
		t.Fatalf("proxy-test should fail visibly code=%d %s", code, raw)
	}
	// login/bot-token routes exist. Use a fresh unconfigured server with a
	// dead proxy so these fail fast instead of waiting on real Telegram.
	srv2, _ := newTestServer(t)
	st2, _ := srv2.St.GetSettings()
	st2.ProxyURL = "http://127.0.0.1:1"
	_ = srv2.St.SaveSettings(st2)
	h2 := srv2.Handler()
	code, _, _ = doReq(t, h2, "POST", "/api/wizard/login/send-code", `{"phone":"+8613800000000","proxy":""}`)
	if code == 404 {
		t.Fatal("wizard/login/send-code 404")
	}
	code, _, _ = doReq(t, h2, "POST", "/api/wizard/login/verify", `{"phone":"+8613800000000","code":"12345","password":"","saveDir":"`+root+`","proxy":""}`)
	if code == 404 {
		t.Fatal("wizard/login/verify 404")
	}
	code, _, _ = doReq(t, h2, "POST", "/api/wizard/bot-token", `{"token":"123:invalid"}`)
	if code == 404 {
		t.Fatal("wizard/bot-token 404")
	}

	// logs frontend filters
	for _, path := range []string{
		"/api/logs?level=all&category=all",
		"/api/logs?level=error&category=error",
		"/api/logs?level=all&category=download",
	} {
		code, lr, raw := doReq(t, h, "GET", path, "")
		if code != 200 {
			t.Fatalf("%s %d %s", path, code, raw)
		}
		logs := lr["logs"].([]any)
		if len(logs) == 0 {
			t.Fatalf("%s empty", path)
		}
		l0 := logs[0].(map[string]any)
		if l0["time"].(float64) < 1e12 || l0["message"] == "" {
			t.Fatalf("log view wrong: %v", l0)
		}
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/api/logs/export?level=all&category=all", nil))
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), "69.mp4") {
		t.Fatalf("logs export code=%d body=%s", rec.Code, rec.Body.String())
	}
}

func TestFrontendMigrateShape(t *testing.T) {
	srv, root := newTestServer(t)
	h := srv.Handler()
	oldData := t.TempDir()
	if err := os.WriteFile(filepath.Join(oldData, "downloaded.json"),
		[]byte(`["-100123:42","-100123:43"]`), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(oldData, ".env"),
		[]byte("API_ID=87654321\nAPI_HASH=synthetic-migrate-hash\nBOT_TOKEN=111:synthetic-bot-token\nMAX_CONCURRENT=4\n"), 0600); err != nil {
		t.Fatal(err)
	}
	body := fmt.Sprintf(`{"dataDir":%q,"downloadDir":%q,"oldContainerStopped":true}`, oldData, root)
	code, mr, raw := doReq(t, h, "POST", "/api/migrate", body)
	if code != 200 {
		t.Fatalf("migrate %d %s", code, raw)
	}
	imp, ok := mr["imported"].(map[string]any)
	if !ok {
		t.Fatalf("imported must be object for frontend: %s", raw)
	}
	if imp["config"] != true || imp["session"] != false {
		t.Fatalf("imported flags wrong: %v", imp)
	}
	if imp["dedupRecords"].(float64) != 2 {
		t.Fatalf("dedupRecords wrong: %v", imp)
	}
	if imp["downloadDir"] != root {
		t.Fatalf("downloadDir wrong: %v", imp)
	}
	if mr["loginFree"] != false || mr["message"] == "" {
		t.Fatalf("loginFree/message wrong: %s", raw)
	}
	st, _ := srv.St.GetSettings()
	if st.APIID != 87654321 || st.MaxConcurrent != 4 || st.DownloadDir != root {
		t.Fatalf("migrated settings wrong: %+v", st)
	}
}

func TestAuthorizedPathGate(t *testing.T) {
	srv, root := newTestServer(t)
	srv.accessiblePaths = []string{root}
	h := srv.Handler()
	code, _, raw := doReq(t, h, "PUT", "/api/settings", `{"saveDir":"/etc/tgporter-test"}`)
	if code != 400 || !strings.Contains(raw, "授权") {
		t.Fatalf("unauthorized dir should be rejected code=%d %s", code, raw)
	}
	code, _, raw = doReq(t, h, "PUT", "/api/settings", fmt.Sprintf(`{"saveDir":%q}`, filepath.Join(root, "sub")))
	if code != 200 {
		t.Fatalf("authorized subdir code=%d %s", code, raw)
	}
	code, s1, _ := doReq(t, h, "GET", "/api/settings", "")
	if code != 200 || fmt.Sprint(s1["authorizedPaths"]) == "[]" {
		t.Fatalf("authorizedPaths not exposed: %v", s1["authorizedPaths"])
	}
}

func TestSourceViewsKindAndDiscussion(t *testing.T) {
	views := sourceViews([]store.Source{
		{ChatID: -1001, PeerType: "channel", Kind: "channel", Title: "频道A", DiscussionChatID: -1002, DiscussionTitle: "A讨论群", ListenDiscussion: true},
		{ChatID: -1002, PeerType: "channel", Kind: "supergroup", Title: "A讨论群"},
		{ChatID: -3, PeerType: "chat", Title: "老群"},
	})
	if views[0]["kind"] != "频道" || views[0]["kind_code"] != "channel" || views[0]["has_discussion"] != true {
		t.Fatalf("channel view wrong: %v", views[0])
	}
	if views[1]["kind"] != "讨论群" || views[1]["kind_code"] != "discussion" || views[1]["discussion_of"] != "频道A" {
		t.Fatalf("discussion view wrong: %v", views[1])
	}
	if views[2]["kind"] != "群组" || views[2]["kind_code"] != "group" {
		t.Fatalf("legacy group view wrong: %v", views[2])
	}
}
