package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestProxyInheritAndStructured(t *testing.T) {
	srv, _ := newTestServer(t)
	// Seed saved global proxy.
	m := map[string]json.RawMessage{"proxy": json.RawMessage(`{"enabled":true,"type":"http","host":"192.168.31.6","port":7891,"username":"u","password":"p"}`)}
	if _, err := srv.applyProxyFromMap(m); err != nil {
		t.Fatal(err)
	}
	st, _ := srv.St.GetSettings()
	if st.ProxyURL != "http://192.168.31.6:7891" || st.ProxyUser != "u" {
		t.Fatalf("proxy not saved: %+v", st)
	}
	// Empty legacy string (re-login wizard) must inherit, not clear.
	m = map[string]json.RawMessage{"proxy": json.RawMessage(`""`)}
	if changed, err := srv.applyProxyFromMap(m); err != nil || changed {
		t.Fatalf("empty proxy changed=%v err=%v", changed, err)
	}
	st, _ = srv.St.GetSettings()
	if st.ProxyURL != "http://192.168.31.6:7891" {
		t.Fatalf("proxy cleared by empty string: %+v", st)
	}
	// Wizard state prefills structured proxy + saveDir.
	rec := httptest.NewRecorder()
	srv.wizardState(rec, httptest.NewRequest("GET", "/api/wizard/state", nil))
	var body map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	px, _ := body["proxy"].(map[string]any)
	if px["host"] != "192.168.31.6" || px["port"] != float64(7891) || px["type"] != "http" {
		t.Fatalf("wizard proxy prefill wrong: %v", px)
	}
	// Explicit disable clears.
	m = map[string]json.RawMessage{"proxy": json.RawMessage(`{"enabled":false,"type":"","host":"","port":0}`)}
	if _, err := srv.applyProxyFromMap(m); err != nil {
		t.Fatal(err)
	}
	st, _ = srv.St.GetSettings()
	if st.ProxyURL != "" {
		t.Fatalf("proxy not cleared on disable: %+v", st)
	}
}

func TestListDirsConfinedToAuthorized(t *testing.T) {
	srv, _ := newTestServer(t)
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "video", "tg"), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "file.txt"), []byte("x"), 0644); err != nil {
		t.Fatal(err)
	}
	srv.accessiblePaths = []string{root}

	get := func(path string) (int, map[string]any) {
		rec := httptest.NewRecorder()
		srv.listDirs(rec, httptest.NewRequest("GET", "/api/dirs?path="+url.QueryEscape(path), nil))
		var body map[string]any
		_ = json.Unmarshal(rec.Body.Bytes(), &body)
		return rec.Code, body
	}
	code, body := get("")
	if code != http.StatusOK || len(body["dirs"].([]any)) != 1 {
		t.Fatalf("roots: %d %v", code, body)
	}
	code, body = get(root)
	dirs := body["dirs"].([]any)
	if code != http.StatusOK || len(dirs) != 1 || dirs[0].(map[string]any)["name"] != "video" {
		t.Fatalf("list root: %d %v", code, body)
	}
	if body["writable"] != true || body["parent"] != "" {
		t.Fatalf("root writable/parent: %v", body)
	}
	code, body = get(filepath.Join(root, "video"))
	if code != http.StatusOK || body["parent"] != root {
		t.Fatalf("subdir parent: %d %v", code, body)
	}
	// Outside authorized roots rejected.
	if code, _ := get("/etc"); code != http.StatusBadRequest {
		t.Fatalf("outside path code=%d", code)
	}
	// No authorized dirs -> hint, no roots.
	srv.accessiblePaths = []string{}
	code, body = get("")
	if code != http.StatusOK || !strings.Contains(body["hint"].(string), "授权") {
		t.Fatalf("no-auth hint: %d %v", code, body)
	}
}
