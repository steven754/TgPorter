package app

import (
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
)

func TestGatewayAdminGateAndDevMode(t *testing.T) {
	a, err := New(filepath.Join(t.TempDir(), "data"))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()

	gw := a.GatewayHandler()
	for _, tc := range []struct {
		name   string
		header string
		want   int
	}{
		{"no header", "", http.StatusForbidden},
		{"non-admin", "false", http.StatusForbidden},
		{"admin true", "true", http.StatusOK},
		{"admin 1", "1", http.StatusOK},
	} {
		req := httptest.NewRequest("GET", "/app/tgporter/api/overview", nil)
		if tc.header != "" {
			req.Header.Set("X-Trim-Isadmin", tc.header)
		}
		rec := httptest.NewRecorder()
		gw.ServeHTTP(rec, req)
		if rec.Code != tc.want {
			t.Fatalf("%s: code=%d want %d body=%s", tc.name, rec.Code, tc.want, rec.Body.String())
		}
	}
	// Index page also gated.
	rec := httptest.NewRecorder()
	gw.ServeHTTP(rec, httptest.NewRequest("GET", "/app/tgporter", nil))
	if rec.Code != http.StatusForbidden {
		t.Fatalf("index non-admin code=%d", rec.Code)
	}
	// Dev handler: no gate, explicitly marked.
	rec = httptest.NewRecorder()
	a.DevHandler().ServeHTTP(rec, httptest.NewRequest("GET", "/api/overview", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("dev overview code=%d", rec.Code)
	}
	if rec.Header().Get("X-TgPorter-Dev-Mode") == "" {
		t.Fatal("dev mode header missing")
	}
}
