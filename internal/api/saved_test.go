package api

import (
	"fmt"
	"math"
	"net/http"
	"testing"

	"github.com/steven754/TgPorter/internal/store"
)

func TestSavedSourceNeedsLiveUser(t *testing.T) {
	s, _ := newTestServer(t)
	h := s.Handler()
	settings, _ := s.St.GetSettings()
	settings.OwnerUserID = 42 // last login, no current session
	if err := s.St.SaveSettings(settings); err != nil {
		t.Fatal(err)
	}
	code, v, raw := doReq(t, h, "GET", "/api/sources", "")
	if code != 200 || v["currentUserId"] != float64(0) || len(v["sources"].([]any)) != 0 {
		t.Fatal(raw)
	}
	for _, body := range []string{
		`{"peerType":"self","chatId":42}`, `{"peer_type":"self","chat_id":123,"rescan":"all"}`,
	} {
		if code, _, raw := doReq(t, h, "POST", "/api/sources", body); code != http.StatusConflict {
			t.Fatalf("accepted without live user: %d %s", code, raw)
		}
	}
	src, err := s.St.UpsertSource(store.Source{PeerType: "self", ChatID: 42, Enabled: true}, true)
	if err != nil {
		t.Fatal(err)
	}
	path := fmt.Sprintf("/api/sources/%d", src.ID)
	code, v, raw = doReq(t, h, "PUT", path, `{"enabled":false,"name":"Override","listenDiscussion":true,"types":["image"],"saveDir":"photos"}`)
	if code != 200 {
		t.Fatal(raw)
	}
	got := v["source"].(map[string]any)
	if got["enabled"] != false || got["listenDiscussion"] != false || got["kind_code"] != "saved" ||
		got["name"] != "我的收藏" || got["saveDir"] != "photos" || got["link"] != "" {
		t.Fatal(raw)
	}
	for _, tc := range []struct{ method, suffix string }{
		{"PUT", ""}, {"POST", "/toggle"}, {"POST", "/rescan"},
	} {
		code, _, raw := doReq(t, h, tc.method, path+tc.suffix, `{"enabled":true}`)
		if code != http.StatusConflict {
			t.Fatalf("%s %s: %d %s", tc.method, tc.suffix, code, raw)
		}
	}
	if code, _, _ := doReq(t, h, "DELETE", path, ""); code != 200 {
		t.Fatal("cannot remove source while logged out")
	}
}

func TestExplicitRescanRange(t *testing.T) {
	for input, want := range map[string]int{"": 0, "new": 0, "100": 100, "500": 500, "all": math.MaxInt, "-2": 0} {
		if got := scanLimit(input); got != want {
			t.Errorf("scanLimit(%q)=%d want %d", input, got, want)
		}
	}
}
