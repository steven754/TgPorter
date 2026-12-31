package notify

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/steven754/TgPorter/internal/store"
)

func TestSendWebhookKinds(t *testing.T) {
	var lastPath, lastBody, lastAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lastPath = r.URL.String()
		lastAuth = r.Header.Get("Authorization")
		raw, _ := io.ReadAll(r.Body)
		lastBody = string(raw)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"errcode":0,"code":0}`))
	}))
	defer srv.Close()
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	svc := New(st, func() (*http.Client, error) { return srv.Client(), nil },
		func() string { return "synthetic" }, func(string, string, string, ...any) {})

	cases := []store.NotifyChannel{
		{Kind: "wecom", Config: map[string]string{"webhook_url": srv.URL + "/wecom"}},
		{Kind: "dingtalk", Config: map[string]string{"webhook_url": srv.URL + "/ding?access_token=x", "secret": "synthetic-secret"}},
		{Kind: "feishu", Config: map[string]string{"webhook_url": srv.URL + "/feishu", "secret": "synthetic-secret"}},
		{Kind: "webhook", Config: map[string]string{"url": srv.URL + "/hook", "token": "synthetic-token"}},
		{Kind: "bark", Config: map[string]string{"server": srv.URL, "key": "synthetic-key"}},
		{Kind: "pushplus", Config: map[string]string{"token": "synthetic"}},
		{Kind: "ntfy", Config: map[string]string{"server": srv.URL, "topic": "tgporter", "token": "synthetic"}},
	}
	// pushplus/serverchan/tgbot use fixed public endpoints; only test the
	// ones pointing at the local server here (pushplus excluded below).
	for _, ch := range cases {
		if ch.Kind == "pushplus" {
			continue
		}
		lastPath, lastBody, lastAuth = "", "", ""
		if err := svc.Send(context.Background(), ch, "标题", "正文"); err != nil {
			t.Fatalf("%s: %v", ch.Kind, err)
		}
		if !strings.Contains(lastBody, "标题") && !strings.Contains(lastBody, "正文") {
			t.Fatalf("%s body %q", ch.Kind, lastBody)
		}
		if ch.Kind == "dingtalk" && !strings.Contains(lastPath, "sign=") {
			t.Fatalf("dingtalk not signed: %s", lastPath)
		}
		if ch.Kind == "webhook" && lastAuth != "Bearer synthetic-token" {
			t.Fatalf("webhook auth %q", lastAuth)
		}
	}
}

func TestNotifyCenterAndEventFilter(t *testing.T) {
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	svc := New(st, nil, func() string { return "" }, func(string, string, string, ...any) {})
	svc.Notify("completed", "下载完成", "a.mp4")
	notifs, unread, err := st.ListNotifications(10, false)
	if err != nil || len(notifs) != 1 || unread != 1 {
		t.Fatalf("notifs=%+v unread=%d err=%v", notifs, unread, err)
	}
}
