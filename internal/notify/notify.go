// Package notify delivers events to the in-app notification center and to
// external channels: 企业微信 / 钉钉 / 飞书 / Webhook / 邮件SMTP / Bark /
// Server酱 / PushPlus / ntfy / TG Bot. Each channel has its own enable
// switch and per-event (completed|failed|session_invalid) configuration.
package notify

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/smtp"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/steven754/TgPorter/internal/store"
)

// Kinds lists supported channel kinds with display names and config fields
// (for the settings UI).
var Kinds = []struct {
	Kind   string   `json:"kind"`
	Name   string   `json:"name"`
	Fields []string `json:"fields"`
}{
	{"wecom", "企业微信", []string{"webhook_url"}},
	{"dingtalk", "钉钉", []string{"webhook_url", "secret"}},
	{"feishu", "飞书", []string{"webhook_url", "secret"}},
	{"webhook", "Webhook", []string{"url", "token"}},
	{"email", "邮件 SMTP", []string{"host", "port", "username", "password", "from", "to", "tls"}},
	{"bark", "Bark", []string{"server", "key"}},
	{"serverchan", "Server酱", []string{"sendkey"}},
	{"pushplus", "PushPlus", []string{"token"}},
	{"ntfy", "ntfy", []string{"server", "topic", "token"}},
	{"tgbot", "TG Bot", []string{"chat_id"}},
}

type Service struct {
	st       *store.Store
	client   func() (*http.Client, error) // proxy-aware client factory
	botToken func() string                // for tgbot channel
	logf     func(level, category, format string, args ...any)
	onEvent  func(store.Notification) // SSE broadcast hook, may be nil
}

func New(st *store.Store, client func() (*http.Client, error), botToken func() string,
	logf func(level, category, format string, args ...any)) *Service {
	return &Service{st: st, client: client, botToken: botToken, logf: logf}
}

func (s *Service) SetOnEvent(fn func(store.Notification)) { s.onEvent = fn }

// Notify records the event in the notification center and fans out to
// enabled external channels subscribed to this event. Delivery is async
// so downloads never block on a slow channel.
func (s *Service) Notify(event, title, body string) {
	// Internal notification center can be disabled / filtered per event
	// in settings (frontend notify.internal); external channels still fire.
	internal := true
	if st, err := s.st.GetSettings(); err == nil {
		if st.InternalNotifyEnabled != nil && !*st.InternalNotifyEnabled {
			internal = false
		}
		if len(st.InternalNotifyEvents) > 0 && !st.InternalNotifyEvents[event] {
			internal = false
		}
	}
	if internal {
		n, err := s.st.AddNotification(event, title, body)
		if err == nil && s.onEvent != nil {
			s.onEvent(*n)
		}
	}
	go s.deliver(event, title, body)
}

func (s *Service) deliver(event, title, body string) {
	channels, err := s.st.ListNotifyChannels()
	if err != nil {
		s.logf("error", "error", "读取通知渠道失败: %v", err)
		return
	}
	for _, ch := range channels {
		if !ch.Enabled {
			continue
		}
		if len(ch.Events) > 0 && !ch.Events[event] {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		if err := s.Send(ctx, ch, title, body); err != nil {
			s.logf("warn", "error", "通知渠道 %s/%s 发送失败: %v", ch.Kind, ch.Name, err)
		}
		cancel()
	}
}

// Test sends a test message through one channel (ignores enable/events).
func (s *Service) Test(ctx context.Context, ch store.NotifyChannel) error {
	return s.Send(ctx, ch, "TG搬运工 测试通知", "这是一条测试通知，渠道配置正常。")
}

// Send delivers one message through a channel.
func (s *Service) Send(ctx context.Context, ch store.NotifyChannel, title, body string) error {
	cfg := ch.Config
	text := title
	if body != "" {
		text = title + "\n" + body
	}
	switch ch.Kind {
	case "wecom":
		return s.postJSON(ctx, cfg["webhook_url"], map[string]any{
			"msgtype": "text", "text": map[string]any{"content": text},
		})
	case "dingtalk":
		u := cfg["webhook_url"]
		if secret := cfg["secret"]; secret != "" {
			ts := time.Now().UnixMilli()
			mac := hmac.New(sha256.New, []byte(secret))
			fmt.Fprintf(mac, "%d\n%s", ts, secret)
			sign := url.QueryEscape(base64.StdEncoding.EncodeToString(mac.Sum(nil)))
			sep := "?"
			if strings.Contains(u, "?") {
				sep = "&"
			}
			u = fmt.Sprintf("%s%stimestamp=%d&sign=%s", u, sep, ts, sign)
		}
		return s.postJSON(ctx, u, map[string]any{
			"msgtype": "text", "text": map[string]any{"content": text},
		})
	case "feishu":
		payload := map[string]any{
			"msg_type": "text", "content": map[string]any{"text": text},
		}
		if secret := cfg["secret"]; secret != "" {
			ts := time.Now().Unix()
			mac := hmac.New(sha256.New, []byte(fmt.Sprintf("%d\n%s", ts, secret)))
			payload["timestamp"] = strconv.FormatInt(ts, 10)
			payload["sign"] = base64.StdEncoding.EncodeToString(mac.Sum(nil))
		}
		return s.postJSON(ctx, cfg["webhook_url"], payload)
	case "webhook":
		headers := map[string]string{}
		if cfg["token"] != "" {
			headers["Authorization"] = "Bearer " + cfg["token"]
		}
		return s.postJSONH(ctx, cfg["url"], map[string]any{
			"title": title, "body": body, "text": text, "source": "tgporter",
			"timestamp": time.Now().Unix(),
		}, headers)
	case "email":
		return sendEmail(ctx, cfg, title, body)
	case "bark":
		server := strings.TrimRight(cfg["server"], "/")
		if server == "" {
			server = "https://api.day.app"
		}
		return s.postJSON(ctx, server+"/push", map[string]any{
			"device_key": cfg["key"], "title": title, "body": body, "group": "TG搬运工",
		})
	case "serverchan":
		form := url.Values{"title": {title}, "desp": {body}}
		return s.postForm(ctx, "https://sctapi.ftqq.com/"+cfg["sendkey"]+".send", form)
	case "pushplus":
		return s.postJSON(ctx, "https://www.pushplus.plus/send", map[string]any{
			"token": cfg["token"], "title": title, "content": body, "template": "txt",
		})
	case "ntfy":
		server := strings.TrimRight(cfg["server"], "/")
		if server == "" {
			server = "https://ntfy.sh"
		}
		headers := map[string]string{"Title": title}
		if cfg["token"] != "" {
			headers["Authorization"] = "Bearer " + cfg["token"]
		}
		return s.postRaw(ctx, server+"/"+cfg["topic"], body, headers)
	case "tgbot":
		token := s.botToken()
		if token == "" {
			return fmt.Errorf("bot token not configured")
		}
		chatID := cfg["chat_id"]
		if chatID == "" {
			return fmt.Errorf("tgbot channel missing chat_id")
		}
		return s.postJSON(ctx, "https://api.telegram.org/bot"+token+"/sendMessage", map[string]any{
			"chat_id": chatID, "text": text,
		})
	default:
		return fmt.Errorf("unknown notify kind %q", ch.Kind)
	}
}

func (s *Service) httpClient() (*http.Client, error) {
	if s.client != nil {
		return s.client()
	}
	return &http.Client{Timeout: 20 * time.Second}, nil
}

func (s *Service) do(req *http.Request) error {
	client, err := s.httpClient()
	if err != nil {
		return err
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	// Several Chinese webhook services return 200 with an error code inside.
	var probe struct {
		ErrCode *int   `json:"errcode"`
		Code    *int   `json:"code"`
		ErrMsg  string `json:"errmsg"`
		Msg     string `json:"msg"`
	}
	if json.Unmarshal(raw, &probe) == nil {
		if probe.ErrCode != nil && *probe.ErrCode != 0 {
			return fmt.Errorf("errcode %d: %s", *probe.ErrCode, probe.ErrMsg)
		}
		if probe.Code != nil && *probe.Code != 0 && *probe.Code != 200 {
			msg := probe.Msg
			if msg == "" {
				msg = probe.ErrMsg
			}
			return fmt.Errorf("code %d: %s", *probe.Code, msg)
		}
	}
	return nil
}

func (s *Service) postJSON(ctx context.Context, u string, payload any) error {
	return s.postJSONH(ctx, u, payload, nil)
}

func (s *Service) postJSONH(ctx context.Context, u string, payload any, headers map[string]string) error {
	if u == "" {
		return fmt.Errorf("missing webhook url")
	}
	raw, _ := json.Marshal(payload)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	return s.do(req)
}

func (s *Service) postForm(ctx context.Context, u string, form url.Values) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, strings.NewReader(form.Encode()))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	return s.do(req)
}

func (s *Service) postRaw(ctx context.Context, u, body string, headers map[string]string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, strings.NewReader(body))
	if err != nil {
		return err
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	return s.do(req)
}

// sendEmail supports implicit TLS (port 465 / tls=ssl), STARTTLS
// (tls=starttls, default for 587) and plain.
func sendEmail(ctx context.Context, cfg map[string]string, title, body string) error {
	host := cfg["host"]
	port := cfg["port"]
	if port == "" {
		port = "465"
	}
	from := cfg["from"]
	if from == "" {
		from = cfg["username"]
	}
	to := cfg["to"]
	if host == "" || from == "" || to == "" {
		return fmt.Errorf("email channel missing host/from/to")
	}
	addr := net.JoinHostPort(host, port)
	msg := "From: " + from + "\r\nTo: " + to + "\r\nSubject: " + mimeHeader(title) +
		"\r\nContent-Type: text/plain; charset=UTF-8\r\n\r\n" + body + "\r\n"
	dialer := &net.Dialer{Timeout: 15 * time.Second}
	var conn net.Conn
	var err error
	mode := strings.ToLower(cfg["tls"])
	if mode == "" {
		if port == "465" {
			mode = "ssl"
		} else if port == "587" {
			mode = "starttls"
		} else {
			mode = "none"
		}
	}
	if mode == "ssl" {
		conn, err = tls.DialWithDialer(dialer, "tcp", addr, &tls.Config{ServerName: host, MinVersion: tls.VersionTLS12})
	} else {
		conn, err = dialer.DialContext(ctx, "tcp", addr)
	}
	if err != nil {
		return err
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(20 * time.Second))
	c, err := smtp.NewClient(conn, host)
	if err != nil {
		return err
	}
	defer c.Close()
	if mode == "starttls" {
		if err := c.StartTLS(&tls.Config{ServerName: host, MinVersion: tls.VersionTLS12}); err != nil {
			return err
		}
	}
	if cfg["username"] != "" {
		auth := smtp.PlainAuth("", cfg["username"], cfg["password"], host)
		if err := c.Auth(auth); err != nil {
			return err
		}
	}
	if err := c.Mail(from); err != nil {
		return err
	}
	for _, rcpt := range strings.Split(to, ",") {
		if err := c.Rcpt(strings.TrimSpace(rcpt)); err != nil {
			return err
		}
	}
	w, err := c.Data()
	if err != nil {
		return err
	}
	if _, err := io.WriteString(w, msg); err != nil {
		return err
	}
	if err := w.Close(); err != nil {
		return err
	}
	return c.Quit()
}

func mimeHeader(s string) string {
	// RFC 2047 encoded-word for non-ASCII subjects.
	for _, r := range s {
		if r > 127 {
			return "=?UTF-8?B?" + base64.StdEncoding.EncodeToString([]byte(s)) + "?="
		}
	}
	return s
}
