// Package app wires store, engine, Telegram clients, notifications and
// the HTTP API together.
package app

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/steven754/TgPorter/internal/api"
	"github.com/steven754/TgPorter/internal/engine"
	"github.com/steven754/TgPorter/internal/notify"
	"github.com/steven754/TgPorter/internal/proxyx"
	"github.com/steven754/TgPorter/internal/store"
	"github.com/steven754/TgPorter/internal/tgclient"
)

type App struct {
	Store   *store.Store
	Engine  *engine.Engine
	Manager *tgclient.Manager
	Notify  *notify.Service
	Server  *api.Server
	logf    func(level, category, format string, args ...any)
}

func New(dataDir string) (*App, error) {
	st, err := store.Open(dataDir)
	if err != nil {
		return nil, err
	}
	a := &App{Store: st}
	if n := st.CleanupDuplicateFailed(); n > 0 {
		log.Printf("已清理 %d 条重复的失败任务记录（保留每文件最新一条）", n)
	}
	a.logf = func(level, category, format string, args ...any) {
		msg := fmt.Sprintf(format, args...)
		st.AddLog(level, category, msg)
		log.Printf("[%s/%s] %s", category, level, msg)
	}
	proxyClient := func() (*http.Client, error) {
		settings, _ := st.GetSettings()
		pass, _ := st.GetSecret(store.SecretProxyPass)
		cfg := proxyx.Config{URL: settings.ProxyURL, Username: settings.ProxyUser, Password: pass}
		return cfg.HTTPClient(20 * time.Second)
	}
	a.Notify = notify.New(st, proxyClient, func() string {
		token, _ := st.GetSecret(store.SecretBotToken)
		return token
	}, a.logf)
	// Engine first with nil source; manager becomes the chunk source.
	a.Engine = engine.New(st, nil, a.logf, a.Notify.Notify)
	a.Notify.SetOnEvent(a.Engine.BroadcastNotification)
	a.Manager = tgclient.New(st, tgclient.Hooks{
		Enqueue: a.Engine.Enqueue,
		OnAuthorized: func(kind string) {
			if kind == "user" {
				a.Engine.ResetBreaker()
			} else {
				a.Engine.Wake()
			}
		},
		PauseAll:  a.Engine.PauseAll,
		ResumeAll: a.Engine.ResumeAll,
		StatusText: func() string {
			stats, _ := st.Stats()
			user, bot := a.Manager.Status()
			return fmt.Sprintf("TG搬运工状态\n用户账号: %s (@%s)\nBot: %s (@%s)\n正在下载: %d，排队: %d，暂停: %d，失败: %d\n今日完成: %d 个，监听来源: %d 个",
				user.State, user.Username, bot.State, bot.Username,
				stats.Downloading, stats.Queued, stats.Paused, stats.Failed,
				stats.TodayCount, stats.EnabledSources)
		},
	}, a.logf, a.Notify.Notify)
	a.Engine.SetSource(a.Manager)
	settings, _ := st.GetSettings()
	a.Engine.ApplySettings(settings)
	a.Server = &api.Server{
		St: st, Engine: a.Engine, Manager: a.Manager, Notify: a.Notify, Logf: a.logf,
	}
	return a, nil
}

// Handler is the plain API+frontend handler (local development).
func (a *App) Handler() http.Handler { return a.Server.Handler() }

// GatewayHandler is served ONLY on the fnOS unified-gateway Unix
// socket. Identity headers are trusted here because fnOS validates the
// session before forwarding; non-admins get 403 and no data.
func (a *App) GatewayHandler() http.Handler {
	next := a.Server.Handler()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		isAdmin := strings.ToLower(strings.TrimSpace(r.Header.Get("X-Trim-Isadmin")))
		if isAdmin != "true" && isAdmin != "1" && isAdmin != "yes" {
			log.Printf("网关请求被拒（非管理员）: X-Trim-Isadmin=%q path=%s", isAdmin, r.URL.Path)
			w.Header().Set("Content-Type", "application/json; charset=utf-8")
			w.WriteHeader(http.StatusForbidden)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ok":    false,
				"error": "TG搬运工仅限飞牛管理员账号使用，请用管理员账号登录飞牛后重试。",
			})
			return
		}
		next.ServeHTTP(w, r)
	})
}

// DevHandler is served only on an explicit -addr TCP listener for local
// development: no admin gate, clearly marked in logs and headers.
// The fnOS package never passes -addr, so production has no TCP entry.
func (a *App) DevHandler() http.Handler {
	next := a.Server.Handler()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-TgPorter-Dev-Mode", "no-admin-gate-local-only")
		next.ServeHTTP(w, r)
	})
}

// Run starts the download scheduler and Telegram clients until ctx ends.
func (a *App) Run(ctx context.Context) {
	a.logf("info", "system", "TG搬运工后端启动 (pid %d)", os.Getpid())
	go a.Engine.Run(ctx)
	a.Manager.Start(ctx)
	<-ctx.Done()
	a.Manager.Stop("user")
	a.Manager.Stop("bot")
	a.logf("info", "system", "TG搬运工后端停止")
}

func (a *App) Close() error { return a.Store.Close() }
