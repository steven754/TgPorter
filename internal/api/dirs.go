package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"syscall"

	"github.com/steven754/TgPorter/internal/store"
)

// ---------- global proxy (one config for login/bot/listen/download) ----------

type proxyInput struct {
	Enabled  *bool  `json:"enabled"`
	Type     string `json:"type"`
	Host     string `json:"host"`
	Port     int    `json:"port"`
	Username string `json:"username"`
	Password string `json:"password"`
}

// applyProxyFromMap saves the single global proxy from a request map.
// Accepts structured {proxy:{enabled,type,host,port,username,password}}
// or legacy {proxy:"http://host:port"} / {proxy_url:...}.
// An empty legacy string means "not provided" and must NOT clear the saved
// proxy (re-login wizard previously wiped it, breaking send-code).
func (s *Server) applyProxyFromMap(m map[string]json.RawMessage) (bool, error) {
	if raw, ok := m["proxy"]; ok && len(raw) > 0 && string(raw) != "null" {
		if raw[0] == '"' {
			var str string
			if err := json.Unmarshal(raw, &str); err != nil {
				return false, err
			}
			if strings.TrimSpace(str) == "" {
				return false, nil // inherit saved global proxy
			}
			return s.saveProxyString(str)
		}
		var p proxyInput
		if err := json.Unmarshal(raw, &p); err != nil {
			return false, err
		}
		return s.saveProxyInput(p)
	}
	if v, ok := rawString(m, "proxy_url", "proxyUrl"); ok && strings.TrimSpace(v) != "" {
		return s.saveProxyString(v)
	}
	return false, nil
}

func (s *Server) saveProxyInput(p proxyInput) (bool, error) {
	st, _ := s.St.GetSettings()
	enabled := p.Enabled == nil || *p.Enabled
	host := strings.TrimSpace(p.Host)
	if !enabled || host == "" {
		if st.ProxyURL == "" && st.ProxyUser == "" {
			return false, nil
		}
		st.ProxyURL, st.ProxyUser = "", ""
		return true, s.St.SaveSettings(st)
	}
	scheme := strings.ToLower(strings.TrimSpace(p.Type))
	if scheme != "http" && scheme != "socks5" {
		return false, errors.New("代理类型应为 http 或 socks5")
	}
	if p.Port > 0 && !strings.Contains(host, ":") {
		host = fmt.Sprintf("%s:%d", host, p.Port)
	}
	newURL := scheme + "://" + host
	changed := newURL != st.ProxyURL || strings.TrimSpace(p.Username) != st.ProxyUser
	st.ProxyURL = newURL
	st.ProxyUser = strings.TrimSpace(p.Username)
	if err := s.St.SaveSettings(st); err != nil {
		return false, err
	}
	if p.Password != "" && !isMasked(p.Password) {
		if err := s.St.SetSecret(store.SecretProxyPass, p.Password); err != nil {
			return false, err
		}
		changed = true
	}
	return changed, nil
}

// ---------- NAS directory browser ----------

func dirWritable(path string) bool {
	return syscall.Access(path, 0x2) == nil // W_OK
}

// listDirs serves the directory picker: roots are fnOS-authorized dirs;
// browsing is confined to them, only subdirectories are listed, and each
// entry reports writability so the UI can disable non-writable choices.
func (s *Server) listDirs(w http.ResponseWriter, r *http.Request) {
	roots := s.AccessiblePaths()
	path := strings.TrimSpace(r.URL.Query().Get("path"))
	if len(roots) == 0 {
		writeJSON(w, http.StatusOK, map[string]any{
			"roots": []string{}, "path": "", "parent": "", "dirs": []any{},
			"hint": "尚未授权任何目录：请先在飞牛应用设置里为 TG搬运工授权目录并重启应用，再回来选择；也可以手动输入已授权的绝对路径",
		})
		return
	}
	if path == "" {
		dirs := []map[string]any{}
		for _, root := range roots {
			dirs = append(dirs, map[string]any{"name": root, "path": root, "writable": dirWritable(root)})
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"roots": roots, "path": "", "parent": "", "dirs": dirs, "writable": false,
		})
		return
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if err := s.checkAuthorizedPath(abs); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	entries, err := os.ReadDir(abs)
	if err != nil {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("无法读取目录 %s：%w", abs, err))
		return
	}
	dirs := []map[string]any{}
	for _, e := range entries {
		if !e.IsDir() || strings.HasPrefix(e.Name(), ".") {
			continue
		}
		full := filepath.Join(abs, e.Name())
		dirs = append(dirs, map[string]any{"name": e.Name(), "path": full, "writable": dirWritable(full)})
	}
	sort.Slice(dirs, func(i, j int) bool { return dirs[i]["name"].(string) < dirs[j]["name"].(string) })
	parent := ""
	for _, root := range roots {
		if ra, err := filepath.Abs(root); err == nil && abs != ra &&
			strings.HasPrefix(abs, ra+string(os.PathSeparator)) {
			parent = filepath.Dir(abs)
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"roots": roots, "path": abs, "parent": parent, "dirs": dirs,
		"writable": dirWritable(abs),
	})
}
