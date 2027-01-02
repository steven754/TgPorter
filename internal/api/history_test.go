package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/steven754/TgPorter/internal/store"
)

func TestBatchDeleteHistoryKeepsFilesDedupAndLiveTasks(t *testing.T) {
	s, root := newTestServer(t)
	h := s.Handler()
	path := filepath.Join(root, "sample.mp4")
	for _, file := range []string{path, path + ".part"} {
		if err := os.WriteFile(file, []byte("unchanged"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.St.DedupAdd(100, 1, "doc:1", path, 9); err != nil {
		t.Fatal(err)
	}
	var ids []int64
	for i, status := range []string{"completed", "failed", "skipped", "canceled", "downloading", "queued", "paused", "failed"} {
		task, err := s.St.CreateTask(store.Task{ChatID: 100, MessageID: i + 1, FileKey: fmt.Sprintf("doc:%d", i+1), Status: status, SavePath: path, PartPath: path + ".part"})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, task.ID)
	}
	// Another window clicked retry after the confirmation dialog opened.
	if err := s.Engine.Retry(ids[7]); err != nil {
		t.Fatal(err)
	}
	request, _ := json.Marshal(map[string]any{"action": "delete", "ids": append(ids, ids[0], 99999), "remove_part": true})
	ch, unsubscribe := s.Engine.Subscribe()
	defer unsubscribe()
	code, result, raw := doReq(t, h, "POST", "/app/tgporter/api/tasks/batch", string(request))
	if code != 200 || result["succeeded"] != float64(4) || result["skipped"] != float64(5) || result["total"] != float64(9) {
		t.Fatalf("%d: %s", code, raw)
	}
	select {
	case ev := <-ch:
		if ev.Type != "overview" {
			t.Fatal(ev.Type)
		}
	default:
		t.Fatal("other pages would not refresh")
	}
	for i, status := range []string{"", "", "", "", "downloading", "queued", "paused", "queued"} {
		task, err := s.St.GetTask(ids[i])
		if err != nil || (status == "" && task != nil) || (status != "" && (task == nil || task.Status != status)) {
			t.Fatalf("task %d: %+v, %v", i, task, err)
		}
	}
	for _, file := range []string{path, path + ".part"} {
		b, err := os.ReadFile(file)
		if err != nil || string(b) != "unchanged" {
			t.Fatalf("media changed: %s, %v", file, err)
		}
	}
	if seen, p, err := s.St.DedupSeen(100, 1, "doc:1"); err != nil || !seen || p != path {
		t.Fatal("lost dedup row")
	}
	_, again, _ := doReq(t, h, "POST", "/api/tasks/batch", string(request))
	if again["succeeded"] != float64(0) {
		t.Fatal(again)
	}
}

func TestDeleteHistoryRejectsInvalidSelection(t *testing.T) {
	s, _ := newTestServer(t)
	task, err := s.St.CreateTask(store.Task{Status: store.StatusCompleted})
	if err != nil {
		t.Fatal(err)
	}
	h := s.Handler()
	for _, ids := range []string{"[]", fmt.Sprintf("[%d,0]", task.ID), "[1,-1]", "[1,null]", "[" + strings.Repeat("1,", 2000) + "1]"} {
		code, _, _ := doReq(t, h, "POST", "/api/tasks/batch", `{"action":"delete","ids":`+ids+`}`)
		if code != http.StatusBadRequest {
			t.Fatalf("code=%d", code)
		}
	}
	if task, err := s.St.GetTask(task.ID); err != nil || task == nil {
		t.Fatal("partial deletion")
	}
	code, r, raw := doReq(t, h, "POST", "/api/tasks/batch", fmt.Sprintf(`{"action":"delete","ids":[%d]}`, task.ID))
	if code != 200 || r["succeeded"] != float64(1) {
		t.Fatalf("%d: %s", code, raw)
	}
}

func TestTaskPagesSearchBeyondFirst500(t *testing.T) {
	s, _ := newTestServer(t)
	for i := 0; i < 505; i++ {
		name := fmt.Sprintf("clip_%03d.mp4", i)
		status := store.StatusCompleted
		if i == 0 {
			name = "old_50%.mp4"
		}
		if i == 1 {
			name = "oldA500.mp4"
		}
		if i >= 502 {
			status = []string{"downloading", "paused", "queued"}[i-502]
		}
		if _, err := s.St.CreateTask(store.Task{FileName: name, Status: status}); err != nil {
			t.Fatal(err)
		}
	}
	h := s.Handler()
	code, v, raw := doReq(t, h, "GET", "/api/tasks?summary=1&status=history&limit=100&offset=500", "")
	if code != 200 || v["total"] != float64(502) || len(v["tasks"].([]any)) != 2 || !strings.Contains(raw, "old_50%") {
		t.Fatalf("%d: %s", code, raw)
	}
	counts := v["counts"].(map[string]any)
	if counts["active"] != float64(2) || counts["queued"] != float64(1) || counts["history"] != float64(502) {
		t.Fatal(counts)
	}
	code, v, raw = doReq(t, h, "GET", "/api/tasks?status=completed&summary=1&q=OLD_50%25", "")
	if code != 200 || v["total"] != float64(1) || v["counts"].(map[string]any)["history"] != float64(1) || !strings.Contains(raw, "old_50%") {
		t.Fatalf("%d: %s", code, raw)
	}
	code, v, raw = doReq(t, h, "GET", "/api/tasks?status=running", "")
	if code != 200 || v["total"] != float64(2) {
		t.Fatalf("%d: %s", code, raw)
	}
}

func TestCreateEditSourceSettings(t *testing.T) {
	s, root := newTestServer(t)
	h := s.Handler()
	code, v, raw := doReq(t, h, "POST", "/api/sources", `{"chat_id":-100111,"name":"测试频道","listenDiscussion":false,"types":["image"]}`)
	if code != 200 {
		t.Fatal(raw)
	}
	src := v["source"].(map[string]any)
	id := int64(src["id"].(float64))
	if id <= 0 || src["listenDiscussion"] != false {
		t.Fatal(src)
	}
	body, _ := json.Marshal(map[string]any{"saveDir": filepath.Join(root, "Video's"), "maxFileMB": 321, "types": []string{"video"}})
	path := fmt.Sprintf("/api/sources/%d", id)
	code, _, raw = doReq(t, h, "PUT", path, string(body))
	if code != 200 {
		t.Fatal(raw)
	}
	if code, _, _ := doReq(t, h, "PUT", path, `{"saveDir":"../elsewhere"}`); code != 400 {
		t.Fatalf("invalid path status %d", code)
	}
	code, v, raw = doReq(t, h, "GET", "/api/sources", "")
	if code != 200 || v["downloadDir"] != root {
		t.Fatal(raw)
	}
	src = v["sources"].([]any)[0].(map[string]any)
	if src["saveDir"] != "Video's" || src["maxFileMB"] != float64(321) || src["name"] != "测试频道" || src["listenDiscussion"] != false || len(src["types"].([]any)) != 1 || src["types"].([]any)[0] != "video" {
		t.Fatal(src)
	}
}

func TestRestartNeedsExistingSession(t *testing.T) {
	s, _ := newTestServer(t)
	code, r, raw := doReq(t, s.Handler(), "POST", "/api/clients/user/restart", "{}")
	if code != http.StatusConflict || r["ok"] != false {
		t.Fatalf("%d: %s", code, raw)
	}
}
