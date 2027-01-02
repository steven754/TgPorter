package tgclient

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"

	"github.com/steven754/TgPorter/internal/engine"
	"github.com/steven754/TgPorter/internal/store"
)

func savedDoc(id int, uid int64) *tg.Message {
	return &tg.Message{ID: id, PeerID: &tg.PeerUser{UserID: uid}, Out: true,
		Media: &tg.MessageMediaDocument{Document: &tg.Document{
			ID: 9, FileReference: []byte("fresh"), MimeType: "video/mp4", Size: 4096,
		}}}
}

func addSaved(t *testing.T, m *Manager) *store.Source {
	t.Helper()
	src, err := m.st.UpsertSource(store.Source{ChatID: 42, PeerType: "self", Enabled: true,
		SaveDir: "收藏/视频", Types: []string{"video"}, MaxFileMB: 1}, true)
	if err != nil {
		t.Fatal(err)
	}
	return src
}

func TestSavedMessagesExplicitOptIn(t *testing.T) {
	m := testManager(t, nil)
	m.user.userID, m.user.api = 42, &tg.Client{}
	var tasks []engine.EnqueueRequest
	m.hooks.Enqueue = func(req engine.EnqueueRequest) (*store.Task, error) {
		tasks = append(tasks, req)
		return nil, nil
	}
	e := tg.Entities{Users: map[int64]*tg.User{42: {ID: 42, FirstName: "Real name", AccessHash: 88}}}
	direct := savedDoc(101, 42)
	m.onUserMessage(e, direct) // AutoAddSources is on by default.
	if src, err := m.st.GetSourceByChat(42); err != nil || src != nil || len(tasks) != 0 {
		t.Fatalf("saved messages were auto-added: %+v, %v", src, err)
	}
	src := addSaved(t, m)
	m.onUserMessage(e, direct)
	fwd := savedDoc(102, 42)
	fwd.Out = false
	fwd.FwdFrom = tg.MessageFwdHeader{FromID: &tg.PeerChannel{ChannelID: 555}, ChannelPost: 55}
	m.onUserMessage(e, fwd)
	photo := &tg.Message{ID: 103, PeerID: &tg.PeerUser{UserID: 42},
		Media: &tg.MessageMediaPhoto{Photo: &tg.Photo{ID: 10, Sizes: []tg.PhotoSizeClass{&tg.PhotoSize{Type: "x", Size: 42}}}}}
	m.onUserMessage(e, photo)
	if len(tasks) != 3 || tasks[2].MediaType != "photo" {
		t.Fatalf("direct, forwarded, photo: %+v", tasks)
	}
	for i, req := range tasks {
		if req.ChatID != 42 || req.PeerType != "self" || req.SourceKind != "saved" || req.Origin != "user" ||
			req.SourceTitle != "我的收藏" || req.MessageID != 101+i || req.AccessHash != 0 || req.Force ||
			req.RefreshChatID != 42 || req.RefreshPeerType != "self" || req.RefreshMessageID != req.MessageID ||
			req.RefreshOrigin != "user" || req.Source == nil || req.Source.ID != src.ID {
			t.Fatalf("wrong saved locator: %+v", req)
		}
	}
	other := savedDoc(103, 13)
	other.FromID = &tg.PeerUser{UserID: 42}
	m.onUserMessage(e, other)
	other.Out = false
	m.onUserMessage(e, other)
	out := savedDoc(104, 42)
	out.PeerID = &tg.PeerChannel{ChannelID: 1}
	m.onUserMessage(e, out)
	m.onUserMessage(e, &tg.Message{ID: 105, PeerID: direct.PeerID, Message: "text"})
	m.onUserMessage(e, &tg.MessageService{})
	if all, err := m.st.ListSources(); err != nil || len(all) != 1 {
		t.Fatalf("unexpected new source: %+v %v", all, err)
	}
	m.user.userID = 13
	m.onUserMessage(e, direct)
	m.onUserMessage(e, other)
	m.user.userID = 42
	src.Enabled = false
	if _, err := m.st.UpdateSource(src.ID, *src); err != nil {
		t.Fatal(err)
	}
	m.onUserMessage(e, direct)
	if err := m.st.DeleteSource(src.ID); err != nil {
		t.Fatal(err)
	}
	m.onUserMessage(e, direct)
	if len(tasks) != 3 {
		t.Fatalf("private, disabled, switched or deleted source produced tasks: %+v", tasks[3:])
	}
	out.PeerID = &tg.PeerChat{ChatID: 99}
	out.Out = false
	m.onUserMessage(e, out)
	if len(tasks) != 4 || tasks[3].SourceKind != "channel" {
		t.Fatal("ordinary group handling regressed")
	}
}

func TestSavedHistoryUsesSelfAndExistingQueue(t *testing.T) {
	m := testManager(t, nil)
	m.user.userID = 42
	src := addSaved(t, m)
	settings := store.DefaultSettings()
	settings.DownloadDir = t.TempDir()
	eng := engine.New(m.st, nil, m.logf, nil)
	eng.ApplySettings(settings)
	m.hooks.Enqueue = eng.Enqueue
	direct := savedDoc(51, 42)
	large := savedDoc(50, 42)
	large.Media.(*tg.MessageMediaDocument).Document.(*tg.Document).Size = 2 << 20
	file := savedDoc(49, 42)
	file.Media.(*tg.MessageMediaDocument).Document.(*tg.Document).MimeType = "application/pdf"
	calls := 0
	m.user.api = tg.NewClient(&fakePool{invoke: func(in bin.Encoder, out bin.Decoder) error {
		q := in.(*tg.MessagesGetHistoryRequest)
		if _, ok := q.Peer.(*tg.InputPeerSelf); !ok || q.Limit != 100 {
			t.Fatalf("wrong history request: %+v", q)
		}
		calls++
		out.(*tg.MessagesMessagesBox).Messages = &tg.MessagesMessages{Messages: []tg.MessageClass{
			direct, large, file, savedDoc(48, 43), &tg.MessageEmpty{}}}
		return nil
	}})
	m.backscanAll(context.Background())
	if calls != 0 {
		t.Fatal("scanned at startup with ResumeScanLimit=0")
	}
	for i := 0; i < 2; i++ {
		checked, queued, err := m.ScanSource(context.Background(), *src, 500)
		if err != nil || checked != 4 || queued != 1-i {
			t.Fatalf("scan %d checked=%d queued=%d err=%v", i, checked, queued, err)
		}
	}
	m.onUserMessage(tg.Entities{}, direct)
	got, n, err := m.st.ListTasks(store.TaskFilter{SourceKind: "saved"})
	if err != nil || n != 3 {
		t.Fatalf("dedup or peer filtering failed: %v, %+v", err, got)
	}
	for _, item := range got {
		if item.SourceTitle != "我的收藏" || item.PeerType != "self" || item.ChatID != 42 {
			t.Fatalf("unexpected source: %+v", item)
		}
		switch item.MessageID {
		case 51:
			if item.Status != store.StatusQueued || filepath.Dir(item.SavePath) != filepath.Join(settings.DownloadDir, src.SaveDir) {
				t.Fatalf("lost custom path: %+v", item)
			}
		case 49, 50:
			if item.Status != store.StatusSkipped {
				t.Fatalf("size/type filter ignored: %+v", item)
			}
		default:
			t.Fatalf("unrelated private message: %+v", item)
		}
	}
}

func TestSavedAccountSwitchAndStopScan(t *testing.T) {
	m := testManager(t, nil)
	src := addSaved(t, m)
	calls := 0
	m.user.userID = 43
	m.user.api = tg.NewClient(&fakePool{invoke: func(in bin.Encoder, out bin.Decoder) error {
		calls++
		if err := m.st.DeleteSource(src.ID); err != nil {
			t.Fatal(err)
		}
		out.(*tg.MessagesMessagesBox).Messages = &tg.MessagesMessages{Messages: []tg.MessageClass{savedDoc(51, 42)}}
		return nil
	}})
	ctx := context.Background()
	if _, _, err := m.ScanSource(ctx, *src, 10); !errors.Is(err, errSavedAccount) {
		t.Fatalf("account mismatch: %v", err)
	}
	task := &store.Task{PeerType: "self", ChatID: 42, SourceKind: "saved", Origin: "user", MessageID: 51, DocID: 9}
	if _, err := m.Fetch(ctx, task, 0, 65536); !errors.Is(err, errSavedAccount) {
		t.Fatalf("fetch across accounts: %v", err)
	}
	plan := newRefreshPlan(task)
	if len(plan.targets) != 1 || plan.targets[0].kind != "user" {
		t.Fatalf("unexpected fallback: %+v", plan)
	}
	if err := m.refreshNext(ctx, task, &plan); !errors.Is(err, errSavedAccount) || calls != 0 {
		t.Fatalf("refreshed under another account: %v calls=%d", err, calls)
	}
	m.user.userID = 42
	if _, queued, err := m.ScanSource(ctx, *src, 10); err == nil || queued != 0 || calls != 1 {
		t.Fatalf("ignored removal while awaiting history: %v queued=%d calls=%d", err, queued, calls)
	}
}

func TestSavedRefreshRejectsPrivateCopy(t *testing.T) {
	m := testManager(t, nil)
	m.user.userID = 42
	task, err := m.st.CreateTask(store.Task{PeerType: "self", ChatID: 42, SourceKind: "saved",
		Origin: "user", MessageID: 51, DocID: 9, FileKey: "doc:9", FileRef: []byte("stale")})
	if err != nil {
		t.Fatal(err)
	}
	m.user.api = tg.NewClient(&fakePool{invoke: func(in bin.Encoder, out bin.Decoder) error {
		msg := savedDoc(51, 13)
		switch q := in.(type) {
		case *tg.MessagesGetMessagesRequest:
		case *tg.MessagesGetHistoryRequest:
			if _, ok := q.Peer.(*tg.InputPeerSelf); !ok {
				t.Fatal("history fallback must use self")
			}
			msg = savedDoc(50, 42)
		default:
			t.Fatalf("unexpected request %T", q)
		}
		out.(*tg.MessagesMessagesBox).Messages = &tg.MessagesMessages{Messages: []tg.MessageClass{msg}}
		return nil
	}})
	plan := newRefreshPlan(task)
	if err := m.refreshNext(context.Background(), task, &plan); err != nil {
		t.Fatal(err)
	}
	if task.RefreshMessageID != 50 || task.RefreshChatID != 42 || task.RefreshPeerType != "self" || string(task.FileRef) != "fresh" {
		t.Fatalf("wrong locator: %+v", task)
	}
}

func TestSavedAndBotDoNotShareReferences(t *testing.T) {
	m := testManager(t, nil)
	m.user.userID, m.user.api = 42, &tg.Client{}
	addSaved(t, m)
	settings := store.DefaultSettings()
	settings.DownloadDir = t.TempDir()
	settings.OwnerUserID = 42
	if err := m.st.SaveSettings(settings); err != nil {
		t.Fatal(err)
	}
	eng := engine.New(m.st, nil, m.logf, nil)
	eng.ApplySettings(settings)
	m.hooks.Enqueue = eng.Enqueue
	m.onUserMessage(tg.Entities{}, savedDoc(51, 42))
	msg := savedDoc(51, 42) // same numeric IDs on different accounts
	msg.Out = false
	doc := msg.Media.(*tg.MessageMediaDocument).Document.(*tg.Document)
	doc.FileReference = []byte("bot")
	m.onBotMessage(context.Background(), tg.Entities{}, msg)
	got, err := m.st.FindLatestTaskByFile(42, 51, "doc:9")
	if err != nil || got == nil || got.Origin != "user" || got.RefreshPeerType != "self" || string(got.FileRef) != "fresh" {
		t.Fatalf("Bot overwrote saved locator: %+v, %v", got, err)
	}
	msg.ID, doc.ID, doc.MimeType = 52, 10, "application/pdf"
	m.onBotMessage(context.Background(), tg.Entities{}, msg)
	got, err = m.st.FindLatestTaskByFile(42, 52, "doc:10")
	if err != nil || got == nil || got.Origin != "bot" || got.Status != store.StatusQueued || got.SourceTitle == "我的收藏" {
		t.Fatalf("Bot inherited saved filters: %+v, %v", got, err)
	}
}

func TestSavedHistoryAdvancesPastServiceMessages(t *testing.T) {
	m := testManager(t, nil)
	m.user.userID = 42
	src := addSaved(t, m)
	calls := 0
	m.user.api = tg.NewClient(&fakePool{invoke: func(in bin.Encoder, out bin.Decoder) error {
		q := in.(*tg.MessagesGetHistoryRequest)
		calls++
		page := &tg.MessagesMessages{}
		switch calls {
		case 1:
			for id := 150; id > 50; id-- {
				page.Messages = append(page.Messages, &tg.MessageService{ID: id})
			}
		case 2:
			if q.OffsetID != 51 {
				t.Fatalf("unexpected cursor %d", q.OffsetID)
			}
			page.Messages = append(page.Messages, &tg.Message{ID: 50, PeerID: &tg.PeerUser{UserID: 42}})
		default:
			t.Fatal("extra page")
		}
		out.(*tg.MessagesMessagesBox).Messages = page
		return nil
	}})
	if checked, _, err := m.ScanSource(context.Background(), *src, 500); err != nil || checked != 1 || calls != 2 {
		t.Fatalf("failed to page past service messages: %d %d %v", checked, calls, err)
	}
}
