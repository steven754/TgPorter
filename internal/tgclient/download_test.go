package tgclient

import (
	"context"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"

	"github.com/steven754/TgPorter/internal/engine"
	"github.com/steven754/TgPorter/internal/store"
)

func messageResult(out bin.Decoder, msgID int, ref string) error {
	msg := &tg.Message{ID: msgID, Media: &tg.MessageMediaDocument{Document: &tg.Document{
		ID: 9, AccessHash: 77, FileReference: []byte(ref), DCID: 4, Size: 4 << 30,
	}}}
	out.(*tg.MessagesMessagesBox).Messages = &tg.MessagesMessages{Messages: []tg.MessageClass{msg}}
	return nil
}

// A transport error followed by expiry used to bypass recovery because
// the connection retry ran after the expiry handler.
func TestExpiryAfterResetAtLargeOffset(t *testing.T) {
	const offset = int64(3 << 30)
	var calls, lookups, builds int
	pool := &fakePool{invoke: func(in bin.Encoder, out bin.Decoder) error {
		q := in.(*tg.UploadGetFileRequest)
		if q.Offset != offset {
			t.Fatalf("restarted at %d", q.Offset)
		}
		loc := q.Location.(*tg.InputDocumentFileLocation)
		calls++
		switch calls {
		case 1:
			return errors.New("connection reset by peer")
		case 2:
			return errors.New("invoke pool: rpcDoRequest: rpc error code 400: FILE_REFERENCE_EXPIRED")
		}
		if string(loc.FileReference) != "fresh" || loc.AccessHash != 77 {
			t.Fatal("wrong reference context")
		}
		return fileResult(out, "resumed")
	}}
	m := testManager(t, fakeDownloadClient{func(context.Context, int) (telegram.CloseInvoker, error) { builds++; return pool, nil }})
	m.user.api = tg.NewClient(&fakePool{invoke: func(in bin.Encoder, out bin.Decoder) error {
		lookups++
		if req, ok := in.(*tg.ChannelsGetMessagesRequest); !ok || req.ID[0].(*tg.InputMessageID).ID != 1234 {
			t.Fatalf("unexpected lookup %T", in)
		}
		return messageResult(out, 1234, "fresh")
	}})
	task, err := m.st.CreateTask(store.Task{Origin: "user", PeerType: "channel", SourceKind: "channel", ChatID: -100123, MessageID: 1234, DocID: 9, FileKey: "doc:9", DCID: 4, FileRef: []byte("stale"), Downloaded: offset, Size: 4 << 30})
	if err != nil {
		t.Fatal(err)
	}
	data, err := m.Fetch(context.Background(), task, offset, 524288)
	if err != nil || string(data) != "resumed" || calls != 3 || lookups != 1 || builds != 1 {
		t.Fatalf("data=%s err=%v calls=%d lookups=%d builds=%d", data, err, calls, lookups, builds)
	}
	stored, _ := m.st.GetTask(task.ID)
	if stored.Downloaded != offset || string(stored.FileRef) != "fresh" || stored.RefreshMessageID != 1234 {
		t.Fatal("incorrect persisted checkpoint")
	}
}

func TestBotDMRefreshFloodStopsAllFallbacks(t *testing.T) {
	var calls int
	pool := &fakePool{invoke: func(in bin.Encoder, out bin.Decoder) error {
		return tgerr.New(400, "FILE_REFERENCE_EXPIRED")
	}}
	m := testManager(t, fakeDownloadClient{func(context.Context, int) (telegram.CloseInvoker, error) { return pool, nil }})
	m.bot.api = tg.NewClient(&fakePool{invoke: func(in bin.Encoder, out bin.Decoder) error {
		calls++
		if q, ok := in.(*tg.MessagesGetMessagesRequest); !ok || q.ID[0].(*tg.InputMessageID).ID != 55 {
			t.Fatalf("unexpected Bot lookup %T", in)
		}
		return tgerr.New(420, "FLOOD_PREMIUM_WAIT_21")
	}})
	m.user.api = tg.NewClient(&fakePool{invoke: func(bin.Encoder, bin.Decoder) error {
		t.Fatal("user fallback during flood")
		return nil
	}})
	task := &store.Task{Origin: "bot", PeerType: "channel", SourceKind: "bot", ChatID: -100123, MessageID: 1234, DocID: 9, DCID: 4,
		RefreshOrigin: "bot", RefreshPeerType: "user", RefreshMessageID: 55}
	_, err := m.Fetch(context.Background(), task, 1048576, 524288)
	if d, ok := engine.ParseFloodWait(err); !ok || d != 21*time.Second || calls != 1 || !m.flooded() {
		t.Fatalf("lost rate limit err=%v calls=%d", err, calls)
	}
}

func TestRefreshDoesNotLoopOrDropSharedPool(t *testing.T) {
	var refs []string
	pool := &fakePool{invoke: func(in bin.Encoder, out bin.Decoder) error {
		loc := in.(*tg.UploadGetFileRequest).Location.(*tg.InputDocumentFileLocation)
		refs = append(refs, string(loc.FileReference))
		return tgerr.New(400, "FILE_REFERENCE_EXPIRED")
	}}
	m := testManager(t, fakeDownloadClient{func(context.Context, int) (telegram.CloseInvoker, error) { return pool, nil }})
	var lookups int
	m.user.api = tg.NewClient(&fakePool{invoke: func(in bin.Encoder, out bin.Decoder) error {
		lookups++
		if _, ok := in.(*tg.ChannelsGetMessagesRequest); !ok {
			t.Fatalf("broad scan %T", in)
		}
		return messageResult(out, 1234, "fresh")
	}})
	task, err := m.st.CreateTask(store.Task{Origin: "user", PeerType: "channel", SourceKind: "channel", ChatID: -100123, MessageID: 1234,
		DocID: 9, FileKey: "doc:9", DCID: 4, FileRef: []byte("old")})
	if err != nil {
		t.Fatal(err)
	}
	_, err = m.Fetch(context.Background(), task, 1048576, 524288)
	if err == nil || !contains(err.Error(), "offset=1048576") || fmt.Sprint(refs) != "[old fresh]" || lookups != 1 || pool.closed.Load() != 0 {
		t.Fatalf("err=%v refs=%v lookups=%d closed=%d", err, refs, lookups, pool.closed.Load())
	}
}

func TestHistoryPersistsActualMessageID(t *testing.T) {
	m := testManager(t, nil)
	m.user.api = tg.NewClient(&fakePool{invoke: func(in bin.Encoder, out bin.Decoder) error {
		switch in.(type) {
		case *tg.ChannelsGetMessagesRequest:
			out.(*tg.MessagesMessagesBox).Messages = &tg.MessagesMessages{}
			return nil
		case *tg.MessagesGetHistoryRequest:
			return messageResult(out, 4321, "found")
		}
		return fmt.Errorf("unexpected %T", in)
	}})
	task, err := m.st.CreateTask(store.Task{Origin: "user", PeerType: "channel", SourceKind: "channel", ChatID: -100123, MessageID: 1000, DocID: 9, FileKey: "doc:9"})
	if err != nil {
		t.Fatal(err)
	}
	plan := newRefreshPlan(task)
	if err = m.refreshNext(context.Background(), task, &plan); err != nil {
		t.Fatal(err)
	}
	got, _ := m.st.GetTask(task.ID)
	if got.RefreshMessageID != 4321 || got.MessageID != 1000 || string(got.FileRef) != "found" {
		t.Fatal("lost actual message locator or changed dedup key")
	}
}

func TestTransportEOFIsNotFileEnd(t *testing.T) {
	m := &Manager{}
	api := tg.NewClient(&fakePool{invoke: func(bin.Encoder, bin.Decoder) error { return io.EOF }})
	_, err := m.fetchPart(context.Background(), api, &store.Task{}, 0, 65536)
	if errors.Is(err, io.EOF) || !engine.IsConnDeadError(err) {
		t.Fatalf("transport EOF: %v", err)
	}
	api = tg.NewClient(&fakePool{invoke: func(_ bin.Encoder, out bin.Decoder) error { return fileResult(out, "") }})
	_, err = m.fetchPart(context.Background(), api, &store.Task{}, 0, 65536)
	if err != io.EOF {
		t.Fatalf("empty upload.file: %v", err)
	}
}

func TestBotForwardUsesUserReferenceAtSameOffset(t *testing.T) {
	const offset = 2 << 20
	var botCalls, userCalls int
	botPool := &fakePool{invoke: func(in bin.Encoder, out bin.Decoder) error {
		botCalls++
		return tgerr.New(400, "FILE_REFERENCE_EXPIRED")
	}}
	userPool := &fakePool{invoke: func(in bin.Encoder, out bin.Decoder) error {
		userCalls++
		q := in.(*tg.UploadGetFileRequest)
		loc := q.Location.(*tg.InputDocumentFileLocation)
		if q.Offset != offset || string(loc.FileReference) != "user-ref" || loc.AccessHash != 77 {
			t.Fatal("used a Bot reference on the user account or lost offset")
		}
		return fileResult(out, "ok")
	}}
	m := testManager(t, fakeDownloadClient{func(context.Context, int) (telegram.CloseInvoker, error) { return userPool, nil }})
	m.bot.client = fakeDownloadClient{func(context.Context, int) (telegram.CloseInvoker, error) { return botPool, nil }}
	m.bot.api = tg.NewClient(&fakePool{invoke: func(in bin.Encoder, out bin.Decoder) error {
		q := in.(*tg.MessagesGetMessagesRequest)
		if q.ID[0].(*tg.InputMessageID).ID != 55 {
			t.Fatal("wrong DM ID")
		}
		return messageResult(out, 55, "expired")
	}})
	m.user.api = tg.NewClient(&fakePool{invoke: func(in bin.Encoder, out bin.Decoder) error {
		q := in.(*tg.ChannelsGetMessagesRequest)
		if q.ID[0].(*tg.InputMessageID).ID != 4242 {
			t.Fatal("wrong channel ID")
		}
		return messageResult(out, 4242, "user-ref")
	}})
	task, err := m.st.CreateTask(store.Task{Origin: "bot", PeerType: "channel", SourceKind: "bot", ChatID: -100123, MessageID: 4242, DocID: 9, FileKey: "doc:9", FileRef: []byte("expired"), DocAccessHash: 77, DCID: 4, Downloaded: offset,
		RefreshOrigin: "bot", RefreshPeerType: "user", RefreshMessageID: 55})
	if err != nil {
		t.Fatal(err)
	}
	data, err := m.Fetch(context.Background(), task, offset, 512<<10)
	got, _ := m.st.GetTask(task.ID)
	if err != nil || string(data) != "ok" || botCalls != 1 || userCalls != 1 || got.Origin != "user" || got.RefreshMessageID != 4242 || string(got.FileRef) != "user-ref" {
		t.Fatalf("data=%s err=%v botCalls=%d userCalls=%d origin=%s msg=%d", data, err, botCalls, userCalls, got.Origin, got.RefreshMessageID)
	}
}

func TestRealAccountMigrateUsesSamePrimary(t *testing.T) {
	pool := &fakePool{invoke: func(in bin.Encoder, out bin.Decoder) error { return tgerr.New(303, "USER_MIGRATE_5") }}
	m := testManager(t, fakeDownloadClient{func(context.Context, int) (telegram.CloseInvoker, error) { return pool, nil }})
	m.bot.api = tg.NewClient(&fakePool{invoke: func(in bin.Encoder, out bin.Decoder) error {
		q := in.(*tg.UploadGetFileRequest)
		if q.Offset != 1<<20 {
			t.Fatal("offset changed")
		}
		return fileResult(out, "bot")
	}})
	data, err := m.Fetch(context.Background(), &store.Task{Origin: "bot", DCID: 4}, 1<<20, 512<<10)
	if err != nil || string(data) != "bot" || pool.closed.Load() != 1 {
		t.Fatalf("data=%s err=%v closed=%d", data, err, pool.closed.Load())
	}
}
