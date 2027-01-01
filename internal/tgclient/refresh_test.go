package tgclient

import (
	"context"
	"testing"

	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
	"github.com/steven754/TgPorter/internal/store"
)

// Legacy Bot-forward task: channel ChatID + Bot-DM MessageID, no locator.
// Candidates must include bare-ID Bot lookup (finds DM copy) and channel
// via user account.
func TestRefreshTargetsLegacyBotForward(t *testing.T) {
	task := &store.Task{Origin: "bot", PeerType: "channel", ChatID: -100123, MessageID: 55, FileKey: "doc:9", DocID: 9}
	got := refreshTargets(task)
	want := []refreshTarget{
		{"bot", "channel", -100123, 0, 55},
		{"user", "channel", -100123, 0, 55},
		{"bot", "", 0, 0, 55},
		{"user", "", 0, 0, 55},
	}
	if len(got) != len(want) {
		t.Fatalf("targets=%+v", got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("target[%d]=%+v want %+v", i, got[i], want[i])
		}
	}
}

// New Bot-forward task: locator points at Bot DM, source at channel post.
func TestRefreshTargetsBotForwardLocator(t *testing.T) {
	task := &store.Task{Origin: "bot", PeerType: "channel", ChatID: -100123, AccessHash: 7, MessageID: 4242,
		RefreshOrigin: "bot", RefreshPeerType: "user", RefreshChatID: 999, RefreshAccessHash: 8, RefreshMessageID: 55}
	got := refreshTargets(task)
	if got[0] != (refreshTarget{"bot", "user", 999, 8, 55}) {
		t.Fatalf("first target=%+v, want Bot DM locator", got[0])
	}
	foundChannel := false
	for _, rt := range got {
		if rt == (refreshTarget{"user", "channel", -100123, 7, 4242}) {
			foundChannel = true
		}
	}
	if !foundChannel {
		t.Fatalf("missing user-channel target in %+v", got)
	}
}

func TestMatchMediaByDocID(t *testing.T) {
	msg := &tg.Message{ID: 55, Media: &tg.MessageMediaDocument{Document: &tg.Document{
		ID: 9, AccessHash: 3, FileReference: []byte("fresh"), MimeType: "video/mp4", Size: 100, DCID: 5,
	}}}
	task := &store.Task{FileKey: "doc:9", DocID: 9}
	info, ok := matchMedia([]tg.MessageClass{&tg.MessageEmpty{ID: 55}, msg}, task)
	if !ok || string(info.FileRef) != "fresh" {
		t.Fatalf("match=%v info=%+v", ok, info)
	}
	if _, ok := matchMedia([]tg.MessageClass{&tg.MessageEmpty{ID: 55}}, task); ok {
		t.Fatal("empty message must not match")
	}
}

// CHANNEL_INVALID-class errors trigger fresh peer resolution + retry.
func TestIsChannelInvalid(t *testing.T) {
	for _, typ := range []string{"CHANNEL_INVALID", "CHANNEL_PRIVATE", "ACCESS_HASH_INVALID"} {
		err := &tgerr.Error{Code: 400, Type: typ}
		if !isChannelInvalid(err) {
			t.Fatalf("%s should be channel-invalid", typ)
		}
	}
	if isChannelInvalid(&tgerr.Error{Code: 400, Type: "FILE_REFERENCE_EXPIRED"}) {
		t.Fatal("FILE_REFERENCE_EXPIRED is not channel-invalid")
	}
}

// Discussion-group tasks carry the discussion chat ID; a missing hash
// must resolve from the parent source's discussion record.
func TestResolveAccessHashDiscussion(t *testing.T) {
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	src, err := st.UpsertSource(store.Source{ChatID: -100111, PeerType: "channel", Title: "频道", Enabled: true}, false)
	if err != nil {
		t.Fatal(err)
	}
	st.SetDiscussion(src.ID, -100222, 4242, "讨论群")
	m := &Manager{st: st}
	if got := m.resolveAccessHash(context.Background(), nil, "channel", -100222, 0); got != 4242 {
		t.Fatalf("discussion hash=%d want 4242", got)
	}
	st.UpdateSourceAccessHash(-100222, 7777, "")
	parent, _ := st.GetSourceByDiscussion(-100222)
	if parent == nil || parent.DiscussionAccessHash != 7777 {
		t.Fatalf("discussion hash not persisted: %+v", parent)
	}
}

// Regression: connection flap flips state to reconnecting while the
// client stays authorized and downloads keep running; apiFor must
// still return the API or refresh reports "not authorized".
func TestAPIForReconnectingAuthorized(t *testing.T) {
	api := &tg.Client{}
	m := &Manager{user: &clientState{kind: "user", state: "reconnecting", authorized: true, api: api}}
	if m.apiFor("user") != api {
		t.Fatal("reconnecting but authorized client must yield API")
	}
	m.user.state = "unauthorized"
	m.user.authorized = false
	if m.apiFor("user") != nil {
		t.Fatal("never-authorized client must not yield API")
	}
	m.user.authorized = true
	m.user.api = nil
	if m.apiFor("user") != nil {
		t.Fatal("dead client (api nil) must not yield API")
	}
}

func TestPreferRefreshErr(t *testing.T) {
	unavail := refreshErrString("user client unavailable (state=reconnecting authorized=true api=false)")
	real := refreshErrString("rpc error code 400: CHANNEL_INVALID")
	if preferRefreshErr(real, unavail) != real {
		t.Fatal("unavailable must not mask real error")
	}
	if preferRefreshErr(unavail, real) != real {
		t.Fatal("real error must replace unavailable")
	}
}

type refreshErrString string

func (e refreshErrString) Error() string { return string(e) }

// Expired detection must survive %v wrapping that breaks tgerr chain.
func TestIsFileRefExpiredWrapped(t *testing.T) {
	if !isFileRefExpired(&tgerr.Error{Code: 400, Type: "FILE_REFERENCE_EXPIRED"}) {
		t.Fatal("direct")
	}
	wrapped := errorString("invoke pool: rpcDoRequest: rpc error code 400: FILE_REFERENCE_EXPIRED")
	if !isFileRefExpired(wrapped) {
		t.Fatal("string-wrapped")
	}
	if isFileRefExpired(errorString("rpc error code 400: CHANNEL_INVALID")) {
		t.Fatal("false positive")
	}
}

type errorString string

func (e errorString) Error() string { return string(e) }

func TestIsAuthKeyUnregistered(t *testing.T) {
	if !isAuthKeyUnregistered(refreshErrString("invoke pool: rpcDoRequest: rpc error code 401: AUTH_KEY_UNREGISTERED")) {
		t.Fatal("wrapped AUTH_KEY_UNREGISTERED not detected")
	}
	if isAuthKeyUnregistered(nil) || isAuthKeyUnregistered(refreshErrString("FILE_REFERENCE_EXPIRED")) {
		t.Fatal("false positive")
	}
}

// 0.1.28: channel-sync tasks must not waste bare-ID targets.
func TestRefreshTargetsChannelSyncNoBareID(t *testing.T) {
	task := &store.Task{Origin: "user", SourceKind: "channel", PeerType: "channel", ChatID: -100123, MessageID: 55, DocID: 9}
	for _, rt := range refreshTargets(task) {
		if rt.peerType == "" {
			t.Fatalf("bare-ID target for channel-sync: %+v", rt)
		}
	}
}
func TestDiagnoseMiss(t *testing.T) {
	task := &store.Task{DocID: 9}
	if got := diagnoseMiss([]tg.MessageClass{&tg.MessageEmpty{ID: 1}}, task); got == "" {
		t.Fatal("empty diag")
	}
	msg := &tg.Message{ID: 1, Media: &tg.MessageMediaDocument{Document: &tg.Document{ID: 77, FileReference: []byte("x")}}}
	if got := diagnoseMiss([]tg.MessageClass{msg}, task); !contains(got, "77") {
		t.Fatalf("doc mismatch diag=%s", got)
	}
}
func contains(s, sub string) bool {
	return len(s) >= len(sub) && (func() bool {
		for i := 0; i+len(sub) <= len(s); i++ {
			if s[i:i+len(sub)] == sub {
				return true
			}
		}
		return false
	})()
}
func TestFloodErr(t *testing.T) {
	if _, ok := floodErr(refreshErrString("rpc error code 420: FLOOD_WAIT_3116")); !ok {
		t.Fatal("flood not detected")
	}
	if _, ok := floodErr(refreshErrString("boom")); ok {
		t.Fatal("false flood")
	}
}
func TestApplyRefreshedPersistsContext(t *testing.T) {
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	created, err := st.CreateTask(store.Task{ChatID: -1001, MessageID: 5, FileKey: "doc:9", FileName: "a.mp4", Origin: "bot", PeerType: "channel", DocID: 9})
	if err != nil {
		t.Fatal(err)
	}
	m := &Manager{st: st, logf: func(string, string, string, ...any) {}}
	task := *created
	info := &MediaInfo{FileRef: []byte("fresh"), DocAccessHash: 3, DCID: 5, Size: 100}
	rt := refreshTarget{"user", "channel", -1001, 42, 5}
	if err := m.applyRefreshed(&task, info, "user", rt); err != nil {
		t.Fatal(err)
	}
	got, _ := st.GetTask(created.ID)
	if got.Origin != "user" || got.RefreshOrigin != "user" || got.RefreshAccessHash != 42 || string(got.FileRef) != "fresh" {
		t.Fatalf("context not persisted: %+v ref=%s", got, got.FileRef)
	}
}

// Regression 0.1.29: NAS task error was the bare pool-wrapped
// "invoke pool: rpcDoRequest: rpc error code 400: FILE_REFERENCE_EXPIRED"
// with progress unchanged — refresh succeeded but fresh ref was rejected
// and the loop leaked the bare error. Recovery must trigger on this exact
// shape and final failure must wrap true cause + contexts tried.
func TestRecoverExpiredRefPoolWrapped(t *testing.T) {
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	m := &Manager{st: st, logf: func(string, string, string, ...any) {}}
	task := &store.Task{ID: 1, FileName: "a.mp4", Origin: "bot", PeerType: "channel",
		ChatID: -100123, MessageID: 55, FileKey: "doc:9", DocID: 9, DCID: 5,
		FileRef: []byte("old")}
	raw := errorString("invoke pool: rpcDoRequest: rpc error code 400: FILE_REFERENCE_EXPIRED")
	if !isFileRefExpired(raw) {
		t.Fatal("pool-wrapped expiry not detected")
	}
	_, err, _ = m.recoverExpiredRef(context.Background(), task, 1048576, 524288, "bot", raw)
	if err == nil {
		t.Fatal("expected failure without clients")
	}
	if err.Error() == raw.Error() {
		t.Fatal("bare pool error leaked")
	}
	for _, want := range []string{"file_reference", "已试", "offset=1048576", "FILE_REFERENCE_EXPIRED"} {
		if !contains(err.Error(), want) {
			t.Fatalf("error %q missing %q", err, want)
		}
	}
}
