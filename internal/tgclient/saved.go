package tgclient

import (
	"errors"

	"github.com/gotd/td/tg"

	"github.com/steven754/TgPorter/internal/store"
)

var errSavedAccount = errors.New("「我的收藏」所属的 Telegram 用户账号未登录或已切换")

// CurrentUserID is zero without a live user session, even if a Bot is
// connected or a previous account is still recorded in settings.
func (m *Manager) CurrentUserID() int64 {
	_, id := m.accountAPI("user")
	return id
}

func isSavedMessage(msg *tg.Message, userID int64) bool {
	peer, ok := msg.PeerID.(*tg.PeerUser)
	return ok && userID > 0 && peer.UserID == userID
}

// Don't use the account's real name, the forward header or its origin
// channel for naming, deduplication or file-reference refresh.
func savedPeer(src store.Source) PeerInfo {
	return PeerInfo{ChatID: src.ChatID, RawID: src.ChatID, PeerType: "self", Kind: "saved", Title: src.Title}
}

func (m *Manager) onSavedMessage(msg *tg.Message) {
	uid := m.CurrentUserID()
	if !isSavedMessage(msg, uid) {
		return
	}
	info, ok := ExtractMedia(msg)
	if !ok {
		return
	}
	src, err := m.st.GetSourceByChat(uid)
	if err != nil {
		m.logf("error", "error", "查询我的收藏失败: %v", err)
		return
	}
	if src == nil || src.PeerType != "self" || !src.Enabled {
		return
	}
	m.enqueue(savedPeer(*src), msg, info, "user", src)
}

func (m *Manager) ownsSavedPeer(api *tg.Client, id int64) bool {
	current, uid := m.accountAPI("user")
	return id > 0 && id == uid && api == current
}

// A manual scan can outlive an account switch, removal or toggle. Recheck
// the original row at page boundaries, including after a long RPC.
func (m *Manager) checkSavedScan(api *tg.Client, src store.Source) error {
	if !m.ownsSavedPeer(api, src.ChatID) {
		return errSavedAccount
	}
	current, err := m.st.GetSource(src.ID)
	if err != nil {
		return err
	}
	if current == nil || !current.Enabled || current.PeerType != "self" || current.ChatID != src.ChatID {
		return errors.New("「我的收藏」监听已停用或移除")
	}
	return nil
}
