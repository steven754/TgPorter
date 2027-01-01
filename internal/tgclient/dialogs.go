package tgclient

import (
	"context"
	"errors"
	"time"

	"github.com/gotd/td/telegram"
	"github.com/gotd/td/tg"
)

// DialogInfo is one joined channel/group from the user account dialog list.
type DialogInfo struct {
	ChatID     int64  `json:"chat_id"`   // marked
	PeerType   string `json:"peer_type"` // channel|chat
	AccessHash int64  `json:"-"`
	Title      string `json:"title"`
	Username   string `json:"username"`
	Kind       string `json:"kind"`      // 频道|超级群组|群组
	KindCode   string `json:"kind_code"` // channel|supergroup|group
	Members    int    `json:"members"`
}

// ListDialogs pages messages.getDialogs on the USER account and returns
// every joined channel/group (private user chats excluded). Pagination
// follows core.telegram.org/api/offsets: offset_date/offset_id/offset_peer
// from the last dialog's top message.
func (m *Manager) ListDialogs(ctx context.Context) ([]DialogInfo, error) {
	return m.listDialogs(ctx, true)
}

// Download recovery must surface a rate limit immediately, without
// sleeping inside a peer lookup and then trying another RPC.
func (m *Manager) listDialogs(ctx context.Context, waitFlood bool) ([]DialogInfo, error) {
	api := m.apiFor("user")
	if api == nil {
		return nil, errors.New("用户账号未登录，无法同步频道")
	}
	var out []DialogInfo
	seen := map[int64]bool{}
	offsetDate, offsetID := 0, 0
	var offsetPeer tg.InputPeerClass = &tg.InputPeerEmpty{}
	for page := 0; page < 100; page++ {
		var res tg.MessagesDialogsClass
		for {
			var err error
			res, err = api.MessagesGetDialogs(ctx, &tg.MessagesGetDialogsRequest{
				OffsetDate: offsetDate, OffsetID: offsetID,
				OffsetPeer: offsetPeer, Limit: 100,
			})
			if err == nil {
				break
			}
			if wait, ok := telegram.AsFloodWait(err); ok && waitFlood {
				select {
				case <-time.After(wait):
					continue
				case <-ctx.Done():
					return out, ctx.Err()
				}
			}
			return out, err
		}
		dialogs, chats, msgs := dialogsParts(res)
		if len(dialogs) == 0 {
			break
		}
		byID := map[int64]tg.ChatClass{}
		for _, c := range chats {
			switch ch := c.(type) {
			case *tg.Channel:
				byID[ch.ID] = ch
			case *tg.Chat:
				byID[ch.ID] = ch
			}
		}
		msgDate := map[int]int{}
		for _, mc := range msgs {
			if msg, ok := mc.(*tg.Message); ok {
				msgDate[msg.ID] = msg.Date
			}
		}
		var lastPeer tg.InputPeerClass
		var lastTop, lastDate int
		for _, dc := range dialogs {
			d, ok := dc.(*tg.Dialog)
			if !ok {
				continue
			}
			lastTop = d.TopMessage
			lastDate = msgDate[d.TopMessage]
			switch p := d.Peer.(type) {
			case *tg.PeerChannel:
				ch, _ := byID[p.ChannelID].(*tg.Channel)
				if ch == nil || ch.Left {
					lastPeer = &tg.InputPeerChannel{ChannelID: p.ChannelID}
					continue
				}
				lastPeer = &tg.InputPeerChannel{ChannelID: ch.ID, AccessHash: ch.AccessHash}
				marked := MarkChannelID(ch.ID)
				if seen[marked] {
					continue
				}
				seen[marked] = true
				kind, kindCode := "频道", "channel"
				if ch.Megagroup || ch.Gigagroup {
					kind, kindCode = "超级群组", "supergroup"
				}
				out = append(out, DialogInfo{
					ChatID: marked, PeerType: "channel", AccessHash: ch.AccessHash,
					Title: ch.Title, Username: ch.Username, Kind: kind, KindCode: kindCode,
					Members: ch.ParticipantsCount,
				})
			case *tg.PeerChat:
				ch, _ := byID[p.ChatID].(*tg.Chat)
				lastPeer = &tg.InputPeerChat{ChatID: p.ChatID}
				if ch == nil || ch.Left || ch.Deactivated {
					continue
				}
				marked := -ch.ID
				if seen[marked] {
					continue
				}
				seen[marked] = true
				out = append(out, DialogInfo{
					ChatID: marked, PeerType: "chat",
					Title: ch.Title, Kind: "群组", KindCode: "group", Members: ch.ParticipantsCount,
				})
			default: // PeerUser: private chats are not sources
				if pu, ok := d.Peer.(*tg.PeerUser); ok {
					lastPeer = &tg.InputPeerUser{UserID: pu.UserID}
				}
			}
		}
		if len(dialogs) < 100 || lastPeer == nil {
			break
		}
		offsetDate, offsetID, offsetPeer = lastDate, lastTop, lastPeer
	}
	return out, nil
}

func dialogsParts(res tg.MessagesDialogsClass) ([]tg.DialogClass, []tg.ChatClass, []tg.MessageClass) {
	switch r := res.(type) {
	case *tg.MessagesDialogs:
		return r.Dialogs, r.Chats, r.Messages
	case *tg.MessagesDialogsSlice:
		return r.Dialogs, r.Chats, r.Messages
	default:
		return nil, nil, nil
	}
}
