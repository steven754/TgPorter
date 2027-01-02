package tgclient

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/gotd/td/tg"

	"github.com/steven754/TgPorter/internal/engine"
	"github.com/steven754/TgPorter/internal/store"
)

type refreshPlan struct {
	targets []refreshTarget
	history bool
	lastErr error
}

// Deduplicate the actual RPC, not just the saved locators. A forwarded
// channel post and the Bot DM copy have different, account-local IDs.
func newRefreshPlan(task *store.Task) refreshPlan {
	plan := refreshPlan{history: task.DocID != 0 && (task.PeerType == "channel" || task.Origin == "user" && task.PeerType != "")}
	seen := make(map[refreshTarget]bool)
	for _, rt := range refreshTargets(task) {
		if rt.kind == "" {
			rt.kind = task.Origin
		}
		key := refreshTarget{kind: rt.kind, messageID: rt.messageID}
		if rt.peerType == "channel" {
			rt.kind = "user"
			key.kind, key.peerType, key.chatID = rt.kind, rt.peerType, rt.chatID
		}
		if !seen[key] {
			seen[key] = true
			plan.targets = append(plan.targets, rt)
		}
	}
	return plan
}

// One lookup at a time. Pace each candidate (including history), not
// just the start of a batch of many calls.
func (m *Manager) paceRefresh(ctx context.Context) error {
	if d := time.Until(m.refreshLast.Add(350 * time.Millisecond)); d > 0 {
		select {
		case <-time.After(d):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if m.flooded() {
		return engine.ErrSourceNotReady
	}
	m.refreshLast = time.Now()
	return ctx.Err()
}

func (m *Manager) refreshNext(ctx context.Context, task *store.Task, plan *refreshPlan) (err error) {
	m.refreshSemMu.Lock()
	if m.refreshSem == nil {
		m.refreshSem = make(chan struct{}, 1)
	}
	sem := m.refreshSem
	m.refreshSemMu.Unlock()
	select {
	case sem <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() {
		m.noteFlood(err)
		<-sem
	}()

	// Limit time spent holding the refresh semaphore on an unresponsive
	// account. Never hold it while downloading file parts.
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	for len(plan.targets) > 0 {
		rt := plan.targets[0]
		plan.targets = plan.targets[1:]
		api := m.apiFor(rt.kind)
		if api == nil {
			plan.lastErr = preferRefreshErr(plan.lastErr, fmt.Errorf("%w: %s", engine.ErrSourceNotReady, m.clientDiag(rt.kind)))
			continue
		}
		if err := m.paceRefresh(ctx); err != nil {
			return err
		}
		info, err := m.fetchMessageMedia(ctx, api, &rt, task)
		if err != nil {
			if _, flood := floodErr(err); flood || ctx.Err() != nil || isTransportError(err) {
				return err
			}
			plan.lastErr = preferRefreshErr(plan.lastErr, err)
			if isChannelInvalid(err) {
				plan.history = false
			}
			continue
		}
		// The exact media was found. A broad history scan would simply
		// hit the same message and increase flood risk.
		plan.history = false
		if len(info.FileRef) == 0 || rt.kind == task.Origin && bytes.Equal(info.FileRef, task.FileRef) && info.DocAccessHash == task.DocAccessHash {
			plan.lastErr = errors.New("原消息仍返回已失效的文件引用")
			continue
		}
		plan.lastErr = nil
		return m.applyRefreshed(task, info, rt.kind, rt)
	}
	if plan.history {
		plan.history = false
		if api := m.apiFor("user"); api != nil {
			if err := m.refreshHistory(ctx, api, task); err == nil {
				return nil
			} else if _, flood := floodErr(err); flood || ctx.Err() != nil || isTransportError(err) || errors.Is(err, engine.ErrSourceNotReady) {
				return err
			} else {
				plan.lastErr = preferRefreshErr(plan.lastErr, err)
			}
		}
	}
	if plan.lastErr != nil {
		return plan.lastErr
	}
	return errors.New("没有其他可用的原消息引用")
}

func (m *Manager) fetchMessageMedia(ctx context.Context, api *tg.Client, rt *refreshTarget, task *store.Task) (*MediaInfo, error) {
	if task.PeerType == "self" && !m.ownsSavedPeer(api, task.ChatID) {
		return nil, errSavedAccount
	}
	ids := []tg.InputMessageClass{&tg.InputMessageID{ID: rt.messageID}}
	var res tg.MessagesMessagesClass
	var err error
	if rt.peerType == "channel" {
		rt.accessHash = m.resolveAccessHash(ctx, api, rt.peerType, rt.chatID, rt.accessHash)
		get := func() (tg.MessagesMessagesClass, error) {
			return api.ChannelsGetMessages(ctx, &tg.ChannelsGetMessagesRequest{
				Channel: &tg.InputChannel{ChannelID: UnmarkChannelID(rt.chatID), AccessHash: rt.accessHash}, ID: ids,
			})
		}
		res, err = get()
		if isChannelInvalid(err) {
			fresh, lookupErr := m.freshChannelHash(ctx, rt.chatID, "")
			if lookupErr != nil {
				return nil, lookupErr
			}
			if fresh != 0 && fresh != rt.accessHash {
				rt.accessHash = fresh
				res, err = get()
			}
		}
	} else {
		// Bots may use messages.getMessages, but not messages.getHistory.
		res, err = api.MessagesGetMessages(ctx, ids)
	}
	if err != nil {
		return nil, err
	}
	msgs := messagesOf(res)
	if info, ok := matchMedia(msgs, task); ok {
		return info, nil
	}
	return nil, errors.New(diagnoseMiss(msgs, task))
}

// Old Bot forwards may have a DM message ID in place of the post ID.
// Search one targeted page and, for legacy rows, one recent page.
// Persist the actual hit so the next expiry uses a direct lookup.
func (m *Manager) refreshHistory(ctx context.Context, api *tg.Client, task *store.Task) error {
	if task.PeerType == "self" && !m.ownsSavedPeer(api, task.ChatID) {
		return errSavedAccount
	}
	hash := m.resolveAccessHash(ctx, api, task.PeerType, task.ChatID, task.AccessHash)
	offsets := []int{task.MessageID + 1}
	if task.RefreshMessageID == 0 && task.PeerType == "channel" {
		offsets = append(offsets, 0)
	}
	for _, offset := range offsets {
		if err := m.paceRefresh(ctx); err != nil {
			return err
		}
		res, err := api.MessagesGetHistory(ctx, &tg.MessagesGetHistoryRequest{
			Peer: InputPeer(task.PeerType, task.ChatID, hash), OffsetID: offset, Limit: 100,
		})
		if err != nil {
			return err
		}
		for _, mc := range messagesOf(res) {
			msg, ok := mc.(*tg.Message)
			if !ok {
				continue
			}
			info, ok := matchMedia([]tg.MessageClass{msg}, task)
			if !ok || len(info.FileRef) == 0 || task.Origin == "user" && bytes.Equal(info.FileRef, task.FileRef) {
				continue
			}
			rt := refreshTarget{"user", task.PeerType, task.ChatID, hash, msg.ID}
			return m.applyRefreshed(task, info, "user", rt)
		}
	}
	return errors.New("历史记录未找到匹配的文件引用")
}
