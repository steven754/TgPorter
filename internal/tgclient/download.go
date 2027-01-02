package tgclient

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/gotd/td/tg"

	"github.com/steven754/TgPorter/internal/engine"
	"github.com/steven754/TgPorter/internal/store"
)

// Fetch owns task metadata for a single ordered download. Do not use the
// other account with this account's access hash or file reference.
func (m *Manager) Fetch(ctx context.Context, task *store.Task, offset int64, limit int) ([]byte, error) {
	if task.Origin == "" {
		task.Origin = "user"
	}
	data, err := m.fetchAt(ctx, task, offset, limit)
	if isFileRefExpired(err) {
		data, err, _ = m.recoverExpiredRef(ctx, task, offset, limit, task.Origin, err)
	}
	if !errors.Is(err, engine.ErrSourceNotReady) && err != io.EOF {
		m.recordFetch(err)
	}
	return data, err
}

// The caller releases the lease after classifying the RPC result.
func (m *Manager) pooledPart(ctx context.Context, task *store.Task, offset int64, limit int) (*downloadPool, []byte, error) {
	if task.PeerType == "self" {
		uid := m.CurrentUserID()
		if uid == 0 {
			return nil, nil, engine.ErrSourceNotReady
		}
		if task.Origin != "user" || uid != task.ChatID {
			return nil, nil, errSavedAccount
		}
	}
	started := time.Now()
	p, err := m.acquirePool(ctx, task.Origin, task.DCID)
	if err != nil {
		return nil, nil, err
	}
	if task.PeerType == "self" && p.userID != task.ChatID {
		m.releasePool(p, false, false)
		return nil, nil, errSavedAccount
	}
	acquired := time.Now()
	data, err := m.fetchPart(ctx, tg.NewClient(p.inv), task, offset, limit)
	elapsed := time.Since(acquired)
	m.poolMu.Lock()
	p.stats.Requests++
	p.stats.QueueMS += acquired.Sub(started).Milliseconds()
	p.stats.FetchMS += elapsed.Milliseconds()
	p.stats.Bytes += int64(len(data))
	if err != nil && err != io.EOF {
		p.stats.Errors++
	}
	m.poolMu.Unlock()
	return p, data, err
}

// fetchAt applies the same bounded recovery to the original request,
// retries, DC redirects and fresh references. gotd replaces individual
// dead connections itself. Only repeated failures on the same generation,
// a closed pool, a rejected auth key or a real DC redirect can evict it.
func (m *Manager) fetchAt(ctx context.Context, task *store.Task, offset int64, limit int) ([]byte, error) {
	var failed *downloadPool
	var redirected, reauthorized bool
	var retries int
	for {
		p, data, err := m.pooledPart(ctx, task, offset, limit)
		if p == nil {
			return nil, err
		}
		if err == nil || err == io.EOF || ctx.Err() != nil {
			m.releasePool(p, false, false)
			return data, err
		}
		if _, ok := floodErr(err); ok {
			m.releasePool(p, false, false)
			return nil, err
		}

		migration, target, migrate := parseMigrate(err)
		accountMove := migrate && migration != "FILE_MIGRATE"
		auth := isAuthKeyUnregistered(err)
		dead := isTransportError(err)
		retire := accountMove || auth || dead && (failed == p || retries >= 2 || strings.Contains(err.Error(), "DC is closed"))
		cooldown := accountMove || auth && reauthorized || dead && retries >= 2
		if m.releasePool(p, retire, cooldown) {
			m.logf("warn", "download", "%s 下载池已停用，等待在途分片结束: %v", p.key, err)
		}
		switch {
		case accountMove:
			// The primary invoker handles account migrations itself. Never
			// force MigrateTo based on an auxiliary DC response.
			api := m.apiFor(task.Origin)
			if api == nil {
				return nil, engine.ErrSourceNotReady
			}
			if task.PeerType == "self" && !m.ownsSavedPeer(api, task.ChatID) {
				return nil, errSavedAccount
			}
			data, err = m.fetchPart(ctx, api, task, offset, limit)
			if _, _, again := parseMigrate(err); again || isAuthKeyUnregistered(err) {
				return nil, fmt.Errorf("%w: %v", engine.ErrSourceNotReady, err)
			}
			return data, err
		case migrate:
			if redirected || target == task.DCID {
				return nil, fmt.Errorf("%w: repeated FILE_MIGRATE to DC%d", engine.ErrSourceNotReady, target)
			}
			redirected = true
			task.DCID = target
			if err := m.st.UpdateTaskFileRef(task.ID, task.FileRef, task.DocAccessHash, target, task.Size); err != nil {
				return nil, err
			}
		case auth:
			if reauthorized {
				return nil, fmt.Errorf("%w: %s authorization unavailable", engine.ErrSourceNotReady, p.key)
			}
			reauthorized = true
		case dead:
			if retries >= 2 {
				// Exhaustion here is scoped to this account/DC. Do not
				// trip the whole queue's breaker for a single failing DC.
				m.recordFetch(err)
				return nil, fmt.Errorf("%w: %s: %v", engine.ErrSourceNotReady, p.key, err)
			}
			failed = p
			retries++
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(time.Duration(retries) * 500 * time.Millisecond):
			}
		default:
			return nil, err
		}
	}
}

// Try each distinct message location at most once, at the same offset.
// A rejected file reference says nothing about the health of a shared DC
// pool. Save the account, hash and reference together before continuing.
func (m *Manager) recoverExpiredRef(ctx context.Context, task *store.Task, offset int64, limit int, kind string, firstErr error) ([]byte, error, string) {
	plan := newRefreshPlan(task)
	var tried []string
	cause := firstErr
	for {
		err := m.refreshNext(ctx, task, &plan)
		if err != nil {
			if _, flood := floodErr(err); flood || ctx.Err() != nil || isTransportError(err) {
				return nil, err, kind
			}
			return nil, fmt.Errorf("file_reference 刷新失败（offset=%d dc=%d 已试 %s）: %v: %w",
				offset, task.DCID, strings.Join(tried, ", "), cause, err), kind
		}
		kind = task.Origin
		tried = append(tried, fmt.Sprintf("%s/%s/%d", kind, task.RefreshPeerType, task.RefreshMessageID))
		data, err := m.fetchAt(ctx, task, offset, limit)
		if !isFileRefExpired(err) {
			if err == nil {
				m.logf("info", "download", "引用刷新后续下成功 %s offset=%d（%s）", task.FileName, offset, kind)
			}
			return data, err, kind
		}
		cause = err
	}
}

// ReadAhead uses the same per-DC capacity as Fetch. Never refresh a
// reference, rebuild a failing pool or update SQLite speculatively.
func (m *Manager) ReadAhead(ctx context.Context, task store.Task, offset int64, limit int) ([]byte, error) {
	p, data, err := m.pooledPart(ctx, &task, offset, limit)
	if p != nil {
		m.releasePool(p, false, false)
		if err == nil {
			m.recordFetch(nil)
		}
	}
	return data, err
}
