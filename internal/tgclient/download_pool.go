package tgclient

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/gotd/td/telegram"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"

	"github.com/steven754/TgPorter/internal/engine"
)

const (
	poolSize     = engine.PoolSlots
	poolCooldown = 15 * time.Second
)

type downloadClient interface {
	Config() tg.Config
	Pool(max int64) (telegram.CloseInvoker, error)
	DC(ctx context.Context, dc int, max int64) (telegram.CloseInvoker, error)
}

// One generation per account and DC. A building generation is visible to
// waiters, but a network call never holds poolMu. slots limits the number
// of callers inside gotd, where cancellation during connect is expensive.
type downloadPool struct {
	key    string
	userID int64 // immutable owner of this session generation
	ready  chan struct{}
	slots  chan struct{}
	inv    telegram.CloseInvoker
	active int // protected by poolMu
	stats  PoolStats
}

// PoolStats counts completed calls on the current pool generation.
// The time spent waiting for a slot/build is separate from getFile time.
type PoolStats struct {
	Limit    int   `json:"limit"`
	Active   int   `json:"active"`
	Requests int64 `json:"requests"`
	Errors   int64 `json:"errors"`
	Bytes    int64 `json:"bytes"`
	QueueMS  int64 `json:"queue_ms"`
	FetchMS  int64 `json:"fetch_ms"`
}

func (m *Manager) poolStats() map[string]PoolStats {
	m.poolMu.Lock()
	defer m.poolMu.Unlock()
	out := make(map[string]PoolStats, len(m.pools))
	for key, p := range m.pools {
		stats := p.stats
		stats.Limit, stats.Active = cap(p.slots), p.active
		out[key] = stats
	}
	return out
}

func (m *Manager) flooded() bool {
	m.healthMu.Lock()
	defer m.healthMu.Unlock()
	return time.Now().Before(m.floodUntil)
}

// Close the admission gate before releasing a slot/semaphore. The original
// error also goes to the engine, which owns queue state and notifications.
func (m *Manager) noteFlood(err error) {
	if wait, ok := floodErr(err); ok {
		until := time.Now().Add(max(wait, time.Second))
		m.healthMu.Lock()
		if until.After(m.floodUntil) {
			m.floodUntil = until
		}
		m.healthMu.Unlock()
	}
}

func (m *Manager) dropPools(kind string) {
	m.poolMu.Lock()
	var closeNow []telegram.CloseInvoker
	for k, p := range m.pools {
		if strings.HasPrefix(k, kind+":") {
			delete(m.pools, k)
			if p.active == 0 && p.inv != nil {
				closeNow = append(closeNow, p.inv)
			}
		}
	}
	for k := range m.poolBadUntil {
		if strings.HasPrefix(k, kind+":") {
			delete(m.poolBadUntil, k)
		}
	}
	delete(m.poolHomeDC, kind)
	m.poolMu.Unlock()
	for _, inv := range closeNow {
		_ = inv.Close()
	}
}

func (m *Manager) coolPoolLocked(key string) {
	if m.poolBadUntil == nil {
		m.poolBadUntil = make(map[string]time.Time)
	}
	m.poolBadUntil[key] = time.Now().Add(poolCooldown)
}

// acquirePool returns a single-RPC lease. A cancelled builder only cancels
// its own attempt; waiters elect one new builder for the same key.
func (m *Manager) acquirePool(ctx context.Context, kind string, dc int) (*downloadPool, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if m.flooded() {
			return nil, engine.ErrSourceNotReady
		}
		m.poolMu.Lock()
		cs := m.stateOf(kind)
		var client downloadClient
		var userID int64
		if cs != nil {
			cs.mu.Lock()
			if cs.authorized {
				client = cs.client
				userID = cs.userID
			}
			cs.mu.Unlock()
		}
		if client == nil {
			m.poolMu.Unlock()
			return nil, engine.ErrSourceNotReady
		}
		home := dc <= 0 || dc == client.Config().ThisDC || dc == m.poolHomeDC[kind]
		key := fmt.Sprintf("%s:%d", kind, dc)
		if home {
			key = kind + ":home"
		}
		if time.Now().Before(m.poolBadUntil[key]) {
			m.poolMu.Unlock()
			return nil, engine.ErrSourceNotReady
		}
		p := m.pools[key]
		if p == nil {
			if m.pools == nil {
				m.pools = make(map[string]*downloadPool)
			}
			p = &downloadPool{key: key, userID: userID, ready: make(chan struct{}), slots: make(chan struct{}, poolSize)}
			m.pools[key] = p
			m.poolMu.Unlock()
			if err := m.buildPool(ctx, client, kind, dc, home, p); err != nil {
				return nil, err
			}
			continue
		}
		m.poolMu.Unlock()
		select {
		case <-p.ready:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		select {
		case p.slots <- struct{}{}:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		m.poolMu.Lock()
		if m.pools[key] == p {
			p.active++
			m.poolMu.Unlock()
			return p, nil
		}
		m.poolMu.Unlock()
		<-p.slots
	}
}

// Don't probe a media DC with users.getUsers(self), a home-DC method
// that can return USER_MIGRATE. The first real upload.getFile verifies
// authorization. A swallowed transfer failure surfaces there as 401.
func (m *Manager) buildPool(ctx context.Context, client downloadClient, kind string, dc int, home bool, p *downloadPool) error {
	var inv telegram.CloseInvoker
	var err error
	if home {
		inv, err = client.Pool(poolSize)
	} else {
		buildCtx, cancel := context.WithTimeout(ctx, 45*time.Second)
		inv, err = client.DC(buildCtx, dc, poolSize)
		cancel()
	}
	m.noteFlood(err)
	m.poolMu.Lock()
	current := m.pools[p.key] == p
	switch {
	case !current:
		// A login change retired this generation during the transfer.
	case err == nil:
		p.inv = inv
	default:
		delete(m.pools, p.key)
	}
	close(p.ready)
	if !current {
		m.poolMu.Unlock()
		if inv != nil {
			_ = inv.Close()
		}
		if _, ok := floodErr(err); ok {
			return err
		}
		return engine.ErrSourceNotReady
	}
	if err == nil {
		m.poolMu.Unlock()
		return nil
	}
	if _, ok := floodErr(err); ok {
		m.poolMu.Unlock()
		return err
	}
	if ctx.Err() != nil {
		m.poolMu.Unlock()
		return ctx.Err()
	}
	if !home && tgerr.Is(err, "DC_ID_INVALID") {
		// Re-enter acquirePool using the canonical home key, including
		// its existing pool (if any) and its cooldown.
		if m.poolHomeDC == nil {
			m.poolHomeDC = make(map[string]int)
		}
		m.poolHomeDC[kind] = dc
		m.poolMu.Unlock()
		return nil
	}
	m.coolPoolLocked(p.key)
	m.poolMu.Unlock()
	m.logf("warn", "download", "%s 下载池创建失败，%s 后重试: %v", p.key, poolCooldown, err)
	return fmt.Errorf("%w: %s: %v", engine.ErrSourceNotReady, p.key, err)
}

// Only the generation that actually failed may be evicted. The last
// borrower closes it, even when another RPC takes more than 30 seconds.
func (m *Manager) releasePool(p *downloadPool, retire, cooldown bool) bool {
	m.poolMu.Lock()
	dropped := retire && m.pools[p.key] == p
	if dropped {
		delete(m.pools, p.key)
		if cooldown {
			m.coolPoolLocked(p.key)
		}
	}
	p.active--
	closeNow := p.active == 0 && m.pools[p.key] != p
	m.poolMu.Unlock()
	<-p.slots
	if closeNow {
		_ = p.inv.Close()
	}
	return dropped
}

func isTransportError(err error) bool {
	return err != nil && !errors.Is(err, engine.ErrSourceNotReady) && engine.IsConnDeadError(err)
}
