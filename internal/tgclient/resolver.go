package tgclient

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gotd/td/telegram/dcs"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/transport"
)

// rotatingResolver fixes a blackhole-DC hang seen on real hardware:
// dialing through an HTTP proxy (Clash-style) succeeds instantly at
// CONNECT time even when the proxy's upstream cannot actually reach
// that DC IP (e.g. 149.154.175.50:443). gotd's Plain resolver races
// ALL candidates and its transport "handshake" is just writing the
// intermediate header, so a blackholed IP wins the race, then the
// auth-key exchange waits forever for a response that never comes,
// reconnects, and the same IP wins again. The bot (different DC/IP,
// healthy session) connected fine; fresh user login never did.
//
// Fix: hand Plain exactly ONE candidate per Primary call, rotating
// through the DC's primary options on every reconnect, and wrap the
// connection with a first-read deadline so a blackhole fails fast
// and the next attempt tries the next IP instead of hanging.
type rotatingResolver struct {
	plain dcs.Resolver
	next  sync.Map // DC number -> *atomic.Uint64, independent of other DCs
	logf  func(level, cat, format string, args ...any)
	kind  string
}

func newRotatingResolver(dial dcs.DialFunc, kind string, logf func(string, string, string, ...any)) *rotatingResolver {
	return &rotatingResolver{
		plain: dcs.Plain(dcs.PlainOptions{Dial: dial, NoObfuscated: true}),
		logf:  logf,
		kind:  kind,
	}
}

// primaryCandidates returns deduped, non-media, non-CDN, IPv4 options
// for dc, preferring gotd's built-in production addresses over stale
// session-config addresses (which is where 149.154.175.50 came from).
func primaryCandidates(list dcs.List, dc int) []tg.DCOption {
	prod := map[string]bool{}
	for _, o := range dcs.Prod().Options {
		prod[o.IPAddress] = true
	}
	seen := map[string]bool{}
	var preferred, rest []tg.DCOption
	for _, o := range list.Options {
		if o.ID != dc || o.MediaOnly || o.CDN || o.Ipv6 || o.TCPObfuscatedOnly {
			continue
		}
		key := o.IPAddress
		if seen[key] {
			continue
		}
		seen[key] = true
		if prod[o.IPAddress] {
			preferred = append(preferred, o)
		} else {
			rest = append(rest, o)
		}
	}
	if len(preferred) > 0 {
		// Stale session-config IPs are exactly what blackholed; only
		// fall back to them if no production address exists for the DC.
		return preferred
	}
	return rest
}

func (r *rotatingResolver) Primary(ctx context.Context, dc int, list dcs.List) (transport.Conn, error) {
	cands := primaryCandidates(list, dc)
	if len(cands) == 0 {
		return r.plain.Primary(ctx, dc, list)
	}
	cursor, _ := r.next.LoadOrStore(dc, new(atomic.Uint64))
	i := cursor.(*atomic.Uint64).Add(1) - 1
	pick := cands[i%uint64(len(cands))]
	if r.logf != nil {
		r.logf("info", "system", "%s 连接 DC%d 候选 %d/%d：%s:%d", r.kind, dc, i%uint64(len(cands))+1, len(cands), pick.IPAddress, pick.Port)
	}
	one := dcs.List{Options: []tg.DCOption{pick}, Test: list.Test}
	return r.plain.Primary(ctx, dc, one)
}

func (r *rotatingResolver) MediaOnly(ctx context.Context, dc int, list dcs.List) (transport.Conn, error) {
	return r.plain.MediaOnly(ctx, dc, list)
}

func (r *rotatingResolver) CDN(ctx context.Context, dc int, list dcs.List) (transport.Conn, error) {
	return r.plain.CDN(ctx, dc, list)
}

// gotd resets the read deadline on every Recv and treats read timeouts
// as idle connections. Close a silent proxy tunnel independently, without
// clearing gotd's own deadlines after the first successful read.
type firstReadConn struct {
	net.Conn
	timer *time.Timer
	once  sync.Once
}

func wrapFirstRead(conn net.Conn, d time.Duration) net.Conn {
	c := &firstReadConn{Conn: conn}
	c.timer = time.AfterFunc(d, func() {
		c.once.Do(func() { _ = conn.Close() })
	})
	return c
}

func (c *firstReadConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		c.once.Do(func() { c.timer.Stop() })
	}
	return n, err
}

func (c *firstReadConn) Close() error {
	c.timer.Stop()
	return c.Conn.Close()
}
