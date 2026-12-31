// Package proxyx builds dialers / HTTP transports for an optional
// http:// or socks5:// proxy and tests proxy connectivity.
package proxyx

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"golang.org/x/net/proxy"
)

// Config is a parsed proxy setting. Password is supplied separately
// (encrypted at rest) so it never has to live inside the URL string.
type Config struct {
	URL      string // e.g. http://192.168.1.6:7891 or socks5://127.0.0.1:1080
	Username string
	Password string
}

func (c Config) Enabled() bool { return strings.TrimSpace(c.URL) != "" }

func (c Config) parse() (*url.URL, error) {
	u, err := url.Parse(strings.TrimSpace(c.URL))
	if err != nil {
		return nil, fmt.Errorf("proxy url: %w", err)
	}
	if u.Scheme != "http" && u.Scheme != "socks5" && u.Scheme != "socks5h" {
		return nil, fmt.Errorf("unsupported proxy scheme %q (use http:// or socks5://)", u.Scheme)
	}
	if u.Host == "" {
		return nil, errors.New("proxy url missing host:port")
	}
	if c.Username == "" && u.User != nil {
		c.Username = u.User.Username()
		if pw, ok := u.User.Password(); ok && c.Password == "" {
			c.Password = pw
		}
	}
	return u, nil
}

// DialContext returns a dial function routing through the proxy
// (or direct when disabled). Suitable for gotd dcs.PlainOptions.Dial.
func (c Config) DialContext() (func(ctx context.Context, network, addr string) (net.Conn, error), error) {
	if !c.Enabled() {
		d := &net.Dialer{Timeout: 15 * time.Second}
		return d.DialContext, nil
	}
	u, err := c.parse()
	if err != nil {
		return nil, err
	}
	user, pass := c.Username, c.Password
	if c.Username == "" && u.User != nil {
		user = u.User.Username()
		pass, _ = u.User.Password()
	}
	switch u.Scheme {
	case "socks5", "socks5h":
		var auth *proxy.Auth
		if user != "" {
			auth = &proxy.Auth{User: user, Password: pass}
		}
		d, err := proxy.SOCKS5("tcp", u.Host, auth, &net.Dialer{Timeout: 15 * time.Second})
		if err != nil {
			return nil, err
		}
		cd, ok := d.(proxy.ContextDialer)
		if !ok {
			return func(ctx context.Context, network, addr string) (net.Conn, error) {
				return d.Dial(network, addr)
			}, nil
		}
		return cd.DialContext, nil
	case "http":
		proxyAddr := u.Host
		return func(ctx context.Context, network, addr string) (net.Conn, error) {
			return dialHTTPConnect(ctx, proxyAddr, addr, user, pass)
		}, nil
	}
	return nil, fmt.Errorf("unsupported proxy scheme %q", u.Scheme)
}

func dialHTTPConnect(ctx context.Context, proxyAddr, addr, user, pass string) (net.Conn, error) {
	d := &net.Dialer{Timeout: 15 * time.Second}
	conn, err := d.DialContext(ctx, "tcp", proxyAddr)
	if err != nil {
		return nil, fmt.Errorf("dial proxy %s: %w", proxyAddr, err)
	}
	deadline := time.Now().Add(15 * time.Second)
	if dl, ok := ctx.Deadline(); ok && dl.Before(deadline) {
		deadline = dl
	}
	_ = conn.SetDeadline(deadline)
	var b strings.Builder
	fmt.Fprintf(&b, "CONNECT %s HTTP/1.1\r\nHost: %s\r\nProxy-Connection: keep-alive\r\n", addr, addr)
	if user != "" {
		cred := basicAuth(user, pass)
		fmt.Fprintf(&b, "Proxy-Authorization: Basic %s\r\n", cred)
	}
	b.WriteString("\r\n")
	if _, err := conn.Write([]byte(b.String())); err != nil {
		conn.Close()
		return nil, err
	}
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, &http.Request{Method: "CONNECT"})
	if err != nil {
		conn.Close()
		return nil, fmt.Errorf("proxy CONNECT: %w", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		conn.Close()
		return nil, fmt.Errorf("proxy CONNECT %s: %s", addr, resp.Status)
	}
	_ = conn.SetDeadline(time.Time{})
	if br.Buffered() > 0 {
		return &bufferedConn{Conn: conn, r: br}, nil
	}
	return conn, nil
}

type bufferedConn struct {
	net.Conn
	r *bufio.Reader
}

func (c *bufferedConn) Read(p []byte) (int, error) { return c.r.Read(p) }

func basicAuth(user, pass string) string {
	return base64.StdEncoding.EncodeToString([]byte(user + ":" + pass))
}

// HTTPClient returns an http.Client routed through the proxy (for Bot API
// validation and notification channels).
func (c Config) HTTPClient(timeout time.Duration) (*http.Client, error) {
	dial, err := c.DialContext()
	if err != nil {
		return nil, err
	}
	tr := &http.Transport{
		DialContext:         dial,
		TLSClientConfig:     &tls.Config{MinVersion: tls.VersionTLS12},
		MaxIdleConnsPerHost: 4,
		IdleConnTimeout:     60 * time.Second,
	}
	return &http.Client{Transport: tr, Timeout: timeout}, nil
}

// TestResult is the outcome of a connectivity probe.
type TestResult struct {
	OK        bool   `json:"ok"`
	LatencyMS int64  `json:"latency_ms"`
	Target    string `json:"target"`
	Error     string `json:"error,omitempty"`
}

// Telegram DC2 address used as the default probe target.
const DefaultProbeTarget = "149.154.167.51:443"

// Test dials target through the proxy (or directly) and reports latency.
func (c Config) Test(ctx context.Context, target string) TestResult {
	if target == "" {
		target = DefaultProbeTarget
	}
	res := TestResult{Target: target}
	dial, err := c.DialContext()
	if err != nil {
		res.Error = err.Error()
		return res
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	start := time.Now()
	conn, err := dial(ctx, "tcp", target)
	res.LatencyMS = time.Since(start).Milliseconds()
	if err != nil {
		res.Error = err.Error()
		return res
	}
	conn.Close()
	res.OK = true
	return res
}
