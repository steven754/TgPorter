package proxyx

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"
)

// fakeHTTPProxy accepts CONNECT and echoes back.
func fakeHTTPProxy(t *testing.T) (addr string, gotTarget chan string) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	gotTarget = make(chan string, 1)
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				br := bufio.NewReader(conn)
				line, _ := br.ReadString('\n')
				parts := strings.Fields(line)
				if len(parts) >= 2 {
					gotTarget <- parts[1]
				}
				for {
					h, err := br.ReadString('\n')
					if err != nil || h == "\r\n" {
						break
					}
				}
				fmt.Fprintf(conn, "HTTP/1.1 200 Connection Established\r\n\r\n")
				buf := make([]byte, 64)
				n, _ := br.Read(buf)
				_, _ = conn.Write(buf[:n])
			}(conn)
		}
	}()
	return ln.Addr().String(), gotTarget
}

func TestHTTPConnectProxyAndTest(t *testing.T) {
	addr, gotTarget := fakeHTTPProxy(t)
	cfg := Config{URL: "http://" + addr}
	res := cfg.Test(context.Background(), "149.154.167.51:443")
	if !res.OK {
		t.Fatalf("proxy test failed: %+v", res)
	}
	select {
	case target := <-gotTarget:
		if target != "149.154.167.51:443" {
			t.Fatalf("CONNECT target %q", target)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("proxy saw no CONNECT")
	}
	dial, err := cfg.DialContext()
	if err != nil {
		t.Fatal(err)
	}
	conn, err := dial(context.Background(), "tcp", "example.invalid:443")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_, _ = conn.Write([]byte("ping"))
	buf := make([]byte, 4)
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := conn.Read(buf); err != nil || string(buf) != "ping" {
		t.Fatalf("echo %q err %v", buf, err)
	}
}

func TestProxyConfigValidation(t *testing.T) {
	if _, err := (Config{URL: "ftp://127.0.0.1:21"}).DialContext(); err == nil {
		t.Fatal("unsupported scheme accepted")
	}
	if _, err := (Config{URL: "socks5://127.0.0.1:1080", Username: "u", Password: "p"}).DialContext(); err != nil {
		t.Fatalf("socks5 config: %v", err)
	}
}
