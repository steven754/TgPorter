package tgclient

import (
	"net"
	"testing"
	"time"

	"github.com/gotd/td/telegram/dcs"
	"github.com/gotd/td/tg"
)

func TestPrimaryCandidatesDropsStaleSessionIP(t *testing.T) {
	list := dcs.List{Options: []tg.DCOption{
		{ID: 1, IPAddress: "149.154.175.50", Port: 443}, // stale, blackholed on NAS
		{ID: 1, IPAddress: "149.154.175.52", Port: 443},
		{ID: 1, IPAddress: "149.154.175.53", Port: 443, Static: true},
		{ID: 1, IPAddress: "149.154.175.53", Port: 443},
		{ID: 1, IPAddress: "2001:db8::1", Port: 443, Ipv6: true},
		{ID: 2, IPAddress: "149.154.167.41", Port: 443},
	}}
	c := primaryCandidates(list, 1)
	if len(c) != 2 {
		t.Fatalf("candidates=%v", c)
	}
	for _, o := range c {
		if o.IPAddress == "149.154.175.50" {
			t.Fatal("stale blackhole IP kept")
		}
	}
}

func TestFirstReadDeadline(t *testing.T) {
	a, b := net.Pipe()
	defer b.Close()
	c := wrapFirstRead(a, 100*time.Millisecond)
	buf := make([]byte, 1)
	if _, err := c.Read(buf); err == nil {
		t.Fatal("expected first-read timeout on silent peer")
	}
	a2, b2 := net.Pipe()
	defer a2.Close()
	defer b2.Close()
	c2 := wrapFirstRead(a2, 5*time.Second)
	go func() { _, _ = b2.Write([]byte("x")) }()
	if n, err := c2.Read(buf); n != 1 || err != nil {
		t.Fatalf("read n=%d err=%v", n, err)
	}
}

func TestParseFileMigrate(t *testing.T) {
	if dc, ok := parseFileMigrate(errString("rpc error code 303: FILE_MIGRATE_5")); !ok || dc != 5 {
		t.Fatalf("got %d %v", dc, ok)
	}
	if _, ok := parseFileMigrate(errString("DC_ID_INVALID")); ok {
		t.Fatal("should not match")
	}
}

type errString string

func (e errString) Error() string { return string(e) }

func TestFirstReadSurvivesTransportReset(t *testing.T) {
	a, b := net.Pipe()
	defer b.Close()
	conn := wrapFirstRead(a, 40*time.Millisecond)
	defer conn.Close()
	// transport.connection.Recv resets the read deadline on each frame.
	_ = conn.SetReadDeadline(time.Time{})
	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	start := time.Now()
	if _, err := conn.Read(make([]byte, 1)); err == nil || time.Since(start) > time.Second {
		t.Fatal("silent tunnel was not closed promptly")
	}
}

func TestFirstByteStopsTunnelTimer(t *testing.T) {
	a, b := net.Pipe()
	defer b.Close()
	conn := wrapFirstRead(a, 100*time.Millisecond)
	defer conn.Close()
	go func() {
		_, _ = b.Write([]byte("a"))
		time.Sleep(180 * time.Millisecond)
		_, _ = b.Write([]byte("b"))
	}()
	buf := make([]byte, 1)
	for _, ch := range []byte("ab") {
		_ = conn.SetReadDeadline(time.Now().Add(time.Second))
		if n, err := conn.Read(buf); n != 1 || err != nil || buf[0] != ch {
			t.Fatalf("lost byte %q: %v", ch, err)
		}
	}
}
