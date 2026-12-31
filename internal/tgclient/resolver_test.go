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
