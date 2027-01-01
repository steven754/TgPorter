package tgclient

import (
	"context"
	"testing"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/tgerr"
)

type fakePool struct{ closed bool }

func (f *fakePool) Invoke(context.Context, bin.Encoder, bin.Decoder) error { return nil }
func (f *fakePool) Close() error                                           { f.closed = true; return nil }

// 0.1.30: screenshot log shape "USER_MIGRATE (5)" must parse, as must
// underscore and tgerr forms; FILE_MIGRATE stays distinct.
func TestParseMigrateShapes(t *testing.T) {
	cases := []struct {
		err  error
		kind string
		dc   int
	}{
		{errorString("invoke pool: rpcDoRequest: rpc error code 303: USER_MIGRATE (5)"), "USER_MIGRATE", 5},
		{errorString("rpc error code 303: USER_MIGRATE_5"), "USER_MIGRATE", 5},
		{errorString("PHONE_MIGRATE_2"), "PHONE_MIGRATE", 2},
		{errorString("NETWORK_MIGRATE (4)"), "NETWORK_MIGRATE", 4},
		{errorString("FILE_MIGRATE (4)"), "FILE_MIGRATE", 4},
		{&tgerr.Error{Code: 303, Type: "USER_MIGRATE", Argument: 5}, "USER_MIGRATE", 5},
	}
	for _, c := range cases {
		kind, dc, ok := parseMigrate(c.err)
		if !ok || kind != c.kind || dc != c.dc {
			t.Fatalf("parseMigrate(%v) = %s,%d,%v want %s,%d", c.err, kind, dc, ok, c.kind, c.dc)
		}
	}
	if _, _, ok := parseMigrate(errorString("AUTH_KEY_UNREGISTERED")); ok {
		t.Fatal("false migrate")
	}
	if dc, ok := parseFileMigrate(errorString("FILE_MIGRATE (4)")); !ok || dc != 4 {
		t.Fatal("file migrate paren form")
	}
	if _, ok := parseFileMigrate(errorString("USER_MIGRATE (5)")); ok {
		t.Fatal("user migrate must not be file migrate")
	}
}

// Probe classification: USER_MIGRATE to another DC = imported auth
// recognized (cache pool, remember home); migrate to probed DC =
// discard+migrate primary; everything else = bad pool, never cache.
func TestClassifyPoolProbe(t *testing.T) {
	if classifyPoolProbe(nil, 4) != probeOK {
		t.Fatal("nil probe")
	}
	if classifyPoolProbe(errorString("rpc error code 303: USER_MIGRATE (5)"), 4) != probeAuthMigrate {
		t.Fatal("bot DC4 probe USER_MIGRATE (5) must be auth-recognized")
	}
	if classifyPoolProbe(errorString("USER_MIGRATE_4"), 4) != probeMigrateToPoolDC {
		t.Fatal("migrate to probed DC")
	}
	for _, e := range []string{
		"AUTH_KEY_UNREGISTERED",
		"invoke pool: rpcDoRequest: engine was closed",
		"FILE_MIGRATE_5",
		"connection reset by peer",
	} {
		if classifyPoolProbe(errorString(e), 4) != probeBad {
			t.Fatalf("%s must be bad pool", e)
		}
	}
}

// Scoped drop: dropping one DC pool leaves other DC pools cached.
func TestDropPoolForScoped(t *testing.T) {
	m := &Manager{
		pools:      map[string]telegram.CloseInvoker{"bot:4": &fakePool{}, "bot:5": &fakePool{}, "user:4": &fakePool{}},
		poolHomeDC: map[string]int{"bot": 5},
	}
	m.dropPoolFor("bot", 4)
	if _, ok := m.pools["bot:4"]; ok {
		t.Fatal("bot:4 not dropped")
	}
	if _, ok := m.pools["bot:5"]; !ok {
		t.Fatal("bot:5 must stay cached")
	}
	if _, ok := m.pools["user:4"]; !ok {
		t.Fatal("user:4 must stay cached")
	}
}
