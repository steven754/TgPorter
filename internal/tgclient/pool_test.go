package tgclient

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"

	"github.com/steven754/TgPorter/internal/engine"
	"github.com/steven754/TgPorter/internal/store"
)

type fakePool struct {
	closed atomic.Int32
	invoke func(bin.Encoder, bin.Decoder) error
}

func (f *fakePool) Invoke(_ context.Context, in bin.Encoder, out bin.Decoder) error {
	if f.closed.Load() > 0 {
		return errors.New("engine was closed")
	}
	return f.invoke(in, out)
}

func (f *fakePool) Close() error {
	f.closed.Add(1)
	return nil
}

type fakeDownloadClient struct {
	build func(context.Context, int) (telegram.CloseInvoker, error)
}

func (c fakeDownloadClient) Config() tg.Config { return tg.Config{ThisDC: 5} }
func (c fakeDownloadClient) Pool(_ int64) (telegram.CloseInvoker, error) {
	return c.build(context.Background(), 5)
}
func (c fakeDownloadClient) DC(ctx context.Context, dc int, _ int64) (telegram.CloseInvoker, error) {
	return c.build(ctx, dc)
}

func testManager(t *testing.T, client downloadClient) *Manager {
	t.Helper()
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	m := &Manager{st: st, logf: func(string, string, string, ...any) {},
		user: &clientState{authorized: true, state: "authorized", client: client},
		bot:  &clientState{authorized: true, state: "authorized", client: client}}
	t.Cleanup(func() { m.dropPools("user"); m.dropPools("bot"); st.Close() })
	return m
}

func fileResult(out bin.Decoder, content string) error {
	out.(*tg.UploadFileBox).File = &tg.UploadFile{Bytes: []byte(content)}
	return nil
}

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

// One stale error may not evict the replacement or another account/DC.
// Active borrowers keep the retired pool alive until their actual return.
func TestDropPoolForScoped(t *testing.T) {
	m := testManager(t, fakeDownloadClient{func(context.Context, int) (telegram.CloseInvoker, error) { return &fakePool{}, nil }})
	get := func(kind string, dc int) *downloadPool {
		p, err := m.acquirePool(context.Background(), kind, dc)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	for _, dc := range []int{4, 5, 0} {
		first, late := get("bot", dc), get("bot", dc)
		other, unrelated := get("bot", 3), get("user", dc)
		old := first.inv.(*fakePool)
		if !m.releasePool(first, true, false) || old.closed.Load() != 0 {
			t.Fatal("retirement killed an active RPC")
		}
		next := get("bot", dc)
		if first == next || m.releasePool(late, true, true) || old.closed.Load() != 1 {
			t.Fatal("late error evicted new pool or close count wrong")
		}
		if m.pools[next.key] != next || m.pools[other.key] != other || m.pools[unrelated.key] != unrelated {
			t.Fatal("wrong pool dropped")
		}
		m.releasePool(next, false, false)
		m.releasePool(other, false, false)
		m.releasePool(unrelated, false, false)
	}
}

func TestPoolBuildIsolationAndNoHomeMethodProbe(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	started, unblock := make(chan struct{}), make(chan struct{})
	var builds, calls atomic.Int32
	m := testManager(t, fakeDownloadClient{func(ctx context.Context, dc int) (telegram.CloseInvoker, error) {
		if dc == 4 {
			if builds.Add(1) == 1 {
				close(started)
			}
			select {
			case <-unblock:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return &fakePool{invoke: func(in bin.Encoder, out bin.Decoder) error {
			if _, ok := in.(*tg.UploadGetFileRequest); !ok {
				return tgerr.New(303, "USER_MIGRATE_5")
			}
			calls.Add(1)
			return fileResult(out, "ok")
		}}, nil
	}})
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			task := &store.Task{Origin: "bot", DCID: 4, CreatedAt: 1}
			data, err := m.Fetch(ctx, task, 0, 65536)
			if err != nil || string(data) != "ok" {
				t.Errorf("file DC request: %s %v", data, err)
			}
		}()
	}
	<-started
	_, err := m.Fetch(ctx, &store.Task{Origin: "user", DCID: 5}, 0, 65536)
	close(unblock)
	wg.Wait()
	if err != nil || builds.Load() != 1 || calls.Load() != 17 {
		t.Fatalf("home request err=%v builds=%d file calls=%d", err, builds.Load(), calls.Load())
	}
}

func TestPoolCreationFloodShared(t *testing.T) {
	var builds atomic.Int32
	m := testManager(t, fakeDownloadClient{func(context.Context, int) (telegram.CloseInvoker, error) {
		builds.Add(1)
		return nil, tgerr.New(420, "FLOOD_WAIT_3")
	}})
	task := &store.Task{Origin: "bot", DCID: 4}
	_, err := m.Fetch(context.Background(), task, 0, 65536)
	if d, ok := engine.ParseFloodWait(err); !ok || d != 3*time.Second {
		t.Fatalf("lost flood: %v", err)
	}
	_, err = m.Fetch(context.Background(), task, 0, 65536)
	if !errors.Is(err, engine.ErrSourceNotReady) || builds.Load() != 1 {
		t.Fatalf("already waiting: err=%v builds=%d", err, builds.Load())
	}
}

func TestPoolRejectsUnauthorizedAndFollowsFileRedirect(t *testing.T) {
	var dcs []int
	m := testManager(t, fakeDownloadClient{func(_ context.Context, dc int) (telegram.CloseInvoker, error) {
		dcs = append(dcs, dc)
		return &fakePool{invoke: func(in bin.Encoder, out bin.Decoder) error {
			if req := in.(*tg.UploadGetFileRequest); req.Offset != 1<<20 {
				return fmt.Errorf("offset=%d", req.Offset)
			}
			switch len(dcs) {
			case 1:
				return tgerr.New(401, "AUTH_KEY_UNREGISTERED")
			case 2:
				return tgerr.New(303, "FILE_MIGRATE_5")
			}
			return fileResult(out, "tail")
		}}, nil
	}})
	task, err := m.st.CreateTask(store.Task{Origin: "bot", DCID: 4})
	if err != nil {
		t.Fatal(err)
	}
	got, err := m.Fetch(context.Background(), task, 1<<20, 65536)
	saved, _ := m.st.GetTask(task.ID)
	if err != nil || string(got) != "tail" || saved.DCID != 5 || fmt.Sprint(dcs) != "[4 4 5]" {
		t.Fatalf("redirect: dcs=%v saved=%d data=%s err=%v", dcs, saved.DCID, got, err)
	}
}

func TestTransientFailureReusesPool(t *testing.T) {
	for _, failure := range []string{"connection reset by peer", "invoke pool: rpcDoRequest: engine was closed"} {
		t.Run(failure, func(t *testing.T) {
			var builds, calls int
			m := testManager(t, fakeDownloadClient{func(_ context.Context, dc int) (telegram.CloseInvoker, error) {
				builds++
				return &fakePool{invoke: func(in bin.Encoder, out bin.Decoder) error {
					calls++
					if calls == 1 {
						return errors.New(failure)
					}
					return fileResult(out, "resumed")
				}}, nil
			}})
			got, err := m.Fetch(context.Background(), &store.Task{Origin: "user", DCID: 5}, 1<<20, 65536)
			if err != nil || string(got) != "resumed" || builds != 1 || !m.Ready() {
				t.Fatalf("got=%s err=%v builds=%d ready=%v", got, err, builds, m.Ready())
			}
		})
	}
}

func TestConcurrentBrokenPoolSingleReplacement(t *testing.T) {
	var builds atomic.Int32
	m := testManager(t, fakeDownloadClient{func(ctx context.Context, dc int) (telegram.CloseInvoker, error) {
		generation := builds.Add(1)
		return &fakePool{invoke: func(in bin.Encoder, out bin.Decoder) error {
			if generation == 1 {
				return errors.New("invoke pool: rpcDoRequest: engine was closed")
			}
			return fileResult(out, "ok")
		}}, nil
	}})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got, err := m.Fetch(ctx, &store.Task{Origin: "user", DCID: 4}, 512<<10, 512<<10)
			if err != nil || string(got) != "ok" {
				t.Errorf("retry: data=%s err=%v", got, err)
			}
		}()
	}
	wg.Wait()
	stats := m.DownloadHealth().Pools["user:4"]
	if builds.Load() != 2 || stats.Bytes != 32 || stats.Requests != 16 || stats.Active != 0 || stats.Errors != 0 {
		t.Fatalf("builds=%d stats=%+v", builds.Load(), stats)
	}
}

func TestDCInvalidReusesExistingHomePool(t *testing.T) {
	var builds int
	m := testManager(t, fakeDownloadClient{func(_ context.Context, dc int) (telegram.CloseInvoker, error) {
		builds++
		if dc == 4 {
			return nil, tgerr.New(400, "DC_ID_INVALID")
		}
		return &fakePool{}, nil
	}})
	home, err := m.acquirePool(context.Background(), "user", 5)
	if err != nil {
		t.Fatal(err)
	}
	defer m.releasePool(home, false, false)
	alias, err := m.acquirePool(context.Background(), "user", 4)
	if err != nil {
		t.Fatal(err)
	}
	defer m.releasePool(alias, false, false)
	if alias != home || builds != 2 {
		t.Fatalf("duplicate home pool, builds=%d", builds)
	}
}
