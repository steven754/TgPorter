package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/steven754/TgPorter/internal/store"
)

type partFunc func(context.Context, *store.Task, int64, int) ([]byte, error)

func (fn partFunc) Fetch(ctx context.Context, t *store.Task, offset int64, limit int) ([]byte, error) {
	return fn(ctx, t, offset, limit)
}

type parallelSource struct{ ChunkSource }

func (s parallelSource) ReadAhead(ctx context.Context, t store.Task, offset int64, limit int) ([]byte, error) {
	return s.Fetch(ctx, &t, offset, limit)
}

func downloadOnce(t *testing.T, e *Engine, task *store.Task) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	rs := &runState{task: *task, cancel: cancel, downloaded: task.Downloaded}
	e.mu.Lock()
	e.running[task.ID] = rs
	e.mu.Unlock()
	e.download(ctx, rs)
}

func TestReadAheadGapResume(t *testing.T) {
	const chunk = 64 << 10
	content := make([]byte, 4*chunk+123)
	for i := range content {
		content[i] = byte(i % 251)
	}
	ready := make(chan struct{})
	var once sync.Once
	first := true
	source := parallelSource{partFunc(func(ctx context.Context, task *store.Task, offset int64, limit int) ([]byte, error) {
		if offset == 2*chunk {
			once.Do(func() { close(ready) })
		}
		if offset == chunk && first {
			first = false
			select {
			case <-ready: // part 3 arrived before part 2
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return nil, errors.New("connection reset by peer")
		}
		return content[offset:min(offset+int64(limit), int64(len(content)))], nil
	})}
	e, st, _ := setup(t, source, nil)
	task, err := e.Enqueue(enqueueReq(-1001, 400, "doc:gap", "gap.mp4", int64(len(content))))
	if err != nil {
		t.Fatal(err)
	}
	downloadOnce(t, e, task)
	part, err := os.ReadFile(task.PartPath)
	got, _ := st.GetTask(task.ID)
	if err != nil || !bytes.Equal(part, content[:chunk]) || got.Downloaded != chunk || got.Attempts != 0 || got.Status != store.StatusQueued || first {
		t.Fatalf("gap was committed: disk=%d db=%d attempts=%d status=%s err=%v", len(part), got.Downloaded, got.Attempts, got.Status, err)
	}
	downloadOnce(t, e, got)
	done, _ := st.GetTask(task.ID)
	gotData, err := os.ReadFile(done.SavePath)
	if err != nil || !bytes.Equal(gotData, content) || done.Status != store.StatusCompleted {
		t.Fatalf("resumed bytes=%d status=%s err=%v", len(gotData), done.Status, err)
	}
}

func TestFloodSurvivesReconnectAndKeepsInflightProgress(t *testing.T) {
	const chunk = 64 << 10
	var calls int
	src := partFunc(func(ctx context.Context, task *store.Task, offset int64, limit int) ([]byte, error) {
		calls++
		if offset == 0 {
			return make([]byte, limit), nil
		}
		return nil, errors.New("rpc error code 420: FLOOD_PREMIUM_WAIT (9)")
	})
	e, st, _ := setup(t, src, nil)
	task, err := e.Enqueue(enqueueReq(-1001, 401, "doc:fw", "fw.mp4", 4*chunk))
	if err != nil {
		t.Fatal(err)
	}
	downloadOnce(t, e, task)
	got, _ := st.GetTask(task.ID)
	before := e.Health()
	e.ResetBreaker()
	e.schedule(context.Background())
	if !before.FloodWait || before.RetryAfter < 8 || e.Health().FloodUntil != before.FloodUntil || calls != 2 || got.Attempts != 0 || got.Downloaded != chunk || got.Status != store.StatusQueued {
		t.Fatalf("before=%+v after=%+v calls=%d attempts=%d offset=%d status=%s", before, e.Health(), calls, got.Attempts, got.Downloaded, got.Status)
	}
	if d, ok := ParseFloodWait(errors.New("FLOOD_WAIT_0")); !ok || d < time.Second {
		t.Fatalf("zero wait %v %v", d, ok)
	}
}

func TestNotReadyBackoffDoesNotStarveQueue(t *testing.T) {
	e, st, _ := setup(t, partFunc(func(context.Context, *store.Task, int64, int) ([]byte, error) { return nil, ErrSourceNotReady }), nil)
	task, err := e.Enqueue(enqueueReq(-1001, 402, "doc:waiting", "waiting.mp4", 65536))
	if err != nil {
		t.Fatal(err)
	}
	next, err := e.Enqueue(enqueueReq(-1001, 403, "doc:ok", "ok.mp4", 65536))
	if err != nil {
		t.Fatal(err)
	}
	downloadOnce(t, e, task)
	q, err := st.NextQueued(1)
	got, _ := st.GetTask(task.ID)
	if err != nil || len(q) != 1 || q[0].ID != next.ID || got.Attempts != 0 || got.Status != store.StatusQueued {
		t.Fatalf("next=%v err=%v attempts=%d", q, err, got.Attempts)
	}
	if err := e.Pause(task.ID); err != nil {
		t.Fatal(err)
	}
	if err := e.Resume(task.ID); err != nil {
		t.Fatal(err)
	}
	if q, err = st.NextQueued(1); err != nil || len(q) != 1 || q[0].ID != task.ID {
		t.Fatal("manual resume did not clear delay")
	}
}

func TestTransientBudgetResetsOnlyAfterFullPart(t *testing.T) {
	const chunk = 64 << 10
	for _, advance := range []bool{false, true} {
		t.Run(fmt.Sprint(advance), func(t *testing.T) {
			e, st, _ := setup(t, partFunc(func(ctx context.Context, task *store.Task, offset int64, limit int) ([]byte, error) {
				if advance && offset == 0 {
					return make([]byte, limit), nil
				}
				return make([]byte, 33), nil
			}), nil)
			task, err := e.Enqueue(enqueueReq(-1001, 404, "doc:retry", "retry.mp4", 4*chunk))
			if err != nil {
				t.Fatal(err)
			}
			for i := 1; i < maxAutoAttempts; i++ {
				_ = st.SetTaskStatus(task.ID, store.StatusDownloading, "")
			}
			_ = st.SetTaskStatus(task.ID, store.StatusQueued, "")
			task, _ = st.GetTask(task.ID)
			downloadOnce(t, e, task)
			got, _ := st.GetTask(task.ID)
			if advance {
				if got.Status != store.StatusQueued || got.Downloaded != chunk || got.Attempts >= maxAutoAttempts {
					t.Fatal("progress did not reset retry budget")
				}
			} else if got.Status != store.StatusFailed || got.Downloaded != 0 {
				t.Fatal("partial bytes incorrectly reset retry budget")
			}
		})
	}
}

// Synthetic latency only. No Telegram, proxy or disk throughput is measured.
func BenchmarkOrderedParts(b *testing.B) {
	const chunk = 512 << 10
	const total = 24 * chunk
	src := &fakeSource{files: map[string][]byte{"file": make([]byte, total)}, delay: 25 * time.Millisecond}
	for _, tc := range []struct {
		name   string
		source ChunkSource
	}{{"sequential", src}, {"read-ahead", parallelSource{src}}} {
		b.Run(tc.name, func(b *testing.B) {
			e := New(nil, tc.source, nil, nil)
			task := store.Task{FileKey: "file", Size: total}
			b.SetBytes(total)
			for i := 0; i < b.N; i++ {
				reader := partReader{engine: e, src: tc.source}
				for offset := int64(0); offset < total; offset += chunk {
					buf, err := reader.next(context.Background(), &task, offset, chunk)
					if err != nil || len(buf) != chunk {
						b.Fatal(err)
					}
				}
			}
		})
	}
}

func TestReadAheadWindowSharesPool(t *testing.T) {
	const chunk = 64 << 10
	for _, tc := range []struct{ running, width int }{{1, 4}, {2, 2}, {3, 1}, {16, 1}} {
		t.Run(fmt.Sprint(tc.running), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			var mu sync.Mutex
			seen := map[int64]int{}
			release := make(chan struct{})
			src := parallelSource{partFunc(func(ctx context.Context, _ *store.Task, offset int64, limit int) ([]byte, error) {
				mu.Lock()
				seen[offset]++
				if len(seen) == tc.width+1 {
					close(release)
				}
				mu.Unlock()
				if offset != 0 {
					select {
					case <-release:
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				}
				return make([]byte, limit), nil
			})}
			e := New(nil, src, nil, nil)
			for i := 0; i < tc.running; i++ {
				e.running[int64(i)] = &runState{}
			}
			task := store.Task{Size: 16 * chunk}
			r := partReader{engine: e, src: src}
			defer r.close()
			for _, offset := range []int64{0, chunk} {
				if _, err := r.next(ctx, &task, offset, chunk); err != nil {
					t.Fatal(err)
				}
			}
			r.close()
			mu.Lock()
			defer mu.Unlock()
			if len(seen) != tc.width+1 {
				t.Fatalf("wrong request window: %v", seen)
			}
			for i := 0; i <= tc.width; i++ {
				if seen[int64(i*chunk)] != 1 {
					t.Fatal(seen)
				}
			}
		})
	}
}

// The first regular request after warmup refreshes its reference while
// outstanding speculative reads return data from the previous generation.
func TestReadAheadDropsOldReferenceResults(t *testing.T) {
	const chunk = 64 << 10
	want := bytes.Repeat([]byte("abcd"), 2*chunk+17)
	src := parallelSource{partFunc(func(ctx context.Context, task *store.Task, offset int64, limit int) ([]byte, error) {
		if offset == chunk {
			task.FileRef = []byte("new")
			task.DCID = 4
		}
		if offset >= 2*chunk && string(task.FileRef) != "new" {
			return bytes.Repeat([]byte{0xff}, limit), nil
		}
		return want[offset:min(offset+int64(limit), int64(len(want)))], nil
	})}
	e, st, _ := setup(t, src, nil)
	task, err := e.Enqueue(enqueueReq(-1001, 409, "doc:window", "window.mp4", int64(len(want))))
	if err != nil {
		t.Fatal(err)
	}
	downloadOnce(t, e, task)
	got, _ := st.GetTask(task.ID)
	data, err := os.ReadFile(got.SavePath)
	if err != nil || got.Status != store.StatusCompleted || !bytes.Equal(want, data) {
		t.Fatalf("wrong file: %d, %s, %v", len(data), got.Status, err)
	}
}

type speculativeFailure struct {
	ChunkSource
	read partFunc
}

func (s speculativeFailure) ReadAhead(ctx context.Context, t store.Task, offset int64, limit int) ([]byte, error) {
	return s.read(ctx, &t, offset, limit)
}

func TestReadAheadFailureRefetchesExactGap(t *testing.T) {
	const chunk = 64 << 10
	want := bytes.Repeat([]byte("0123456789"), chunk+17)
	regular := map[int64]int{}
	src := speculativeFailure{
		ChunkSource: partFunc(func(ctx context.Context, t *store.Task, offset int64, limit int) ([]byte, error) {
			regular[offset]++
			return want[offset:min(offset+int64(limit), int64(len(want)))], nil
		}),
		read: func(ctx context.Context, t *store.Task, offset int64, limit int) ([]byte, error) {
			if offset == 3*chunk {
				return nil, errors.New("FILE_REFERENCE_EXPIRED")
			}
			if offset == 6*chunk {
				return []byte("short"), nil
			}
			return want[offset:min(offset+int64(limit), int64(len(want)))], nil
		},
	}
	e, st, _ := setup(t, src, nil)
	task, err := e.Enqueue(enqueueReq(-1001, 410, "doc:retry-window", "retry-window.mp4", int64(len(want))))
	if err != nil {
		t.Fatal(err)
	}
	downloadOnce(t, e, task)
	got, _ := st.GetTask(task.ID)
	data, err := os.ReadFile(got.SavePath)
	if err != nil || regular[3*chunk] != 1 || regular[6*chunk] != 1 || !bytes.Equal(data, want) {
		t.Fatalf("regular=%v err=%v", regular, err)
	}
}

func TestDiscardedWindowPreservesFloodAndCheckpoint(t *testing.T) {
	const chunk = 64 << 10
	flood := make(chan struct{})
	src := speculativeFailure{
		ChunkSource: partFunc(func(ctx context.Context, t *store.Task, offset int64, limit int) ([]byte, error) {
			if offset == 0 {
				return make([]byte, limit), nil
			}
			select {
			case <-flood:
				return nil, ErrSourceNotReady
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}),
		read: func(ctx context.Context, t *store.Task, offset int64, limit int) ([]byte, error) {
			if offset == 4*chunk {
				close(flood)
				return nil, errors.New("FLOOD_WAIT_15")
			}
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}
	e, st, _ := setup(t, src, nil)
	task, err := e.Enqueue(enqueueReq(-1001, 411, "doc:flood-window", "wait.mp4", 9*chunk))
	if err != nil {
		t.Fatal(err)
	}
	downloadOnce(t, e, task)
	got, _ := st.GetTask(task.ID)
	if !e.Health().FloodWait || got.Downloaded != chunk || got.Attempts != 0 || got.Status != store.StatusQueued {
		t.Fatalf("lost wait or checkpoint: %+v", got)
	}
}

func TestDeleteHistorySkipClosingWorker(t *testing.T) {
	e, st, _ := setup(t, nil, nil)
	task, err := st.CreateTask(store.Task{Status: store.StatusCanceled})
	if err != nil {
		t.Fatal(err)
	}
	e.running[task.ID] = &runState{}
	if n, err := e.DeleteHistory([]int64{task.ID}); err != nil || n != 0 {
		t.Fatalf("removed closing task: %d %v", n, err)
	}
	delete(e.running, task.ID)
	if n, err := e.DeleteHistory([]int64{task.ID}); err != nil || n != 1 {
		t.Fatalf("could not remove settled record: %d %v", n, err)
	}
}
