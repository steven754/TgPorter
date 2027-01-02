package engine

import (
	"bytes"
	"context"

	"github.com/steven754/TgPorter/internal/store"
)

// PoolSlots is the per-account, per-DC limit shared by foreground and speculative reads.
const PoolSlots = 4

// An optional read-only request on a snapshot. Only the ordered Fetch
// path may change a reference/DC or perform recovery.
type readAheadSource interface {
	ReadAhead(ctx context.Context, task store.Task, offset int64, limit int) ([]byte, error)
}

type partResult struct {
	data []byte
	err  error
}

type pendingPart struct {
	offset int64
	done   chan partResult
	cancel context.CancelFunc
}

func startReadAhead(ctx context.Context, src readAheadSource, task store.Task, offset int64, limit int) *pendingPart {
	ctx, cancel := context.WithCancel(ctx)
	p := &pendingPart{offset: offset, done: make(chan partResult, 1), cancel: cancel}
	go func() {
		data, err := src.ReadAhead(ctx, task, offset, limit)
		p.done <- partResult{data, err}
	}()
	return p
}

type partReader struct {
	engine  *Engine
	src     ChunkSource
	pending []*pendingPart // strictly increasing offsets, no gaps
	ready   bool
}

func (r *partReader) close() {
	for _, p := range r.pending {
		p.cancel()
	}
	for _, p := range r.pending {
		if wait, ok := ParseFloodWait((<-p.done).err); ok {
			r.engine.pauseForFlood(wait)
		}
	}
	r.pending = nil
}

// Share the existing four pool slots. When the number of downloads
// grows, drain the current window without adding more speculative work.
func (r *partReader) fill(ctx context.Context, t *store.Task, offset int64, limit int) {
	src, ok := r.src.(readAheadSource)
	if !ok || !r.ready || t.Size <= 0 || ctx.Err() != nil || r.engine.Health().FloodWait {
		return
	}
	width := PoolSlots / max(1, r.engine.RunningCount())
	// If the current request has no pending result, reserve its slot
	// for the regular Fetch path which owns refresh and DC changes.
	reserved := 0
	if len(r.pending) == 0 {
		reserved = 1
	}
	for i := len(r.pending) + reserved; i < width; i++ {
		next := offset + int64(i)*int64(limit)
		if next >= t.Size {
			break
		}
		r.pending = append(r.pending, startReadAhead(ctx, src, *t, next, limit))
	}
}

func (r *partReader) next(ctx context.Context, task *store.Task, offset int64, limit int) ([]byte, error) {
	if len(r.pending) > 0 && r.pending[0].offset != offset {
		r.close()
		r.ready = false
	}
	fromWindow := len(r.pending) > 0
	r.fill(ctx, task, offset, limit)
	if fromWindow {
		p := r.pending[0]
		result := <-p.done
		p.cancel()
		r.pending[0] = nil
		r.pending = r.pending[1:]
		if _, flood := ParseFloodWait(result.err); flood {
			return nil, result.err
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		want := min(int64(limit), task.Size-offset)
		if result.err == nil && int64(len(result.data)) == want {
			return result.data, nil
		}
		// Re-fetch the gap at the same offset. A new reference may
		// switch account or DC, so discard all later snapshots first.
		r.close()
		r.ready = false
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if r.engine.Health().FloodWait {
		return nil, ErrSourceNotReady
	}
	before := *task
	data, err := r.src.Fetch(ctx, task, offset, limit)
	if len(r.pending) > 0 && (err != nil || before.DCID != task.DCID || before.Origin != task.Origin ||
		before.FileKey != task.FileKey || before.DocID != task.DocID || before.DocAccessHash != task.DocAccessHash || before.ThumbSize != task.ThumbSize ||
		before.Size != task.Size || !bytes.Equal(before.FileRef, task.FileRef)) {
		r.close()
	}
	r.ready = err == nil && len(data) == limit
	return data, err
}
