package engine

import (
	"context"

	"github.com/steven754/TgPorter/internal/store"
)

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
	done   chan partResult
	cancel context.CancelFunc
}

func startReadAhead(ctx context.Context, src readAheadSource, task store.Task, offset int64, limit int) *pendingPart {
	ctx, cancel := context.WithCancel(ctx)
	p := &pendingPart{done: make(chan partResult, 1), cancel: cancel}
	go func() {
		data, err := src.ReadAhead(ctx, task, offset, limit)
		p.done <- partResult{data, err}
	}()
	return p
}

type partReader struct {
	engine  *Engine
	src     ChunkSource
	pending *pendingPart
	ready   bool
}

func (r *partReader) close() {
	if p := r.pending; p != nil {
		p.cancel()
		if wait, ok := ParseFloodWait((<-p.done).err); ok {
			r.engine.pauseForFlood(wait)
		}
	}
}

// One part of lookahead when at most two tasks are active. Consume in
// offset order, never write a hole, and never skip a server flood wait.
func (r *partReader) next(ctx context.Context, task *store.Task, offset int64, limit int) ([]byte, error) {
	if p := r.pending; p != nil {
		result := <-p.done
		p.cancel()
		r.pending = nil
		if _, flood := ParseFloodWait(result.err); flood {
			return nil, result.err
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if result.err == nil && len(result.data) > 0 {
			return result.data, nil
		}
		r.ready = false
		// A stale speculative reference or transient failure is retried
		// through normal recovery, using the latest metadata.
	}
	if r.engine.Health().FloodWait {
		return nil, ErrSourceNotReady
	}
	next := offset + int64(limit)
	// Establish the current reference and DC before issuing speculative
	// calls, including on the first part after a non-zero resume.
	if ahead, ok := r.src.(readAheadSource); ok && r.ready && next < task.Size && r.engine.RunningCount() <= 2 {
		r.pending = startReadAhead(ctx, ahead, *task, next, limit)
	}
	r.ready = true
	return r.src.Fetch(ctx, task, offset, limit)
}
