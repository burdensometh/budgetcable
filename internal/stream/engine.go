package stream

import (
	"context"
	"errors"
	"io"
	"time"

	"budgetcable/internal/admission"
	"budgetcable/internal/cursor"
	"budgetcable/internal/observe"
)

type Source interface {
	Read(context.Context, []byte) (int, error)
	Remaining() int64
	Stats() cursor.Stats
	Close() error
}

type Destination interface {
	Start() error
	Write([]byte) (int, error)
	Flush() error
	Deadline(time.Time) error
}

type Result struct {
	State   observe.State
	Reason  string
	Err     error
	Started bool
	Written int64
}

type Engine struct {
	Now func() time.Time
}

func New() *Engine {
	return &Engine{Now: time.Now}
}

func (e *Engine) Send(ctx context.Context, src Source, dst Destination, grant admission.Grant, receipt observe.Handle) (out Result) {
	wanted := src.Remaining()
	ctx, cancel := context.WithCancel(ctx)
	window := newWindow(grant.Transfer.ChunkBytes, grant.Transfer.WindowChunks)
	done := make(chan error, 1)
	go func() {
		err := window.produce(ctx, src, receipt)
		if closeErr := src.Close(); err == nil {
			err = closeErr
		}
		done <- err
		close(window.pending)
	}()
	defer func() {
		cancel()
		// Pending buffers stay owned by this session until its reader has stopped.
		for range window.pending {
		}
		if out.Started {
			_ = dst.Deadline(time.Time{})
		}
	}()

	timeout := grant.Transfer.WriteTimeout()
	var unflushed int
	for block := range window.pending {
		if err := ctx.Err(); err != nil {
			return fail(out, observe.Canceled, "request_ended", err)
		}
		if err := dst.Deadline(e.Now().Add(timeout)); err != nil {
			return fail(out, observe.DestinationError, "write_deadline", err)
		}
		first := !out.Started
		if first {
			if err := dst.Start(); err != nil {
				return fail(out, observe.DestinationError, "start_response", err)
			}
			out.Started = true
		}
		n, err := dst.Write(block)
		out.Written += int64(n)
		receipt.Write(n, len(block))
		window.returnBlock(block)
		if err == nil && n != len(block) {
			err = io.ErrShortWrite
		}
		if err != nil {
			return sendError(ctx, out, "body_write", err)
		}
		unflushed += n
		if first || unflushed >= grant.Transfer.FlushBytes {
			if err := dst.Flush(); err != nil {
				return sendError(ctx, out, "body_flush", err)
			}
			receipt.Flush()
			unflushed = 0
		}
	}

	if err := <-done; err != nil {
		if ctx.Err() != nil || errors.Is(err, context.Canceled) {
			return fail(out, observe.Canceled, "request_ended", err)
		}
		return fail(out, observe.SourceError, "source_read", err)
	}
	if out.Written != wanted {
		return fail(out, observe.SourceError, "short_source", io.ErrUnexpectedEOF)
	}
	if unflushed > 0 {
		if err := dst.Deadline(e.Now().Add(timeout)); err != nil {
			return fail(out, observe.DestinationError, "final_deadline", err)
		}
		if err := dst.Flush(); err != nil {
			return sendError(ctx, out, "final_flush", err)
		}
		receipt.Flush()
	}
	// A recovery switch or client cancellation may have landed while the
	// final blocks were in flight. Never report complete against a context
	// that has been canceled: the response is torn down as an explicit failure.
	if err := ctx.Err(); err != nil {
		return fail(out, observe.Canceled, "request_ended", err)
	}
	out.State = observe.Complete
	return out
}

func sendError(ctx context.Context, out Result, reason string, err error) Result {
	if ctx.Err() != nil {
		return fail(out, observe.Canceled, "request_ended", err)
	}
	return fail(out, observe.DestinationError, reason, err)
}

func fail(out Result, state observe.State, reason string, err error) Result {
	out.State, out.Reason, out.Err = state, reason, err
	return out
}
