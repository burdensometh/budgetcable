package stream

import (
	"context"
	"errors"
	"io"
	"time"

	"budgetcable/internal/admission"
	"budgetcable/internal/cursor"
	"budgetcable/internal/policy"
)

type Source interface {
	Read(context.Context, []byte) (int, error)
	Remaining() int64
	Stats() cursor.Stats
	// Seek repositions the reader at an export offset so reclaimed buffered
	// spans can be re-read from the immutable source.
	Seek(int64, int) (int64, error)
	Close() error
}

type Destination interface {
	Start() error
	Write([]byte) (int, error)
	Flush() error
	Deadline(time.Time) error
}

// State mirrors the observe session states without coupling the engine to
// the observation package. String values match observe.State so service
// code can convert with a plain cast.
type State string

const (
	StateComplete         State = "complete"
	StateCanceled         State = "canceled"
	StateSourceError      State = "source_error"
	StateDestinationError State = "destination_error"
)

type Result struct {
	State   State
	Reason  string
	Err     error
	Started bool
	Written int64
}

// Receipt accounts transfer progress on the owning session. observe.Handle
// satisfies it.
type Receipt interface {
	Read(n int, stats cursor.Stats)
	Write(n int, freed int)
	Flush()
	Resize(chunk, chunks int, reclaimed int64)
}

// TransferWatcher delivers transfer policy changes to running transfers.
// Each Send subscribes once; the current shape is delivered promptly after
// Subscribe and later changes arrive in revision order.
type TransferWatcher interface {
	Subscribe(func(policy.Transfer)) (cancel func())
}

// MemoryReleaser is invoked after buffered blocks are reclaimed so the
// runtime can return freed heap pages to the kernel promptly.
type MemoryReleaser interface {
	ReleaseMemory()
}

type Engine struct {
	Now            func() time.Time
	Watcher        TransferWatcher
	MemoryReleaser MemoryReleaser
}

func New() *Engine {
	return &Engine{Now: time.Now}
}

func (e *Engine) Send(ctx context.Context, src Source, dst Destination, grant admission.Grant, receipt Receipt) (out Result) {
	wanted := src.Remaining()
	ctx, cancel := context.WithCancel(ctx)
	window := newWindow(grant.Transfer.ChunkBytes, grant.Transfer.WindowChunks)

	watchCancel := func() {}
	if e.Watcher != nil {
		watchCancel = e.Watcher.Subscribe(func(t policy.Transfer) {
			reclaimed := window.Resize(t.ChunkBytes, t.WindowChunks)
			receipt.Resize(t.ChunkBytes, t.WindowChunks, reclaimed)
			if reclaimed > 0 && e.MemoryReleaser != nil {
				e.MemoryReleaser.ReleaseMemory()
			}
		})
	}
	defer watchCancel()

	producerDone := make(chan struct{})
	var producerErr error
	go func() {
		defer close(producerDone)
		// Run until cancellation or consumer completion. The source stays
		// open while parked so a shrink can still trigger re-reads. A
		// terminal source error ends production immediately; normal
		// exhaustion parks until the consumer finishes the window.
		producerErr = window.produce(ctx, src.(rewindSource), receipt)
		if producerErr != nil {
			window.Finish(producerErr)
		}
	}()

	defer func() {
		// End a still-parked producer, wait for it to stop, then close the
		// source exactly once.
		window.Finish(nil)
		cancel()
		<-producerDone
		_ = src.Close()
		if out.Started {
			_ = dst.Deadline(time.Time{})
		}
	}()

	timeout := grant.Transfer.WriteTimeout()
	var unflushed int
	for {
		blk, ok := window.next(ctx)
		if !ok {
			break
		}
		if err := ctx.Err(); err != nil {
			return fail(out, StateCanceled, "request_ended", err)
		}
		if err := dst.Deadline(e.Now().Add(timeout)); err != nil {
			return fail(out, StateDestinationError, "write_deadline", err)
		}
		first := !out.Started
		if first {
			if err := dst.Start(); err != nil {
				return fail(out, StateDestinationError, "start_response", err)
			}
			out.Started = true
		}
		n, err := dst.Write(blk.buf[:blk.len])
		out.Written += int64(n)
		receipt.Write(n, blk.len)
		window.consume(blk)
		if err == nil && n != blk.len {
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

	// The consumer drained every staged block. Finish a producer parked
	// after reading the whole source; an errored producer already finished.
	window.Finish(producerErr)
	<-producerDone

	if err := window.Err(); err != nil {
		if ctx.Err() != nil || errors.Is(err, context.Canceled) {
			return fail(out, StateCanceled, "request_ended", err)
		}
		return fail(out, StateSourceError, "source_read", err)
	}
	if out.Written != wanted {
		return fail(out, StateSourceError, "short_source", io.ErrUnexpectedEOF)
	}
	if unflushed > 0 {
		if err := dst.Deadline(e.Now().Add(timeout)); err != nil {
			return fail(out, StateDestinationError, "final_deadline", err)
		}
		if err := dst.Flush(); err != nil {
			return sendError(ctx, out, "final_flush", err)
		}
		receipt.Flush()
	}
	out.State = StateComplete
	return out
}

func sendError(ctx context.Context, out Result, reason string, err error) Result {
	if ctx.Err() != nil {
		return fail(out, StateCanceled, "request_ended", err)
	}
	return fail(out, StateDestinationError, reason, err)
}

func fail(out Result, state State, reason string, err error) Result {
	out.State, out.Reason, out.Err = state, reason, err
	return out
}
