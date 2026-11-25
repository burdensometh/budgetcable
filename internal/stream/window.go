package stream

import (
	"context"
	"errors"
	"io"

	"budgetcable/internal/observe"
)

type window struct {
	chunk     int
	pending   chan []byte
	available chan struct{}
	returned  chan []byte
}

func newWindow(chunk, count int) *window {
	return &window{
		chunk:     chunk,
		pending:   make(chan []byte, count),
		available: make(chan struct{}, count),
		returned:  make(chan []byte, count),
	}
}

func (w *window) allocate(ctx context.Context, size int) ([]byte, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case w.available <- struct{}{}:
	}
	select {
	case b := <-w.returned:
		if cap(b) >= size {
			return b[:size], nil
		}
	default:
	}
	return make([]byte, size), nil
}

func (w *window) returnBlock(b []byte) {
	w.returned <- b[:cap(b)]
	<-w.available
}

func (w *window) produce(ctx context.Context, src Source, receipt observe.Handle) error {
	for src.Remaining() > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		size := int(min(src.Remaining(), int64(w.chunk)))
		block, err := w.allocate(ctx, size)
		if err != nil {
			return err
		}
		n, readErr := src.Read(ctx, block)
		receipt.Read(n, src.Stats())
		if n > 0 {
			select {
			case w.pending <- block[:n]:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) && src.Remaining() == 0 {
				return nil
			}
			return readErr
		}
		if n == 0 {
			return io.ErrNoProgress
		}
	}
	return nil
}
