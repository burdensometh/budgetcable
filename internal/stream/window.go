package stream

import (
	"context"
	"errors"
	"io"
	"sync"
)

// slotState describes a ring slot.
type slotState uint8

const (
	slotEmpty slotState = iota
	slotReading
	slotReady
)

// block is one byte span staged between the producing reader and the
// consuming writer. Offset is the span's position inside the export.
type block struct {
	state  slotState
	offset int64
	len    int
	buf    []byte
}

// rewindSource lets a producer re-read bytes whose buffered copies were
// reclaimed while the window was shrinking. Artifact objects are immutable,
// so re-reading returns identical bytes.
type rewindSource interface {
	Source
	Seek(int64, int) (int64, error)
}

// window is a bounded ring of staged blocks whose chunk size and slot count
// can change while a transfer is in flight. When the window shrinks, blocks
// buffered ahead of the consumer are released and the producer rewinds to
// the earliest released offset; the consumer then receives those bytes
// again, so the delivered stream stays complete and byte-identical.
//
// The producer goroutine outlives the source: once every byte has been read
// it parks with the source still open, because a later shrink can reclaim a
// buffered block the slow consumer has not written yet and require a re-read.
// It only exits when the request ends (closed) or the consumer drains the
// final block and calls Finish.
//
// Invariant: populated slots run head..tail with every slot before the
// reading slot (if any) ready and every slot after it empty. A reading
// slot, when present, is always the last populated slot.
type window struct {
	mu       sync.Mutex
	cond     *sync.Cond
	slots    []block
	head     int // consumer's next slot
	tail     int // producer's next slot
	count    int // non-empty slots (reading or ready)
	capacity int
	chunk    int
	pool     [][]byte

	// rewind is set when the producer must abandon the reading slot (if any)
	// and seek back to rewindOffset before producing again.
	rewind       bool
	rewindOffset int64

	// producerOffset is the export offset of the next block the producer will
	// read. It follows the source (including rewinds) rather than ring
	// geometry, so a refill after a shrink keeps its true position.
	producerOffset int64

	// exhausted means the producer read the whole source and parked. A
	// rewind clears it so production resumes; otherwise the consumer owns the
	// remaining staged blocks.
	exhausted bool
	// producerErr is recorded when the producer goroutine finally exits.
	producerErr error
	finished    bool

	// closed marks request-side cancellation so blocked goroutines wake.
	closed bool

	// wake bridges external events (context cancellation) onto the
	// condition variable.
	wakeOnce sync.Once
}

func newWindow(chunk, count int) *window {
	w := &window{
		slots:    make([]block, count),
		capacity: count,
		chunk:    chunk,
	}
	w.cond = sync.NewCond(&w.mu)
	return w
}

// armWake broadcasts on the condition variable when the request context
// ends. It is safe to call before the first wait.
func (w *window) armWake(ctx context.Context) {
	w.wakeOnce.Do(func() {
		go func() {
			<-ctx.Done()
			w.mu.Lock()
			w.cond.Broadcast()
			w.mu.Unlock()
		}()
	})
}

// Resize applies a new transfer shape without touching the connection or
// the process. Blocks already delivered to the consumer are untouched;
// excess blocks ahead of the consumer are reclaimed and re-read later. It
// returns the number of buffered bytes reclaimed. It works even after the
// producer has read the whole source, as long as the transfer is still
// active: the parked producer wakes and re-reads every reclaimed span.
func (w *window) Resize(chunk, count int) int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed || w.finished {
		return 0
	}
	if chunk > 0 && chunk != w.chunk {
		w.chunk = chunk
		// Cached buffers no longer match the new chunk geometry.
		w.pool = nil
	}
	if count < 1 {
		return 0
	}
	if count > len(w.slots) {
		grown := make([]block, count)
		for i := 0; i < w.count; i++ {
			grown[i] = w.slots[(w.head+i)%len(w.slots)]
		}
		w.slots = grown
		w.head, w.tail = 0, w.count
	}
	w.capacity = count
	reclaimed := w.trimLocked()
	if reclaimed > 0 {
		// Reclaimed buffers leave the bounded pool so their pages can be
		// returned to the kernel on the next forced GC.
		w.pool = nil
		// A parked producer must resume to refill the reclaimed spans.
		if w.exhausted {
			w.exhausted = false
		}
	}
	w.cond.Broadcast()
	return reclaimed
}

// trimLocked drops ready blocks beyond the active capacity, working back
// from the producer edge. A reading slot is never freed: the producer is
// told instead to abandon it via the rewind flag.
func (w *window) trimLocked() int64 {
	var reclaimed int64
	for w.count > w.capacity {
		idx := (w.head + w.count - 1) % len(w.slots)
		s := &w.slots[idx]
		if s.state == slotReading {
			w.queueRewindLocked(s.offset)
			break
		}
		w.count--
		w.tail = idx
		w.queueRewindLocked(s.offset)
		reclaimed += int64(s.len)
		*s = block{}
	}
	w.canonicalizeLocked()
	return reclaimed
}

// queueRewindLocked records that the producer should seek back to off.
func (w *window) queueRewindLocked(off int64) {
	if !w.rewind {
		w.rewind, w.rewindOffset = true, off
	} else if off < w.rewindOffset {
		w.rewindOffset = off
	}
}

// canonicalizeLocked resets the ring pointers once every slot drained. An
// empty ring always starts fresh at index zero, so later refill and grow
// operations cannot collide on a stale wrapped head/tail.
func (w *window) canonicalizeLocked() {
	if w.count == 0 {
		w.head, w.tail = 0, 0
	}
}

// reservation is the outcome of waiting for a production slot.
type reservation struct {
	buf    []byte
	offset int64
	rewind bool
}

// errProducerFinished tells the parked producer that the consumer completed
// the transfer and it should stop cleanly.
var errProducerFinished = errors.New("producer finished")

// reserve blocks until the producer can read another span. When rewind is
// true the producer must Seek to offset and retry without consuming buf.
// It returns an error only when the transfer is ending (cancellation or
// finish); otherwise it parks internally while the source is exhausted.
func (w *window) reserve(ctx context.Context, n int) (res reservation, err error) {
	w.mu.Lock()
	for {
		if w.closed {
			w.mu.Unlock()
			if ctxErr := ctx.Err(); ctxErr != nil {
				return reservation{}, ctxErr
			}
			return reservation{}, io.ErrClosedPipe
		}
		if w.finished {
			w.mu.Unlock()
			return reservation{}, errProducerFinished
		}
		if w.rewind {
			off := w.rewindOffset
			w.rewind, w.rewindOffset = false, 0
			// Resuming production after a parked exhaustion; Resize already
			// cleared exhausted, but guard against any other rewind path.
			w.exhausted = false
			w.producerOffset = off
			w.mu.Unlock()
			return reservation{offset: off, rewind: true}, nil
		}
		if w.exhausted {
			// Whole source buffered and not reclaimed; park until a shrink
			// requests a rewind or the transfer ends.
			w.cond.Wait()
			continue
		}
		if w.count < w.capacity {
			break
		}
		// Full window: a shrink may now reclaim room ahead of the producer.
		if reclaimed := w.trimLocked(); reclaimed > 0 {
			w.pool = nil
			w.cond.Broadcast()
		}
		if w.rewind {
			off := w.rewindOffset
			w.rewind, w.rewindOffset = false, 0
			w.producerOffset = off
			w.mu.Unlock()
			return reservation{offset: off, rewind: true}, nil
		}
		if err := ctx.Err(); err != nil {
			w.mu.Unlock()
			return reservation{}, err
		}
		w.cond.Wait()
	}
	idx := w.tail
	offset := w.producerOffset
	buf := w.takeBufferLocked(n)
	w.slots[idx] = block{state: slotReading, offset: offset, buf: buf}
	w.tail = (idx + 1) % len(w.slots)
	w.count++
	w.mu.Unlock()

	if err := ctx.Err(); err != nil {
		w.abandon(offset)
		return reservation{}, err
	}
	return reservation{buf: buf[:n], offset: offset}, nil
}

func (w *window) takeBufferLocked(n int) []byte {
	for i := len(w.pool) - 1; i >= 0; i-- {
		b := w.pool[i]
		w.pool = w.pool[:i]
		if cap(b) >= n {
			return b[:n]
		}
	}
	return make([]byte, n)
}

// publish records that n valid bytes were read into the slot identified by
// offset. If the slot was reclaimed or rewound while the read was in
// flight, the bytes are discarded and false tells the producer to seek
// back and re-read.
func (w *window) publish(offset int64, n int) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	for i := 0; i < w.count; i++ {
		idx := (w.tail - 1 - i + len(w.slots)) % len(w.slots)
		s := &w.slots[idx]
		if s.state != slotReading || s.offset != offset {
			continue
		}
		if w.rewind {
			off := w.rewindOffset
			*s = block{}
			w.tail = idx
			w.count--
			w.canonicalizeLocked()
			// The next produced block starts at the rewind position.
			w.producerOffset = off
			// Re-issue the pending seek on the next reserve call.
			w.rewind, w.rewindOffset = true, off
			w.cond.Broadcast()
			return false
		}
		s.state, s.len = slotReady, n
		w.producerOffset = offset + int64(n)
		w.cond.Broadcast()
		return true
	}
	return false
}

// abandon releases a reading slot whose read never started (e.g. the
// request context ended before the source was touched).
func (w *window) abandon(offset int64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for i := 0; i < w.count; i++ {
		idx := (w.tail - 1 - i + len(w.slots)) % len(w.slots)
		s := &w.slots[idx]
		if s.state == slotReading && s.offset == offset {
			*s = block{}
			w.tail = idx
			w.count--
			w.canonicalizeLocked()
			w.cond.Broadcast()
			return
		}
	}
}

// next blocks until the next populated block is available. ok is false when
// no further block will ever arrive: the source is exhausted and every
// staged block has been consumed, the producer exited, or the request
// ended.
func (w *window) next(ctx context.Context) (block, bool) {
	w.armWake(ctx)
	w.mu.Lock()
	defer w.mu.Unlock()
	for w.count == 0 || w.slots[w.head].state != slotReady {
		if w.finished || w.closed {
			return block{}, false
		}
		// A parked producer with an empty ring has nothing left to deliver
		// unless a later shrink requests a re-read. The consumer must keep
		// waiting while a rewind is already pending.
		if w.exhausted && w.count == 0 && !w.rewind {
			return block{}, false
		}
		if ctx.Err() != nil {
			return block{}, false
		}
		w.cond.Wait()
	}
	return w.slots[w.head], true
}

// consume releases the head block after the writer finished with it and
// reclaims any blocks that became redundant after a concurrent shrink.
func (w *window) consume(b block) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.count == 0 {
		return
	}
	head := &w.slots[w.head]
	if head.state != slotReady || head.offset != b.offset {
		return
	}
	if cap(b.buf) > 0 {
		w.pool = append(w.pool, b.buf[:cap(b.buf)])
	}
	*head = block{}
	w.head = (w.head + 1) % len(w.slots)
	w.count--
	w.canonicalizeLocked()
	if reclaimed := w.trimLocked(); reclaimed > 0 {
		w.pool = nil
		if w.exhausted {
			w.exhausted = false
		}
	}
	w.cond.Broadcast()
}

// markExhausted parks the producer after it has read the whole source.
func (w *window) markExhausted() {
	w.mu.Lock()
	w.exhausted = true
	w.cond.Broadcast()
	w.mu.Unlock()
}

// Finish ends the producer lifecycle. It is called by the consumer once the
// final block has been written, or by the producer on a terminal error.
func (w *window) Finish(err error) {
	w.mu.Lock()
	w.finished = true
	w.producerErr = err
	w.exhausted = false
	w.cond.Broadcast()
	w.mu.Unlock()
}

// Close wakes every blocked goroutine after the request ends. It never
// frees staged blocks: those stay referenced until the owning goroutines
// stop.
func (w *window) Close() {
	w.mu.Lock()
	w.closed = true
	w.cond.Broadcast()
	w.mu.Unlock()
}

// Err returns the producer's terminal error.
func (w *window) Err() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.producerErr
}

// BufferedBytes reports bytes currently staged ahead of the consumer.
func (w *window) BufferedBytes() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	var total int64
	for i := 0; i < w.count; i++ {
		if s := w.slots[(w.head+i)%len(w.slots)]; s.state == slotReady {
			total += int64(s.len)
		}
	}
	return total
}

// produce drives the source through the resizable window. It keeps the
// source open and parks when the whole export is buffered so a later
// shrink can still request re-reads; it only returns when the transfer is
// cancelled or finished by the consumer.
func (w *window) produce(ctx context.Context, src rewindSource, receipt Receipt) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if src.Remaining() == 0 {
			// Whole source read: mark parked and block inside reserve until a
			// rewind (after a shrink) or transfer end.
			w.markExhausted()
		}
		size := w.chunkSize(max(src.Remaining(), 1))
		res, err := w.reserve(ctx, size)
		if err != nil {
			if errors.Is(err, errProducerFinished) {
				return nil
			}
			return err
		}
		if res.rewind {
			if _, err := src.Seek(res.offset, io.SeekStart); err != nil {
				return err
			}
			continue
		}
		if src.Remaining() == 0 {
			// Woke without a rewind while still exhausted: reserve only
			// returns here on finish/close, already handled by its error.
			continue
		}
		n, readErr := src.Read(ctx, res.buf)
		receipt.Read(n, src.Stats())
		if n > 0 {
			if !w.publish(res.offset, n) {
				// The window shrank while reading; seek back and re-read.
				continue
			}
		} else {
			w.abandon(res.offset)
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) && src.Remaining() == 0 {
				continue
			}
			return readErr
		}
		if n == 0 {
			return io.ErrNoProgress
		}
	}
}

func (w *window) chunkSize(remaining int64) int {
	w.mu.Lock()
	size := min(remaining, int64(w.chunk))
	w.mu.Unlock()
	return int(size)
}
