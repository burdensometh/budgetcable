package stream

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"budgetcable/internal/admission"
	"budgetcable/internal/cursor"
	"budgetcable/internal/policy"
)

// memSource is an in-memory Source supporting absolute rewinds, mirroring
// the immutable artifact cursor used by the service.
type memSource struct {
	mu       sync.Mutex
	data     []byte
	position int64
	seeks    int
}

func newMemSource(data []byte) *memSource { return &memSource{data: data} }

func (m *memSource) Read(_ context.Context, dst []byte) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.position >= int64(len(m.data)) {
		return 0, io.EOF
	}
	n := copy(dst, m.data[m.position:])
	m.position += int64(n)
	return n, nil
}

func (m *memSource) Remaining() int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return int64(len(m.data)) - m.position
}
func (m *memSource) Stats() cursor.Stats {
	m.mu.Lock()
	defer m.mu.Unlock()
	return cursor.Stats{Bytes: m.position, ReadOps: 1}
}
func (m *memSource) Seek(offset int64, whence int) (int64, error) {
	if whence != io.SeekStart {
		return 0, errors.New("only absolute seeks")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.position = offset
	m.seeks++
	return offset, nil
}
func (m *memSource) SeekCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.seeks
}
func (m *memSource) Close() error { return nil }

// blockTarget records delivered bytes and can stall the writer to simulate
// a slow download.
type blockTarget struct {
	mu      sync.Mutex
	got     bytes.Buffer
	stall   chan struct{}
	flushed int
}

func (t *blockTarget) Start() error { return nil }
func (t *blockTarget) Write(b []byte) (int, error) {
	if t.stall != nil {
		<-t.stall
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.got.Write(b)
}
func (t *blockTarget) Flush() error             { t.flushed++; return nil }
func (t *blockTarget) Deadline(time.Time) error { return nil }
func (t *blockTarget) bytes() []byte {
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]byte(nil), t.got.Bytes()...)
}

type testReceipt struct {
	mu        sync.Mutex
	read      int64
	written   int64
	buffered  int64
	resizes   uint64
	reclaimed int64
}

func (r *testReceipt) Read(n int, _ cursor.Stats) {
	r.mu.Lock()
	r.read += int64(n)
	r.buffered += int64(n)
	r.mu.Unlock()
}
func (r *testReceipt) Write(n, freed int) {
	r.mu.Lock()
	r.written += int64(n)
	r.buffered -= int64(freed)
	r.mu.Unlock()
}
func (r *testReceipt) Flush() {}
func (r *testReceipt) Resize(_, _ int, reclaimed int64) {
	r.mu.Lock()
	r.resizes++
	r.reclaimed += reclaimed
	if reclaimed > 0 {
		r.buffered -= reclaimed
		if r.buffered < 0 {
			r.buffered = 0
		}
	}
	r.mu.Unlock()
}
func (r *testReceipt) Grant(uint64, int64) {}

func TestWindowShrinkReclaimsAndRewinds(t *testing.T) {
	payload := bytes.Repeat([]byte("0123456789abcdef"), 16) // 256 bytes
	src := newMemSource(payload)
	w := newWindow(16, 8)

	ctx := context.Background()
	producerDone := make(chan struct{})
	var producerErr error
	go func() {
		defer close(producerDone)
		producerErr = w.produce(ctx, src, &testReceipt{})
	}()

	// Fill the window without consuming, like a stalled slow client.
	deadline := time.Now().Add(time.Second)
	for w.BufferedBytes() < 128 {
		if time.Now().After(deadline) {
			t.Fatal("producer never filled the window")
		}
		time.Sleep(time.Millisecond)
	}
	if buffered := w.BufferedBytes(); buffered != 128 {
		t.Fatalf("buffered before shrink = %d, want 128", buffered)
	}
	if err := w.Err(); err != nil {
		t.Fatalf("producer failed while filling: %v", err)
	}

	// Shrink from 8 slots to 2 while the client is stalled.
	reclaimed := w.Resize(16, 2)
	if reclaimed != 96 {
		t.Fatalf("reclaimed = %d, want 96", reclaimed)
	}
	if buffered := w.BufferedBytes(); buffered != 32 {
		t.Fatalf("buffered after shrink = %d, want 32", buffered)
	}
	if src.SeekCount() == 0 {
		seekDeadline := time.Now().Add(time.Second)
		for src.SeekCount() == 0 && time.Now().Before(seekDeadline) {
			time.Sleep(time.Millisecond)
		}
		if src.SeekCount() == 0 {
			t.Fatal("producer was not rewound after reclamation")
		}
	}

	// Drain the two retained blocks, then everything the producer re-reads.
	var delivered bytes.Buffer
	for delivered.Len() < len(payload) {
		b, ok := w.next(ctx)
		if !ok {
			t.Fatalf("window ended before full delivery: %v", w.Err())
		}
		delivered.Write(b.buf[:b.len])
		w.consume(b)
	}
	// The producer parks with the source open once the whole export is
	// buffered; finish it and confirm it stopped cleanly.
	w.Finish(nil)
	<-producerDone
	if producerErr != nil {
		t.Fatalf("produce: %v", producerErr)
	}
	if !bytes.Equal(delivered.Bytes(), payload) {
		t.Fatal("re-read bytes differ from the original artifact")
	}
}

func TestWindowGrowAndChunkChange(t *testing.T) {
	w := newWindow(16, 2)

	if n := w.Resize(16, 5); n != 0 {
		t.Fatalf("growing should not reclaim, got %d", n)
	}
	if w.capacity != 5 || len(w.slots) != 5 {
		t.Fatalf("window did not grow: cap=%d slots=%d", w.capacity, len(w.slots))
	}
	if n := w.Resize(32, 4); n != 0 {
		t.Fatalf("chunk change should not reclaim empty window, got %d", n)
	}
	if w.chunk != 32 {
		t.Fatalf("chunk = %d, want 32", w.chunk)
	}
	if buffered := w.BufferedBytes(); buffered != 0 {
		t.Fatalf("empty window buffered = %d, want 0", buffered)
	}
}

func TestWindowCancellationUnblocksProducer(t *testing.T) {
	payload := make([]byte, 512)
	src := newMemSource(payload)
	w := newWindow(16, 2)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	var produceErr error
	go func() {
		defer close(done)
		produceErr = w.produce(ctx, src, &testReceipt{})
	}()

	// Fill the two slots so the producer parks on the full window.
	for i := 0; i < 2; i++ {
		b, ok := w.next(ctx)
		if !ok {
			t.Fatalf("window ended early: %v", w.Err())
		}
		_ = b
	}
	cancel()
	w.Close()
	select {
	case <-done:
		if produceErr == nil {
			t.Fatal("expected cancellation error")
		}
	case <-time.After(time.Second):
		t.Fatal("producer stayed blocked after cancellation")
	}
}

func grantFor(chunk, chunks int) admission.Grant {
	return admission.Grant{
		Revision:    1,
		Reservation: int64(chunk * chunks),
		Transfer: policy.Transfer{
			ChunkBytes: chunk, WindowChunks: chunks, FlushBytes: chunk, WriteTimeoutMS: 30000,
		},
	}
}

func TestSendSurvivesMidTransferShrink(t *testing.T) {
	payload := bytes.Repeat([]byte("BudgetCable-"), 4096) // 53248 bytes
	src := newMemSource(payload)
	target := &blockTarget{}
	receipt := &testReceipt{}
	engine := New()

	grant := grantFor(64, 8) // 512-byte window
	engine.Watcher = &scriptedWatcher{
		transfers: []transferStep{
			{after: 5 * time.Millisecond, chunk: 64, chunks: 2},
			{after: 12 * time.Millisecond, chunk: 64, chunks: 1},
			{after: 20 * time.Millisecond, chunk: 64, chunks: 4},
		},
	}

	result := engine.Send(context.Background(), src, target, grant, receipt)
	if result.State != StateComplete {
		t.Fatalf("send state = %s (%s): %v", result.State, result.Reason, result.Err)
	}
	if result.Written != int64(len(payload)) {
		t.Fatalf("written = %d, want %d", result.Written, len(payload))
	}
	if !bytes.Equal(target.bytes(), payload) {
		t.Fatal("delivered bytes do not match the artifact after live resizes")
	}
}

type transferStep struct {
	after  time.Duration
	chunk  int
	chunks int
}

type scriptedWatcher struct {
	transfers []transferStep
}

func (s *scriptedWatcher) Subscribe(fn func(policy.Transfer)) (cancel func()) {
	done := make(chan struct{})
	go func() {
		for _, step := range s.transfers {
			select {
			case <-time.After(step.after):
				fn(policy.Transfer{
					ChunkBytes: step.chunk, WindowChunks: step.chunks,
					FlushBytes: step.chunk, WriteTimeoutMS: 30000,
				})
			case <-done:
				return
			}
		}
	}()
	return func() { close(done) }
}
