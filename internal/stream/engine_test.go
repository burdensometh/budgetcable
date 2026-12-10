package stream

import (
	"bytes"
	"context"
	"io"
	"sync"
	"testing"
	"time"

	"budgetcable/internal/admission"
	"budgetcable/internal/cursor"
	"budgetcable/internal/observe"
	"budgetcable/internal/policy"
)

// memSource serves a fixed byte payload in one read.
type memSource struct {
	data []byte
	pos  int
}

func (m *memSource) Read(_ context.Context, p []byte) (int, error) {
	if m.pos >= len(m.data) {
		return 0, io.EOF
	}
	n := copy(p, m.data[m.pos:])
	m.pos += n
	if m.pos >= len(m.data) {
		return n, io.EOF
	}
	return n, nil
}

func (m *memSource) Remaining() int64 { return int64(len(m.data) - m.pos) }
func (m *memSource) Stats() cursor.Stats {
	return cursor.Stats{Bytes: int64(m.pos)}
}
func (m *memSource) Close() error { return nil }

// memTarget collects everything the engine writes.
type memTarget struct {
	mu      sync.Mutex
	buf     bytes.Buffer
	flushed int
}

func (m *memTarget) Start() error { return nil }
func (m *memTarget) Write(b []byte) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.buf.Write(b)
}
func (m *memTarget) Flush() error {
	m.flushed++
	return nil
}
func (m *memTarget) Deadline(time.Time) error { return nil }
func (m *memTarget) bytes() []byte {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.buf.Bytes()
}

// recordingThrottler counts bytes and waits it is told to gate.
type recordingThrottler struct {
	mu      sync.Mutex
	charged int64
	calls   int
	block   chan struct{} // non-nil while a gate should block
}

func (r *recordingThrottler) Wait(ctx context.Context, _ string, n int64) error {
	r.mu.Lock()
	r.charged += n
	r.calls++
	block := r.block
	r.mu.Unlock()
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func testGrant() admission.Grant {
	return admission.Grant{
		Tenant:   "alpha",
		Revision: 1,
		Transfer: policy.Transfer{ChunkBytes: 64 * policy.KiB, WindowChunks: 2, FlushBytes: 32 * policy.KiB, WriteTimeoutMS: 5000},
	}
}

func newReceipt(t *testing.T) observe.Handle {
	t.Helper()
	registry, err := observe.NewRegistry(16, 16)
	if err != nil {
		t.Fatal(err)
	}
	handle, err := registry.Begin(observe.Request{
		Tenant: "alpha", Plan: "p", Identity: "id",
		Range: cursor.Span{Start: 0, End: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	return handle
}

// TestEngineChargesThrottlerBeforeEveryBlock proves each written block passes
// through the tenant budget gate and the full payload still arrives.
func TestEngineChargesThrottlerBeforeEveryBlock(t *testing.T) {
	payload := bytes.Repeat([]byte("bc"), 100*1024) // 200 KiB -> multiple blocks
	src := &memSource{data: payload}
	dst := &memTarget{}
	gate := &recordingThrottler{}
	engine := New(gate)
	engine.Now = time.Now

	result := engine.Send(context.Background(), src, dst, testGrant(), newReceipt(t))
	if result.State != observe.Complete || result.Err != nil {
		t.Fatalf("send failed: state=%s err=%v", result.State, result.Err)
	}
	if !bytes.Equal(dst.bytes(), payload) {
		t.Fatal("delivered bytes do not match the source")
	}
	if gate.calls == 0 || gate.charged != int64(len(payload)) {
		t.Fatalf("budget not charged per block: calls=%d charged=%d want=%d", gate.calls, gate.charged, len(payload))
	}
}

// TestEngineThrottleCancel ends promptly when the request context is canceled
// while a transfer is parked on the tenant budget.
func TestEngineThrottleCancel(t *testing.T) {
	payload := bytes.Repeat([]byte("x"), 128*1024)
	src := &memSource{data: payload}
	dst := &memTarget{}
	gate := &recordingThrottler{block: make(chan struct{})}
	engine := New(gate)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = engine.Send(ctx, src, dst, testGrant(), newReceipt(t))
		close(done)
	}()
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("transfer did not stop when its budget wait was canceled")
	}
}

// TestEngineWithoutThrottler still delivers fully, preserving the unthrottled
// behavior for deployments that pass a nil gate.
func TestEngineWithoutThrottler(t *testing.T) {
	payload := bytes.Repeat([]byte("z"), 64*1024)
	src := &memSource{data: payload}
	dst := &memTarget{}
	engine := New(nil)
	result := engine.Send(context.Background(), src, dst, testGrant(), newReceipt(t))
	if result.State != observe.Complete || !bytes.Equal(dst.bytes(), payload) {
		t.Fatalf("unthrottled send failed: state=%s", result.State)
	}
}
