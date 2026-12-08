package service

import (
	"bytes"
	"context"
	"io"
	"os"
	"sync"
	"testing"
	"time"

	"budgetcable/internal/admission"
	"budgetcable/internal/cursor"
	"budgetcable/internal/plan"
	"budgetcable/internal/policy"
	"budgetcable/internal/stream"
)

type integrationSource struct {
	data []byte
	pos  int64
}

func (m *integrationSource) Read(_ context.Context, dst []byte) (int, error) {
	if m.pos >= int64(len(m.data)) {
		return 0, io.EOF
	}
	n := copy(dst, m.data[m.pos:])
	m.pos += int64(n)
	return n, nil
}
func (m *integrationSource) Remaining() int64                     { return int64(len(m.data)) - m.pos }
func (m *integrationSource) Stats() cursor.Stats                  { return cursor.Stats{Bytes: m.pos} }
func (m *integrationSource) Seek(off int64, _ int) (int64, error) { m.pos = off; return off, nil }
func (m *integrationSource) Close() error                         { return nil }

type integrationTarget struct {
	stall chan struct{}
	mu    sync.Mutex
	got   bytes.Buffer
}

func newIntegrationTarget() *integrationTarget {
	return &integrationTarget{stall: make(chan struct{})}
}

func (t *integrationTarget) Start() error { return nil }
func (t *integrationTarget) Write(b []byte) (int, error) {
	<-t.stall
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.got.Write(b)
}
func (t *integrationTarget) Flush() error             { return nil }
func (t *integrationTarget) Deadline(time.Time) error { return nil }
func (t *integrationTarget) bytes() []byte {
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]byte(nil), t.got.Bytes()...)
}

// countingReceipt satisfies stream.Receipt and tracks the buffered tally
// exactly like observe.Handle does.
type countingReceipt struct {
	mu        sync.Mutex
	buffered  int64
	written   int64
	reclaimed int64
	resizes   uint64
}

func (r *countingReceipt) Read(n int, _ cursor.Stats) {
	r.mu.Lock()
	r.buffered += int64(n)
	r.mu.Unlock()
}
func (r *countingReceipt) Write(n, freed int) {
	r.mu.Lock()
	r.written += int64(n)
	r.buffered -= int64(freed)
	r.mu.Unlock()
}
func (r *countingReceipt) Flush() {}
func (r *countingReceipt) Resize(_, _ int, reclaimed int64) {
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
func (r *countingReceipt) snapshot() int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.buffered
}

// TestEngineShrinksThroughRealPolicyManager wires the actual
// transferWatcher + policy.Manager + Engine together, exactly as
// Service.New does, and proves a stalled transfer releases its window.
func TestEngineShrinksThroughRealPolicyManager(t *testing.T) {
	cfg := policy.Default()
	cfg.Transfer.ChunkBytes = 4 * policy.KiB
	cfg.Transfer.WindowChunks = 16
	m, err := policy.New(cfg, 8)
	if err != nil {
		t.Fatal(err)
	}
	engine := stream.New()
	engine.Watcher = newTransferWatcher(m)
	engine.MemoryReleaser = noopMemoryReleaser{}

	payload := bytes.Repeat([]byte("K"), 256*1024)
	src := &integrationSource{data: payload}
	target := newIntegrationTarget()
	receipt := &countingReceipt{}
	grant := admission.Grant{Transfer: cfg.Transfer}

	done := make(chan stream.Result, 1)
	go func() {
		done <- engine.Send(context.Background(), src, target, grant, receipt)
	}()
	time.Sleep(200 * time.Millisecond)
	if b := receipt.snapshot(); b == 0 {
		t.Fatal("expected a filled window while stalled")
	} else {
		t.Logf("buffered while stalled: %d", b)
	}

	// Apply the derating through the manager the way the admin API does.
	snap := m.Current()
	derated := snap.Config
	derated.Transfer.WindowChunks = 1
	if _, err := m.Apply(snap.Revision, derated); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(time.Second)
	for receipt.snapshot() > int64(cfg.Transfer.ChunkBytes) && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if b := receipt.snapshot(); b > int64(cfg.Transfer.ChunkBytes) {
		t.Fatalf("window did not shrink: buffered=%d want <= %d", b, cfg.Transfer.ChunkBytes)
	}
	t.Logf("buffered after derating: %d (reclaimed=%d)", receipt.snapshot(), receipt.reclaimed)

	close(target.stall)
	result := <-done
	if result.State != stream.StateComplete {
		t.Fatalf("send = %s: %v", result.State, result.Err)
	}
	if match := bytes.Equal(target.bytes(), payload); !match {
		t.Fatal("delivered bytes differ after rewind re-read")
	}
}

type noopMemoryReleaser struct{}

func (noopMemoryReleaser) ReleaseMemory() {}

// TestSixConcurrentTransfersShrink reproduces the production scenario: six
// stalled transfers share one watcher and one manager; a single derating
// must reach every window.
func TestSixConcurrentTransfersShrink(t *testing.T) {
	cfg := policy.Default()
	cfg.Transfer.ChunkBytes = 4 * policy.KiB
	cfg.Transfer.WindowChunks = 16
	m, err := policy.New(cfg, 8)
	if err != nil {
		t.Fatal(err)
	}
	engine := stream.New()
	engine.Watcher = newTransferWatcher(m)
	engine.MemoryReleaser = noopMemoryReleaser{}

	const transfers = 6
	payload := bytes.Repeat([]byte("S"), 256*1024)
	receipts := make([]*countingReceipt, transfers)
	targets := make([]*integrationTarget, transfers)
	dones := make([]chan stream.Result, transfers)
	for i := 0; i < transfers; i++ {
		receipts[i] = &countingReceipt{}
		targets[i] = newIntegrationTarget()
		dones[i] = make(chan stream.Result, 1)
		grant := admission.Grant{Transfer: cfg.Transfer}
		go func(i int) {
			dones[i] <- engine.Send(context.Background(),
				&integrationSource{data: append([]byte(nil), payload...)},
				targets[i], grant, receipts[i])
		}(i)
	}
	time.Sleep(300 * time.Millisecond)
	var totalBefore int64
	for _, r := range receipts {
		totalBefore += r.snapshot()
	}
	t.Logf("total buffered across %d stalled transfers: %d", transfers, totalBefore)
	if totalBefore == 0 {
		t.Fatal("no window filled")
	}

	snap := m.Current()
	derated := snap.Config
	derated.Transfer.WindowChunks = 1
	if _, err := m.Apply(snap.Revision, derated); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	var totalAfter int64
	for time.Now().Before(deadline) {
		totalAfter = 0
		for _, r := range receipts {
			totalAfter += r.snapshot()
		}
		if totalAfter <= transfers*int64(cfg.Transfer.ChunkBytes) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Logf("total buffered after one derating: %d", totalAfter)
	if totalAfter > transfers*int64(cfg.Transfer.ChunkBytes) {
		t.Fatalf("derating did not reach all windows: %d > %d", totalAfter, transfers*int64(cfg.Transfer.ChunkBytes))
	}

	for _, tg := range targets {
		close(tg.stall)
	}
	for i, d := range dones {
		result := <-d
		if result.State != stream.StateComplete {
			t.Fatalf("transfer %d = %s: %v", i, result.State, result.Err)
		}
	}
}

// TestEngineShrinksWithRealCursorReader drives the actual cursor.Reader
// (the production Source, including its Seek rewind path) through the
// engine while a transfer is stalled, then derates the window.
func TestEngineShrinksWithRealCursorReader(t *testing.T) {
	payload := bytes.Repeat([]byte("P"), 256*1024)
	object, err := os.CreateTemp(t.TempDir(), "object-")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := object.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := object.Close(); err != nil {
		t.Fatal(err)
	}
	name := object.Name()

	manifest := plan.Manifest{
		Tenant: "a", Identity: "id", Size: int64(len(payload)),
		Segments: []plan.Segment{{Object: "obj", Offset: 0, Length: int64(len(payload))}},
	}
	view, err := cursor.BuildView(manifest, cursor.Span{Start: 0, End: int64(len(payload))})
	if err != nil {
		t.Fatal(err)
	}
	opener := func(_, _ string) (cursor.ReadCloserAt, int64, error) {
		f, err := os.Open(name)
		return f, int64(len(payload)), err
	}
	reader, err := cursor.Open(view, opener)
	if err != nil {
		t.Fatal(err)
	}

	cfg := policy.Default()
	cfg.Transfer.ChunkBytes = 4 * policy.KiB
	cfg.Transfer.WindowChunks = 16
	m, err := policy.New(cfg, 8)
	if err != nil {
		t.Fatal(err)
	}
	engine := stream.New()
	engine.Watcher = newTransferWatcher(m)
	engine.MemoryReleaser = noopMemoryReleaser{}
	target := newIntegrationTarget()
	receipt := &countingReceipt{}
	grant := admission.Grant{Transfer: cfg.Transfer}

	done := make(chan stream.Result, 1)
	go func() {
		done <- engine.Send(context.Background(), reader, target, grant, receipt)
	}()
	time.Sleep(200 * time.Millisecond)
	t.Logf("buffered while stalled: %d", receipt.snapshot())

	snap := m.Current()
	derated := snap.Config
	derated.Transfer.WindowChunks = 1
	if _, err := m.Apply(snap.Revision, derated); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(time.Second)
	for receipt.snapshot() > int64(cfg.Transfer.ChunkBytes) && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if b := receipt.snapshot(); b > int64(cfg.Transfer.ChunkBytes) {
		t.Fatalf("real cursor window did not shrink: buffered=%d", b)
	}
	t.Logf("buffered after derating: %d", receipt.snapshot())

	close(target.stall)
	result := <-done
	if result.State != stream.StateComplete {
		t.Fatalf("send = %s: %v", result.State, result.Err)
	}
	if match := bytes.Equal(target.bytes(), payload); !match {
		t.Fatal("real cursor delivered different bytes after rewind")
	}
}
