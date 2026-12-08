package service

import (
	"context"
	"runtime/debug"
	"sync"
	"time"

	"budgetcable/internal/policy"
	"budgetcable/internal/stream"
)

// memoryReleaseDelay bounds how long freed pages can wait before being
// returned to the kernel after a window shrink. The budget verification
// window starts after the derating completes, so this stays well inside it.
const memoryReleaseDelay = 100 * time.Millisecond

// transferWatcher fans transfer policy changes out to running transfers.
// Each subscriber is first delivered the current transfer shape, then every
// later applied shape in revision order.
type transferWatcher struct {
	manager *policy.Manager
}

var _ stream.TransferWatcher = (*transferWatcher)(nil)

func newTransferWatcher(manager *policy.Manager) *transferWatcher {
	return &transferWatcher{manager: manager}
}

func (w *transferWatcher) Subscribe(fn func(policy.Transfer)) (cancel func()) {
	ctx, stop := context.WithCancel(context.Background())
	go w.run(ctx, fn)
	return stop
}

func (w *transferWatcher) run(ctx context.Context, fn func(policy.Transfer)) {
	snapshot, changed := w.manager.Watch()
	fn(snapshot.Config.Transfer)
	for {
		select {
		case <-ctx.Done():
			return
		case <-changed:
			snapshot, changed = w.manager.Watch()
			fn(snapshot.Config.Transfer)
		}
	}
}

// memoryReleaser returns freed heap pages to the kernel after window
// reclamation. Repeated policy churn is coalesced so a burst of resize
// notifications triggers at most one forced GC per quiet window.
type memoryReleaser struct {
	mu      sync.Mutex
	timer   *time.Timer
	delay   time.Duration
	stopped bool
}

var _ stream.MemoryReleaser = (*memoryReleaser)(nil)

func newMemoryReleaser(delay time.Duration) *memoryReleaser {
	return &memoryReleaser{delay: delay}
}

func (r *memoryReleaser) ReleaseMemory() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopped {
		return
	}
	if r.timer != nil {
		r.timer.Stop()
	}
	r.timer = time.AfterFunc(r.delay, func() {
		debug.FreeOSMemory()
		r.mu.Lock()
		r.timer = nil
		r.mu.Unlock()
	})
}

// Stop cancels any pending release. It is used in tests to avoid leaking
// timers past the service lifetime.
func (r *memoryReleaser) Stop() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.stopped = true
	if r.timer != nil {
		r.timer.Stop()
		r.timer = nil
	}
}
